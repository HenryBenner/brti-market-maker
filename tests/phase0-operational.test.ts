import {test} from 'node:test';
import assert from 'node:assert/strict';
import {DatabaseSync} from 'node:sqlite';
import {mkdtempSync,rmSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {Ledger} from '../src/accounting/ledger.js';
import {parseKalshiFill} from '../src/venues/kalshi/market-stream.js';
import {parsePolyFill} from '../src/venues/polymarket-us/private-stream.js';
import {wsReceipt} from '../src/core/action-latency.js';
import {OrderRegistry} from '../src/oms/order-registry.js';
import {LiveManager,type LiveTransport} from '../src/oms/live-manager.js';
import {strategySettings} from '../src/config/strategy.js';
import {qty,price} from '../src/core/fixed-point.js';
import type {FillEvent,Quote,Side,Venue} from '../src/core/types.js';
import {fetchMarketCandidates} from '../src/markets/discovery.js';
import {getProfile} from '../src/config/profiles.js';
import {KalshiClient,KALSHI_DEMO} from '../src/venues/kalshi/client.js';
import type {KalshiAuth} from '../src/venues/kalshi/auth.js';
import {kalshiAccount} from '../src/venues/account.js';
import {REST_READ_TIMEOUT_MS,VenueReadError,transientReadError} from '../src/venues/common.js';
import {RestRefreshWatchdog,DISCOVERY_STALE_MS,ACCOUNT_SYNC_STALE_MS} from '../src/app/rest-refresh-watchdog.js';
import {contract,quote} from './helpers.js';

const fill=(venue:Venue='kalshi',overrides:Partial<FillEvent>={}):FillEvent=>({venue,marketId:'test-market',orderId:'oid',fillId:'f',side:'BID',price:price(5000),qty:qty(100),fee:0n,atMs:2000,venueFillTsMs:2000,localRecvTsMs:1000,...overrides});
const book=(venue:Venue,atMs:number)=>({venue,marketId:'test-market',atMs,bids:[{price:price(4900),qty:qty(100)}],asks:[{price:price(5100),qty:qty(100)}]});
test('fills preserve exchange time, measure local receipt ages and flag skew/negative clock anomalies',t=>{
  const dir=mkdtempSync(join(tmpdir(),'brti-phase0-')),path=join(dir,'test.db'),l=new Ledger(path),db=new DatabaseSync(path);
  t.after(()=>{db.close();l.close();rmSync(dir,{recursive:true,force:true});});
  for(const venue of ['kalshi','polymarket-us'] as const){
    assert(l.recordFill(fill(venue),price(5000),{fairAtMs:900,book:book(venue,950),quoteCreatedAtMs:600}));
    assert(l.recordFill(fill(venue,{fillId:'anomalous'}),price(5000),{fairAtMs:1200,book:book(venue,1100),quoteCreatedAtMs:1500}));
  }
  const rows=db.prepare("SELECT at_ms,venue_fill_ts_ms,local_recv_ts_ms,fair_age_ms,book_age_ms,quote_age_ms,age_clock_anomaly FROM fills ORDER BY id").all();
  assert.equal(rows.length,4);
  for(const r of rows){assert.equal(r.at_ms,2000);assert.equal(r.venue_fill_ts_ms,2000);assert.equal(r.local_recv_ts_ms,1000);assert.equal(r.age_clock_anomaly,1);assert(Number(r.fair_age_ms)>=0&&Number(r.book_age_ms)>=0&&Number(r.quote_age_ms)>=0);}
  for(const r of db.prepare("SELECT fair_age_ms,book_age_ms,quote_age_ms FROM fills WHERE id LIKE '%:f'").all())assert.deepEqual({...r},{fair_age_ms:100,book_age_ms:50,quote_age_ms:400});
  for(const r of db.prepare("SELECT fair_age_ms,book_age_ms,quote_age_ms FROM fills WHERE id LIKE '%:anomalous'").all())assert.deepEqual({...r},{fair_age_ms:0,book_age_ms:0,quote_age_ms:0});
});
test('legacy fill migration is additive, does not invent receipt timestamps and sanitizes historical negative ages',t=>{
  const dir=mkdtempSync(join(tmpdir(),'brti-phase0-old-')),path=join(dir,'old.db');let db=new DatabaseSync(path);
  db.exec("CREATE TABLE fills(id TEXT PRIMARY KEY,at_ms INTEGER NOT NULL,venue TEXT NOT NULL,market TEXT NOT NULL,side TEXT NOT NULL,qty INTEGER NOT NULL,price INTEGER NOT NULL,fair INTEGER NOT NULL,volume TEXT NOT NULL,fair_age_ms INTEGER,book_age_ms INTEGER,quote_age_ms INTEGER); INSERT INTO fills VALUES('old',1000,'kalshi','test-market','BID',100,5000,5000,'500000',-20,10,-1)");
  db.close();const l=new Ledger(path);l.close();db=new DatabaseSync(path);t.after(()=>{db.close();rmSync(dir,{recursive:true,force:true});});
  assert.deepEqual({...db.prepare("SELECT at_ms,venue_fill_ts_ms,local_recv_ts_ms,fair_age_ms,book_age_ms,quote_age_ms,age_clock_anomaly FROM fills WHERE id='old'").get()},{at_ms:1000,venue_fill_ts_ms:null,local_recv_ts_ms:null,fair_age_ms:0,book_age_ms:10,quote_age_ms:0,age_clock_anomaly:1});
});
test('actual WS receipt captures local wall clock before parsing both venues',()=>{
  const venueTs=Date.now()+10000;
  const k={type:'fill',msg:{trade_id:'f',order_id:'oid',market_ticker:'test-market',book_side:'bid',yes_price_dollars:'0.5',count_fp:'1',fee_cost:'0',ts_ms:venueTs,is_taker:false}};
  const p={orderSubscriptionUpdate:{execution:{id:'f',type:'EXECUTION_TYPE_FILL',order:{id:'oid',marketSlug:'test-market',intent:'ORDER_INTENT_BUY_LONG'},lastPx:{value:'0.5',currency:'USD'},lastShares:'1',transactTime:new Date(venueTs).toISOString(),aggressor:false}}};
  const before=Date.now();let a:FillEvent|undefined,b:FillEvent|undefined;
  wsReceipt('kalshi_private',f=>{a=parseKalshiFill(f);})(k);
  wsReceipt('poly_private',f=>{b=parsePolyFill(f);})(p);
  for(const f of [a!,b!]){assert.equal(f.atMs,venueTs);assert.equal(f.venueFillTsMs,venueTs);assert(f.localRecvTsMs!>=before&&f.localRecvTsMs!<=Date.now());}
});
test('venue clock lead cannot poison local registry transitions',()=>{
  const r=new OrderRegistry(),q=quote('kalshi',{qty:qty(200),price:price(5000)});
  r.submit([q],800);r.acknowledge(q.clientId,'oid',850);r.transition(q.clientId,'RESTING',900);
  assert(r.applyFill(fill()));assert.equal(r.get(q.clientId)!.updatedMs,1000);
  r.transition(q.clientId,'CANCEL_PENDING',1010);r.transition(q.clientId,'CANCELED',1015);
});

test('5s REST discovery/account deadline aborts fetch including adapter that ignores signal',{timeout:12000},async()=>{
  assert.equal(REST_READ_TIMEOUT_MS,5000);
  const signals:AbortSignal[]=[];
  const auth={headers:()=>({})} as unknown as KalshiAuth;
  const stall:typeof fetch=async(_url,opts)=>new Promise<Response>((_resolve,reject)=>{
    const signal=opts!.signal!;signals.push(signal);signal.addEventListener('abort',()=>reject(signal.reason),{once:true});
  });
  const ignore:typeof fetch=async(_url,opts)=>{signals.push(opts!.signal!);return new Promise<Response>(()=>{});};
  const kd=new KalshiClient(auth,KALSHI_DEMO,stall),ka=new KalshiClient(auth,KALSHI_DEMO,ignore);
  const start=performance.now(),keepAlive=setTimeout(()=>{},10000);
  try{
    await Promise.all([
      assert.rejects(fetchMarketCandidates(kd,{publicGet:async()=>{throw new Error('unexpected PolyUS read');}},getProfile('15m-canary')),e=>e instanceof VenueReadError&&e.context.operation==='discovery'&&transientReadError(e)),
      assert.rejects(kalshiAccount(ka),e=>e instanceof VenueReadError&&e.context.operation==='account'&&transientReadError(e))
    ]);
    assert(performance.now()-start>=4800);assert(signals.length>=4);assert(signals.every(s=>s.aborted&&s.reason.name==='TimeoutError'));
  }finally{clearTimeout(keepAlive);}
});

const state={stopping:false,halted:false,live:true,maintenance:false,privateRecovery:false,inDiscovery:true,inReconcile:true};
test('independent watchdog halts a wedged discovery or account read even if no promise rejects',()=>{
  for(const kind of ['discovery','account'] as const){
    const logs:unknown[]=[],halts:string[]=[],now=100_000;
    const w=new RestRefreshWatchdog(kind==='discovery'?now-DISCOVERY_STALE_MS:now,kind==='account'?now-ACCOUNT_SYNC_STALE_MS:now,(_m,data)=>logs.push(data),r=>halts.push(r));
    w.poll(now,state);assert.equal(logs.length,1);assert.match(halts[0],new RegExp(kind+' stale'));
    w.poll(now+1000,{...state,halted:true});assert.equal(halts.length,1);
  }
});
test('watchdog preserves ongoing bounded reconciliation deferrals and maintenance; stalled retries still halt',()=>{
  let warns=0;const halts:string[]=[],w=new RestRefreshWatchdog(0,0,()=>warns++,r=>halts.push(r));
  w.poll(60000,{...state,maintenance:true});assert.equal(warns,2);assert.equal(halts.length,0);
  w.accountAttemptFinished(65000);w.discoverySucceeded(65000);
  w.poll(65000,state);assert.equal(halts.length,0);
  w.poll(80000,state);assert.match(halts[0],/account stale/);
  const shutdown=new RestRefreshWatchdog(0,0,()=>assert.fail('should not warn during shutdown'),()=>assert.fail('should not halt during shutdown'));
  shutdown.poll(100000,{...state,stopping:true});
});
test('watchdog does not halt stale account or discovery during transient venue recovery',()=>{
  const halts:string[]=[],w=new RestRefreshWatchdog(0,0,()=>{},r=>halts.push(r));
  w.poll(20000,{...state,privateRecovery:true});assert.equal(halts.length,0);
  w.poll(120000,{...state,privateRecovery:true});assert.equal(halts.length,0);
  w.accountSucceeded(121000);w.discoverySucceeded(121000);assert.equal(w.lastSuccessfulAccountSyncMs,121000);
  w.poll(121000,state);assert.equal(halts.length,0);
});

for(const side of ['BID','ASK'] as const)test(side+' inventory reserves outstanding size across both venues during concurrent placement and cancel',async t=>{
  const l=new Ledger(':memory:');t.after(()=>l.close());
  const k=contract('kalshi'),p=contract('polymarket-us'),cap=500_000_000n,flat=(['kalshi','polymarket-us'] as const).map(venue=>({venue,total:cap/2n,free:cap/2n,orders:[],positions:[]}));
  let now=1000;const sent:Quote[]=[],acks=new Map<string,(id:string)=>void>(),cancels:string[]=[];
  const transport:LiveTransport={maxNetPosition:strategySettings({MAX_NET_POSITION_CONTRACTS:'3'}).maxNetPosition,deferCancelConfirmation:true,place:q=>{sent.push(q);return new Promise<string>(resolve=>acks.set(q.clientId,resolve));},cancel:async(_venue,id)=>{cancels.push(id);},inspect:async()=>{throw Error('unexpected inspect');},emergency:async()=>{},accounts:async()=>flat};
  const m=new LiveManager(transport,l,cap,()=>now,()=>{});m.bootstrap(flat);m.track([k,p]);
  const q=(c:typeof k,clientId:string,size=200):Quote=>quote(c.venue,{contract:c,clientId,side,price:price(5000),qty:qty(size)});
  const submit=m.quote([q(k,'k'),q(p,'p')],()=>true);
  assert.equal(m.registry.active.length,2);assert.deepEqual(sent.map(x=>x.qty),[200,100]);assert(m.registry.active.every(o=>o.status==='PENDING'));
  await m.cancelAll('pause');acks.get('k')!('k-id');acks.get('p')!('p-id');await submit;
  assert(m.registry.active.every(o=>o.status==='CANCEL_PENDING'));assert.deepEqual(cancels.sort(),['k-id','p-id']);
  const apply=(c:typeof k,id:string,fillId:string)=>{now++;m.onFill(fill(c.venue,{marketId:c.marketId,orderId:id,fillId,side,qty:qty(100),atMs:now,venueFillTsMs:now,localRecvTsMs:now,maker:true}));};
  apply(k,'k-id','k-fill');m.onOrder({venue:k.venue,id:'k-id',marketId:k.marketId,status:'CANCELED',filled:qty(100),remaining:qty(0)});
  // One contract has executed and one remains exposed on the other venue.
  // A replacement request for three contracts has room for exactly one.
  const replacement=m.quote([q(k,'replacement',300)],()=>true);await new Promise<void>(resolve=>setImmediate(resolve));assert.equal(sent.at(-1)!.clientId,'replacement');assert.equal(sent.at(-1)!.qty,100);
  apply(p,'p-id','p-fill');acks.get('replacement')!('replacement-id');await replacement;
  apply(k,'replacement-id','replacement-fill');
  assert.equal(m.net.get(k.id),side==='BID'?300:-300);assert.equal(m.registry.active.length,0);assert(!m.halted);
  await m.quote([q(k,'over-cap',100),q(p,'over-cap-peer',100)],()=>true);assert.equal(sent.length,3);
  assert.equal(Math.abs(m.venueNet.get(k.venue+':'+k.marketId)!),200);
  assert.equal(Math.abs(m.venueNet.get(p.venue+':'+p.marketId)!),100);
});
