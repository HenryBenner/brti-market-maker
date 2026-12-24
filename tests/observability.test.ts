import {test} from 'node:test';
import assert from 'node:assert/strict';
import {DatabaseSync} from 'node:sqlite';
import {mkdtempSync,rmSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {KalshiMaintenance} from '../src/venues/kalshi/maintenance.js';
import {requestJson,VenueReadError,HttpError} from '../src/venues/common.js';
import {LiveManager,type LiveTransport} from '../src/oms/live-manager.js';
import {type AccountSnapshot} from '../src/venues/account.js';
import {PaperSettlementRetry} from '../src/app/streaming-runtime.js';
import {OracleState} from '../src/pricing/brti-oracle-feed.js';
import {QuotePlanner} from '../src/app/quote-planner.js';
import {Ledger} from '../src/accounting/ledger.js';
import {trends} from '../src/app/trends.js';
import {price,qty} from '../src/core/fixed-point.js';
import {getProfile,cancelLeadMs} from '../src/config/profiles.js';
import {paperSettings} from '../src/config/paper.js';
import {quoteContract} from '../src/strategy/cross-venue-mm.js';
import {marketKey} from '../src/strategy/interface.js';
import {contract,quote} from './helpers.js';

const active={exchange_active:true,trading_active:true};
const paused={exchange_active:false,trading_active:false,exchange_estimated_resume_time:'2026-12-24T10:00:00Z'};
const shard=(trading_active:boolean)=>({...active,exchange_index_statuses:[{exchange_index:2,exchange_active:true,trading_active}]});
function statusHarness(){
  let now=1000,calls=0;
  const replies:{status:number;body:unknown}[]=[],logs:{message:string;data:Record<string,unknown>}[]=[];
  const fetcher:typeof fetch=async()=>{calls++;const r=replies.shift();if(!r)throw new Error('Unexpected status read');return new Response(JSON.stringify(r.body),{status:r.status});};
  const gate=new KalshiMaintenance((method,path)=>requestJson(fetcher,'https://example.test'+path,method,{}),(message,data)=>logs.push({message,data}),()=>now);
  const enqueue=(body:unknown,status=200)=>replies.push({status,body});
  return {gate,enqueue,logs,calls:()=>calls,advance:(ms:number)=>{now+=ms;}};
}
test('only HTTP 200 flags affect Kalshi maintenance and nonzero shard pauses require confirmation',async()=>{
  const h=statusHarness();
  for(const status of [500,503,504,201]){h.enqueue(paused,status);await h.gate.poll();assert(!h.gate.paused);assert(!h.gate.known);}
  h.enqueue(active);await h.gate.poll();assert(h.gate.known);
  h.enqueue(shard(false));h.enqueue(shard(true));const before=h.calls();await h.gate.poll();assert.equal(h.calls()-before,2);assert(!h.gate.paused);
  h.enqueue(shard(false));h.enqueue(paused,503);await h.gate.poll();assert(!h.gate.paused);
  h.enqueue(shard(false));h.enqueue(shard(false));await h.gate.poll();assert(h.gate.paused);const epoch=h.gate.generation;
  h.enqueue(active);await h.gate.poll();assert(h.gate.paused,'omitted shard cannot clear confirmed pause');
  h.enqueue(shard(true));await h.gate.poll();assert(!h.gate.paused);assert(h.gate.recovering);
  h.gate.confirmReconciled(epoch);assert(h.gate.recovering);
  h.gate.confirmReconciled(h.gate.generation);assert(!h.gate.recovering);
  h.enqueue(paused);await h.gate.poll();assert(h.gate.paused);assert.equal(h.gate.diagnostics.estimatedResumeTime,paused.exchange_estimated_resume_time);
  h.enqueue(active,504);await h.gate.poll();assert(h.gate.paused);
  h.advance(30001);assert(!h.gate.known);
});
test('maintenance reconciliation logs actual errors, defers transient reads, and requires successful fresh snapshot',async()=>{
  const h=statusHarness(),ledger=new Ledger(':memory:');const messages:string[]=[];
  const accounts:AccountSnapshot[]=(['kalshi','polymarket-us'] as const).map(venue=>({venue,total:250000000n,free:250000000n,orders:[],positions:[]}));
  const transport:LiveTransport={place:async()=>{throw new Error('no writes');},cancel:async()=>{},inspect:async()=>{throw new Error('no orders');},emergency:async()=>{},accounts:async()=>accounts};
  const m=new LiveManager(transport,ledger,500000000n,()=>1000,s=>messages.push(s));m.bootstrap(accounts);
  m.maintenancePending=()=>h.gate.paused||h.gate.recovering;
  h.enqueue(paused);await h.gate.poll();
  transport.accounts=async()=>{throw new VenueReadError({venue:'kalshi',market:'BTC',operation:'settlement'},new HttpError(504,'GET','/market',undefined,'gateway_timeout','deadline exceeded'));};
  assert.equal(await m.reconcile(),false);assert(!m.halted);
  assert(messages.some(s=>s.includes('deadline exceeded')&&s.includes('"status":504')&&s.includes('"code":"gateway_timeout"')&&s.includes('"venue":"kalshi"')&&s.includes('"market":"BTC"')));
  h.enqueue(active);await h.gate.poll();assert(h.gate.recovering);assert.equal(await m.reconcile(),false);assert(!m.halted);assert(h.gate.recovering);
  transport.accounts=async()=>accounts;assert(await m.reconcile());h.gate.confirmReconciled(h.gate.generation);assert(!h.gate.recovering);
  h.enqueue(paused);await h.gate.poll();
  transport.accounts=async()=>[{...accounts[0],positions:[{marketId:'unknown',netYes:qty(100),available:qty(100)}]},accounts[1]];
  assert.equal(await m.reconcile(),false);assert(m.halted);assert.match(m.reason!,/position discrepancy/);ledger.close();
});
test('paper settlement timeout retries use bounded cooldown per market and never swallow integrity errors',async()=>{
  let now=1000,calls=0,settled=0;const logs:Record<string,unknown>[]=[];
  const retry=new PaperSettlementRetry((_m,d)=>logs.push(d),()=>now),c=contract();
  const read=async()=>{calls++;if(calls===1)throw new VenueReadError({venue:c.venue,market:c.marketId,operation:'settlement'},new HttpError(503,'GET','/market',undefined,'unavailable','timeout'));return true;};
  assert.equal(await retry.run(c,read,()=>settled++),false);
  now+=4999;assert.equal(await retry.run(c,read,()=>settled++),false);assert.equal(calls,1);
  assert(await retry.run(contract('polymarket-us'),async()=>true,()=>settled++));
  now++;assert(await retry.run(c,read,()=>settled++));assert.equal(calls,2);assert.equal(settled,2);assert(logs.some(d=>d.delayMs===5000));
  await assert.rejects(retry.run(c,async()=>true,()=>{throw new Error('accounting mismatch');}),/accounting mismatch/);
});
function tick(o:OracleState,atMs:number,value:number){
  o.ingestBrti({atMs,receivedMs:atMs,hz:1,value});
  o.ingestBrti({atMs,receivedMs:atMs,hz:5,value});
  for(const source of ['coinbase','kraken'] as const)o.ingestSpot({source,atMs,bid:value-1,ask:value+1,bidQty:1,askQty:1,signedFlow:0,depleted:false});
}
test('BRTI soft reconnect keeps samples, ignores outage jump and scales a 2s return',()=>{
  const o=new OracleState();for(let i=1;i<=21;i++)tick(o,i*1000,100000);
  assert.equal(o.diagnostics(21000).volatilitySamples,20);
  const r=.02;tick(o,23000,100000*Math.exp(r));
  assert(Math.abs(o.snapshot(23000,143000).sigma1s-r/Math.sqrt(2*21))<1e-12);
  o.resetGap();assert.equal(o.diagnostics(24000).volatilitySamples,21);assert.throws(()=>o.snapshot(24000,144000),/stale BRTI/);
  tick(o,25000,120000);assert.equal(o.diagnostics(25000).volatilitySamples,21);
  tick(o,36000,160000);assert.equal(o.diagnostics(36000).volatilitySamples,21);
  tick(o,37000,160000);assert.equal(o.diagnostics(37000).volatilitySamples,22);
  assert.equal(o.diagnostics(218001).volatilitySamples,0);
});
test('pricing telemetry migrates old fills and trends reads the old schema without writing',t=>{
  const dir=mkdtempSync(join(tmpdir(),'brti-observability-')),path=join(dir,'old.db');
  t.after(()=>rmSync(dir,{recursive:true,force:true}));const old=new DatabaseSync(path);
  old.exec("CREATE TABLE fills(id TEXT PRIMARY KEY,at_ms INTEGER NOT NULL,venue TEXT NOT NULL,market TEXT NOT NULL,side TEXT NOT NULL,qty INTEGER NOT NULL,price INTEGER NOT NULL,fair INTEGER NOT NULL,volume TEXT NOT NULL,book_bid INTEGER,book_ask INTEGER); CREATE TABLE pnl(id TEXT PRIMARY KEY,at_ms INTEGER NOT NULL,bucket TEXT NOT NULL,amount TEXT NOT NULL); CREATE TABLE settled_marks(venue TEXT NOT NULL,market TEXT NOT NULL,fair INTEGER NOT NULL,settled_at INTEGER NOT NULL,PRIMARY KEY(venue,market)); INSERT INTO fills VALUES('kalshi:old',1,'kalshi','old-market','BID',100,4800,5600,'480000',4900,5100); INSERT INTO pnl VALUES('kalshi:old:fee',1,'fees_pnl','-1000'); INSERT INTO settled_marks VALUES('kalshi','old-market',10000,2);");old.close();
  const report=trends([path]);assert.equal(report.summary[0]['SpFair/ct'],8);assert.equal(report.summary[0]['SpMid/ct'],2);assert.equal(report.summary[0]['Cash/ct'],51.9);assert.equal(report.buckets[2].Fills,1);assert.equal(report.summary[0].Winner,'Model');
  const ro=new DatabaseSync(path,{readOnly:true});assert(!ro.prepare('PRAGMA table_info(fills)').all().some(x=>x.name==='sigma_1s'));ro.close();
  const l=new Ledger(path),planner=new QuotePlanner(getProfile('15m-canary'));
  for(let i=1;i<=21;i++)tick(planner.oracle,i*1000,100000+i);
  const c=contract(),f=planner.calculate(21000,[c]).fair.get(c.id)!;assert(f.pricing);assert.equal(f.pricing.modelDf,5);
  l.recordFill({venue:c.venue,marketId:c.marketId,orderId:'o',fillId:'new',side:'BID',price:price(5000),qty:qty(100),fee:0n,atMs:21000},price(5000),{pricing:f.pricing});l.close();
  const db=new DatabaseSync(path,{readOnly:true});const r=db.prepare("SELECT sigma_1s,brti_price,strike,tau_eff,model_df FROM fills WHERE id='kalshi:new'").get()!;
  assert.deepEqual({...r},{sigma_1s:f.pricing.sigma1s,brti_price:100021,strike:100000,tau_eff:f.varianceSeconds,model_df:5});assert.equal(db.prepare("SELECT sigma_1s FROM fills WHERE id='kalshi:old'").get()!.sigma_1s,null);db.close();
});
test('PolyUS cancel lead overrides only PolyUS, including OMS submission cutoff',async()=>{
  const now=720000,settings=paperSettings('paper',{QUOTE_CANCEL_LEAD_MS:'15000',POLY_QUOTE_CANCEL_LEAD_MS:'300000'})!,profile=getProfile('15m-canary',settings);
  assert.equal(cancelLeadMs(profile,'kalshi'),15000);assert.equal(cancelLeadMs(profile,'polymarket-us'),300000);
  assert.equal(cancelLeadMs(getProfile('15m-canary',paperSettings('paper',{QUOTE_CANCEL_LEAD_MS:'15000'})),'polymarket-us'),15000);
  for(const venue of ['kalshi','polymarket-us'] as const){
    const c=contract(venue),book={venue,marketId:c.marketId,atMs:now,bids:[{price:price(4800),qty:qty(100)}],asks:[{price:price(5200),qty:qty(100)}]};
    const input={now,contracts:[c],profile,books:new Map([[marketKey(venue,c.marketId),book]]),fair:new Map([[c.id,{probability:.5,varianceSeconds:180}]]),netYes:new Map(),venueYes:new Map(),freeRatio:new Map([[venue,1]]),halted:false};
    assert.equal(quoteContract(c,input).length>0,venue==='kalshi');
  }
  const l=new Ledger(':memory:'),placed:string[]=[];
  const accounts:AccountSnapshot[]=(['kalshi','polymarket-us'] as const).map(venue=>({venue,total:250000000n,free:250000000n,orders:[],positions:[]}));
  const transport:LiveTransport={paperQuoteCancelLeadMs:15000,place:async q=>{placed.push(q.contract.venue);return q.clientId;},cancel:async()=>{},inspect:async()=>{throw new Error('unexpected inspect');},emergency:async()=>{},accounts:async()=>accounts};
  const m=new LiveManager(transport,l,500000000n,()=>now,()=>{});m.bootstrap(accounts);m.paperPolyQuoteCancelLeadMs=settings.polyQuoteCancelLeadMs;
  await m.quote([quote('kalshi',{clientId:'k'}),quote('polymarket-us',{clientId:'p'})],()=>true);
  assert.deepEqual(placed,['kalshi']);l.close();
});
