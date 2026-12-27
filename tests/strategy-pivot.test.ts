import {test} from 'node:test';
import assert from 'node:assert/strict';
import {mkdtempSync,rmSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {price,qty} from '../src/core/fixed-point.js';
import type {BookSnapshot,OrderState,Quote} from '../src/core/types.js';
import {strategySettings} from '../src/config/strategy.js';
import {getProfile} from '../src/config/profiles.js';
import {paperSettings} from '../src/config/paper.js';
import {bookMid,blendFair,inventoryRoom,QuoteMotion} from '../src/risk/quote-controls.js';
import {quoteContract} from '../src/strategy/cross-venue-mm.js';
import {marketKey} from '../src/strategy/interface.js';
import {MicrostructureReplay} from '../src/sim/microstructure-replay.js';
import {PaperTransport} from '../src/sim/streaming-paper.js';
import {LiveManager} from '../src/oms/live-manager.js';
import {Ledger} from '../src/accounting/ledger.js';
import {audit} from '../src/app/audit-live.js';
import {KalshiGroupWindow,kalshiGroupLimit} from '../src/risk/kalshi-group-window.js';
import {handleKalshiGroupUpdate} from '../src/app/streaming-runtime.js';
import {createLiveTransport} from '../src/venues/live-transport.js';
import type {KalshiClient} from '../src/venues/kalshi/client.js';
import type {PolyClient} from '../src/venues/polymarket-us/client.js';
import type {Sender} from '../src/venues/common.js';
import {contract,quote} from './helpers.js';

const b=(atMs:number,mid=5000,c=contract(),depth=1000):BookSnapshot=>({venue:c.venue,marketId:c.marketId,atMs,bids:[{price:price(mid-200),qty:qty(depth)}],asks:[{price:price(mid+200),qty:qty(depth)}]});
test('midpoint anchor blends exact endpoints and refuses stale books',()=>{
  assert.equal(strategySettings({}).fairMidBlendAlpha,0);assert.equal(strategySettings({}).maxNetPosition,300);
  const mid=bookMid(b(1000));assert.equal(blendFair(.7,mid,0),.5);assert(Math.abs(blendFair(.7,mid,.5)-1/(1+Math.sqrt(.3/.7)))<1e-12);assert.equal(blendFair(.7,mid,1),.7);assert.equal(blendFair(.7,undefined,0),.7);
  assert.throws(()=>strategySettings({FAIR_MID_BLEND_ALPHA:'1.1'}));
  const c=contract(),ctx={now:1000,contracts:[c],books:new Map([[marketKey(c.venue,c.marketId),b(1000)]]),fair:new Map([[c.id,{probability:.7,varianceSeconds:500}]]),netYes:new Map(),venueYes:new Map(),freeRatio:new Map([[c.venue,1]]),halted:false};
  const q0=quoteContract(c,{...ctx,profile:{...getProfile('15m-canary'),strategy:strategySettings({})}}),q1=quoteContract(c,{...ctx,profile:{...getProfile('15m-canary'),strategy:strategySettings({FAIR_MID_BLEND_ALPHA:'1'})}});
  assert(q0.length===2&&q1.length>0);assert(q0.find(q=>q.side==='ASK')!.price<q1.find(q=>q.side==='ASK')!.price);
  assert.equal(quoteContract(c,{...ctx,now:10000,profile:getProfile('15m-canary')}).length,0);
});
test('three-contract net cap blocks accumulating orders; reduces and reserves across venues',()=>{
  const c=contract(),q=quote('kalshi',{contract:c}),peer=quote('polymarket-us');
  const ctx={now:1000,profile:getProfile('15m-canary'),contracts:[c],books:new Map([[marketKey(c.venue,c.marketId),b(1000)]]),fair:new Map([[c.id,{probability:.5,varianceSeconds:500}]]),netYes:new Map([[c.id,qty(300)]]),venueYes:new Map([[marketKey(c.venue,c.marketId),qty(300)]]),freeRatio:new Map([[c.venue,1]]),halted:false};
  const wanted=quoteContract(c,ctx);assert(wanted.length>0&&wanted.every(q=>q.side==='ASK'));
  assert.equal(inventoryRoom(q,new Map([[c.id,qty(200)]]),new Map(),[{contract:peer.contract,side:'BID',remaining:qty(100)}],qty(300)),0);
  assert.equal(inventoryRoom({...q,side:'ASK'},ctx.netYes,ctx.venueYes,[],qty(300)),600);
  const two={...ctx,netYes:new Map([[c.id,qty(200)]]),venueYes:new Map([[marketKey(c.venue,c.marketId),qty(200)]])};
  assert(quoteContract(c,two).filter(q=>q.side==='BID').every(q=>q.qty<=100));
});
test('motion detects cumulative adverse own/cross mid, spot moves and TTL',()=>{
  const c=contract(),p=contract('polymarket-us'),m=new QuoteMotion(strategySettings({})),q=quote('kalshi',{contract:c}),o={...q,remaining:q.qty,filled:qty(0),status:'RESTING',createdMs:1000,updatedMs:1000} as OrderState;
  m.book(b(1000,5000,c));m.book(b(1000,5000,p));m.spot('brti-5',100000);m.capture(q,[c,p],1000,1500);
  m.book(b(1001,4950,c));assert.equal(m.reason(o,1001),undefined);m.book(b(1002,4900,c));assert.equal(m.reason(o,1002),'same-venue midpoint move');
  m.book(b(1003,5000,c));m.book(b(1003,4800,p));assert.equal(m.reason(o,1003),'cross-venue midpoint move');m.book(b(1004,5000,p));
  m.spot('brti-5',99970);assert.equal(m.reason(o,1004),'underlying price move');m.spot('brti-5',100000);assert.equal(m.reason(o,1749),undefined);assert.equal(m.reason(o,1750),'quote TTL');
});
test('brutal latency, touch rejection, tick threshold, bounded volume and pending cancel exposure',()=>{
  const s=paperSettings('paper',{})!;assert.equal(s.realism,'brutal');assert.equal(s.placeLatencyMs,350);assert.equal(s.cancelLatencyMs,350);assert.equal(s.queueFillRatio,.5);
  const sim=new MicrostructureReplay(s.cancelLatencyMs,s.placeLatencyMs,s.fillModel,s),c=contract();sim.step({kind:'book',atMs:1000,book:b(1000)});
  for(const id of ['a','b'])sim.place({id,venue:c.venue,marketId:c.marketId,side:'BID',price:price(4900),remaining:qty(300),tickSize:100});
  const print=(atMs:number,p:number,size:number,restingSide:'BID'|'ASK'='BID')=>sim.step({kind:'trade',atMs,venue:c.venue,marketId:c.marketId,restingSide,price:price(p),qty:qty(size)});
  print(1349,4800,600);assert.equal(sim.fills.length,0);print(1350,4900,600);print(1351,4850,600);print(1352,4800,600,'ASK');assert.equal(sim.fills.length,0);
  sim.cancel('a');sim.cancel('b');print(1400,4800,200);assert.equal(sim.fills.reduce((n,f)=>n+f.qty,0),100);
  sim.step({kind:'book',atMs:1450,book:b(1450,4600,c,200)});assert.equal(sim.fills.reduce((n,f)=>n+f.qty,0),200);
  sim.step({kind:'book',atMs:1451,book:b(1451,4600,c,200)});assert.equal(sim.fills.reduce((n,f)=>n+f.qty,0),200);
  print(1702,4800,600);assert.equal(sim.fills.reduce((n,f)=>n+f.qty,0),200);assert.equal(sim.open.length,0);
});
test('OMS submits bounded orders and requests event cancel without releasing pending collateral',async()=>{
  const l=new Ledger(':memory:'),p=new PaperTransport(500_000_000n);let now=1000;
  const m=new LiveManager(p,l,500_000_000n,()=>now,()=>{});p.manager=m;m.configureQuoteControls(strategySettings({}),1500);m.bootstrap(await p.accounts());
  const c=contract(),q=quote('kalshi',{contract:c,price:price(4900)});m.track([c]);m.setBook(b(now));p.step({kind:'book',atMs:now,book:b(now)});await m.quote([q],()=>true);assert.equal(p.sim.open[0].remaining,300);
  now=1350;p.step({kind:'clock',atMs:now});now=1400;const moved=b(now,4900);m.setBook(moved);p.step({kind:'book',atMs:now,book:moved});await m.cancelStaleQuotes();assert.equal(m.registry.get(q.clientId)!.status,'CANCEL_PENDING');assert.equal(p.sim.open[0].cancelAt,1750);
  now=1500;p.step({kind:'trade',atMs:now,venue:c.venue,marketId:c.marketId,restingSide:'BID',price:price(4800),qty:qty(200)});assert.equal(m.venueNet.get(marketKey(c.venue,c.marketId)),100);assert(!m.halted);l.close();
});
test('group limit default, duplicate triggers, clean rollover and consecutive trigger halt',async()=>{
  assert.equal(kalshiGroupLimit({}),100);assert.equal(kalshiGroupLimit({KALSHI_ORDER_GROUP_CONTRACT_LIMIT:'50'}),50);assert.throws(()=>kalshiGroupLimit({KALSHI_ORDER_GROUP_CONTRACT_LIMIT:'0'}));
  const w=new KalshiGroupWindow(900000,1000),actions:string[]=[];let halted=false,rotations=0;
  const send=(id:string)=>handleKalshiGroupUpdate({type:'order_group_updates',msg:{order_group_id:id,event_type:'TRIGGERED'}},()=>true,()=>{halted=true;},id=>actions.push(w.trigger(id)));
  send('g1');send('g1');assert.deepEqual(actions,['cooldown','duplicate']);assert(w.blocked(2000));assert(!halted);
  assert.equal(await w.rollover(900000,false,async()=>{rotations++;}),false);assert(w.blocked(900000));
  assert.equal(await w.rollover(900000,true,async end=>{assert.equal(end,1800000);assert(w.blocked(900000));rotations++;}),true);assert.equal(rotations,1);assert(!w.blocked(900001));
  send('g2');assert.equal(actions.at(-1),'halt');
});
test('rotation creates new shard group only after authoritative zero open orders',async()=>{
  const end=(Math.floor(Date.now()/900000)+1)*900000,c=contract('kalshi',{exchangeIndex:7,windowEndMs:end}),next={...c,marketId:'next',windowStartMs:end,windowEndMs:end+900000};let creates=0,open=false;const calls:unknown[]=[];
  const request:Sender=async(_method,path,body)=>{
    if(path.endsWith('/create')){calls.push(body);return {order_group_id:'g'+(++creates),exchange_index:7};}
    if(path.includes('/portfolio/orders?'))return {orders:open?[{order_id:'stale',ticker:c.marketId,client_order_id:'cid',status:'resting',fill_count_fp:'0.00',remaining_count_fp:'1.00'}]:[],cursor:''};
    throw new Error('unexpected request '+path);
  };
  const k={request,blockPlacements(){}} as unknown as KalshiClient,p={request:async()=>({orders:[]}),blockPlacements(){}} as unknown as PolyClient;
  const t=await createLiveTransport(k,p,()=>true,100,()=>[c],qty(100),end);assert(t.trackedGroup!('g1'));
  open=true;await assert.rejects(t.rotateGroups!([next],end+900000),/open exchange orders/);assert.equal(creates,1);assert(t.trackedGroup!('g1'));
  open=false;await t.rotateGroups!([next],end+900000);assert(!t.trackedGroup!('g1'));assert(t.trackedGroup!('g2'));assert.deepEqual(calls,[{contracts_limit_fp:'100.00',exchange_index:7},{contracts_limit_fp:'100.00',exchange_index:7}]);
});
test('audit uses settled net cash, telemetry buckets and paired Brier sweep',()=>{
  const dir=mkdtempSync(join(tmpdir(),'pivot-audit-')),path=join(dir,'live-test.db');
  try{const l=new Ledger(path),c=contract();l.recordFill({venue:c.venue,marketId:c.marketId,orderId:'o',fillId:'f',side:'BID',price:price(4900),qty:qty(100),fee:0n,atMs:850000},price(7000),{contract:c,book:b(850000),quoteCreatedAtMs:849700});l.settle(c.venue,c.marketId,true,900000);l.close();
    const r=audit([path]);assert.equal(r.markets[0].pnl_usd,.51);assert.equal(r.expiry[0].bucket,'0-2m');assert.equal(r.age[0].bucket,'<500ms');assert.equal(r.brier.filter(x=>x.venue==='combined').length,7);
  }finally{rmSync(dir,{recursive:true,force:true});}
});
