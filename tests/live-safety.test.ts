import {test} from 'node:test';
import assert from 'node:assert/strict';
import {getProfile,liveClipBounds} from '../src/config/profiles.js';
import {quoteContract} from '../src/strategy/cross-venue-mm.js';
import {price,qty} from '../src/core/fixed-point.js';
import {contract,quote} from './helpers.js';
import {kalshiContract} from '../src/markets/contract-matcher.js';
import {createLiveTransport} from '../src/venues/live-transport.js';
import {handleKalshiGroupUpdate,authoritativeShutdownOrders} from '../src/app/streaming-runtime.js';
import {TokenBucket,rateLimited,HttpError,rateLimitDelay,type Sender} from '../src/venues/common.js';
import {KalshiClient} from '../src/venues/kalshi/client.js';
import type {KalshiAuth} from '../src/venues/kalshi/auth.js';
import type {PolyClient} from '../src/venues/polymarket-us/client.js';
import {parsePolyFill,parsePolyOrderUpdate} from '../src/venues/polymarket-us/private-stream.js';
import {LiveManager,type LiveTransport} from '../src/oms/live-manager.js';
import {Ledger} from '../src/accounting/ledger.js';
import type {OrderState,Quote} from '../src/core/types.js';
import type {AccountSnapshot,OrderObservation} from '../src/venues/account.js';

const flat:AccountSnapshot[]=(['kalshi','polymarket-us'] as const).map(venue=>({venue,total:250_000_000n,free:250_000_000n,orders:[],positions:[]}));
function state(q:Quote,id?:string):OrderState{return {...q,venueOrderId:id,status:'PENDING',remaining:q.qty,filled:qty(0),createdMs:1000,updatedMs:1000};}

test('live max clips clamp profile minimum, cap sizes, refuse venue minimum above cap',()=>{
  const p=getProfile('15m-canary'),bounds=liveClipBounds(p,{LIVE_MAX_CLIP_CONTRACTS:'1'}),profile={...p,...bounds};
  assert.equal(profile.clipMin,100);assert.equal(profile.clipMax,100);
  assert.equal(p.clipMin,500);assert.equal(p.clipMax,1500);
  assert.throws(()=>liveClipBounds(p,{LIVE_MIN_CLIP_CONTRACTS:'2',LIVE_MAX_CLIP_CONTRACTS:'1'}));
  assert.throws(()=>liveClipBounds(p,{LIVE_MAX_CLIP_CONTRACTS:'0.99'}));
  const c=contract(),ctx={now:1000,profile,contracts:[c],books:new Map([['kalshi:'+c.marketId,{venue:c.venue,marketId:c.marketId,atMs:1000,bids:[{price:price(4000),qty:qty(100)}],asks:[{price:price(6000),qty:qty(100)}]}]]),fair:new Map([[c.id,{probability:.5,varianceSeconds:0}]]),netYes:new Map(),venueYes:new Map(),freeRatio:new Map([['kalshi' as const,1]]),halted:false};
  const quotes=quoteContract(c,ctx);assert.equal(quotes.length,2);assert(quotes.every(q=>q.qty===100));
  assert.deepEqual(quoteContract({...c,minimumQty:qty(200)},ctx),[]);
});

test('Kalshi discovered shard metadata, matching group per shard, missing and failed groups blocked',async()=>{
  const att={oracle:'CF_BRTI_60S' as const,tieToYes:true as const,kind:'UP_DOWN' as const,source:'reviewed'};
  const now=Date.now(),raw={ticker:'KXBTC15M-X',event_ticker:'EV',close_time:new Date(now+120000).toISOString(),floor_strike:100000,status:'active',price_ranges:[{start:'0.01',end:'0.99',step:'0.01'}],exchange_index:3};
  const a=kalshiContract(raw,att,900),b={...a,marketId:'KXBTC15M-Y',exchangeIndex:7},bad={...a,marketId:'KXBTC15M-Z',exchangeIndex:9},missing={...a,marketId:'KXBTC15M-W',exchangeIndex:undefined};
  assert.equal(a.exchangeIndex,3);
  const calls:{method:string;path:string;body:any;priority?:unknown;cost?:number}[]=[];
  const request:Sender=async(method,path,body,priority,cost)=>{calls.push({method,path,body,priority,cost});const x=body as any;if(path.endsWith('/create')){if(x.exchange_index===9)throw new Error('group unavailable');return {order_group_id:'g'+x.exchange_index,exchange_index:x.exchange_index};}if(method==='DELETE')return {orders:x.orders.map((o:any)=>({order_id:o.order_id}))};if(path.endsWith('/batched'))return {orders:x.orders.map((o:any)=>({client_order_id:o.client_order_id,order_id:'id-'+o.client_order_id}))};return {order_id:'id-single'};};
  const k={request,cancelBatchSize:3,createBatchSize:4,blockPlacements(){}} as unknown as KalshiClient,p={request:async()=>({}),blockPlacements(){}} as unknown as PolyClient;
  const t=await createLiveTransport(k,p,()=>true,10,()=>[a,b,bad,missing],qty(100));
  assert.deepEqual(calls.map(x=>x.body.exchange_index),[3,7,9]);assert(calls.every(x=>x.body.contracts_limit_fp==='10.00'));assert(t.trackedGroup!('g3'));assert(t.trackedGroup!('g7'));
  const q1=quote('kalshi',{contract:a,qty:qty(100),clientId:'a'}),q2=quote('kalshi',{contract:b,qty:qty(100),clientId:'b'});
  await t.placeBatch!('kalshi',[q1,q2]);assert.deepEqual(calls.filter(x=>x.path.endsWith('/batched')).map(x=>[x.body.orders[0].order_group_id,x.body.orders[0].exchange_index]),[['g3',3],['g7',7]]);assert(calls.filter(x=>x.path.endsWith('/batched')).every(x=>x.body.orders.every((o:any)=>o.post_only===true&&o.cancel_order_on_pause===true)));
  assert(!t.readyForQuote!({...q1,contract:missing}));assert(!t.readyForQuote!({...q1,contract:bad}));assert(!t.readyForQuote!({...q1,qty:qty(200)}));
  await assert.rejects(t.place({...q1,contract:missing}));
  await t.cancelBatch!('kalshi',Array.from({length:8},(_,i)=>state({...q1,clientId:'cancel'+i},'oid'+i)));
  assert.deepEqual(calls.filter(x=>x.method==='DELETE').map(x=>[x.body.orders.length,x.cost]),[[3,6],[3,6],[2,4]]);
});

function harness(){
  const l=new Ledger(':memory:'),q=quote(),obs:OrderObservation={venue:'kalshi',marketId:q.contract.marketId,id:'oid',clientId:q.clientId,status:'RESTING',filled:qty(0),remaining:q.qty};
  let placements=0,emergency=0;
  const t:LiveTransport={place:async()=>{placements++;throw new Error('timeout');},cancel:async()=>{},inspect:async()=>({...obs,status:'CANCELED',remaining:qty(0)}),emergency:async()=>{emergency++;},accounts:async()=>flat};
  const m=new LiveManager(t,l,500_000_000n,()=>1000,()=>{});m.bootstrap(flat);m.track([q.contract]);return {m,l,t,q,obs,counts:()=>({placements,emergency})};
}
test('tracked Kalshi event_type triggered invokes emergency halt; ignores foreign group',async()=>{
  const h=harness(),send=(id:string,event_type:string)=>handleKalshiGroupUpdate({type:'order_group_updates',msg:{order_group_id:id,event_type}},x=>x==='ours',r=>h.m.halt(r));
  send('foreign','triggered');assert(!h.m.halted);send('ours','TRIGGERED');await h.m.waitEmergency();assert(h.m.halted);assert.equal(h.counts().emergency,1);h.l.close();
});
test('ambiguous create matches client ID via bounded REST, never retries, authoritative shutdown counts orphans',async()=>{
  const h=harness(),calls:string[]=[];
  const request:Sender=async(method,path)=>{calls.push(path);if(path.includes('portfolio/orders?'))return {orders:[{order_id:'oid',ticker:h.q.contract.marketId,client_order_id:h.q.clientId,status:'resting',fill_count_fp:'0.00',remaining_count_fp:'5.00'}],cursor:''};return {};};
  const k={request,blockPlacements(){}} as unknown as KalshiClient,p={request:async()=>({}),blockPlacements(){}} as unknown as PolyClient;
  const live=await createLiveTransport(k,p,()=>true,10,()=>[]);
  h.t.reconcileCreate=live.reconcileCreate;await h.m.quote([h.q],()=>true);await h.m.quote([h.q],()=>true);await h.m.waitEmergency();
  assert.equal(h.counts().placements,1);assert.equal(h.m.registry.get(h.q.clientId)?.venueOrderId,'oid');assert.equal(h.m.registry.active.length,0);
  assert(calls.some(x=>x.includes('ticker=test-market')&&x.includes('min_ts=')));
  h.t.openOrders=async()=>[{...h.obs,id:'unknown-orphan'}];const snapshot=await authoritativeShutdownOrders(h.t);
  assert.equal(snapshot.openOrders,1);assert.equal(snapshot.kalshiOpenOrders,1);assert.equal(snapshot.orders[0].id,'unknown-orphan');h.l.close();
});
test('PolyUS ambiguous create checks open and recent trades but never guesses order identity',async()=>{
  const paths:string[]=[];const p={request:async(_m:string,path:string)=>{paths.push(path);return path.includes('/open')?{orders:[{id:'lookalike',marketSlug:'test-market',state:'ORDER_STATE_NEW',cumQuantity:0,leavesQuantity:5}]}:{activities:[{trade:{id:'t'}}]};},blockPlacements(){}} as unknown as PolyClient;
  const t=await createLiveTransport({} as KalshiClient,p,()=>true,10,()=>[]);
  const result=await t.reconcileCreate!([state(quote('polymarket-us'))]);assert.equal(result.size,0);assert(paths.some(x=>x.includes('/orders/open?slugs=')));assert(paths.some(x=>x.includes('/portfolio/activities?')));
});
test('priority queue gives emergency then regular cancels priority over waiting normal writes',async()=>{
  const b=new TokenBucket(200,10,2),order:string[]=[];
  await b.take(8);const normal=b.take(8).then(()=>order.push('normal'));
  const cancel=b.take(4,true).then(()=>order.push('cancel'));
  const emergency=b.take(2,'emergency').then(()=>order.push('emergency'));
  await Promise.all([normal,cancel,emergency]);assert.deepEqual(order,['emergency','cancel','normal']);
});
test('actual Kalshi client derives cancel chunk size from configured urgent reserve',()=>{
  const old=process.env.KALSHI_WRITE_URGENT_RESERVE;
  try{process.env.KALSHI_WRITE_URGENT_RESERVE='12';const k=new KalshiClient({} as KalshiAuth,undefined,fetch,true);assert.equal(k.cancelBatchSize,6);}
  finally{if(old===undefined)delete process.env.KALSHI_WRITE_URGENT_RESERVE;else process.env.KALSHI_WRITE_URGENT_RESERVE=old;}
});
test('429 retry bounded and reset honored; no create retry',async()=>{
  assert.equal(rateLimitDelay(new Headers({'X-RateLimit-Reset':'0.25'})),250);
  const b=new TokenBucket(100,10,2);let calls=0;
  await assert.rejects(rateLimited(b,1,false,false,async()=>{calls++;throw new HttpError(429,'POST','/create',1);}));
  assert.equal(calls,1);const start=Date.now();
  await rateLimited(b,1,'emergency',true,async()=>{if(++calls===2)throw new HttpError(429,'DELETE','/cancel',30);return true;},1);
  assert.equal(calls,3);assert(Date.now()-start>=25);
});
const execution={id:'f',type:'EXECUTION_TYPE_FILL',order:{id:'oid',marketSlug:'test-market',intent:'ORDER_INTENT_BUY_LONG',state:'ORDER_STATE_FILLED',cumQuantity:5,leavesQuantity:0},lastShares:'5',lastPx:{value:'0.5100',currency:'USD'},transactTime:'2026-09-01T00:00:00Z'};
const frame=(execution:unknown)=>({orderSubscriptionUpdate:{execution}});
test('PolyUS optional SDK aggressor/fee and replace/reject lifecycle',async()=>{
  assert.equal(parsePolyFill(frame({...execution,aggressor:true}))?.maker,false);
  assert.equal(parsePolyFill(frame({...execution,aggressor:false}))?.maker,true);
  assert.equal(parsePolyFill(frame(execution))?.maker,undefined);
  assert.equal(parsePolyFill(frame(execution))?.fee,0n);
  const replacement=parsePolyOrderUpdate(frame({...execution,type:'EXECUTION_TYPE_REPLACE',order:{...execution.order,state:'ORDER_STATE_NEW',cumQuantity:0,leavesQuantity:5}}))!;
  const rejected=parsePolyOrderUpdate(frame({...execution,type:'EXECUTION_TYPE_REJECTED',order:{...execution.order,state:'ORDER_STATE_NEW',cumQuantity:0,leavesQuantity:5}}))!;
  assert.equal(replacement.executionType,'EXECUTION_TYPE_REPLACE');assert.equal(rejected.status,'RESTING');assert.equal(rejected.executionType,'EXECUTION_TYPE_REJECTED');
  const h=harness(),q=quote('polymarket-us');h.t.place=async()=> 'oid';await h.m.quote([q],()=>true);h.m.onOrder(rejected);assert(!h.m.halted);assert.equal(h.m.registry.active.length,1);
  h.m.onOrder(replacement);await h.m.waitEmergency();assert(h.m.halted);h.l.close();
});
test('explicit taker status halts even with zero fee; omitted liquidity and fee do not',async()=>{
  for(const aggressor of [undefined,false,true]){
    const h=harness(),q=quote('polymarket-us');h.t.place=async()=> 'oid';await h.m.quote([q],()=>true);
    h.m.onFill(parsePolyFill(frame({...execution,aggressor,transactTime:new Date(1000).toISOString()}))!);
    assert.equal(h.m.halted,aggressor===true);await h.m.waitEmergency();h.l.close();
  }
});
