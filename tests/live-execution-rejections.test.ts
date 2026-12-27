import {test} from 'node:test';
import assert from 'node:assert/strict';
import {Ledger} from '../src/accounting/ledger.js';
import {LiveManager,type LiveTransport} from '../src/oms/live-manager.js';
import {createLiveTransport} from '../src/venues/live-transport.js';
import {HttpError,requestJson,errorDetails,object,array,type Sender} from '../src/venues/common.js';
import {kalshiOrder,type AccountSnapshot,type OrderObservation} from '../src/venues/account.js';
import type {KalshiClient} from '../src/venues/kalshi/client.js';
import type {PolyClient} from '../src/venues/polymarket-us/client.js';
import type {Quote} from '../src/core/types.js';
import {price,qty} from '../src/core/fixed-point.js';
import {contract,quote} from './helpers.js';

const ROOT='/trade-api/v2/portfolio/events/orders';
const flat:AccountSnapshot[]=(['kalshi','polymarket-us'] as const).map(venue=>({venue,total:250000000n,free:250000000n,orders:[],positions:[]}));
const cross={code:'invalid_order',message:'invalid order',details:'Post Only Cross'};
const rejected=(q:Quote,id='rejected-exchange-id',status='canceled',filled='0.00',remaining='0.00')=>kalshiOrder({ticker:q.contract.marketId,client_order_id:q.clientId,order_id:id,status,fill_count_fp:filled,remaining_count_fp:remaining});

function harness(){
  const ledger=new Ledger(':memory:'),q=quote('kalshi',{side:'ASK',price:price(2500)}),messages:string[]=[];
  let emergencies=0,places=0;
  const transport:LiveTransport={place:async()=>{places++;throw new HttpError(400,'POST',ROOT,undefined,cross.code,cross.details,cross.message);},cancel:async()=>{},inspect:async()=>rejected(q),emergency:async()=>{emergencies++;},accounts:async()=>flat};
  const manager=new LiveManager(transport,ledger,500000000n,()=>1000,s=>messages.push(s));manager.bootstrap(flat);manager.track([q.contract]);
  return {manager,ledger,q,transport,messages,counts:()=>({emergencies,places})};
}
test('HTTP 400 invalid_order details survive requestJson and definite Kalshi cross is nonfatal',async t=>{
  const h=harness();t.after(()=>h.ledger.close());
  h.transport.place=async()=>{await requestJson(async()=>new Response(JSON.stringify({error:cross}),{status:400}),'https://example.test'+ROOT,'POST',{});throw new Error('expected HTTP error');};
  const before=h.manager.capital.available('kalshi');await h.manager.quote([h.q],()=>true);
  assert.equal(h.manager.registry.get(h.q.clientId)?.status,'REJECTED');
  assert.equal(h.manager.capital.available('kalshi'),before);assert(!h.manager.halted);assert.equal(h.counts().emergencies,0);
  assert(h.messages.some(x=>x.includes('Post-only quote rejected; skipping')&&x.includes('"details":"Post Only Cross"')&&x.includes('"price":2500')));
  h.manager.onOrder(rejected(h.q));assert(!h.manager.halted);assert.equal(h.manager.registry.get(h.q.clientId)?.venueOrderId,'rejected-exchange-id');
  assert.equal(h.manager.registry.get(h.q.clientId)?.status,'REJECTED');assert.equal(h.manager.capital.available('kalshi'),before);
  // A new quote is allowed on the following strategy tick, not a blind retry of the old ID.
  h.transport.place=async()=> 'new-order';await h.manager.quote([{...h.q,clientId:'next'}],()=>true);assert.equal(h.manager.registry.active.length,1);
});
test('zero-fill canceled WS observation before HTTP rejection is kept terminal and later duplicate is safe',async t=>{
  const h=harness();t.after(()=>h.ledger.close());
  const before=h.manager.capital.available('kalshi');
  h.transport.place=async()=>{h.manager.onOrder(rejected(h.q));throw new HttpError(400,'POST',ROOT,undefined,cross.code,cross.details);};
  await h.manager.quote([h.q],()=>true);assert(!h.manager.halted);assert.equal(h.manager.registry.get(h.q.clientId)?.status,'CANCELED');assert.equal(h.manager.capital.available('kalshi'),before);
  h.manager.onOrder(rejected(h.q));assert(!h.manager.halted);
  h.manager.onOrder(rejected(h.q,'rejected-exchange-id','resting','0.00','5.00'));await h.manager.waitEmergency();assert(h.manager.halted);
});
for(const [name,status,filled,remaining] of [['filled','canceled','1.00','0.00'],['resting','resting','0.00','5.00']] as const){
  test('contradictory '+name+' private observation after post-only rejection halts immediately',async t=>{
    const h=harness();t.after(()=>h.ledger.close());await h.manager.quote([h.q],()=>true);
    h.manager.onOrder(rejected(h.q,'late-id',status,filled,remaining));assert(h.manager.halted);await h.manager.waitEmergency();assert.equal(h.counts().emergencies,1);
  });
  test('contradictory '+name+' private observation before HTTP post-only rejection also halts',async t=>{
    const h=harness();t.after(()=>h.ledger.close());
    h.transport.place=async()=>{h.manager.onOrder(rejected(h.q,'early-id',status,filled,remaining));throw new HttpError(400,'POST',ROOT,undefined,cross.code,cross.details);};
    await h.manager.quote([h.q],()=>true);assert(h.manager.halted);await h.manager.waitEmergency();assert.equal(h.counts().emergencies,1);
  });
}
test('an unexpected execution after a definite rejection still halts',async t=>{
  const h=harness();t.after(()=>h.ledger.close());await h.manager.quote([h.q],()=>true);h.manager.onOrder(rejected(h.q));
  h.manager.onFill({venue:'kalshi',marketId:h.q.contract.marketId,orderId:'rejected-exchange-id',fillId:'unexpected',side:h.q.side,price:h.q.price,qty:qty(100),fee:0n,atMs:1000,maker:true});
  await h.manager.waitEmergency();assert(h.manager.halted);
});
for(const e of [new HttpError(500,'POST',ROOT,undefined,cross.code,cross.details),new HttpError(429,'POST',ROOT,undefined,cross.code,cross.details),new HttpError(400,'POST',ROOT,undefined,'other_code',cross.details),new HttpError(400,'POST',ROOT,undefined,cross.code,'different reason','post only cross'),new Error('network timeout')]){
  test('ambiguous create remains fail-closed: '+e.message,async t=>{
    const h=harness();t.after(()=>h.ledger.close());let places=0;
    h.transport.place=async()=>{places++;throw e;};const before=h.manager.capital.available('kalshi');
    await h.manager.quote([h.q],()=>true);await h.manager.waitEmergency();await h.manager.quote([h.q],()=>true);
    assert(h.manager.halted);assert.equal(h.counts().emergencies,1);assert.equal(places,1);assert.equal(h.manager.registry.get(h.q.clientId)?.status,'PENDING');assert(h.manager.capital.available('kalshi')<before);
    const log=h.messages.findIndex(x=>x.startsWith('Order create failed ')),halt=h.messages.findIndex(x=>x.startsWith('HALTED:'));
    assert(log>=0&&log<halt);assert(h.messages[log].includes(errorDetails(e).message));
  });
}
test('PolyUS HTTP errors do not use Kalshi cross classification',async t=>{
  const h=harness();t.after(()=>h.ledger.close());const q=quote('polymarket-us');
  h.transport.place=async()=>{throw new HttpError(400,'POST','/v1/orders/batched',undefined,cross.code,cross.details);};
  await h.manager.quote([q],()=>true);await h.manager.waitEmergency();assert(h.manager.halted);
});
test('ambiguous reconciliation counts WS terminal observations even when REST results are empty',async t=>{
  const h=harness();t.after(()=>h.ledger.close());h.transport.place=async()=>{throw new Error('timeout');};
  h.transport.reconcileCreate=async()=>{h.manager.onOrder(rejected(h.q));return new Map();};
  await h.manager.quote([h.q],()=>true);await h.manager.waitEmergency();
  assert(h.manager.halted);assert(h.messages.some(s=>s.includes('matched 1/1; 0 unmatched slots')));
});
test('ambiguous reconciliation reports terminal WS state even if REST reconciliation throws',async t=>{
  const h=harness();t.after(()=>h.ledger.close());h.transport.place=async()=>{throw new Error('timeout');};
  h.transport.reconcileCreate=async()=>{h.manager.onOrder(rejected(h.q));throw new HttpError(404,'GET','/order',undefined,'not_found');};
  await h.manager.quote([h.q],()=>true);await h.manager.waitEmergency();assert(h.manager.halted);
  assert(h.messages.some(s=>s.includes('Ambiguous create reconciliation unconfirmed')&&s.includes('"status":404')));
  assert(h.messages.some(s=>s.includes('matched 1/1; 0 unmatched slots')&&s.includes('"terminal":1')));
});
const now=Date.now();
const kContract=contract('kalshi',{windowEndMs:now+120000,exchangeIndex:3});
const pContract=contract('polymarket-us',{windowEndMs:now+120000,marketId:'poly-test'});
const bid=quote('kalshi',{contract:kContract,clientId:'bid',price:price(2400)}),ask=quote('kalshi',{contract:kContract,clientId:'ask',side:'ASK',price:price(2500)});
const kClient=(request:Sender)=>({request,createBatchSize:4,cancelBatchSize:10,blockPlacements(){}}) as unknown as KalshiClient;
const pClient=(request:Sender)=>({request,blockPlacements(){}}) as unknown as PolyClient;
const goodRow={client_order_id:'bid',order_id:'accepted-bid'};
async function batchHarness(rows:unknown[]){
  let creates=0,emergencies=0;const logs:string[]=[],canceled:string[]=[];
  const k=kClient(async(method,path,body)=>{
    if(path.endsWith('/create'))return {order_group_id:'g3',exchange_index:3};
    if(method==='POST'&&path===ROOT+'/batched'){creates++;assert(array(object(body).orders).every(r=>object(r).post_only===true));return {orders:rows};}
    if(method==='DELETE'){canceled.push(path);return {};}
    if(path.includes('portfolio/orders?'))return {orders:[],cursor:''};
    throw new Error('unexpected '+method+' '+path);
  });
  const transport=await createLiveTransport(k,pClient(async()=>({})),()=>true,10,()=>[kContract]);
  transport.emergency=async()=>{emergencies++;};
  const ledger=new Ledger(':memory:'),manager=new LiveManager(transport,ledger,500000000n,Date.now,s=>logs.push(s));manager.bootstrap(flat);manager.track([kContract]);
  return {manager,ledger,logs,canceled,counts:()=>({creates,emergencies})};
}
test('mixed Kalshi batch keeps accepted order and releases only definite post-only cross',async t=>{
  const h=await batchHarness([goodRow,{client_order_id:'ask',error:cross}]);t.after(()=>h.ledger.close());
  const before=h.manager.capital.available('kalshi');await h.manager.quote([bid,ask],()=>true);
  assert(!h.manager.halted);assert.equal(h.counts().creates,1);assert.equal(h.counts().emergencies,0);
  assert.equal(h.manager.registry.get('bid')?.venueOrderId,'accepted-bid');assert.equal(h.manager.registry.get('ask')?.status,'REJECTED');
  const accepted=h.manager.registry.get('bid')!;assert.equal(accepted.qty,h.manager.transport.maxNetPosition);
  assert.equal(h.manager.registry.active.length,1);assert.equal(h.manager.capital.available('kalshi'),before-h.manager.capital.cost(accepted));
  h.manager.onOrder(rejected(ask));assert(!h.manager.halted);
});
test('ambiguous batch row halts while preserving known accepted IDs for emergency cancellation',async t=>{
  const h=await batchHarness([goodRow,{client_order_id:'ask',error:{code:'unavailable',message:'timeout',details:'unknown outcome'}}]);t.after(()=>h.ledger.close());
  await h.manager.quote([bid,ask],()=>true);await h.manager.waitEmergency();
  assert(h.manager.halted);assert.equal(h.manager.registry.get('bid')?.venueOrderId,'accepted-bid');assert.equal(h.manager.registry.get('ask')?.status,'PENDING');assert.equal(h.counts().emergencies,1);assert(h.canceled.some(s=>s.includes('accepted-bid')));
  assert(h.logs.some(s=>s.includes('"code":"unavailable"')&&s.includes('"details":"unknown outcome"')));
});
for(const rows of [[goodRow],[goodRow,{client_order_id:'ask',order_id:'accepted-bid'}],[goodRow,{client_order_id:'bid',error:cross}],[goodRow,{client_order_id:'ask',error:cross,fill_count:'1.00'}]]){
  test('incomplete, duplicate or contradictory batch result remains fail-closed',async t=>{
    const h=await batchHarness(rows);t.after(()=>h.ledger.close());await h.manager.quote([bid,ask],()=>true);await h.manager.waitEmergency();assert(h.manager.halted);assert.equal(h.counts().emergencies,1);
  });
}
test('emergency verifies delayed PolyUS cancel confirmations with bounded snapshots',async()=>{
  let snapshots=0,cancels=0;const k=kClient(async()=>({orders:[],cursor:''}));
  const p=pClient(async(method,path)=>{
    if(method==='GET'&&path==='/v1/orders/open'){snapshots++;return {orders:snapshots<=2?[{id:'poly-open',marketSlug:pContract.marketId,state:'ORDER_STATE_PENDING_CANCEL',cumQuantity:0,leavesQuantity:1}]:[]};}
    if(path.endsWith('/cancel')){cancels++;return {canceledOrderIds:['poly-open']};}
    throw new Error('unexpected '+path);
  });
  const transport=await createLiveTransport(k,p,()=>true,10,()=>[pContract]);await transport.emergency();assert.equal(cancels,1);assert.equal(snapshots,3);
});
test('emergency logs per-shard and venue failures and still fails closed after four confirmation reads',async t=>{
  const logs=t.mock.method(console,'log',()=>{});let snapshots=0,cancels=0;
  const k=kClient(async(method,path)=>{
    if(path.endsWith('/create'))return {order_group_id:'g3',exchange_index:3};
    if(method==='PUT')throw new HttpError(503,method,path,undefined,'unavailable','trigger offline');
    return {orders:[],cursor:''};
  });
  const p=pClient(async(method,path)=>{
    if(method==='GET'){snapshots++;return {orders:[{id:'still-open',marketSlug:pContract.marketId,state:'ORDER_STATE_NEW',cumQuantity:0,leavesQuantity:1}]};}
    cancels++;throw new HttpError(429,method,path,undefined,'rate_limited','cancel throttled');
  });
  const transport=await createLiveTransport(k,p,()=>true,10,()=>[kContract,pContract]);
  await assert.rejects(transport.emergency(),/emergency cancel was not confirmed/);assert.equal(snapshots,5);assert.equal(cancels,1);
  const lines=logs.mock.calls.map(c=>c.arguments.join(' '));
  assert(lines.some(s=>s.includes('Kalshi shard 3 group g3')&&s.includes('"status":503')&&s.includes('trigger offline')));
  assert(lines.some(s=>s.includes('polymarket-us emergency cleanup')&&s.includes('still-open')));
  assert(lines.some(s=>s.includes('Cancel chunk failed')&&s.includes('"status":429')&&s.includes('cancel throttled')));
});
test('cross-venue emergency cancellation 404s are verified by fresh open-order reads, including late visibility',async t=>{
  const logs=t.mock.method(console,'log',()=>{});let kReads=0,pReads=0,kCancels=0,pCancels=0;
  const k=kClient(async(method,path)=>{
    if(path.endsWith('/create'))return {order_group_id:'g3',exchange_index:3};if(method==='PUT')return {};
    if(method==='DELETE'){kCancels++;throw new HttpError(404,method,path,undefined,'not_found');}
    kReads++;return {orders:kReads===1?[{order_id:'k-stale',ticker:kContract.marketId,status:'resting',fill_count_fp:'0.00',remaining_count_fp:'1.00'}]:[],cursor:''};
  });
  const p=pClient(async(method,path)=>{
    if(method==='POST'){pCancels++;throw new HttpError(404,method,path,undefined,'not_found');}
    pReads++;return {orders:pReads===2?[{id:'p-late',marketSlug:pContract.marketId,state:'ORDER_STATE_NEW',cumQuantity:0,leavesQuantity:1}]:[]};
  });
  const transport=await createLiveTransport(k,p,()=>true,10,()=>[kContract,pContract]);await transport.emergency();
  assert.equal(kCancels,1);assert.equal(pCancels,1);assert.equal(kReads,2);assert.equal(pReads,3);
  const lines=logs.mock.calls.map(c=>c.arguments.join(' ')).join('\n');assert(lines.includes('k-stale'));assert(lines.includes('p-late'));assert(lines.includes('"status":404'));
});
test('Kalshi batch success status must be HTTP 201 before per-row outcomes are trusted',async()=>{
  const data={orders:[goodRow,{client_order_id:'ask',error:cross}]};
  const url='https://example.test'+ROOT+'/batched';
  await assert.rejects(requestJson(async()=>new Response(JSON.stringify(data),{status:200}),url,'POST',{}),e=>e instanceof HttpError&&e.status===200);
  assert.deepEqual(await requestJson(async()=>new Response(JSON.stringify(data),{status:201}),url,'POST',{}),data);
});
