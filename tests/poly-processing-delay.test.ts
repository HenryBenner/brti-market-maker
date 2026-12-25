import {test} from 'node:test';
import assert from 'node:assert/strict';
import {PolyClient} from '../src/venues/polymarket-us/client.js';
import {isPolyProcessingDelay,isPolyDefiniteDelayCreate} from '../src/venues/polymarket-us/processing-delay.js';
import {requestJson,HttpError} from '../src/venues/common.js';
import {LiveManager,type LiveTransport} from '../src/oms/live-manager.js';
import {Ledger} from '../src/accounting/ledger.js';
import {parsePolyOrderUpdate} from '../src/venues/polymarket-us/private-stream.js';
import {qty,price} from '../src/core/fixed-point.js';
import {quote} from './helpers.js';
const root='/v1/orders/batched',delay='Order Processing Max Delay Exceeded',legacy='Global Rate Limit Exceeded';
const flat=(['kalshi','polymarket-us'] as const).map(venue=>({venue,total:250000000n,free:250000000n,orders:[],positions:[]}));
const reject=(body:unknown,status=400)=>requestJson(async()=>Response.json(body,{status}), 'https://test'+root,'POST',{});
function harness(place:LiveTransport['place']){
  const l=new Ledger(':memory:'),q=quote('polymarket-us',{qty:qty(100)}),messages:string[]=[];let emergencies=0;
  const t:LiveTransport={place,cancel:async()=>{},inspect:async()=>{throw Error('unconfirmed');},emergency:async()=>{emergencies++;},accounts:async()=>flat};
  const m=new LiveManager(t,l,500000000n,()=>1000,s=>messages.push(s));m.bootstrap(flat);m.track([q.contract]);return {l,q,t,m,messages,emergencies:()=>emergencies};
}
for(const [message,status] of [[delay,400],[legacy,429]] as const)test('single definite PolyUS delay rejection skips only that quote: '+message,async t=>{
  let calls=0;const h=harness(async()=>{calls++;await reject({status,message},status);throw Error('expected error');});t.after(()=>h.l.close());
  const before=h.m.capital.available('polymarket-us');await h.m.quote([h.q],()=>true);
  assert.equal(calls,1);assert.equal(h.m.registry.get(h.q.clientId)?.status,'REJECTED');assert.equal(h.m.capital.available('polymarket-us'),before);assert(!h.m.halted);assert.equal(h.emergencies(),0);assert(h.messages.some(x=>x.includes('processing delay rejected quote')));
  // Unmatched late private activity remains fail-closed; V1 has no client ID to guess from.
  h.m.onOrder({venue:'polymarket-us',id:'unknown',marketId:h.q.contract.marketId,status:'RESTING',filled:qty(0),remaining:qty(100)});assert(h.m.halted);await h.m.waitEmergency();
});
for(const [body,status] of [[{message:delay},500],[{message:'Too Many Requests'},429],[{message:delay,createdOrderIds:['unknown']},400],[{message:delay+' but uncertain'},400]] as const)test('ambiguous PolyUS response stays fail-closed: '+JSON.stringify(body)+' '+status,async t=>{
  const h=harness(async()=>{await reject(body,status);throw Error('expected error');});t.after(()=>h.l.close());const before=h.m.capital.available('polymarket-us');
  await h.m.quote([h.q],()=>true);await h.m.waitEmergency();assert(h.m.halted);assert.equal(h.emergencies(),1);assert(h.m.capital.available('polymarket-us')<before);
});
test('batch-wide delay message cannot release multiple unmatched reservations',async t=>{
  const h=harness(async()=>{throw Error('unexpected single');});t.after(()=>h.l.close());
  h.t.placeBatch=async()=>{await reject({message:delay});throw Error('expected error');};
  await h.m.quote([h.q,{...h.q,clientId:'ask',side:'ASK',price:price(5300)}],()=>true);await h.m.waitEmergency();assert(h.m.halted);assert.equal(h.m.registry.active.length,2);
});
test('delay-labeled cancel response skips rate-limit sleep; genuine 429 still takes normal bounded retry path',async()=>{
  let calls=0;const p=new PolyClient('test',Buffer.alloc(32,5).toString('base64'),async()=>{calls++;return Response.json({message:delay},{status:429,headers:{'Retry-After':'3'}});},true);
  await assert.rejects(p.request('POST',root+'/cancel',{},true),e=>isPolyProcessingDelay(e));assert.equal(calls,1);
  const other=new PolyClient('test',Buffer.alloc(32,5).toString('base64'),async()=>{calls++;return calls===2?Response.json({message:'Too Many Requests'},{status:429}):Response.json({canceledOrderIds:['id']});},true);
  assert.deepEqual(await other.request('POST',root+'/cancel',{},true),{canceledOrderIds:['id']});assert.equal(calls,3);
});
test('known order ID receives terminal zero-fill WS processing rejection without halt',async t=>{
  const h=harness(async()=> 'known');t.after(()=>h.l.close());await h.m.quote([h.q],()=>true);
  const obs=parsePolyOrderUpdate({orderSubscriptionUpdate:{execution:{type:'EXECUTION_TYPE_REJECTED',text:delay,order:{id:'known',marketSlug:h.q.contract.marketId,state:'ORDER_STATE_REJECTED',cumQuantity:0,leavesQuantity:0}}}})!;
  assert(obs.processingDelay);h.m.onOrder(obs);assert.equal(h.m.registry.get(h.q.clientId)?.status,'REJECTED');assert(!h.m.halted);assert.equal(h.emergencies(),0);
  h.m.onOrder({...obs,status:'RESTING',remaining:qty(100)});assert(h.m.halted);await h.m.waitEmergency();
});
