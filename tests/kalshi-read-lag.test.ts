import {test} from 'node:test';
import assert from 'node:assert/strict';
import {Ledger} from '../src/accounting/ledger.js';
import {LiveManager,type LiveTransport} from '../src/oms/live-manager.js';
import {HttpError} from '../src/venues/common.js';
import {qty} from '../src/core/fixed-point.js';
import type {Venue} from '../src/core/types.js';
import type {AccountSnapshot,OrderObservation} from '../src/venues/account.js';
import {quote} from './helpers.js';

const flat:AccountSnapshot[]=(['kalshi','polymarket-us'] as const).map(venue=>({venue,total:250000000n,free:250000000n,orders:[],positions:[]}));
const missing=(venue:Venue='kalshi')=>venue==='kalshi'?new HttpError(404,'GET','/trade-api/v2/portfolio/orders/oid',undefined,'not_found'):new HttpError(404,'GET','/v1/order/oid',undefined,undefined,undefined,'Order not found');
function harness(venue:Venue='kalshi'){
  const ledger=new Ledger(':memory:'),q=quote(venue),logs:string[]=[];
  let now=1000,reads=0,emergencies=0;
  const obs:OrderObservation={venue,id:'oid',clientId:q.clientId,marketId:q.contract.marketId,status:'RESTING',filled:qty(0),remaining:q.qty};
  let readError:unknown=missing(venue);
  const transport:LiveTransport={place:async()=>obs.id,cancel:async()=>{},deferCancelConfirmation:true,inspect:async()=>{reads++;if(readError!==undefined)throw readError;return {...obs};},emergency:async()=>{emergencies++;},accounts:async()=>flat};
  const manager=new LiveManager(transport,ledger,500000000n,()=>now,s=>logs.push(s));manager.bootstrap(flat);manager.track([q.contract]);
  return {ledger,manager,transport,q,obs,logs,age:(ms:number)=>{now=1000+ms;},error:(e:unknown)=>{readError=e;},counts:()=>({reads,emergencies})};
}
for(const venue of ['kalshi','polymarket-us'] as const){
test('fresh '+venue+' RESTING order missing from snapshot defers and verifies next tick',async t=>{
  const h=harness(venue);t.after(()=>h.ledger.close());
  await h.manager.quote([h.q],()=>true);h.manager.onOrder(h.obs);
  const reserved=h.manager.capital.available(venue);h.age(400);
  assert.equal(await h.manager.reconcile(),false);
  assert(!h.manager.halted);assert.equal(h.manager.registry.get(h.q.clientId)?.status,'RESTING');
  assert.equal(h.manager.capital.available(venue),reserved);assert.equal(h.counts().emergencies,0);
  assert(h.logs.some(s=>s.includes('Deferring order-status 404')&&s.includes('"venue":"'+venue+'"')&&s.includes('"market":"'+h.q.contract.marketId+'"')&&s.includes('"ageMs":400')&&s.includes('"orderId":"oid"')&&s.includes('"status":404')));
  h.age(5400);h.error(undefined);
  if(venue==='polymarket-us'){h.obs.status='CANCELED';h.obs.remaining=qty(0);}
  assert.equal(await h.manager.reconcile(),true);assert.equal(h.counts().reads,2);assert(!h.manager.halted);
  assert.equal(h.manager.registry.get(h.q.clientId)?.status,venue==='polymarket-us'?'CANCELED':'RESTING');
  if(venue==='polymarket-us')assert(h.manager.capital.available(venue)>reserved);
});
for(const status of ['PENDING','CANCEL_PENDING'] as const){
  test('fresh '+venue+' '+status+' order defers one tick without releasing capital',async t=>{
    const h=harness(venue);t.after(()=>h.ledger.close());await h.manager.quote([h.q],()=>true);
    if(status==='CANCEL_PENDING'){h.manager.onOrder(h.obs);await h.manager.quote([],()=>true);}
    h.age(400);const reserved=h.manager.capital.available(venue);
    assert.equal(await h.manager.reconcile(),false);assert(!h.manager.halted);
    assert.equal(h.manager.registry.get(h.q.clientId)?.status,status);assert.equal(h.manager.capital.available(venue),reserved);
    assert.equal(h.counts().reads,1,'deferred order must not be inspected twice on the same tick');
    h.age(5400);h.error(undefined);
    if(status==='CANCEL_PENDING'){h.obs.status='CANCELED';h.obs.remaining=qty(0);}
    assert.equal(await h.manager.reconcile(),true);assert(!h.manager.halted);
  });
}
test(venue+' code-only not_found is deferred; an explicit non-404 status takes precedence',async t=>{
  const h=harness(venue);t.after(()=>h.ledger.close());await h.manager.quote([h.q],()=>true);h.age(400);
  h.error(Object.assign(new Error('not found'),{code:'not_found'}));
  assert.equal(await h.manager.reconcile(),false);assert(!h.manager.halted);
  h.error(new HttpError(500,'GET','/order',undefined,'not_found'));
  assert.equal(await h.manager.reconcile(),false);await h.manager.waitEmergency();assert(h.manager.halted);
});
}
for(const [venue,age,error] of [
  ['kalshi',5000,missing()],['kalshi',5400,missing()],['kalshi',-1,missing()],['kalshi',NaN,missing()],
  ['polymarket-us',5000,missing('polymarket-us')],['polymarket-us',5400,missing('polymarket-us')],
  ['polymarket-us',-1,missing('polymarket-us')],['polymarket-us',NaN,missing('polymarket-us')],
  ['polymarket-us',400,new HttpError(500,'GET','/v1/order/oid')],['polymarket-us',400,new HttpError(429,'GET','/v1/order/oid')],
  ['polymarket-us',400,new HttpError(401,'GET','/v1/order/oid')],['polymarket-us',400,new Error('network timeout')],
  ['kalshi',400,new HttpError(500,'GET','/order')],['kalshi',400,new HttpError(429,'GET','/order')],
  ['kalshi',400,new HttpError(401,'GET','/order')],['kalshi',400,new Error('network timeout')]
] as const){
  test(venue+' age '+age+' error '+error.message+' remains fail-closed',async t=>{
    const h=harness(venue);t.after(()=>h.ledger.close());await h.manager.quote([h.q],()=>true);h.manager.onOrder(h.obs);h.age(age);h.error(error);
    assert.equal(await h.manager.reconcile(),false);await h.manager.waitEmergency();assert(h.manager.halted);assert.equal(h.counts().emergencies,1);
  });
}
for(const venue of ['kalshi','polymarket-us'] as const)test(venue+' repeated 404 at next tick is no longer deferred',async t=>{
  const h=harness(venue);t.after(()=>h.ledger.close());await h.manager.quote([h.q],()=>true);h.age(400);
  assert.equal(await h.manager.reconcile(),false);assert(!h.manager.halted);
  h.age(5400);assert.equal(await h.manager.reconcile(),false);await h.manager.waitEmergency();assert(h.manager.halted);
});
test('deferring a fresh order does not bypass account position discrepancies',async t=>{
  const h=harness();t.after(()=>h.ledger.close());await h.manager.quote([h.q],()=>true);h.age(400);
  h.transport.accounts=async()=>[{...flat[0],positions:[{marketId:'unknown',netYes:qty(100),available:qty(100)}]},flat[1]];
  assert.equal(await h.manager.reconcile(),false);await h.manager.waitEmergency();assert(h.manager.halted);assert.match(h.manager.reason!,/position discrepancy/);
});
test('deferred fresh order cannot mask overdue cancellation of another order',async t=>{
  const h=harness();t.after(()=>h.ledger.close());const older={...h.q,clientId:'old',contract:{...h.q.contract,marketId:'old-market',id:'old'}};
  h.transport.place=async q=>q.clientId==='old'?'old-id':'oid';
  await h.manager.quote([older],()=>true);h.manager.onOrder({...h.obs,id:'old-id',clientId:'old',marketId:'old-market'});await h.manager.quote([],()=>true);
  h.age(7100);await h.manager.quote([h.q],()=>true);
  h.transport.inspect=async(_v,id)=>{if(id==='oid')throw missing();return {...h.obs,id:'old-id',clientId:'old',marketId:'old-market'};};
  h.age(7500);
  assert.equal(await h.manager.reconcile(),false);await h.manager.waitEmergency();assert(h.manager.halted);assert.match(h.manager.reason!,/cancellation still unconfirmed/);
});
test('404 during immediate cancel verification has no reconciliation grace',async t=>{
  const h=harness();t.after(()=>h.ledger.close());await h.manager.quote([h.q],()=>true);h.manager.onOrder(h.obs);
  h.transport.deferCancelConfirmation=false;h.age(400);
  await h.manager.quote([],()=>true);await h.manager.waitEmergency();assert(h.manager.halted);assert.match(h.manager.reason!,/unable to verify cancellation/);
});
test('grace does not mask overdue missing private fills on an ahead order',async t=>{
  const h=harness();t.after(()=>h.ledger.close());await h.manager.quote([h.q],()=>true);h.manager.onOrder(h.obs);h.age(400);
  h.manager.onOrder({...h.obs,status:'PARTIAL',filled:qty(100),remaining:qty(400)});
  assert.equal(await h.manager.reconcile(),false);assert(!h.manager.halted);
  h.age(3401);assert.equal(await h.manager.reconcile(),false);await h.manager.waitEmergency();assert(h.manager.halted);assert.match(h.manager.reason!,/missing private fills/);
});
test('404 from the account snapshot is not covered by the order inspection grace',async t=>{
  const h=harness();t.after(()=>h.ledger.close());await h.manager.quote([h.q],()=>true);h.manager.onOrder(h.obs);h.age(400);
  h.transport.accounts=async()=>{throw missing();};
  assert.equal(await h.manager.reconcile(),false);await h.manager.waitEmergency();assert(h.manager.halted);
});
for(const venue of ['kalshi','polymarket-us'] as const){
  test(venue+' concurrent cancel 404 and fresh order-status 404 retain reservation until reconciliation',async t=>{
    const h=harness(venue);t.after(()=>h.ledger.close());await h.manager.quote([h.q],()=>true);h.manager.onOrder(h.obs);h.age(400);
    const reserved=h.manager.capital.available(venue);h.transport.cancel=async()=>{throw new HttpError(404,'DELETE','/cancel',undefined,'not_found');};
    await h.manager.quote([],()=>true);assert(!h.manager.halted);assert.equal(h.manager.registry.get(h.q.clientId)?.status,'CANCEL_PENDING');assert.equal(h.manager.capital.available(venue),reserved);
    assert.equal(await h.manager.reconcile(),false);h.age(5400);h.error(undefined);h.obs.status='CANCELED';h.obs.remaining=qty(0);
    assert.equal(await h.manager.reconcile(),true);assert(h.manager.capital.available(venue)>reserved);assert.equal(h.counts().emergencies,0);
  });
  test(venue+' late private terminal confirmation supersedes a cancel verification 404',async t=>{
    const h=harness(venue);t.after(()=>h.ledger.close());await h.manager.quote([h.q],()=>true);h.manager.onOrder(h.obs);h.age(5400);
    h.transport.cancel=async()=>{throw new HttpError(404,'DELETE','/cancel',undefined,'not_found');};
    h.transport.inspect=async()=>{h.manager.onOrder({...h.obs,status:'CANCELED',remaining:qty(0)});throw missing(venue);};
    await h.manager.quote([],()=>true);assert(!h.manager.halted);assert.equal(h.manager.registry.get(h.q.clientId)?.status,'CANCELED');assert.equal(h.counts().emergencies,0);
  });
  test(venue+' ambiguous cancel with a fresh 404 verification still fails closed',async t=>{
    const h=harness(venue);t.after(()=>h.ledger.close());await h.manager.quote([h.q],()=>true);h.manager.onOrder(h.obs);h.age(400);
    h.transport.cancel=async()=>{throw new HttpError(500,'DELETE','/cancel');};await h.manager.quote([],()=>true);await h.manager.waitEmergency();assert(h.manager.halted);assert.match(h.manager.reason!,/unable to verify cancellation/);
  });
}
