import {test} from 'node:test';
import assert from 'node:assert/strict';
import {KalshiClient,KALSHI_DEMO} from '../src/venues/kalshi/client.js';
import {KalshiAuth} from '../src/venues/kalshi/auth.js';
import {KalshiExecutor} from '../src/venues/kalshi/executor.js';
import {KalshiCreateSkipped,type CreateSkipReason} from '../src/venues/kalshi/create-guard.js';
import {HttpError,object,array} from '../src/venues/common.js';
import {createLiveTransport} from '../src/venues/live-transport.js';
import type {PolyClient} from '../src/venues/polymarket-us/client.js';
import {LiveManager} from '../src/oms/live-manager.js';
import {Ledger} from '../src/accounting/ledger.js';
import type {AccountSnapshot} from '../src/venues/account.js';
import {price,qty} from '../src/core/fixed-point.js';
import type {BookSnapshot,Quote} from '../src/core/types.js';
import {contract,quote} from './helpers.js';
const ROOT='/trade-api/v2/portfolio/events/orders';
const c=contract('kalshi',{marketId:'KXBTC15M-TEST',exchangeIndex:3,windowEndMs:Date.now()+120000});
const q=(clientId:string,side:Quote['side'],p:number)=>quote('kalshi',{contract:c,clientId,side,price:price(p),qty:qty(100)});
function harness(){
  let now=Date.now(),status=200,calls:Record<string,unknown>[]=[];
  const k=new KalshiClient(new KalshiAuth('test',Buffer.alloc(32).toString('base64')),KALSHI_DEMO,async(url,init)=>{
    const path=new URL(String(url)).pathname;
    if(path.endsWith('/order_groups/create'))return Response.json({order_group_id:'group-3',exchange_index:3});
    assert(path===ROOT||path===ROOT+'/batched');
    const body=object(JSON.parse(String(init?.body)));calls.push(body);
    if(status===400)return Response.json({error:{code:'invalid_order',details:'post only cross'}},{status:400});
    return path.endsWith('/batched')?Response.json({orders:array(body.orders).map((r,i)=>({client_order_id:object(r).client_order_id,order_id:'id-'+i}))},{status:201}):Response.json({order_id:'id-'+calls.length});
  },true);
  k.configureCreateGuard(1500,()=>now);
  const book=(bid:number,ask:number,atMs=now)=>{const b:BookSnapshot={venue:'kalshi',marketId:c.marketId,atMs,bids:[{price:price(bid),qty:qty(100)}],asks:[{price:price(ask),qty:qty(100)}]};k.observeBook(b);};
  const executor=new KalshiExecutor(k.request,'group-3',3);
  return {k,executor,book,calls,advance:(ms:number)=>{now+=ms;},setStatus:(s:number)=>{status=s;}};
}
const skip=(reason:CreateSkipReason)=>(e:unknown)=>e instanceof KalshiCreateSkipped&&[...e.unsent.values()].includes(reason);
test('fresh BBO prevents touching or crossing post-only Kalshi creates on both sides; prices are not clamped',async()=>{
  const h=harness();h.book(4900,5100);
  for(const target of [q('bid-touch','BID',5100),q('bid-cross','BID',5200),q('ask-touch','ASK',4900),q('ask-cross','ASK',4800)])await assert.rejects(h.executor.create(target),skip('skipped_cross_prevented'));
  assert.equal(h.calls.length,0);assert.equal(h.k.createGuardDiagnostics?.skipped_cross_prevented,4);
  await h.executor.create(q('passive','BID',5000));assert.equal(h.calls[0].price,'0.5000');assert.equal(h.calls[0].post_only,true);
  h.advance(1501);await assert.rejects(h.executor.create(q('stale','BID',5000)),skip('skipped_stale_book'));
  h.k.resetBooks();await assert.rejects(h.executor.create(q('missing','BID',5000)),skip('skipped_stale_book'));assert.equal(h.calls.length,1);
});
test('HTTP 400 cooldown suppresses exact market/side/price, not other quotes, until BBO movement or 250ms',async()=>{
  const h=harness();h.book(4900,5100);h.setStatus(400);
  await assert.rejects(h.executor.create(q('reject','BID',5000)),(e:unknown)=>e instanceof HttpError&&e.status===400);
  h.setStatus(200);h.advance(100);h.book(4900,5100);
  await assert.rejects(h.executor.create(q('duplicate','BID',5000)),skip('skipped_400_cooldown'));
  await h.executor.create(q('other-side','ASK',5000));await h.executor.create(q('other-price','BID',4900));
  h.advance(149);await assert.rejects(h.executor.create(q('still-blocked','BID',5000)),skip('skipped_400_cooldown'));
  h.advance(1);await h.executor.create(q('expired','BID',5000));
  h.setStatus(400);await assert.rejects(h.executor.create(q('reject-again','BID',5000)),HttpError);
  h.setStatus(200);h.book(4800,5100);await h.executor.create(q('bbo-moved','BID',5000));
  assert.equal(h.k.createGuardDiagnostics?.skipped_400_cooldown,2);assert.equal(h.calls.length,6);
});
test('guard rechecks the latest BBO after the write bucket waits',async t=>{
  // Drain the default normal write capacity with a non-order request.
  const h=harness();h.book(4900,5100);await h.k.request('POST','/trade-api/v2/portfolio/order_groups/create',{},false,80);
  const pending=h.executor.create(q('queued','BID',5000));h.book(4800,5000);
  await assert.rejects(pending,skip('skipped_cross_prevented'));assert.equal(h.calls.length,0);
});
const accounts:AccountSnapshot[]=(['kalshi','polymarket-us'] as const).map(venue=>({venue,total:250000000n,free:250000000n,orders:[],positions:[]}));
test('OMS releases only locally skipped reservations, sends safe batch companions, and halts on contradictory WS activity',async t=>{
  const h=harness();h.book(4900,5100);
  const p={request:async()=>({}),blockPlacements(){}} as unknown as PolyClient;
  const transport=await createLiveTransport(h.k,p,()=>true,10,()=>[c]);
  let emergencies=0;transport.emergency=async()=>{emergencies++;};transport.accounts=async()=>accounts;transport.cancel=async()=>{};
  const ledger=new Ledger(':memory:');t.after(()=>ledger.close());
  const m=new LiveManager(transport,ledger,500000000n,Date.now,()=>{});m.bootstrap(accounts);m.track([c]);
  const bid=q('crossing','BID',5100),ask=q('safe','ASK',5200),before=m.capital.available('kalshi');
  await m.quote([bid,ask],()=>true);
  assert(!m.halted);assert.equal(h.calls.length,1);assert.deepEqual(array(h.calls[0].orders).map(x=>object(x).client_order_id),['safe']);
  assert.equal(m.registry.get(bid.clientId)?.status,'REJECTED');assert.equal(m.registry.get(ask.clientId)?.venueOrderId,'id-0');
  assert.equal(m.capital.available('kalshi'),before-m.capital.cost(ask));
  m.onOrder({venue:'kalshi',marketId:c.marketId,id:'impossible',clientId:bid.clientId,status:'CANCELED',filled:qty(0),remaining:qty(0)});
  await m.waitEmergency();assert(m.halted);assert.equal(emergencies,1);
});
test('single locally skipped order returns collateral without treating it as an ambiguous create',async t=>{
  const h=harness();h.book(4900,5100);
  const p={request:async()=>({}),blockPlacements(){}} as unknown as PolyClient;
  const transport=await createLiveTransport(h.k,p,()=>true,10,()=>[c]);transport.accounts=async()=>accounts;
  const ledger=new Ledger(':memory:');t.after(()=>ledger.close());const m=new LiveManager(transport,ledger,500000000n,Date.now,()=>{});m.bootstrap(accounts);m.track([c]);
  const before=m.capital.available('kalshi'),bid=q('blocked','BID',5100);await m.quote([bid],()=>true);
  assert(!m.halted);assert.equal(h.calls.length,0);assert.equal(m.registry.get(bid.clientId)?.status,'REJECTED');assert.equal(m.capital.available('kalshi'),before);
});

test('known HTTP post-only reject remains nonfatal, next tick is locally suppressed, and BBO movement permits a new create',async t=>{
  const h=harness();h.book(4900,5100);h.setStatus(400);
  const p={request:async()=>({}),blockPlacements(){}} as unknown as PolyClient;
  const transport=await createLiveTransport(h.k,p,()=>true,10,()=>[c]);transport.accounts=async()=>accounts;
  const ledger=new Ledger(':memory:');t.after(()=>ledger.close());const m=new LiveManager(transport,ledger,500000000n,Date.now,()=>{});m.bootstrap(accounts);m.track([c]);
  const before=m.capital.available('kalshi');
  await m.quote([q('venue-rejected','BID',5000)],()=>true);
  assert(!m.halted);assert.equal(h.calls.length,1);assert.equal(m.capital.available('kalshi'),before);
  h.setStatus(200);await m.quote([q('local-rejected','BID',5000)],()=>true);
  assert(!m.halted);assert.equal(h.calls.length,1);assert.equal(m.registry.get('local-rejected')?.status,'REJECTED');assert.equal(m.capital.available('kalshi'),before);
  h.book(4800,5100);await m.quote([q('allowed','BID',5000)],()=>true);
  assert(!m.halted);assert.equal(h.calls.length,2);assert(m.registry.get('allowed')?.venueOrderId);
});
