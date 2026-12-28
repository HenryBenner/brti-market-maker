import {test} from 'node:test';
import assert from 'node:assert/strict';
import {PolyClient} from '../src/venues/polymarket-us/client.js';
import {PolyCreateSkipped,polyMaxCreateDispatchLagMs} from '../src/venues/polymarket-us/create-guard.js';
import {actionClock,withActionTrigger,withCreateQueueWait,type RestActionLatency} from '../src/core/action-latency.js';
import {createLiveTransport} from '../src/venues/live-transport.js';
import type {KalshiClient} from '../src/venues/kalshi/client.js';
import {LiveManager} from '../src/oms/live-manager.js';
import {Ledger} from '../src/accounting/ledger.js';
import type {AccountSnapshot} from '../src/venues/account.js';
import {HttpError,object,array} from '../src/venues/common.js';
import {price,qty} from '../src/core/fixed-point.js';
import {contract,quote} from './helpers.js';
import type {Quote} from '../src/core/types.js';

const ROOT='/v1/orders/batched';
const oldTrigger=()=>({source:'quote_tick:brti',t_ws_recv:actionClock()-100});
function harness(maxLag=0){
  const calls:{method:string|undefined;path:string}[]=[],reports:RestActionLatency[]=[];
  let status=200,sequence=0;
  const p=new PolyClient('test',Buffer.alloc(32).toString('base64'),async(url,init)=>{
    const path=new URL(String(url)).pathname;calls.push({method:init?.method,path});
    if(path===ROOT){
      if(status!==200)return Response.json({error:'unknown error'},{status});
      const rows=array(object(JSON.parse(String(init?.body))).orders);
      return Response.json({createdOrderIds:rows.map(()=> 'poly-'+ ++sequence)});
    }
    if(path===ROOT+'/cancel')return Response.json({canceledOrderIds:array(object(JSON.parse(String(init?.body))).orders).map(x=>object(x).orderId)});
    return Response.json({});
  },true);
  p.configureCreateGuard(maxLag);p.observeLatency(r=>reports.push(r));
  return {p,calls,reports,create:(cost=1)=>p.request('POST',ROOT,{orders:[{}]},false,cost),setStatus:(s:number)=>{status=s;}};
}
test('PolyUS dispatch ceiling defaults to disabled and validates configuration',()=>{
  assert.equal(polyMaxCreateDispatchLagMs({}),0);
  assert.equal(polyMaxCreateDispatchLagMs({POLY_MAX_CREATE_DISPATCH_LAG_MS:'30'}),30);
  for(const value of ['-1','NaN','1.5'])assert.throws(()=>polyMaxCreateDispatchLagMs({POLY_MAX_CREATE_DISPATCH_LAG_MS:value}));
});
test('stale PolyUS quote-tick creates skip before fetch, default 0 and non-quote sources remain exempt',async()=>{
  const h=harness(30),trigger=oldTrigger();
  await assert.rejects(withActionTrigger(trigger,()=>h.create()),PolyCreateSkipped);
  assert.equal(h.calls.length,0);assert.equal(h.reports.length,0);assert.equal(h.p.createGuardDiagnostics.skipped_stale_dispatch,1);
  await withActionTrigger({...trigger,source:'manual'},()=>h.create());
  await withActionTrigger({...trigger,t_ws_recv:null},()=>h.create());
  assert.equal(h.calls.length,2);
  const disabled=harness();await withActionTrigger(trigger,()=>disabled.create());assert.equal(disabled.calls.length,1);
});
test('PolyUS create that ages in the rate limiter is skipped at the fetch boundary',async()=>{
  const h=harness(30);
  // Exhaust the normal 10-token allowance; a second 10-token request waits ~500ms.
  await h.p.request('GET','/v1/account/balances',undefined,false,10);
  const pending=withActionTrigger({source:'quote_tick:brti',t_ws_recv:actionClock()},()=>h.create(10));
  assert.equal(h.p.createGuardDiagnostics.skipped_stale_dispatch,0);
  await assert.rejects(pending,PolyCreateSkipped);
  assert.equal(h.calls.filter(x=>x.path===ROOT).length,0);assert.equal(h.reports.length,0);assert.equal(h.p.createGuardDiagnostics.skipped_stale_dispatch,1);
});
test('PolyUS cancel remains exempt from the stale dispatch guard and create timing fields',async()=>{
  const h=harness(30);
  await withActionTrigger({...oldTrigger(),t_enqueue:actionClock()},()=>h.p.request('POST',ROOT+'/cancel',{orders:[{orderId:'x',marketSlug:'P'}]},true));
  assert.equal(h.calls.length,1);assert.equal(h.reports[0].action,'cancel');assert.equal(h.reports[0].compute_ms,undefined);
  assert.equal(h.p.createGuardDiagnostics.skipped_stale_dispatch,0);
});
test('PolyUS create telemetry includes tick wait, plan compute, compute, queue and actual limiter wait',async()=>{
  const h=harness();
  await h.p.request('GET','/v1/account/balances',undefined,false,10);
  const received=actionClock()-50,start=received+20,enqueue=received+30;
  await withActionTrigger({source:'quote_tick:brti',t_ws_recv:received,t_quote_tick_start:start,t_enqueue:enqueue},()=>withCreateQueueWait(12,()=>h.create(10)));
  const e=h.reports[0];assert.equal(e.venue,'polymarket-us');assert.equal(e.action,'create');
  assert.equal(e.t_enqueue,enqueue);assert.equal(e.compute_ms,30);assert.equal(e.tick_wait_ms,20);assert.equal(e.plan_compute_ms,10);assert.equal(e.queue_ms,12);
  assert(e.throttle_ms!>0);assert.equal(e.internal_lag_ms,e.t_send-received);assert(e.internal_lag_ms!>=e.compute_ms!+e.throttle_ms!+e.queue_ms!);
});
const accounts:AccountSnapshot[]=(['kalshi','polymarket-us'] as const).map(venue=>({venue,total:250000000n,free:250000000n,orders:[],positions:[]}));
test('OMS releases single and batch PolyUS stale create reservations without halting; contradictory WS observation still halts',async t=>{
  // Avoid dependence on the real clock's daily/Thursday exchange maintenance windows.
  const now=Date.parse('2026-12-28T15:00:00Z');t.mock.method(Date,'now',()=>now);
  const h=harness(30),c=contract('polymarket-us',{marketId:'cpc-btc-updown-15m-test',windowEndMs:now+120000});
  const q=(clientId:string,side:Quote['side'],p:number)=>quote('polymarket-us',{contract:c,clientId,side,price:price(p),qty:qty(100)});
  const k={request:async()=>({}),blockPlacements(){}} as unknown as KalshiClient;
  const transport=await createLiveTransport(k,h.p,()=>true,10,()=>[c]);transport.accounts=async()=>accounts;
  let emergencies=0;transport.emergency=async()=>{emergencies++;};
  const ledger=new Ledger(':memory:');t.after(()=>ledger.close());
  const m=new LiveManager(transport,ledger,500000000n,Date.now,()=>{});m.bootstrap(accounts);m.track([c]);
  const before=m.capital.available('polymarket-us');
  await withActionTrigger(oldTrigger(),()=>m.quote([q('single','BID',4900)],()=>true));
  assert(!m.halted);assert.equal(m.registry.get('single')?.status,'REJECTED');assert.equal(m.capital.available('polymarket-us'),before);
  await withActionTrigger(oldTrigger(),()=>m.quote([q('batch-bid','BID',4900),q('batch-ask','ASK',5100)],()=>true));
  assert(!m.halted);assert.equal(m.registry.get('batch-bid')?.status,'REJECTED');assert.equal(m.registry.get('batch-ask')?.status,'REJECTED');
  assert.equal(m.capital.available('polymarket-us'),before);assert.equal(h.calls.length,0);assert.equal(h.p.createGuardDiagnostics.skipped_stale_dispatch,3);assert.equal(emergencies,0);
  m.onOrder({venue:'polymarket-us',marketId:c.marketId,id:'impossible',clientId:'single',status:'CANCELED',filled:qty(0),remaining:qty(0)});
  await m.waitEmergency();assert(m.halted);assert.equal(emergencies,1);
});
test('HTTP create failures are not converted into local skips or retried',async()=>{
  const h=harness(30);h.setStatus(429);
  await assert.rejects(h.p.request('POST',ROOT,{orders:[{}]},true),(e:unknown)=>e instanceof HttpError&&e.status===429);
  assert.equal(h.calls.length,1);assert.equal(h.p.createGuardDiagnostics.skipped_stale_dispatch,0);
  assert.equal(h.reports[0].http_status,429);
});
