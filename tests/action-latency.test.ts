import {test} from 'node:test';
import assert from 'node:assert/strict';
import {mkdtempSync,rmSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {requestJson} from '../src/venues/common.js';
import {actionClock,actionTrigger,withActionTrigger,withOrderRefs,wsReceipt,type RestActionLatency} from '../src/core/action-latency.js';
import {Ledger} from '../src/accounting/ledger.js';
import {latencySummary} from '../src/app/audit-live.js';

test('REST timestamps preserve the causal WS entry across concurrent async action requests',async()=>{
  const reports:RestActionLatency[]=[],observe=(x:RestActionLatency)=>reports.push(x),received=actionClock()-10;
  const ok=async()=>Response.json({ok:true}),bad=async()=>{throw Error('socket closed');};
  await Promise.all([
    withActionTrigger({source:'kalshi_market',t_ws_recv:received},()=>withOrderRefs([{market:'K',order_id:'oid'}],()=>requestJson(ok,'https://test/trade-api/v2/portfolio/events/orders/oid?market_ticker=K','DELETE',{},undefined,{venue:'kalshi',observe}))),
    withActionTrigger({source:'quote_tick:brti',t_ws_recv:received+1},()=>withOrderRefs([{market:'P',client_id:'cid'}],()=>requestJson(ok,'https://test/v1/orders/batched','POST',{}, {orders:[{}]},{venue:'polymarket-us',observe})))
  ]);
  await assert.rejects(requestJson(bad,'https://test/v1/orders/batched/cancel','POST',{}, {orders:[{orderId:'x',marketSlug:'P'}]},{venue:'polymarket-us',observe}));
  assert.equal(reports.length,3);const k=reports.find(r=>r.venue==='kalshi')!,p=reports.find(r=>r.action==='create')!,failure=reports.find(r=>r.t_ack===null)!;
  assert.equal(k.t_ws_recv,received);assert.equal(k.internal_lag_ms,k.t_send-received);assert.equal(k.network_lag_ms,k.t_ack!-k.t_send);assert(k.network_lag_ms!>=0);assert(!k.path.includes('?'));assert.equal(p.orders[0].client_id,'cid');assert.equal(p.source,'quote_tick:brti');assert.equal(failure.t_ws_recv,null);assert.equal(failure.network_lag_ms,null);
  let entry=0;wsReceipt('spot',(event:string)=>{assert.equal(event,'frame');entry=actionTrigger()!.t_ws_recv!;assert(entry<=actionClock());})('frame');assert(entry>0);assert.equal(actionTrigger(),undefined);
});

test('latency audit reads legacy DBs and reports request percentiles without counting timeouts as zero',()=>{
  const dir=mkdtempSync(join(tmpdir(),'latency-audit-')),path=join(dir,'live.db'),l=new Ledger(path);
  try{assert.deepEqual(latencySummary([path]),[]);for(let i=1;i<=20;i++)l.recordAudit('latency:'+i,'rest_action_latency',1000+i,{venue:'kalshi',action:'cancel',source:'kalshi_market',t_ws_recv:1000,t_send:1000+i,t_ack:1000+3*i,internal_lag_ms:i,network_lag_ms:2*i,batch_size:1,http_status:200});
    l.recordAudit('timeout','rest_action_latency',2000,{venue:'kalshi',action:'cancel',source:'kalshi_market',t_ws_recv:null,t_send:2000,t_ack:null,internal_lag_ms:null,network_lag_ms:null,http_status:null,batch_size:2});
    const row=latencySummary([path])[0];assert.equal(row.requests,21);assert.equal(row.orders,22);assert.equal(row.no_ack,1);assert.equal(row.internal_p50_ms,10);assert.equal(row.internal_p95_ms,19);assert.equal(row.network_p95_ms,38);assert.equal(row.network_samples,20);assert.equal(row.compute_p50_ms,null);assert.equal(row.throttle_p95_ms,null);
  }finally{l.close();rmSync(dir,{recursive:true,force:true});}
});

test('REST action latency records actual redacted HTTP error diagnostics, with original status and ack clock',async()=>{
  const reports:RestActionLatency[]=[],observe=(event:RestActionLatency)=>reports.push(event),url='https://test/trade-api/v2/portfolio/events/orders';
  for(const [status,body] of [[400,JSON.stringify({error:{code:'invalid_order',message:'invalid order',details:'post only cross'}})],[403,JSON.stringify({error:{code:'insufficient_balance',message:'token=secret123'}})],[503,'temporarily unavailable '+ 'x'.repeat(3000)],[429,'']] as const){
    await assert.rejects(requestJson(async()=>new Response(body,{status}),url,'POST',{}, {},{venue:'kalshi',observe}));
  }
  assert.deepEqual(reports.map(x=>x.http_status),[400,403,503,429]);
  assert.match(reports[0].err,/invalid_order.*post only cross/);
  assert.match(reports[1].err,/insufficient_balance/);assert(!reports[1].err.includes('secret123'));
  assert.match(reports[2].err,/temporarily unavailable/);assert(reports[2].err.length<=2048);
  assert.match(reports[3].err,/HTTP 429/);assert(reports.every(x=>x.t_ack!==null&&x.network_lag_ms===x.t_ack-x.t_send));
  await requestJson(async()=>Response.json({orders:[{client_order_id:'q',error:{code:'invalid_order',details:'post only cross'}}]},{status:201}),url+'/batched','POST',{}, {orders:[]},{venue:'kalshi',observe});
  assert.equal(reports[4].http_status,201);assert.match(reports[4].err,/post only cross/);
  await requestJson(async()=>Response.json({order_id:'accepted'}),url,'POST',{}, {},{venue:'kalshi',observe});
  assert.equal(reports[5].err,'');
});

test('latency summary reports optional Kalshi create sub-timing percentiles from mixed historical rows',()=>{
  const dir=mkdtempSync(join(tmpdir(),'create-latency-audit-')),path=join(dir,'live.db'),l=new Ledger(path);
  try{const base={venue:'kalshi',action:'create',source:'quote_tick:brti',t_ws_recv:1000,t_send:1100,t_ack:1150,internal_lag_ms:100,network_lag_ms:50,batch_size:1,http_status:200};
    l.recordAudit('old','rest_action_latency',1150,base);
    l.recordAudit('new','rest_action_latency',1151,{...base,compute_ms:30,throttle_ms:15,queue_ms:40,tick_wait_ms:25,plan_compute_ms:5});
    const row=latencySummary([path])[0];assert.equal(row.requests,2);assert.equal(row.compute_p50_ms,30);assert.equal(row.throttle_p95_ms,15);assert.equal(row.queue_p50_ms,40);assert.equal(row.tick_wait_p95_ms,25);assert.equal(row.plan_compute_p50_ms,5);
  }finally{l.close();rmSync(dir,{recursive:true,force:true});}
});
