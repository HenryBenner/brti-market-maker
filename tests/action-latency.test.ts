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
    const row=latencySummary([path])[0];assert.equal(row.requests,21);assert.equal(row.orders,22);assert.equal(row.no_ack,1);assert.equal(row.internal_p50_ms,10);assert.equal(row.internal_p95_ms,19);assert.equal(row.network_p95_ms,38);assert.equal(row.network_samples,20);
  }finally{l.close();rmSync(dir,{recursive:true,force:true});}
});
