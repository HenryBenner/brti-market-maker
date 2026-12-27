import {existsSync,readdirSync,statSync} from 'node:fs';
import {join} from 'node:path';
import {pathToFileURL} from 'node:url';
import {DatabaseSync} from 'node:sqlite';
import {readTrendFills,type FillRow} from './trends.js';
import type {RestActionLatency} from '../core/action-latency.js';
import {poolLogOdds} from '../pricing/log-odds.js';

const alphas=[0,.1,.2,.3,.5,.75,1];
const expiryBucket=(n:number|null)=>n===null||n<0||n>900?'unknown/outside':n<120?'0-2m':n<300?'2-5m':n<600?'5-10m':'10-15m';
const ageBucket=(n:number|null)=>n===null||n<0?'unknown':n<500?'<500ms':n<2000?'0.5-2s':n<5000?'2-5s':'5s+';
function summarize(rows:FillRow[]){
  let qty=0,net=0,cash=0,cost=0,settled=0;const outcomes=new Set<number>();
  for(const r of rows){const d=r.side==='BID'?1:-1;qty+=r.qty;net+=d*r.qty;
    if(r.outcome===0||r.outcome===10000){outcomes.add(r.outcome);if(r.fee!==null){settled++;cash+=d*(r.outcome-r.price)*r.qty+r.fee;cost+=(d===1?r.price:10000-r.price)*r.qty;}}
  }
  return {fills:rows.length,cts:qty/100,net_yes:net/100,settle:outcomes.size===1?(outcomes.has(10000)?'YES':'NO'):outcomes.size?'mixed':'pending',settled_fills: settled,pnl_usd:settled?+(cash/1e6).toFixed(4):null,roi_pct:cost?+(100*cash/cost).toFixed(2):null};
}
function grouped(rows:FillRow[],key:(r:FillRow)=>string){const groups=new Map<string,FillRow[]>();for(const r of rows){const k=key(r),g=groups.get(k)??[];g.push(r);groups.set(k,g);}return groups;}
/** Historical DBs lack these events; they remain readable without migration. */
export function latencySummary(paths:readonly string[]){
  const groups=new Map<string,RestActionLatency[]>();
  for(const path of paths){const db=new DatabaseSync(path,{readOnly:true});try{
    if(!db.prepare("SELECT 1 FROM sqlite_master WHERE type='table' AND name='events'").get())continue;
    for(const row of db.prepare("SELECT payload FROM events WHERE kind='rest_action_latency'").all()){
      let e:RestActionLatency;try{e=JSON.parse(String(row.payload));}catch{continue;}
      if(!e||typeof e.venue!=='string'||typeof e.action!=='string'||typeof e.source!=='string')continue;
      const key=e.venue+'|'+e.action+'|'+e.source,rs=groups.get(key)??[];rs.push(e);groups.set(key,rs);
    }
  }finally{db.close();}}
  const samples=(rs:RestActionLatency[],field:'internal_lag_ms'|'network_lag_ms'|'compute_ms'|'throttle_ms'|'queue_ms'|'tick_wait_ms'|'plan_compute_ms')=>rs.map(r=>r[field]).filter((x):x is number=>typeof x==='number'&&Number.isFinite(x)&&x>=0).sort((a,b)=>a-b);
  const percentile=(a:number[],p:number)=>a.length?+a[Math.ceil(a.length*p)-1].toFixed(3):null;
  return [...groups].map(([,rs])=>{const internal=samples(rs,'internal_lag_ms'),network=samples(rs,'network_lag_ms');return {venue:rs[0].venue,action:rs[0].action,source:rs[0].source,requests:rs.length,orders:rs.reduce((n,r)=>n+(Number.isFinite(r.batch_size)?r.batch_size:0),0),http_errors:rs.filter(r=>r.http_status!==null&&r.http_status>=400).length,no_ack:rs.filter(r=>r.t_ack===null).length,internal_samples:internal.length,internal_p50_ms:percentile(internal,.5),internal_p95_ms:percentile(internal,.95),network_samples:network.length,network_p50_ms:percentile(network,.5),network_p95_ms:percentile(network,.95),...Object.fromEntries((['compute_ms','throttle_ms','queue_ms','tick_wait_ms','plan_compute_ms'] as const).flatMap(field=>{const values=samples(rs,field),name=field.slice(0,-3);return [[name+'_p50_ms',percentile(values,.5)],[name+'_p95_ms',percentile(values,.95)]];}))};});
}
export function audit(paths:readonly string[]){
  const rows=paths.flatMap(readTrendFills),markets=[...grouped(rows,r=>r.venue+':'+r.market)].map(([,rs])=>({venue:rs[0].venue,market:rs[0].market,...summarize(rs)}));
  const breakdown=(bucket:(r:FillRow)=>string)=>[...grouped(rows,r=>r.venue+'|'+bucket(r))].map(([key,rs])=>({venue:rs[0].venue,bucket:key.split('|')[1],...summarize(rs)}));
  const brier=[...grouped(rows,r=>r.venue).entries(),['combined',rows] as const].flatMap(([venue,rs])=>{
    const paired=rs.filter(r=>r.mid!==null&&(r.outcome===0||r.outcome===10000)),weight=paired.reduce((s,r)=>s+r.qty,0);
    return alphas.map(alpha=>({venue,alpha,fills:paired.length,cts:weight/100,brier:weight?paired.reduce((s,r)=>s+r.qty*(poolLogOdds(r.fair/10000,r.mid!/10000,alpha)-r.outcome!/10000)**2,0)/weight:null,linear_brier:weight?paired.reduce((s,r)=>s+r.qty*((alpha*r.fair+(1-alpha)*r.mid!-r.outcome!)/10000)**2,0)/weight:null}));
  });
  return {markets,expiry:breakdown(r=>expiryBucket(r.secondsToExpiry)),age:breakdown(r=>ageBucket(r.quoteAgeMs)),brier,latency:latencySummary(paths)};
}
if(process.argv[1]&&import.meta.url===pathToFileURL(process.argv[1]).href){
  const args=process.argv.slice(2),paper=args.includes('--paper'),sources=args.filter(x=>x!=='--paper');
  const paths=(sources.length?sources:[process.env.DATA_DIR??'data']).filter(existsSync).flatMap(p=>statSync(p).isDirectory()?readdirSync(p).filter(f=>/^live-.*\.db$/.test(f)||paper&&/^(stream-paper-|paper-).*\.db$/.test(f)).sort().map(f=>join(p,f)):[p]);
  if(!paths.length)console.log('No matching databases found.');else{
    const r=audit(paths);console.log('Settlement PnL net of fees, ROI on gross entry collateral; unresolved/unknown-fee fills excluded from PnL.');console.table(r.markets);
    console.log('Seconds to expiry');console.table(r.expiry);console.log('Quote age');console.table(r.age);
    console.log('Contract-weighted paired settled Brier sweep (log-odds pooling; linear_brier retains the historical comparison)');console.table(r.brier);
    console.log('REST action latency (ms, per HTTP attempt, response headers not private confirmation; quote_tick uses latest valid WS input)');console.table(r.latency);
  }
}
