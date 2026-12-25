import {existsSync,readdirSync,statSync} from 'node:fs';
import {join} from 'node:path';
import {pathToFileURL} from 'node:url';
import {readTrendFills,type FillRow} from './trends.js';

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
export function audit(paths:readonly string[]){
  const rows=paths.flatMap(readTrendFills),markets=[...grouped(rows,r=>r.venue+':'+r.market)].map(([,rs])=>({venue:rs[0].venue,market:rs[0].market,...summarize(rs)}));
  const breakdown=(bucket:(r:FillRow)=>string)=>[...grouped(rows,r=>r.venue+'|'+bucket(r))].map(([key,rs])=>({venue:rs[0].venue,bucket:key.split('|')[1],...summarize(rs)}));
  const brier=[...grouped(rows,r=>r.venue).entries(),['combined',rows] as const].flatMap(([venue,rs])=>{
    const paired=rs.filter(r=>r.mid!==null&&(r.outcome===0||r.outcome===10000)),weight=paired.reduce((s,r)=>s+r.qty,0);
    return alphas.map(alpha=>({venue,alpha,fills:paired.length,cts:weight/100,brier:weight?paired.reduce((s,r)=>s+r.qty*((alpha*r.fair+(1-alpha)*r.mid!-r.outcome!)/10000)**2,0)/weight:null}));
  });
  return {markets,expiry:breakdown(r=>expiryBucket(r.secondsToExpiry)),age:breakdown(r=>ageBucket(r.quoteAgeMs)),brier};
}
if(process.argv[1]&&import.meta.url===pathToFileURL(process.argv[1]).href){
  const args=process.argv.slice(2),paper=args.includes('--paper'),sources=args.filter(x=>x!=='--paper');
  const paths=(sources.length?sources:[process.env.DATA_DIR??'data']).filter(existsSync).flatMap(p=>statSync(p).isDirectory()?readdirSync(p).filter(f=>/^live-.*\.db$/.test(f)||paper&&/^(stream-paper-|paper-).*\.db$/.test(f)).sort().map(f=>join(p,f)):[p]);
  if(!paths.length)console.log('No matching databases found.');else{
    const r=audit(paths);console.log('Settlement PnL net of fees, ROI on gross entry collateral; unresolved/unknown-fee fills excluded from PnL.');console.table(r.markets);
    console.log('Seconds to expiry');console.table(r.expiry);console.log('Quote age');console.table(r.age);
    console.log('Contract-weighted paired settled Brier sweep (alpha=0 midpoint, alpha=1 raw model)');console.table(r.brier);
  }
}
