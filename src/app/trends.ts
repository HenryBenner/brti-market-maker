import {DatabaseSync} from 'node:sqlite';
import {readdirSync,statSync} from 'node:fs';
import {join} from 'node:path';
import {pathToFileURL} from 'node:url';

export type FillRow={venue:string;market:string;side:string;qty:number;price:number;fair:number;mid:number|null;outcome:number|null;fee:number|null;secondsToExpiry:number|null;quoteAgeMs:number|null};
type Aggregate={fills:number;qty:number;fair:number;midQty:number;mid:number;cashQty:number;cash:number;brierQty:number;modelBrier:number;midBrier:number};
const empty=():Aggregate=>({fills:0,qty:0,fair:0,midQty:0,mid:0,cashQty:0,cash:0,brierQty:0,modelBrier:0,midBrier:0});
const bucket=(gap:number)=>gap<200?'0-2c':gap<500?'2-5c':gap<1000?'5-10c':'10c+';
function accumulate(a:Aggregate,r:FillRow){
  const d=r.side==='BID'?1:-1,q=r.qty;a.fills++;a.qty+=q;a.fair+=d*(r.fair-r.price)*q;
  if(r.mid!==null){a.midQty+=q;a.mid+=d*(r.mid-r.price)*q;}
  if(r.outcome===0||r.outcome===10000){
    if(r.fee!==null){a.cashQty+=q;a.cash+=d*(r.outcome-r.price)*q+r.fee;}
    if(r.mid!==null){a.brierQty+=q;a.modelBrier+=q*((r.fair-r.outcome)/10000)**2;a.midBrier+=q*((r.mid-r.outcome)/10000)**2;}
  }
}
function result(a:Aggregate){
  const div=(x:number,q:number,scale=1)=>q?+(x/q/scale).toFixed(4):null;
  return {Fills:a.fills,Cts:a.qty/100,'SpFair/ct':div(a.fair,a.qty,100),'SpMid/ct':div(a.mid,a.midQty,100),'Cash/ct':div(a.cash,a.cashQty,100),ModelBrier:div(a.modelBrier,a.brierQty),MidBrier:div(a.midBrier,a.brierQty),Winner:!a.brierQty?'n/a':Math.abs(a.modelBrier-a.midBrier)<1e-10?'tie':a.modelBrier<a.midBrier?'Model':'Mid'};
}
export function readTrendFills(path:string):FillRow[]{
  // Never open Ledger here: its constructor migrates SQLite, whereas trends is read-only.
  const db=new DatabaseSync(path,{readOnly:true});
  try{
    const cols=new Set(db.prepare('PRAGMA table_info(fills)').all().map(x=>String(x.name)));
    const tables=new Set(db.prepare("SELECT name FROM sqlite_master WHERE type='table'").all().map(x=>String(x.name)));
    if(!cols.size)throw new Error('missing fills table: '+path);
    const midpoint=cols.has('book_mid')?cols.has('book_bid')&&cols.has('book_ask')?'COALESCE(f.book_mid,(f.book_bid+f.book_ask)/2.0)':'f.book_mid':cols.has('book_bid')&&cols.has('book_ask')?'(f.book_bid+f.book_ask)/2.0':'NULL';
    const fee=tables.has('pnl')?"(SELECT CAST(p.amount AS REAL) FROM pnl p WHERE p.id=f.id||':fee' AND p.bucket='fees_pnl')":'NULL';
    const outcome=tables.has('settled_marks')?'(SELECT s.fair FROM settled_marks s WHERE s.venue=f.venue AND s.market=f.market)':'NULL';
    const expiry=cols.has('seconds_to_expiry')?'f.seconds_to_expiry':cols.has('window_end_ms')?'(f.window_end_ms-f.at_ms)/1000.0':'NULL';
    const age=cols.has('quote_age_ms')?'f.quote_age_ms':'NULL';
    const rows=db.prepare("SELECT f.venue,f.market,f.side,f.qty,f.price,f.fair,"+midpoint+" AS mid,"+outcome+" AS outcome,"+fee+" AS fee,"+expiry+" AS secondsToExpiry,"+age+" AS quoteAgeMs FROM fills f").all() as unknown as FillRow[];
    // Older runs may only have the settlement event. Use it only if it records a binary result.
    if(tables.has('events')){
      const settlements=new Map<string,number>();
      for(const e of db.prepare("SELECT id,payload FROM events WHERE kind='settlement'").all()){try{const x=JSON.parse(String(e.payload));if(typeof x.yes==='boolean')settlements.set(String(e.id),x.yes?10000:0);}catch{/* historical record unavailable */}}
      for(const r of rows)if(r.outcome===null)r.outcome=settlements.get(r.venue+':'+r.market+':settlement')??null;
    }
    return rows;
  }finally{db.close();}
}
export function trends(paths:readonly string[]){
  const venues=new Map<string,Aggregate>(),buckets=new Map<string,Aggregate>();
  for(const path of paths)for(const r of readTrendFills(path)){
    const a=venues.get(r.venue)??empty();accumulate(a,r);venues.set(r.venue,a);
    if(r.mid!==null){const b=bucket(Math.abs(r.fair-r.mid)),key=r.venue+':'+b,g=buckets.get(key)??empty();accumulate(g,r);buckets.set(key,g);}
  }
  return {summary:[...venues].map(([Venue,a])=>({Venue,...result(a)})),buckets:[...venues.keys()].flatMap(Venue=>['0-2c','2-5c','5-10c','10c+'].map(Bucket=>({Venue,Bucket,...result(buckets.get(Venue+':'+Bucket)??empty())})))};
}
function files(args:string[]){
  return (args.length?args:[process.env.DATA_DIR??'data']).flatMap(p=>statSync(p).isDirectory()?readdirSync(p).filter(f=>/^(stream-paper-|paper-).*\.db$/.test(f)).sort().map(f=>join(p,f)):[p]);
}
if(process.argv[1]&&import.meta.url===pathToFileURL(process.argv[1]).href){
  const paths=files(process.argv.slice(2));if(!paths.length){console.log('No paper databases found.');}else{
    const report=trends(paths);console.log('Venue trends (spread and realized cash in cents per contract)');console.table(report.summary);
    console.log('|fair - book_mid| buckets; settled-only Cash, paired settled Brier scores; missing midpoint excluded. Winner = lower Brier.');console.table(report.buckets);
  }
}
