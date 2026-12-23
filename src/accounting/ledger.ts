import {DatabaseSync} from "node:sqlite";
import {mkdirSync} from "node:fs";
import {dirname} from "node:path";
import {notional,price,qty,type PriceInt,type MoneyInt} from "../core/fixed-point.js";
import type {FillEvent,OrderState,Venue} from "../core/types.js";
type Bucket="spread_pnl"|"markout_5s"|"markout_30s"|"inventory_pnl"|"fees_pnl"|"unexplained_pnl";
const buckets:Bucket[]=["spread_pnl","markout_5s","markout_30s","inventory_pnl","fees_pnl","unexplained_pnl"];
const safeJson=(x:unknown)=>JSON.stringify(x,(_,v)=>typeof v==="bigint"?v.toString():v);
export const DEFAULT_MIN_MARKOUT_FILLS=30;
export class Ledger{
  private readonly db:DatabaseSync;
  constructor(path:string){
    if(path!==":memory:")mkdirSync(dirname(path),{recursive:true});
    this.db=new DatabaseSync(path);this.db.exec("PRAGMA journal_mode=WAL; PRAGMA busy_timeout=5000;");
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS events(id TEXT PRIMARY KEY,kind TEXT NOT NULL,at_ms INTEGER NOT NULL,payload TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS fills(id TEXT PRIMARY KEY,at_ms INTEGER NOT NULL,venue TEXT NOT NULL,market TEXT NOT NULL,side TEXT NOT NULL,qty INTEGER NOT NULL,price INTEGER NOT NULL,fair INTEGER NOT NULL,volume TEXT NOT NULL);
      CREATE INDEX IF NOT EXISTS fills_market_time ON fills(venue,market,at_ms);
      CREATE TABLE IF NOT EXISTS pnl(id TEXT PRIMARY KEY,at_ms INTEGER NOT NULL,bucket TEXT NOT NULL,amount TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS settled_marks(venue TEXT NOT NULL,market TEXT NOT NULL,fair INTEGER NOT NULL,settled_at INTEGER NOT NULL,PRIMARY KEY(venue,market));
      CREATE TABLE IF NOT EXISTS inventory(venue TEXT NOT NULL,market TEXT NOT NULL,net INTEGER NOT NULL,mark INTEGER NOT NULL,PRIMARY KEY(venue,market));
    `);
  }
  close(){this.db.close();}
  record(id:string,kind:string,atMs:number,payload:unknown){return this.db.prepare("INSERT OR IGNORE INTO events VALUES(?,?,?,?)").run(id,kind,atMs,safeJson(payload)).changes!==0;}
  order(state:OrderState){this.record(state.contract.venue+":"+state.clientId+":"+state.updatedMs+":"+state.status+":"+state.remaining+":"+state.venueOrderId,"order",state.updatedMs,state);}
  addPnl(id:string,atMs:number,bucket:Bucket,amount:MoneyInt){return this.db.prepare("INSERT OR IGNORE INTO pnl VALUES(?,?,?,?)").run(id,atMs,bucket,String(amount)).changes!==0;}
  transaction<T>(fn:()=>T):T{this.db.exec("BEGIN IMMEDIATE");try{const r=fn();this.db.exec("COMMIT");return r;}catch(e){this.db.exec("ROLLBACK");throw e;}}
  recordFill(f:FillEvent,fair:PriceInt):boolean{
    if(f.qty<=0)throw new Error("invalid execution quantity");
    const id=f.venue+":"+f.fillId;
    return this.transaction(()=>{
      if(!this.record(id,"fill",f.atMs,f))return false;
      this.db.prepare("INSERT INTO fills VALUES(?,?,?,?,?,?,?,?,?)").run(id,f.atMs,f.venue,f.marketId,f.side,f.qty,f.price,fair,String(notional(f.price,f.qty)));
      const direction=f.side==="BID"?1n:-1n;
      this.addPnl(id+":spread",f.atMs,"spread_pnl",direction*BigInt(fair-f.price)*BigInt(f.qty));
      this.addPnl(id+":fee",f.atMs,"fees_pnl",-f.fee);
      this.mark(f.venue,f.marketId,fair,f.atMs,id+":pre-fill");
      const position=this.position(f.venue,f.marketId);
      this.db.prepare("INSERT INTO inventory VALUES(?,?,?,?) ON CONFLICT(venue,market) DO UPDATE SET net=excluded.net,mark=excluded.mark").run(f.venue,f.marketId,(position?.net??0)+Number(direction)*f.qty,fair);
      return true;
    });
  }
  private position(venue:Venue,market:string){return this.db.prepare("SELECT net,mark FROM inventory WHERE venue=? AND market=?").get(venue,market) as {net:number;mark:number}|undefined;}
  positions(){return this.db.prepare("SELECT venue,market,net,mark FROM inventory").all() as unknown as {venue:Venue;market:string;net:number;mark:number}[];}
  mark(venue:Venue,market:string,fair:PriceInt,now:number,id:string){
    const p=this.position(venue,market);if(!p)return;
    if(this.addPnl(id,now,"inventory_pnl",BigInt(p.net)*BigInt(fair-p.mark)))this.db.prepare("UPDATE inventory SET mark=? WHERE venue=? AND market=?").run(fair,venue,market);
  }
  markout(venue:Venue,market:string,fair:PriceInt,now:number){
    const fills=this.db.prepare("SELECT * FROM fills f WHERE venue=? AND market=? AND at_ms<=? AND (NOT EXISTS (SELECT 1 FROM pnl WHERE id=f.id||':markout_5s') OR NOT EXISTS (SELECT 1 FROM pnl WHERE id=f.id||':markout_30s'))").all(venue,market,now-5000) as unknown as {id:string;at_ms:number;side:string;fair:number;qty:number}[];
    for(const f of fills)for(const [delay,bucket] of [[5000,"markout_5s"],[30000,"markout_30s"]] as const){
      if(now-f.at_ms>=delay)this.addPnl(f.id+":"+bucket,now,bucket,(f.side==="BID"?1n:-1n)*BigInt(fair-f.fair)*BigInt(f.qty));
    }
  }
  markoutSettled(now:number){const marks=this.db.prepare("SELECT * FROM settled_marks WHERE settled_at<=? AND EXISTS (SELECT 1 FROM fills f WHERE f.venue=settled_marks.venue AND f.market=settled_marks.market AND (NOT EXISTS (SELECT 1 FROM pnl WHERE id=f.id||':markout_5s') OR NOT EXISTS (SELECT 1 FROM pnl WHERE id=f.id||':markout_30s')))").all(now) as unknown as {venue:Venue;market:string;fair:number}[];for(const m of marks)this.markout(m.venue,m.market,price(m.fair),now);}
  settle(venue:Venue,market:string,yes:boolean,now:number){this.transaction(()=>{const id=venue+":"+market+":settlement";if(!this.record(id,"settlement",now,{yes}))return;this.mark(venue,market,price(yes?10000:0),now,id+":mark");this.markout(venue,market,price(yes?10000:0),now);this.db.prepare("INSERT OR IGNORE INTO settled_marks VALUES(?,?,?,?)").run(venue,market,yes?10000:0,now);this.db.prepare("DELETE FROM inventory WHERE venue=? AND market=?").run(venue,market);});}
  funding(id:string,venue:Venue,amount:MoneyInt,now:number){this.record(id,"funding",now,{venue,amount});}
  reconcile(id:string,actualEquityChangeNetFunding:MoneyInt,since:number,now:number){const s=this.summary(since);const expected=s.spread_pnl+s.inventory_pnl+s.fees_pnl;const delta=actualEquityChangeNetFunding-expected;this.addPnl(id,now,"unexplained_pnl",delta);return delta;}
  summary(since=0){
    const out=Object.fromEntries(buckets.map(k=>[k,0n])) as Record<Bucket,bigint>;
    for(const row of this.db.prepare("SELECT bucket,amount FROM pnl WHERE at_ms>=?").all(since)){out[row.bucket as Bucket]+=BigInt(String(row.amount));}return out;
  }
  rollingVolume(since:number){return this.db.prepare("SELECT volume FROM fills WHERE at_ms>=?").all(since).reduce((n,r)=>n+BigInt(String(r.volume)),0n);}
  markoutSampleSize(since:number){
    const {count}=this.db.prepare("SELECT COUNT(*) AS count FROM fills f JOIN pnl p ON p.id=f.id||':markout_30s' AND p.bucket='markout_30s' WHERE f.at_ms>=? AND p.at_ms>=?").get(since,since) as {count:number};
    return count;
  }
  circuitBreaker(since:number,threshold=5_000_000n,minMarkoutFills=DEFAULT_MIN_MARKOUT_FILLS){
    const s=this.summary(since),volume=this.rollingVolume(since),unexplained=s.unexplained_pnl<0n?-s.unexplained_pnl:s.unexplained_pnl;
    const reasons:string[]=[];if(unexplained>threshold||(volume>0n&&unexplained*100n>volume*2n))reasons.push("unexplained PnL");
    if(s.spread_pnl+s.markout_30s<0n){
      // Only distinct fills inside the rolling window with a recorded 30s markout qualify.
      if(this.markoutSampleSize(since)>=minMarkoutFills)reasons.push("negative spread plus 30s markout");
    }
    return reasons;
  }
}
