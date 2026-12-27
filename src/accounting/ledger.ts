import {DatabaseSync,type SQLInputValue} from "node:sqlite";
import {mkdirSync} from "node:fs";
import {dirname} from "node:path";
import {notional,price,qty,type PriceInt,type MoneyInt} from "../core/fixed-point.js";
import type {BookSnapshot,CanonicalContract,FillEvent,OrderState,Venue} from "../core/types.js";
import {BufferedWriter} from './buffered-writer.js';
type Bucket="spread_pnl"|"markout_5s"|"markout_30s"|"inventory_pnl"|"fees_pnl"|"unexplained_pnl";
const buckets:Bucket[]=["spread_pnl","markout_5s","markout_30s","inventory_pnl","fees_pnl","unexplained_pnl"];
const safeJson=(x:unknown)=>JSON.stringify(x,(_,v)=>typeof v==="bigint"?v.toString():v);
export const DEFAULT_MIN_MARKOUT_FILLS=30;
export type PnlSummary=Record<Bucket,bigint>;
export interface PnlAttribution{venue?:Venue;market?:string;fillId?:string}
export interface PnlScope{venue?:Venue;market?:string}
export interface ScopeSnapshot{pnl:PnlSummary;fillCount:number;matureFillCount:number}
export interface PricingTelemetry{sigma1s:number;brtiPrice:number;strike:number;tauEff:number;modelDf:number}
export interface FillContext{
  contract?:Pick<CanonicalContract,"windowStartMs"|"windowEndMs">;
  fairAtMs?:number;book?:BookSnapshot;quoteCreatedAtMs?:number;
  pricing?:PricingTelemetry;
}
export interface RunConfig{
  startedAtMs:number;mode:"paper"|"live"|"replay";profile:string;
  kalshiKVolInt:number;kalshiToxBufferInt:number;polyKVolInt:number;polyToxBufferInt:number;paperBreakerMode:"observe"|"halt";
  paperFillModel?:'conservative'|'legacy';paperPlaceLatencyMs?:number;paperCancelLatencyMs?:number;paperTrackBankroll?:boolean;
  paperHardExpiryCutoff?:boolean;quoteCancelLeadMs?:number;polyQuoteCancelLeadMs?:number;gammaProtectWings?:boolean;
}
export interface BreakerEvent{
  atMs:number;scope:"combined"|"venue"|"window"|"market_window";venue?:Venue;marketId?:string;
  windowStartMs?:number;windowEndMs?:number;secondsToExpiry?:number;
  snapshot:ScopeSnapshot;transition:"entered_negative"|"recovered"|"worsened"|"breaker_armed"|"breaker_disarmed"|"integrity_halt";
  wouldHalt:boolean;breakerMode:"observe"|"halt";reason:string;
}
const emptyPnl=():PnlSummary=>Object.fromEntries(buckets.map(k=>[k,0n])) as PnlSummary;
export class Ledger{
  private readonly db:DatabaseSync;
  private readonly writer?:BufferedWriter;
  private closed=false;
  private markedNet=0n;
  constructor(path:string,buffered?:{onError:(e:Error)=>void;intervalMs?:number}){
    if(path!==":memory:")mkdirSync(dirname(path),{recursive:true});
    this.db=new DatabaseSync(path);this.db.exec("PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA busy_timeout=5000;");
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS events(id TEXT PRIMARY KEY,kind TEXT NOT NULL,at_ms INTEGER NOT NULL,payload TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS fills(id TEXT PRIMARY KEY,at_ms INTEGER NOT NULL,venue TEXT NOT NULL,market TEXT NOT NULL,side TEXT NOT NULL,qty INTEGER NOT NULL,price INTEGER NOT NULL,fair INTEGER NOT NULL,volume TEXT NOT NULL);
      CREATE INDEX IF NOT EXISTS fills_market_time ON fills(venue,market,at_ms);
      CREATE TABLE IF NOT EXISTS pnl(id TEXT PRIMARY KEY,at_ms INTEGER NOT NULL,bucket TEXT NOT NULL,amount TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS settled_marks(venue TEXT NOT NULL,market TEXT NOT NULL,fair INTEGER NOT NULL,settled_at INTEGER NOT NULL,PRIMARY KEY(venue,market));
      CREATE TABLE IF NOT EXISTS inventory(venue TEXT NOT NULL,market TEXT NOT NULL,net INTEGER NOT NULL,mark INTEGER NOT NULL,PRIMARY KEY(venue,market));
      CREATE TABLE IF NOT EXISTS run_config(id INTEGER PRIMARY KEY CHECK(id=1),started_at_ms INTEGER NOT NULL,mode TEXT NOT NULL,profile TEXT NOT NULL,kalshi_k_vol_int REAL NOT NULL,kalshi_tox_buffer_int REAL NOT NULL,poly_k_vol_int REAL NOT NULL,poly_tox_buffer_int REAL NOT NULL,paper_breaker_mode TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS breaker_events(
        id INTEGER PRIMARY KEY,at_ms INTEGER NOT NULL,scope TEXT NOT NULL,venue TEXT,market_id TEXT,window_start_ms INTEGER,window_end_ms INTEGER,seconds_to_expiry REAL,
        fill_count INTEGER NOT NULL,mature_fill_count INTEGER NOT NULL,spread_pnl TEXT NOT NULL,markout_5s TEXT NOT NULL,markout_30s TEXT NOT NULL,
        inventory_pnl TEXT NOT NULL,unexplained_pnl TEXT NOT NULL,edge_pnl TEXT NOT NULL,transition TEXT NOT NULL,would_halt INTEGER NOT NULL,breaker_mode TEXT NOT NULL,reason TEXT NOT NULL
      );
    `);
    // Additive migration: never discard historical run data.
    this.transaction(()=>{
      const addColumns=(table:"pnl"|"fills"|"run_config",columns:Record<string,string>)=>{
        const present=new Set(this.db.prepare("PRAGMA table_info("+table+")").all().map(r=>String(r.name)));
        let changed=false;
        for(const [name,type] of Object.entries(columns))if(!present.has(name)){this.db.exec("ALTER TABLE "+table+" ADD COLUMN "+name+" "+type);changed=true;}
        return changed;
      };
      const migrated=addColumns("pnl",{venue:"TEXT",market:"TEXT",fill_id:"TEXT"});
      const fillMigrated=addColumns("fills",{order_id:"TEXT",window_start_ms:"INTEGER",window_end_ms:"INTEGER",seconds_to_expiry:"REAL",fair_at_ms:"INTEGER",fair_age_ms:"INTEGER",book_at_ms:"INTEGER",book_age_ms:"INTEGER",book_bid:"INTEGER",book_ask:"INTEGER",book_mid:"REAL",quote_created_at_ms:"INTEGER",quote_age_ms:"INTEGER",sigma_1s:"REAL",brti_price:"REAL",strike:"REAL",tau_eff:"REAL",model_df:"REAL",venue_fill_ts_ms:"INTEGER",local_recv_ts_ms:"INTEGER",age_clock_anomaly:"INTEGER"});
      // Legacy rows have no reliable receipt clock. Do not backfill one or change at_ms.
      // Sanitize only previously negative diagnostics, retaining an explicit anomaly flag.
      if(fillMigrated)this.db.exec('UPDATE fills SET age_clock_anomaly=1,fair_age_ms=MAX(0,fair_age_ms),book_age_ms=MAX(0,book_age_ms),quote_age_ms=MAX(0,quote_age_ms) WHERE fair_age_ms<0 OR book_age_ms<0 OR quote_age_ms<0');
      addColumns('run_config',{paper_fill_model:'TEXT',paper_place_latency_ms:'INTEGER',paper_cancel_latency_ms:'INTEGER',paper_track_bankroll:'INTEGER',paper_hard_expiry_cutoff:'INTEGER',quote_cancel_lead_ms:'INTEGER',poly_quote_cancel_lead_ms:'INTEGER',gamma_protect_wings:'INTEGER'});
      if(migrated){
        // Only backfill unambiguous exact fill-ID links, never infer an attribution from timestamps.
        this.db.exec(`UPDATE pnl AS p SET venue=f.venue,market=f.market,fill_id=f.id FROM fills AS f
          WHERE f.id=CASE p.bucket WHEN 'spread_pnl' THEN substr(p.id,1,length(p.id)-7)
            WHEN 'fees_pnl' THEN substr(p.id,1,length(p.id)-4)
            WHEN 'markout_5s' THEN substr(p.id,1,length(p.id)-11)
            WHEN 'markout_30s' THEN substr(p.id,1,length(p.id)-12)
            WHEN 'inventory_pnl' THEN CASE WHEN substr(p.id,-9)=':pre-fill' THEN substr(p.id,1,length(p.id)-9) END END
          AND p.id IN(f.id||':spread',f.id||':fee',f.id||':markout_5s',f.id||':markout_30s',f.id||':pre-fill')`);
      }
      this.db.exec("CREATE INDEX IF NOT EXISTS pnl_time ON pnl(at_ms); CREATE INDEX IF NOT EXISTS pnl_market_time ON pnl(venue,market,at_ms); CREATE INDEX IF NOT EXISTS pnl_bucket_time ON pnl(bucket,at_ms); CREATE INDEX IF NOT EXISTS fills_time ON fills(at_ms); CREATE INDEX IF NOT EXISTS fills_venue_time ON fills(venue,at_ms); CREATE INDEX IF NOT EXISTS breaker_events_time ON breaker_events(at_ms);");
    });
    const s=this.summary();this.markedNet=s.spread_pnl+s.inventory_pnl+s.fees_pnl;
    if(buffered){
      // Streaming runs always use a fresh session DB. Never silently discard historical risk state.
      if(path===':memory:'||['events','fills','pnl','inventory','settled_marks','run_config','breaker_events'].some(t=>!!this.db.prepare('SELECT 1 FROM '+t+' LIMIT 1').get())){this.db.close();throw new Error('buffered ledger requires a fresh session database');}
      const schema=this.db.prepare("SELECT sql FROM sqlite_master WHERE sql IS NOT NULL ORDER BY CASE type WHEN 'table' THEN 0 ELSE 1 END").all().map(x=>String(x.sql));
      this.db.close();this.db=new DatabaseSync(':memory:');for(const sql of schema)this.db.exec(sql);
      this.writer=new BufferedWriter(path,buffered.onError,buffered.intervalMs);
    }
  }
  close(){if(this.writer)throw new Error('buffered ledger requires awaited closeBuffered()');this.db.close();}
  async flush(){await this.writer?.flush();}
  async closeBuffered(){if(this.closed)return;this.closed=true;if(!this.writer){this.close();return;}try{await this.writer.close();}finally{this.db.close();}}
  private write(sql:string,...args:SQLInputValue[]){const result=this.db.prepare(sql).run(...args);if(result.changes!==0)this.writer?.write(sql,args);return result;}
  record(id:string,kind:string,atMs:number,payload:unknown){return this.write("INSERT OR IGNORE INTO events VALUES(?,?,?,?)",id,kind,atMs,safeJson(payload)).changes!==0;}
  /** Audit-only events have no bearing on balances, identity, or fill deduplication. */
  recordAudit(id:string,kind:string,atMs:number,payload:unknown){if(this.writer)this.writer.event(id,kind,atMs,payload);else this.record(id,kind,atMs,payload);}
  order(state:OrderState){this.recordAudit(state.contract.venue+":"+state.clientId+":"+state.updatedMs+":"+state.status+":"+state.remaining+":"+state.venueOrderId,"order",state.updatedMs,state);}
  addPnl(id:string,atMs:number,bucket:Bucket,amount:MoneyInt,attribution:PnlAttribution={}){const inserted=this.write("INSERT OR IGNORE INTO pnl(id,at_ms,bucket,amount,venue,market,fill_id) VALUES(?,?,?,?,?,?,?)",id,atMs,bucket,String(amount),attribution.venue??null,attribution.market??null,attribution.fillId??null).changes!==0;if(inserted&&(bucket==="spread_pnl"||bucket==="inventory_pnl"||bucket==="fees_pnl"))this.markedNet+=amount;return inserted;}
  /** Realized plus marked PnL, excluding diagnostic markouts (which would double-count moves). */
  netPnl(){return this.markedNet;}
  recordRunConfig(c:RunConfig){const bool=(v:boolean|undefined)=>v===undefined?null:Number(v);return this.write("INSERT OR IGNORE INTO run_config(id,started_at_ms,mode,profile,kalshi_k_vol_int,kalshi_tox_buffer_int,poly_k_vol_int,poly_tox_buffer_int,paper_breaker_mode,paper_fill_model,paper_place_latency_ms,paper_cancel_latency_ms,paper_track_bankroll,paper_hard_expiry_cutoff,quote_cancel_lead_ms,poly_quote_cancel_lead_ms,gamma_protect_wings) VALUES(1,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",c.startedAtMs,c.mode,c.profile,c.kalshiKVolInt,c.kalshiToxBufferInt,c.polyKVolInt,c.polyToxBufferInt,c.paperBreakerMode,c.paperFillModel??null,c.paperPlaceLatencyMs??null,c.paperCancelLatencyMs??null,bool(c.paperTrackBankroll),bool(c.paperHardExpiryCutoff),c.quoteCancelLeadMs??null,c.polyQuoteCancelLeadMs??null,bool(c.gammaProtectWings)).changes!==0;}
  recordBreakerEvent(e:BreakerEvent){
    const s=e.snapshot,p=s.pnl;
    return this.write("INSERT INTO breaker_events(at_ms,scope,venue,market_id,window_start_ms,window_end_ms,seconds_to_expiry,fill_count,mature_fill_count,spread_pnl,markout_5s,markout_30s,inventory_pnl,unexplained_pnl,edge_pnl,transition,would_halt,breaker_mode,reason) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",e.atMs,e.scope,e.venue??null,e.marketId??null,e.windowStartMs??null,e.windowEndMs??null,e.secondsToExpiry??null,s.fillCount,s.matureFillCount,String(p.spread_pnl),String(p.markout_5s),String(p.markout_30s),String(p.inventory_pnl),String(p.unexplained_pnl),String(p.spread_pnl+p.markout_30s),e.transition,Number(e.wouldHalt),e.breakerMode,e.reason);
  }
  transaction<T>(fn:()=>T):T{const before=this.markedNet,pending=this.writer?.length;this.db.exec("BEGIN IMMEDIATE");try{const r=fn();this.db.exec("COMMIT");return r;}catch(e){this.markedNet=before;if(pending!==undefined)this.writer!.truncate(pending);this.db.exec("ROLLBACK");throw e;}}
  recordFill(f:FillEvent,fair:PriceInt,context:FillContext={}):boolean{
    if(f.qty<=0)throw new Error("invalid execution quantity");
    const id=f.venue+":"+f.fillId;
    return this.transaction(()=>{
      const b=context.book?.venue===f.venue&&context.book?.marketId===f.marketId?context.book:undefined;
      const bid=b?.bids[0]?.price,ask=b?.asks[0]?.price,end=context.contract?.windowEndMs;
      // Historical/simulated fills use their event clock when no live receipt exists.
      // at_ms and PnL/markout clocks retain their legacy exchange-time semantics.
      const venueTs=f.venueFillTsMs??f.atMs,recvTs=f.localRecvTsMs??f.atMs;
      if(!Number.isSafeInteger(venueTs)||venueTs<0||!Number.isSafeInteger(recvTs)||recvTs<0)throw new Error("invalid fill timestamp");
      let anomaly=venueTs>recvTs;
      const age=(at:number|undefined)=>{
        if(at===undefined)return null;
        if(!Number.isFinite(at)||at<0){anomaly=true;return null;}
        if(recvTs<at){anomaly=true;return 0;}
        return Math.floor(recvTs-at);
      };
      const fairAge=age(context.fairAtMs),bookAge=age(b?.atMs),quoteAge=age(context.quoteCreatedAtMs);
      if(!this.record(id,"fill",f.atMs,{...f,venueFillTsMs:venueTs,localRecvTsMs:recvTs,age_clock_anomaly:anomaly,fair,book_mid:bid===undefined||ask===undefined?null:(bid+ask)/2}))return false;
      const model=context.pricing;
      this.write("INSERT INTO fills(id,at_ms,venue,market,side,qty,price,fair,volume,order_id,window_start_ms,window_end_ms,seconds_to_expiry,fair_at_ms,fair_age_ms,book_at_ms,book_age_ms,book_bid,book_ask,book_mid,quote_created_at_ms,quote_age_ms,sigma_1s,brti_price,strike,tau_eff,model_df,venue_fill_ts_ms,local_recv_ts_ms,age_clock_anomaly) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",id,f.atMs,f.venue,f.marketId,f.side,f.qty,f.price,fair,String(notional(f.price,f.qty)),f.orderId,context.contract?.windowStartMs??null,end??null,end===undefined?null:(end-f.atMs)/1000,context.fairAtMs??null,fairAge,b?.atMs??null,bookAge,bid??null,ask??null,bid===undefined||ask===undefined?null:(bid+ask)/2,context.quoteCreatedAtMs??null,quoteAge,model?.sigma1s??null,model?.brtiPrice??null,model?.strike??null,model?.tauEff??null,model?.modelDf??null,venueTs,recvTs,Number(anomaly));
      const direction=f.side==="BID"?1n:-1n;
      const attribution={venue:f.venue,market:f.marketId,fillId:id};
      this.addPnl(id+":spread",f.atMs,"spread_pnl",direction*BigInt(fair-f.price)*BigInt(f.qty),attribution);
      this.addPnl(id+":fee",f.atMs,"fees_pnl",-f.fee,attribution);
      this.mark(f.venue,f.marketId,fair,f.atMs,id+":pre-fill",id);
      const position=this.position(f.venue,f.marketId);
      this.write("INSERT INTO inventory VALUES(?,?,?,?) ON CONFLICT(venue,market) DO UPDATE SET net=excluded.net,mark=excluded.mark",f.venue,f.marketId,(position?.net??0)+Number(direction)*f.qty,fair);
      return true;
    });
  }
  private position(venue:Venue,market:string){return this.db.prepare("SELECT net,mark FROM inventory WHERE venue=? AND market=?").get(venue,market) as {net:number;mark:number}|undefined;}
  positions(){return this.db.prepare("SELECT venue,market,net,mark FROM inventory").all() as unknown as {venue:Venue;market:string;net:number;mark:number}[];}
  mark(venue:Venue,market:string,fair:PriceInt,now:number,id:string,fillId?:string){
    const p=this.position(venue,market);if(!p)return;
    if(this.addPnl(id,now,"inventory_pnl",BigInt(p.net)*BigInt(fair-p.mark),{venue,market,fillId}))this.write("UPDATE inventory SET mark=? WHERE venue=? AND market=?",fair,venue,market);
  }
  markout(venue:Venue,market:string,fair:PriceInt,now:number){
    const fills=this.db.prepare("SELECT * FROM fills f WHERE venue=? AND market=? AND at_ms<=? AND (NOT EXISTS (SELECT 1 FROM pnl WHERE id=f.id||':markout_5s') OR NOT EXISTS (SELECT 1 FROM pnl WHERE id=f.id||':markout_30s'))").all(venue,market,now-5000) as unknown as {id:string;at_ms:number;side:string;fair:number;qty:number}[];
    for(const f of fills)for(const [delay,bucket] of [[5000,"markout_5s"],[30000,"markout_30s"]] as const){
      if(now-f.at_ms>=delay)this.addPnl(f.id+":"+bucket,now,bucket,(f.side==="BID"?1n:-1n)*BigInt(fair-f.fair)*BigInt(f.qty),{venue,market,fillId:f.id});
    }
  }
  markoutSettled(now:number){const marks=this.db.prepare("SELECT * FROM settled_marks WHERE settled_at<=? AND EXISTS (SELECT 1 FROM fills f WHERE f.venue=settled_marks.venue AND f.market=settled_marks.market AND (NOT EXISTS (SELECT 1 FROM pnl WHERE id=f.id||':markout_5s') OR NOT EXISTS (SELECT 1 FROM pnl WHERE id=f.id||':markout_30s')))").all(now) as unknown as {venue:Venue;market:string;fair:number}[];for(const m of marks)this.markout(m.venue,m.market,price(m.fair),now);}
  /** Gross binary payout minus actual execution cost and fees, independent of model marks. */
  settlementPnl(venue:Venue,market:string,yes:boolean):MoneyInt{
    const rows=this.db.prepare("SELECT f.side,f.price,f.qty,p.amount AS fee_pnl FROM fills f LEFT JOIN pnl p ON p.id=f.id||':fee' WHERE f.venue=? AND f.market=?").all(venue,market) as unknown as {side:string;price:number;qty:number;fee_pnl:string|null}[];
    return rows.reduce((sum,f)=>sum+BigInt((f.side==='BID')===yes?10000:0)*BigInt(f.qty)-BigInt(f.side==='BID'?f.price:10000-f.price)*BigInt(f.qty)+BigInt(f.fee_pnl??'0'),0n);
  }
  settle(venue:Venue,market:string,yes:boolean,now:number){this.transaction(()=>{const id=venue+":"+market+":settlement";if(!this.record(id,"settlement",now,{yes}))return;this.mark(venue,market,price(yes?10000:0),now,id+":mark");this.markout(venue,market,price(yes?10000:0),now);this.write("INSERT OR IGNORE INTO settled_marks VALUES(?,?,?,?)",venue,market,yes?10000:0,now);this.write("DELETE FROM inventory WHERE venue=? AND market=?",venue,market);});}
  funding(id:string,venue:Venue,amount:MoneyInt,now:number){this.record(id,"funding",now,{venue,amount});}
  reconcile(id:string,actualEquityChangeNetFunding:MoneyInt,since:number,now:number){const s=this.summary(since);const expected=s.spread_pnl+s.inventory_pnl+s.fees_pnl;const delta=actualEquityChangeNetFunding-expected;this.addPnl(id,now,"unexplained_pnl",delta);return delta;}
  private scopeWhere(scope:PnlScope,alias=""){
    const where:string[]=[],params:string[]=[];
    if(scope.venue!==undefined){where.push(alias+"venue=?");params.push(scope.venue);}
    if(scope.market!==undefined){where.push(alias+"market=?");params.push(scope.market);}
    return {sql:where.length?" AND "+where.join(" AND "):"",params};
  }
  summary(since=0,scope:PnlScope={}){
    const out=emptyPnl(),filter=this.scopeWhere(scope);
    for(const row of this.db.prepare("SELECT bucket,amount FROM pnl WHERE at_ms>=?"+filter.sql).all(since,...filter.params)){out[row.bucket as Bucket]+=BigInt(String(row.amount));}return out;
  }
  unexplainedPnl(){return this.db.prepare("SELECT amount FROM pnl WHERE bucket='unexplained_pnl'").all().reduce((sum,row)=>sum+BigInt(String(row.amount)),0n);}
  scopeSnapshot(since:number,scope:PnlScope={}):ScopeSnapshot{
    const filter=this.scopeWhere(scope),row=this.db.prepare("SELECT COUNT(*) AS count FROM fills WHERE at_ms>=?"+filter.sql).get(since,...filter.params) as {count:number};
    return {pnl:this.summary(since,scope),fillCount:row.count,matureFillCount:this.markoutSampleSize(since,scope)};
  }
  recentPnlMarkets(since:number){return this.db.prepare("SELECT DISTINCT venue,market FROM pnl WHERE at_ms>=? AND venue IS NOT NULL AND market IS NOT NULL").all(since) as unknown as {venue:Venue;market:string}[];}
  rollingVolume(since:number){return this.db.prepare("SELECT volume FROM fills WHERE at_ms>=?").all(since).reduce((n,r)=>n+BigInt(String(r.volume)),0n);}
  markoutSampleSize(since:number,scope:PnlScope={}){
    const filter=this.scopeWhere(scope,"f.");
    const {count}=this.db.prepare("SELECT COUNT(*) AS count FROM fills f JOIN pnl p ON p.id=f.id||':markout_30s' AND p.bucket='markout_30s' WHERE f.at_ms>=? AND p.at_ms>=?"+filter.sql).get(since,since,...filter.params) as {count:number};
    return count;
  }
  integrityBreaker(since:number,threshold=5_000_000n){
    const s=this.summary(since),volume=this.rollingVolume(since),unexplained=s.unexplained_pnl<0n?-s.unexplained_pnl:s.unexplained_pnl;
    return unexplained>threshold||(volume>0n&&unexplained*100n>volume*2n)?["unexplained PnL"]:[];
  }
  /** After a cooldown, exclude late markouts belonging to the paused window's fills. */
  adverseSelectionSnapshot(since:number,resetAt?:number):ScopeSnapshot{
    if(resetAt===undefined)return this.scopeSnapshot(since);
    const start=Math.max(since,resetAt),snapshot=this.scopeSnapshot(start);
    for(const bucket of ["spread_pnl","markout_5s","markout_30s"] as const)snapshot.pnl[bucket]=0n;
    const cohort="(f.at_ms>=? AND (f.window_end_ms IS NULL OR f.window_end_ms>?))";
    for(const row of this.db.prepare("SELECT p.bucket,p.amount FROM pnl p LEFT JOIN fills f ON f.id=p.fill_id WHERE p.at_ms>=? AND p.bucket IN ('spread_pnl','markout_5s','markout_30s') AND (f.id IS NULL OR "+cohort+")").all(start,start,resetAt))snapshot.pnl[row.bucket as Bucket]+=BigInt(String(row.amount));
    snapshot.fillCount=Number(this.db.prepare("SELECT COUNT(*) AS count FROM fills f WHERE "+cohort).get(start,resetAt)!.count);
    snapshot.matureFillCount=Number(this.db.prepare("SELECT COUNT(*) AS count FROM fills f JOIN pnl p ON p.id=f.id||':markout_30s' AND p.bucket='markout_30s' WHERE p.at_ms>=? AND "+cohort).get(start,start,resetAt)!.count);
    return snapshot;
  }
  circuitBreaker(since:number,threshold=5_000_000n,minMarkoutFills=DEFAULT_MIN_MARKOUT_FILLS){
    const s=this.summary(since),reasons=this.integrityBreaker(since,threshold);
    if(s.spread_pnl+s.markout_30s<0n){
      // Only distinct fills inside the rolling window with a recorded 30s markout qualify.
      if(this.markoutSampleSize(since)>=minMarkoutFills)reasons.push("negative spread plus 30s markout");
    }
    return reasons;
  }
}
