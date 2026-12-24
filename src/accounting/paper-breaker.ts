import {DEFAULT_MIN_MARKOUT_FILLS,type BreakerEvent,type Ledger,type RunConfig,type ScopeSnapshot} from "./ledger.js";
import type {CanonicalContract,Venue} from "../core/types.js";
import type {MarketProfile} from "../config/profiles.js";
import {paperSettings,type PaperSettings} from '../config/paper.js';
import {log} from "../core/logger.js";

export type BreakerMode="observe"|"halt";
export type RunMode=RunConfig["mode"];
export function paperBreakerMode(mode:RunMode,env:NodeJS.ProcessEnv=process.env):BreakerMode{
  // Do not even validate the flag for a live or replay run.
  if(mode!=="paper")return "halt";
  const value=env.PAPER_BREAKER_MODE??"halt";
  if(value!=="observe"&&value!=="halt")throw new Error("PAPER_BREAKER_MODE must be observe or halt");
  return value;
}
export function startupConfig(mode:RunMode,profile:MarketProfile,breakerMode:BreakerMode,startedAtMs=Date.now(),paper:PaperSettings|undefined=paperSettings(mode,{})):RunConfig{
  return {startedAtMs,mode,profile:profile.id,kalshiKVolInt:profile.kVolInt?.kalshi??100,kalshiToxBufferInt:profile.toxBufferInt?.kalshi??0,
    polyKVolInt:profile.kVolInt?.["polymarket-us"]??100,polyToxBufferInt:profile.toxBufferInt?.["polymarket-us"]??0,paperBreakerMode:mode==="paper"?breakerMode:"halt",
    ...(mode!=='live'&&paper?{paperFillModel:paper.fillModel,paperPlaceLatencyMs:paper.placeLatencyMs,paperCancelLatencyMs:paper.cancelLatencyMs,paperTrackBankroll:paper.trackBankroll,paperHardExpiryCutoff:paper.hardExpiryCutoff,quoteCancelLeadMs:paper.quoteCancelLeadMs,polyQuoteCancelLeadMs:paper.polyQuoteCancelLeadMs??paper.quoteCancelLeadMs,gammaProtectWings:paper.gammaProtectWings}:{})};
}
const OBSERVATION_INTERVAL_MS=5000, WORSEN_INTERVAL_MS=30000, WORSEN_MICROS=1_000_000n;
const VENUES=["kalshi","polymarket-us"] as const;
type Scope=Pick<BreakerEvent,"scope"|"venue"|"marketId"|"windowStartMs"|"windowEndMs">;
interface NegativeState{armed:boolean;lastEdge:bigint;lastLoggedAt:number}
function aggregate(snapshots:ScopeSnapshot[]):ScopeSnapshot{
  const pnl={spread_pnl:0n,markout_5s:0n,markout_30s:0n,inventory_pnl:0n,fees_pnl:0n,unexplained_pnl:0n};
  let fillCount=0,matureFillCount=0;
  for(const s of snapshots){for(const k of Object.keys(pnl) as (keyof typeof pnl)[])pnl[k]+=s.pnl[k];fillCount+=s.fillCount;matureFillCount+=s.matureFillCount;}
  return {pnl,fillCount,matureFillCount};
}
const key=(venue:Venue,market:string)=>venue+":"+market;
/** This policy is constructed only by the streaming paper runtime. Live OMS reconciliation never uses it. */
export class PaperBreaker{
  private readonly negative=new Map<string,NegativeState>();
  private integrityLogged=false;
  private lastEvaluatedAt=-Infinity;
  constructor(private readonly ledger:Ledger,readonly mode:BreakerMode,private readonly report:(e:BreakerEvent)=>void=e=>log("Paper breaker event",JSON.parse(JSON.stringify(e,(_,v)=>typeof v==="bigint"?String(v):v)))){}
  private emit(scope:Scope,snapshot:ScopeSnapshot,now:number,transition:BreakerEvent["transition"],wouldHalt:boolean,reason:string){
    const e:BreakerEvent={...scope,snapshot,atMs:now,secondsToExpiry:scope.windowEndMs===undefined?undefined:(scope.windowEndMs-now)/1000,transition,wouldHalt,breakerMode:this.mode,reason};
    this.ledger.recordBreakerEvent(e);this.report(e);
  }
  private scopeState(id:string,scope:Scope,s:ScopeSnapshot,now:number){
    const edge=s.pnl.spread_pnl+s.pnl.markout_30s,armed=edge<0n&&s.matureFillCount>=DEFAULT_MIN_MARKOUT_FILLS;
    const prev=this.negative.get(id);
    if(edge>=0n){
      if(prev)this.emit(scope,s,now,"recovered",false,"spread plus 30s markout recovered to nonnegative");
      this.negative.delete(id);return false;
    }
    const reason=armed?"negative spread plus 30s markout":"negative spread plus 30s markout (below mature sample minimum)";
    let transition:BreakerEvent["transition"]|undefined;
    if(!prev)transition="entered_negative";
    else if(armed!==prev.armed)transition=armed?"breaker_armed":"breaker_disarmed";
    else if(prev.lastEdge-edge>=WORSEN_MICROS&&now-prev.lastLoggedAt>=WORSEN_INTERVAL_MS)transition="worsened";
    if(transition){this.emit(scope,s,now,transition,armed,reason);this.negative.set(id,{armed,lastEdge:edge,lastLoggedAt:now});}
    return armed;
  }
  // Called before every paper quote cycle, independently of the slower edge observation.
  checkIntegrity(now:number,halt:(reason:string)=>void):boolean{
    const unexplained=this.ledger.unexplainedPnl();
    if(unexplained===0n){this.integrityLogged=false;return false;}
    const reason="paper accounting circuit breaker: unexplained PnL";
    if(!this.integrityLogged){
      const snapshot=this.ledger.scopeSnapshot(Math.max(0,now-3600000));
      snapshot.pnl.unexplained_pnl=unexplained;
      this.emit({scope:"combined"},snapshot,now,"integrity_halt",true,"unexplained PnL (nonzero cumulative balance)");
      this.integrityLogged=true;
    }
    halt(reason);return true;
  }
  /** Combined/venue use a rolling hour. Market/window scopes use whole-market lifetime data. */
  evaluate(now:number,contracts:readonly CanonicalContract[],halt:(reason:string)=>void){
    const integrityHalt=this.checkIntegrity(now,halt);
    if(now-this.lastEvaluatedAt<OBSERVATION_INTERVAL_MS)return;
    this.lastEvaluatedAt=now;
    const since=Math.max(0,now-3600000);
    const currentWindow=(cs:readonly CanonicalContract[])=>{
      const windows=new Map(cs.filter(c=>c.windowStartMs<=now&&now<c.windowEndMs).map(c=>[c.windowStartMs+":"+c.windowEndMs,c]));
      const c=windows.size===1?[...windows.values()][0]:undefined;
      return c?{windowStartMs:c.windowStartMs,windowEndMs:c.windowEndMs}:{};
    };
    const combined=this.scopeState("combined",{scope:"combined",...currentWindow(contracts)},this.ledger.scopeSnapshot(since),now);
    for(const venue of VENUES)this.scopeState("venue:"+venue,{scope:"venue",venue,...currentWindow(contracts.filter(c=>c.venue===venue))},this.ledger.scopeSnapshot(since,{venue}),now);
    const recent=new Set(this.ledger.recentPnlMarkets(since).map(m=>key(m.venue,m.market)));
    const windows=new Map<string,CanonicalContract[]>();
    for(const c of contracts){
      if(c.windowEndMs-c.windowStartMs!==900000)continue;
      const k=c.windowStartMs+":"+c.windowEndMs,cs=windows.get(k)??[];cs.push(c);windows.set(k,cs);
    }
    for(const [id,cs] of windows){
      // A recently updated market brings the entire window back into scope, including its other venue.
      if(!cs.some(c=>recent.has(key(c.venue,c.marketId))))continue;
      const snapshots:ScopeSnapshot[]=[];
      for(const c of cs){
        const s=this.ledger.scopeSnapshot(0,{venue:c.venue,market:c.marketId});snapshots.push(s);
        this.scopeState("market:"+key(c.venue,c.marketId),{scope:"market_window",venue:c.venue,marketId:c.marketId,windowStartMs:c.windowStartMs,windowEndMs:c.windowEndMs},s,now);
      }
      this.scopeState("window:"+id,{scope:"window",windowStartMs:cs[0].windowStartMs,windowEndMs:cs[0].windowEndMs},aggregate(snapshots),now);
    }
    if(!integrityHalt&&combined&&this.mode==="halt")halt("paper accounting circuit breaker: negative spread plus 30s markout");
  }
}
