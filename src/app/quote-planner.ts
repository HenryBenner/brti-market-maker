import type {MarketProfile} from '../config/profiles.js';
import {price,type QtyInt} from '../core/fixed-point.js';
import type {BinaryQuoteTelemetry,BookSnapshot,CanonicalContract,Quote,Side,Venue} from '../core/types.js';
import {OracleState,type BrtiTick,type SpotTick} from '../pricing/brti-oracle-feed.js';
import {aggressorSources,type AggressorSource,type SpotTrade} from '../pricing/aggressor-flow.js';
import {digitalQuoteMark} from '../pricing/binary-volatility.js';
import {RollingCreateErrorRate} from '../risk/binary-quote-defense.js';
import type {RestActionLatency} from '../core/action-latency.js';
import {FlowZScore} from '../risk/toxicity-guard.js';
import {RollingUsdOfi} from '../risk/usd-ofi.js';
import {CrossVenueMM} from '../strategy/cross-venue-mm.js';
import {StructuralLadderQuoter,structuralSurface} from '../strategy/structural-ladder-quoter.js';
import {marketKey,type IQuotingStrategy} from '../strategy/interface.js';
import type {PricingTelemetry} from '../accounting/ledger.js';

/** Fair marks, fresh-book gating and per-contract toxicity cooldowns shared by streaming runtimes. */
export class QuotePlanner{
  readonly oracle=new OracleState();readonly books=new Map<string,BookSnapshot>();
  readonly usdOfi:RollingUsdOfi;
  private readonly flow=new Map<AggressorSource,FlowZScore>();private readonly tradeSeen=new Map<string,number>();
  private readonly depletion=new Map<string,number>();private readonly marks=new Map<string,{at:number;probability:number}[]>();private readonly blocked=new Map<string,number>();
  private readonly strategy:IQuotingStrategy;
  private readonly createRate=new RollingCreateErrorRate();
  private binaryMarkets=new Map<string,BinaryQuoteTelemetry>();
  observeRestAction(event:RestActionLatency){this.createRate.observe(event);}
  get binaryQuoteDiagnostics(){
    return {enabled:this.profile.strategy?.dynamicBinaryQuoting?.enabled===true,...this.createRate.diagnostics,
      markets:[...this.binaryMarkets].map(([market,d])=>({market,...d}))};
  }
  constructor(readonly profile:MarketProfile,readonly sources:readonly AggressorSource[]=aggressorSources()){this.usdOfi=new RollingUsdOfi(profile.strategy?.aggressorOfiWindowMs??1000);for(const source of sources)this.flow.set(source,new FlowZScore());this.strategy=profile.kinds.includes('UP_DOWN')?new CrossVenueMM():new StructuralLadderQuoter();}
  brti(t:BrtiTick){this.oracle.ingestBrti(t);}
  spot(t:SpotTick){this.oracle.ingestSpot(t);if(t.depleted)this.depletion.set(t.source,t.atMs);}
  trade(t:SpotTrade){const f=this.flow.get(t.source);if(!f)return;this.tradeSeen.set(t.source,t.atMs);f.update(t.atMs,t.signedFlow);this.usdOfi.add(t);}
  resetFeeds(){this.oracle.resetGap();this.tradeSeen.clear();this.depletion.clear();this.marks.clear();this.blocked.clear();this.usdOfi.reset();for(const source of this.sources)this.flow.set(source,new FlowZScore());}
  forgetTrades(source:AggressorSource){this.tradeSeen.delete(source);this.flow.set(source,new FlowZScore());this.usdOfi.forget(source);}
  book(b:BookSnapshot){this.books.set(marketKey(b.venue,b.marketId),b);}
  resetBooks(){this.books.clear();}
  calculate(now:number,contracts:readonly CanonicalContract[],calibrate=true){
    const active=contracts.filter(c=>c.windowStartMs<=now&&c.windowEndMs>now),groups=new Map<number,CanonicalContract[]>(),fair=new Map<string,{probability:number;varianceSeconds:number;sigmaBinCents?:number;pricing?:PricingTelemetry}>();
    for(const c of active){const group=groups.get(c.windowEndMs)??[];group.push(c);groups.set(c.windowEndMs,group);}
    const flows=[...this.flow].map(([source,f])=>({z:f.update(now,0),depleted:now-(this.depletion.get(source)??-Infinity)<=500}));
    const fairErrors:{windowEndMs:number;reason:string}[]=[];
    for(const [end,cs] of groups){
      try{const input={...this.oracle.snapshot(now,end),tau:(end-now)/1000,df:this.profile.quantileDf};
        const dynamic=calibrate&&this.profile.strategy?.dynamicBinaryQuoting?.enabled===true;
        if(cs[0].kind==='UP_DOWN'){for(const c of cs)fair.set(c.id,digitalQuoteMark({...input,strike:Number(c.strike),tieToYes:c.tieToYes},dynamic));}
        else for(const [id,v] of structuralSurface(cs,input,calibrate?this.books:undefined,now,this.profile.maxFeedAgeMs,dynamic))fair.set(id,v);
        for(const c of cs){const f=fair.get(c.id);if(f)f.pricing={sigma1s:input.sigma1s,brtiPrice:input.spot,strike:Number(c.strike),tauEff:f.varianceSeconds,modelDf:input.df};}
      }catch(e){fairErrors.push({windowEndMs:end,reason:e instanceof Error?e.message:String(e)});}
    }
    const throttled=new Set<string>();
    if(calibrate)for(const [id,f] of fair){const history=(this.marks.get(id)??[]).filter(x=>now-x.at<=1000),prior=history.find(x=>now-x.at>=250);history.push({at:now,probability:f.probability});this.marks.set(id,history);
      const sides=new Set<Side>();if(prior&&Math.abs(f.probability-prior.probability)>0.6*this.profile.minHalfSpreadInt/10000)sides.add(f.probability>prior.probability?'ASK':'BID');
      for(const x of flows)if(x.depleted&&Math.abs(x.z)>3)sides.add(x.z>0?'ASK':'BID');
      for(const side of sides)this.blocked.set(id+':'+side,now+1000);
      for(const side of ['BID','ASK'] as const)if((this.blocked.get(id+':'+side)??0)>now)throttled.add(id+':'+side);
    }
    // Do not use one venue's stale book to continue cross-venue quoting.
    const bookFresh=(c:CanonicalContract)=>now-(this.books.get(marketKey(c.venue,c.marketId))?.atMs??-Infinity)<=this.profile.maxFeedAgeMs;
    const eligible=active.filter(c=>bookFresh(c)&&(!this.profile.kinds.includes('UP_DOWN')||active.filter(x=>x.id===c.id).every(bookFresh)));
    const tradeReady=this.sources.some(s=>now-(this.tradeSeen.get(s)??-Infinity)<10000);
    return {fair,eligible,throttled,tradeReady,fairErrors,ready:fairErrors.length===0&&tradeReady&&fair.size>0};
  }
  diagnostics(now:number,contracts:readonly CanonicalContract[],plan?:ReturnType<QuotePlanner['calculate']>){
    const active=contracts.filter(c=>c.windowStartMs<=now&&c.windowEndMs>now);
    const age=(at:number|undefined)=>at===undefined?null:now-at;
    const books=active.map(c=>{
      const b=this.books.get(marketKey(c.venue,c.marketId)),ageMs=age(b?.atMs);
      return {venue:c.venue,marketId:c.marketId,ageMs,state:ageMs===null?'missing':ageMs>this.profile.maxFeedAgeMs?'stale':'fresh',bids:b?.bids.length??0,asks:b?.asks.length??0};
    });
    const aggressors=this.sources.map(source=>({source,ageMs:age(this.tradeSeen.get(source))}));
    const reasons:string[]=[];
    if(!active.length)reasons.push(contracts.length?'no active settlement window':'no discovered contracts');
    if(plan){
      if(!plan.tradeReady)reasons.push('no aggressor trade within 10s');
      if(plan.fairErrors.length)reasons.push(...new Set(plan.fairErrors.map(e=>e.reason)));
      else if(active.length&&!plan.fair.size)reasons.push('no fair values');
      if(active.length&&!plan.eligible.length){
        const stale=books.filter(b=>b.state!=='fresh');
        if(stale.length)reasons.push(...stale.map(b=>b.state+' book: '+b.venue+':'+b.marketId));
        else reasons.push('no eligible fresh market pairs');
      }
    }else reasons.push('waiting for quote planner');
    return {reasons,oracle:this.oracle.diagnostics(now),aggressors,aggressorMaxAgeMs:10000,usdOfi:this.usdOfi.snapshot(now),books,bookMaxAgeMs:this.profile.maxFeedAgeMs,
      discoveredContracts:contracts.length,activeContracts:active.length,eligibleContracts:plan?.eligible.length??0,fairErrors:plan?.fairErrors??[]};
  }
  quotes(now:number,contracts:readonly CanonicalContract[],netYes:ReadonlyMap<string,QtyInt>,venueYes:ReadonlyMap<string,QtyInt>,freeRatio:ReadonlyMap<Venue,number>,halted:boolean){
    const plan=this.calculate(now,contracts);this.binaryMarkets.clear();
    const wanted=this.strategy.quote({now,profile:this.profile,contracts:plan.eligible,books:this.books,fair:plan.fair,usdOfiSigned:this.usdOfi.snapshot(now).signedUsd,netYes,venueYes,freeRatio,halted:halted||!plan.ready,
      ...(this.profile.strategy?.dynamicBinaryQuoting?.enabled?{rollingCreateErrRate:this.createRate.diagnostics.rollingCreateErrRate,binaryDiagnostics:this.binaryMarkets}:{})}).filter(q=>!plan.throttled.has(q.contract.id+':'+q.side));
    return {...plan,wanted};
  }
}
