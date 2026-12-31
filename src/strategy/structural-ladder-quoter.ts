import {digitalFair,rangeFair,studentTCdf,type DigitalInput} from "../pricing/twap-digital-model.js";
import {binarySigmaCents} from '../pricing/binary-volatility.js';
import type {BookSnapshot,CanonicalContract,Quote} from "../core/types.js";
import {assertNonCrossing} from "../core/types.js";
import {quoteContract} from "./cross-venue-mm.js";
import {marketKey,type IQuotingStrategy,type QuoteContext} from "./interface.js";
export function freshMid(c:CanonicalContract,books:ReadonlyMap<string,BookSnapshot>,now:number,maxAge:number){const b=books.get(marketKey(c.venue,c.marketId));if(!b||now-b.atMs>maxAge||!b.bids[0]||!b.asks[0]||b.bids[0].price>=b.asks[0].price)return;return (b.bids[0].price+b.asks[0].price)/20000;}
const sameWindow=(a:CanonicalContract,b:CanonicalContract)=>a.asset===b.asset&&a.oracle===b.oracle&&a.windowStartMs===b.windowStartMs&&a.windowEndMs===b.windowEndMs&&a.tieToYes===b.tieToYes;
export function crossStrikeSignal(range:CanonicalContract,contracts:readonly CanonicalContract[],books:ReadonlyMap<string,BookSnapshot>,now:number,maxAge:number){
  const refs=contracts.filter(c=>c.active&&c.kind==="ABOVE_BELOW"&&c.venue===range.venue&&sameWindow(c,range));
  const lo=refs.find(c=>Number(c.strike)===Number(range.strike)),hi=refs.find(c=>Number(c.strike)===Number(range.upperStrike));if(!lo||!hi)return;
  const lower=freshMid(lo,books,now,maxAge),upper=freshMid(hi,books,now,maxAge),mid=freshMid(range,books,now,maxAge);
  if(lower===undefined||upper===undefined||mid===undefined||lower<upper)return;
  return {implied:lower-upper,mid,edge:lower-upper-mid};
}
export function skewedTail(strike:number,mean:number,scale:number,df:number,vol:number,skew:number){
  if(scale===0)return mean>=strike?1:0;const left=scale*vol*Math.exp(-skew),right=scale*vol*Math.exp(skew),w=left/(left+right),x=strike-mean;
  return x<0?1-2*w*studentTCdf(x/left,df):2*(1-w)*studentTCdf(-x/right,df);
}
export function fitSurface(contracts:readonly CanonicalContract[],input:Omit<DigitalInput,"strike"|"tieToYes">,books:ReadonlyMap<string,BookSnapshot>,now:number,maxAge:number){
  const observations=contracts.flatMap(c=>{const mid=freshMid(c,books,now,maxAge);return mid===undefined?[]:[{c,mid}];});
  if(new Set(observations.map(x=>x.c.id)).size<3)return;
  const d=digitalFair({...input,strike:Number(contracts[0].strike)}),df=input.df??5;if(d.scale<=0)return;
  const p=(c:CanonicalContract,v:number,s:number)=>{const l=skewedTail(Number(c.strike),d.mean,d.scale,df,v,s);return c.kind==="RANGE"?Math.max(0,l-skewedTail(Number(c.upperStrike),d.mean,d.scale,df,v,s)):l;};
  let best={vol:1,skew:0,loss:Infinity};
  for(const vol of [.6,.8,1,1.25,1.6,2])for(const skew of [-.4,-.2,0,.2,.4]){const loss=observations.reduce((n,{c,mid})=>n+(p(c,vol,skew)-mid)**2,0)/observations.length+.0001*(Math.log(vol)**2+skew**2);if(loss<best.loss)best={vol,skew,loss};}
  return { ...best,probability:(c:CanonicalContract)=>p(c,best.vol,best.skew)};
}
export function structuralSurface(contracts:readonly CanonicalContract[],input:Omit<DigitalInput,"strike"|"tieToYes">,books?:ReadonlyMap<string,BookSnapshot>,now=0,maxAge=1500,dynamic=false){
  const result=new Map<string,{probability:number;varianceSeconds:number;sigmaBinCents?:number}>();
  const fit=books&&contracts.length?fitSurface(contracts,input,books,now,maxAge):undefined;
  for(const c of contracts){
    const digital={...input,strike:Number(c.strike),tieToYes:c.tieToYes};const d=digitalFair(digital);
    const probability=fit?fit.probability(c):c.kind==="RANGE"?rangeFair(digital,Number(c.upperStrike)):d.fair;
    // Differentiate the fitted surface holding its vol/skew parameters
    // fixed, rather than refitting against unchanged book mids at S +/- eps.
    const sensitivity=(x:DigitalInput)=>{
      if(!fit)return c.kind==='RANGE'?rangeFair(x,Number(c.upperStrike)):digitalFair(x).fair;
      const moved=digitalFair(x),lower=skewedTail(x.strike,moved.mean,moved.scale,x.df??5,fit.vol,fit.skew);
      return c.kind==='RANGE'?Math.max(0,lower-skewedTail(Number(c.upperStrike),moved.mean,moved.scale,x.df??5,fit.vol,fit.skew)):lower;
    };
    result.set(c.id,{probability,varianceSeconds:d.varianceSeconds,...(dynamic?{sigmaBinCents:binarySigmaCents(digital,probability,sensitivity)}:{})});
  }
  const unique=[...new Map(contracts.map(c=>[c.id,c])).values()];
  const ladders=unique.filter(c=>c.kind==="ABOVE_BELOW").sort((a,b)=>Number(a.strike)-Number(b.strike));
  for(let i=1;i<ladders.length;i++)if(result.get(ladders[i].id)!.probability>result.get(ladders[i-1].id)!.probability+1e-10)throw new Error("nonmonotone above-below surface");
  const ranges=unique.filter(c=>c.kind==="RANGE").sort((a,b)=>Number(a.strike)-Number(b.strike));
  for(let i=1;i<ranges.length;i++)if(Number(ranges[i-1].upperStrike)>Number(ranges[i].strike))throw new Error("overlapping range buckets");
  if(ranges.reduce((n,c)=>n+result.get(c.id)!.probability,0)>1+1e-10)throw new Error("range probability sum exceeds one");
  return result;
}
export class StructuralLadderQuoter implements IQuotingStrategy{
  readonly name="structural-ladder-quoter";
  quote(ctx:QuoteContext):Quote[]{
    const result=ctx.contracts.filter(c=>ctx.profile.kinds.includes(c.kind)&&c.kind!=="UP_DOWN").flatMap(c=>{
      if(c.kind!=="RANGE")return quoteContract(c,ctx);
      const signal=crossStrikeSignal(c,ctx.contracts,ctx.books,ctx.now,ctx.profile.maxFeedAgeMs),mark=ctx.fair.get(c.id);
      const edge=(ctx.profile.structuralMinEdgeInt??200)/10000;
      if(!signal||!mark||Math.abs(signal.edge)<edge)return [];
      // Quote only the discrepant side and bound its limit by the conservative model and implied range.
      const bid=signal.edge>0,prob=bid?Math.min(signal.implied,mark.probability):Math.max(signal.implied,mark.probability);
      const fair=new Map(ctx.fair);fair.set(c.id,{...mark,probability:prob});
      return quoteContract(c,{...ctx,fair}).filter(q=>bid?q.side==="BID"&&q.price<=Math.floor((signal.implied-edge)*10000):q.side==="ASK"&&q.price>=Math.ceil((signal.implied+edge)*10000));
    });
    // Never offer a package whose worst-case all-bucket bid cost exceeds a dollar.
    const eventGroups=new Map<string,Quote[]>();
    for(const q of result){if(q.contract.kind!=="RANGE")continue;const key=q.contract.venue+":"+q.contract.eventId;const g=eventGroups.get(key)??[];g.push(q);eventGroups.set(key,g);}
    const rejected=new Set<string>();
    for(const g of eventGroups.values())if(g.filter(q=>q.side==="BID").reduce((n,q)=>n+q.price,0)>=10_000)for(const q of g)if(q.side==="BID")rejected.add(q.clientId);
    const accepted=result.filter(q=>!rejected.has(q.clientId));assertNonCrossing(accepted);return accepted;
  }
}
