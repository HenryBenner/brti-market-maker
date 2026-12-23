import {digitalFair,rangeFair,type DigitalInput} from "../pricing/twap-digital-model.js";
import type {CanonicalContract,Quote} from "../core/types.js";
import {assertNonCrossing} from "../core/types.js";
import {quoteContract} from "./cross-venue-mm.js";
import type {IQuotingStrategy,QuoteContext} from "./interface.js";
export function structuralSurface(contracts:readonly CanonicalContract[],input:Omit<DigitalInput,"strike"|"tieToYes">){
  const result=new Map<string,{probability:number;varianceSeconds:number}>();
  for(const c of contracts){
    const digital={...input,strike:Number(c.strike),tieToYes:c.tieToYes};const d=digitalFair(digital);
    const probability=c.kind==="RANGE"?rangeFair(digital,Number(c.upperStrike)):d.fair;
    result.set(c.id,{probability,varianceSeconds:d.varianceSeconds});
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
    const result=ctx.contracts.filter(c=>ctx.profile.kinds.includes(c.kind)&&c.kind!=="UP_DOWN").flatMap(c=>quoteContract(c,ctx));
    // Never offer a package whose worst-case all-bucket bid cost exceeds a dollar.
    const eventGroups=new Map<string,Quote[]>();
    for(const q of result){if(q.contract.kind!=="RANGE")continue;const key=q.contract.venue+":"+q.contract.eventId;const g=eventGroups.get(key)??[];g.push(q);eventGroups.set(key,g);}
    const rejected=new Set<string>();
    for(const g of eventGroups.values())if(g.filter(q=>q.side==="BID").reduce((n,q)=>n+q.price,0)>=10_000)for(const q of g)if(q.side==="BID")rejected.add(q.clientId);
    const accepted=result.filter(q=>!rejected.has(q.clientId));assertNonCrossing(accepted);return accepted;
  }
}

