import type {SpotTrade,AggressorSource} from '../pricing/aggressor-flow.js';
import type {Side} from '../core/types.js';

type Sample={at:number;id:string;usd:number};
interface SourceWindow{samples:Sample[];head:number;ids:Set<string>;buyUsd:number;sellUsd:number}
export interface UsdOfiSnapshot{windowMs:number;buyUsd:number;sellUsd:number;signedUsd:number;trades:number}
/** Receipt-clock, exact rolling notional; each source's expired prints are removed once. */
export class RollingUsdOfi{
  private readonly sources=new Map<AggressorSource,SourceWindow>();
  constructor(readonly windowMs:number){if(!Number.isSafeInteger(windowMs)||windowMs<500||windowMs>2000)throw new Error('USD OFI window must be 500-2000ms');}
  forget(source:AggressorSource){this.sources.delete(source);}
  reset(){this.sources.clear();}
  private prune(w:SourceWindow,now:number){
    // A local wall-clock rollback invalidates this short history; don't retain future prints.
    if((w.samples.at(-1)?.at??now)>now){w.samples=[];w.head=0;w.ids.clear();w.buyUsd=0;w.sellUsd=0;return;}
    while(w.head<w.samples.length&&w.samples[w.head].at<=now-this.windowMs){const s=w.samples[w.head++];w.ids.delete(s.id);if(s.usd>0)w.buyUsd-=s.usd;else w.sellUsd+=s.usd;}
    if(w.head===w.samples.length){w.samples=[];w.head=0;w.buyUsd=0;w.sellUsd=0;}
    else if(w.head>1024&&w.head*2>=w.samples.length){w.samples=w.samples.slice(w.head);w.head=0;}
  }
  add(t:SpotTrade){
    // Binance's USDT is not USD. Legacy trades without prices cannot contribute.
    if(t.source==='binance'||t.signedUsd===undefined||!Number.isFinite(t.signedUsd)||!Number.isFinite(t.atMs))return;
    const w=this.sources.get(t.source)??{samples:[],head:0,ids:new Set<string>(),buyUsd:0,sellUsd:0};this.sources.set(t.source,w);
    this.prune(w,t.atMs);if(w.ids.has(t.id))return;
    const usd=t.signedUsd;w.ids.add(t.id);w.samples.push({at:t.atMs,id:t.id,usd});if(usd>0)w.buyUsd+=usd;else w.sellUsd-=usd;
  }
  snapshot(now:number):UsdOfiSnapshot{
    let buyUsd=0,sellUsd=0,trades=0;
    for(const w of this.sources.values()){this.prune(w,now);buyUsd+=Math.max(0,w.buyUsd);sellUsd+=Math.max(0,w.sellUsd);trades+=w.samples.length-w.head;}
    return {windowMs:this.windowMs,buyUsd,sellUsd,signedUsd:buyUsd-sellUsd,trades};
  }
}
/** Positive aggressive USD flow makes ASK fills toxic; negative flow makes BID fills toxic. */
export function usdOfiAdverseSide(signedUsd:number,thresholdUsd:number):Side|undefined{
  if(thresholdUsd<=0||!Number.isFinite(signedUsd)||Math.abs(signedUsd)<thresholdUsd)return;
  return signedUsd>0?'ASK':'BID';
}
