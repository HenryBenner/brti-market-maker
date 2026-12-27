import {postMoveEnabled,quoteTtlMs,venueSpotCancelBps,venueHalfSpreadTicks,type StrategySettings} from '../config/strategy.js';
import {poolLogOdds} from '../pricing/log-odds.js';
import type {BookSnapshot,CanonicalContract,OrderState,Quote} from '../core/types.js';
import {marketKey} from '../strategy/interface.js';
import {qty,type QtyInt} from '../core/fixed-point.js';

export function bookMid(book:BookSnapshot|undefined){
  if(!book?.bids[0]||!book.asks[0]||book.bids[0].price>=book.asks[0].price)return undefined;
  return (book.bids[0].price+book.asks[0].price)/2;
}
/** Depth-weighted spot top of book, used only by the execution risk controls. */
export function spotMicroprice(t:{bid:number;ask:number;bidQty:number;askQty:number}){
  const depth=t.bidQty+t.askQty;
  return depth>0?(t.ask*t.bidQty+t.bid*t.askQty)/depth:(t.bid+t.ask)/2;
}
export const blendFair=(fair:number,mid:number|undefined,alpha:number)=>poolLogOdds(fair,mid===undefined?undefined:mid/10000,alpha);
export function tickSize(c:CanonicalContract,p:number){
  const sorted=[...c.ticks].sort((a,b)=>Math.max(a.start-p,p-a.end,0)-Math.max(b.start-p,p-b.end,0));
  if(!sorted[0]||sorted[0].step<=0)throw new Error('missing venue tick size');
  return sorted[0].step;
}
export function minHalfSpread(c:CanonicalContract,anchor:number,globalInt:number,settings?:StrategySettings){
  const ticks=venueHalfSpreadTicks(settings,c.venue);return ticks===undefined?globalInt:ticks*tickSize(c,anchor*10000);
}
type Outstanding=Pick<OrderState,'contract'|'side'|'remaining'>;
/** Worst-case same-side fills, including pending placement and cancellation. Opposite orders cannot fund more risk. */
export function inventoryRoom(q:Pick<Quote,'contract'|'side'>,net:ReadonlyMap<string,QtyInt>,venueNet:ReadonlyMap<string,QtyInt>,open:readonly Outstanding[],cap:QtyInt){
  const k=marketKey(q.contract.venue,q.contract.marketId),d=q.side==='BID'?1:-1,side=open.filter(o=>o.side===q.side);
  const global=side.filter(o=>o.contract.id===q.contract.id).reduce((s,o)=>s+o.remaining,0);
  const local=side.filter(o=>marketKey(o.contract.venue,o.contract.marketId)===k).reduce((s,o)=>s+o.remaining,0);
  return Math.max(0,Math.min(cap-d*(net.get(q.contract.id)??0)-global,cap-d*(venueNet.get(k)??0)-local));
}
export function capQuote(q:Quote,room:number,minQty=q.contract.minimumQty):Quote|undefined{
  const size=qty(Math.floor(Math.min(q.qty,room)/q.contract.minimumQty)*q.contract.minimumQty);
  return size>=minQty?{...q,qty:size}:undefined;
}

interface Reference{mids:Map<string,{mid:number;tick:number;cross:boolean}>;spots:Map<string,number>}
/** Compare cumulative movement since submission, rather than resetting on each tiny book update. */
export class QuoteMotion{
  private readonly books=new Map<string,BookSnapshot>();
  private readonly spots=new Map<string,number>();
  private readonly refs=new Map<string,Reference>();
  private readonly spotHistory=new Map<string,{at:number;min:number;max:number}[]>();
  private coolingUntil=0;
  constructor(readonly settings:StrategySettings){}
  book(b:BookSnapshot){this.books.set(marketKey(b.venue,b.marketId),b);}
  resetBooks(){this.books.clear();}
  spot(source:string,value:number,now=Date.now()){
    if(!Number.isFinite(value)||value<=0)return;
    const prior=this.spots.get(source);this.spots.set(source,value);
    if(!postMoveEnabled(this.settings))return;
    // Compare only within one source and a short local-clock interval. Preserve
    // cumulative moves, not just adjacent updates; unchanged prices cannot extend a cooldown.
    const history=(this.spotHistory.get(source)??[]).filter(s=>now>=s.at&&now-s.at<=this.settings.postMoveWindowMs);
    let bps=0;for(const s of history)bps=Math.max(bps,Math.abs((value-s.min)/s.min*10000),Math.abs((value-s.max)/s.max*10000));
    // Coalesce same-ms levels while retaining that millisecond's extremes.
    const last=history.at(-1);if(last?.at===now){last.min=Math.min(last.min,value);last.max=Math.max(last.max,value);}else history.push({at:now,min:value,max:value});this.spotHistory.set(source,history);
    if(value!==prior&&bps+1e-9>=this.settings.postMoveBps){
      const entered=now>=this.coolingUntil;this.coolingUntil=Math.max(this.coolingUntil,now+this.settings.postMoveCooldownMs);
      if(entered)return {source,bps,cooldownUntilMs:this.coolingUntil};
    }
  }
  resetSpots(){this.spots.clear();this.spotHistory.clear();}
  postMoveBlocked(now:number){return now<this.coolingUntil;}
  postMoveCooldownUntil(now:number){return this.postMoveBlocked(now)?this.coolingUntil:undefined;}
  capture(q:Quote,contracts:readonly CanonicalContract[],now:number,maxAgeMs:number){
    const mids=new Map<string,{mid:number;tick:number;cross:boolean}>();
    for(const c of [q.contract,...contracts.filter(c=>c.id===q.contract.id&&c.venue!==q.contract.venue)]){
      const k=marketKey(c.venue,c.marketId),b=this.books.get(k),mid=bookMid(b);
      if(b&&mid!==undefined&&now>=b.atMs&&now-b.atMs<=maxAgeMs)mids.set(k,{mid,tick:tickSize(c,mid),cross:c.venue!==q.contract.venue});
    }
    this.refs.set(q.clientId,{mids,spots:new Map(this.spots)});
  }
  forget(id:string){this.refs.delete(id);}
  prune(active:ReadonlySet<string>){for(const id of this.refs.keys())if(!active.has(id))this.refs.delete(id);}
  reason(o:OrderState,now:number){
    if(o.createdMs!==undefined&&now-o.createdMs>=quoteTtlMs(this.settings))return 'quote TTL';
    const ref=this.refs.get(o.clientId);if(!ref)return;
    const d=o.side==='BID'?-1:1;
    for(const [key,r] of ref.mids){
      const mid=bookMid(this.books.get(key));
      if(mid!==undefined&&d*(mid-r.mid)>=r.tick*(r.cross?this.settings.crossVenueCancelTicks:this.settings.cancelMidMoveTicks))return r.cross?'cross-venue midpoint move':'same-venue midpoint move';
    }
    for(const [source,prior] of ref.spots){
      const value=this.spots.get(source);if(value===undefined)continue;
      const bps=(value-prior)/prior*10000;
      if((o.contract.kind==='RANGE'?Math.abs(bps):d*bps)+1e-9>=venueSpotCancelBps(this.settings,o.contract.venue))return 'underlying price move';
    }
  }
}
