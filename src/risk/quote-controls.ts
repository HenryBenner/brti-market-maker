import type {StrategySettings} from '../config/strategy.js';
import type {BookSnapshot,CanonicalContract,OrderState,Quote} from '../core/types.js';
import {marketKey} from '../strategy/interface.js';
import {qty,type QtyInt} from '../core/fixed-point.js';

export function bookMid(book:BookSnapshot|undefined){
  if(!book?.bids[0]||!book.asks[0]||book.bids[0].price>=book.asks[0].price)return undefined;
  return (book.bids[0].price+book.asks[0].price)/2;
}
export const blendFair=(fair:number,mid:number|undefined,alpha:number)=>mid===undefined?fair:alpha*fair+(1-alpha)*mid/10000;
export function tickSize(c:CanonicalContract,p:number){
  const sorted=[...c.ticks].sort((a,b)=>Math.max(a.start-p,p-a.end,0)-Math.max(b.start-p,p-b.end,0));
  if(!sorted[0]||sorted[0].step<=0)throw new Error('missing venue tick size');
  return sorted[0].step;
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
  constructor(readonly settings:StrategySettings){}
  book(b:BookSnapshot){this.books.set(marketKey(b.venue,b.marketId),b);}
  resetBooks(){this.books.clear();}
  spot(source:string,value:number){if(Number.isFinite(value)&&value>0)this.spots.set(source,value);}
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
    if(o.createdMs!==undefined&&now-o.createdMs>=this.settings.maxQuoteAgeMs)return 'quote TTL';
    const ref=this.refs.get(o.clientId);if(!ref)return;
    const d=o.side==='BID'?-1:1;
    for(const [key,r] of ref.mids){
      const mid=bookMid(this.books.get(key));
      if(mid!==undefined&&d*(mid-r.mid)>=r.tick*(r.cross?this.settings.crossVenueCancelTicks:this.settings.cancelMidMoveTicks))return r.cross?'cross-venue midpoint move':'same-venue midpoint move';
    }
    for(const [source,prior] of ref.spots){
      const value=this.spots.get(source);if(value===undefined)continue;
      const bps=(value-prior)/prior*10000;
      if((o.contract.kind==='RANGE'?Math.abs(bps):d*bps)>=this.settings.spotCancelMoveBps)return 'underlying price move';
    }
  }
}
