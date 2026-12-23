import {qty,type QtyInt,type PriceInt} from "../core/fixed-point.js";
import type {BookSnapshot,Side,Venue} from "../core/types.js";
export interface ReplayOrder {id:string;venue:Venue;marketId:string;side:Side;price:PriceInt;remaining:QtyInt;queueAhead:QtyInt;activeAt:number;cancelAt?:number}
export type ReplayEvent={kind:"book";atMs:number;book:BookSnapshot}|{kind:"trade";atMs:number;venue:Venue;marketId:string;restingSide:Side;price:PriceInt;qty:QtyInt};
export interface ReplayFill{id:string;atMs:number;price:PriceInt;qty:QtyInt}
export class MicrostructureReplay{
  private markets=new Map<string,BookSnapshot>();private orders=new Map<string,ReplayOrder>();
  readonly fills:ReplayFill[]=[];private now=0;
  constructor(private readonly cancelLatencyMs=75,private readonly placeLatencyMs=50){
    if(cancelLatencyMs<50||cancelLatencyMs>100||placeLatencyMs<0)throw new Error("invalid simulated latency");
  }
  place(q:Omit<ReplayOrder,"queueAhead"|"activeAt"|"cancelAt">){
    if(this.orders.has(q.id)||q.remaining<=0)throw new Error("invalid replay order");this.orders.set(q.id,{...q,queueAhead:qty(-1),activeAt:this.now+this.placeLatencyMs});
  }
  cancel(id:string){const o=this.orders.get(id);if(o&&o.cancelAt===undefined)o.cancelAt=this.now+this.cancelLatencyMs;}
  get open(){return [...this.orders.values()].map(o=>({...o}));}
  get nowMs(){return this.now;}
  private key(venue:Venue,id:string){return venue+":"+id;}
  advance(atMs:number){
    if(atMs<this.now)throw new Error("out of order replay event");this.now=atMs;
    for(const [id,o] of this.orders){if(o.cancelAt!==undefined&&o.cancelAt<=this.now){this.orders.delete(id);continue;}
      if(o.activeAt<=this.now&&o.queueAhead<0){
        const b=this.markets.get(this.key(o.venue,o.marketId));if(!b){this.orders.delete(id);continue;}
        if((o.side==="BID"&&b.asks[0]&&o.price>=b.asks[0].price)||(o.side==="ASK"&&b.bids[0]&&o.price<=b.bids[0].price)){this.orders.delete(id);continue;}
        const levels=o.side==="BID"?b.bids:b.asks;
        const visible=levels.find(l=>l.price===o.price)?.qty??0;
        const own=[...this.orders.values()].filter(x=>x.id!==o.id&&x.venue===o.venue&&x.marketId===o.marketId&&x.side===o.side&&x.price===o.price&&x.queueAhead>=0).reduce((n,x)=>n+x.remaining,0);
        o.queueAhead=qty(visible+own);
      }
    }
  }
  step(event:ReplayEvent){
    this.advance(event.atMs);
    if(event.kind==="book"){this.markets.set(this.key(event.book.venue,event.book.marketId),event.book);return;}
    // A strict trade-through consumes the entire resting order conservatively. At the limit, use FIFO.
    const eligible=[...this.orders.values()].filter(o=>o.venue===event.venue&&o.marketId===event.marketId&&o.side===event.restingSide&&(o.side==="BID"?event.price<=o.price:event.price>=o.price)&&o.queueAhead>=0);
    for(const o of eligible){
      const through=o.price!==event.price;const ahead=o.queueAhead;const available=through?o.remaining:Math.max(0,event.qty-ahead);o.queueAhead=qty(Math.max(0,ahead-event.qty));
      const filled=qty(Math.min(o.remaining,available));if(filled>0){o.remaining=qty(o.remaining-filled);this.fills.push({id:o.id,atMs:this.now,qty:filled,price:o.price});}
      if(o.remaining===0)this.orders.delete(o.id);
    }
  }
}
