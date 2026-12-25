import {qty,type QtyInt,type PriceInt} from "../core/fixed-point.js";
import type {BookSnapshot,Side,Venue} from "../core/types.js";
import type {PaperFillModel,PaperRealism} from '../config/paper.js';
export interface ReplayOrder {id:string;venue:Venue;marketId:string;side:Side;price:PriceInt;remaining:QtyInt;queueAhead:QtyInt;activeAt:number;cancelAt?:number;expireAt?:number;tickSize?:number}
export type ReplayEvent={kind:"book";atMs:number;book:BookSnapshot}|{kind:"trade";atMs:number;venue:Venue;marketId:string;restingSide:Side;price:PriceInt;qty:QtyInt};
export interface ReplayFill{id:string;atMs:number;price:PriceInt;qty:QtyInt}
export interface ReplayTerminal {status:'REJECTED'|'EXPIRED';reason:string;atMs:number}
export class MicrostructureReplay{
  private markets=new Map<string,BookSnapshot>();private orders=new Map<string,ReplayOrder>();
  private terminals=new Map<string,ReplayTerminal>();
  readonly fills:ReplayFill[]=[];private now=0;
  constructor(private readonly cancelLatencyMs=75,private readonly placeLatencyMs=50,private readonly fillModel:PaperFillModel='conservative',private readonly realism:PaperRealism={realism:'standard',requireTradeThrough:false,queueFillRatio:1}){
    if(!Number.isSafeInteger(cancelLatencyMs)||cancelLatencyMs<0||!Number.isSafeInteger(placeLatencyMs)||placeLatencyMs<0)throw new Error("invalid simulated latency");
    if(fillModel!=='conservative'&&fillModel!=='legacy'||realism.realism==='brutal'&&fillModel!=='conservative'||!Number.isFinite(realism.queueFillRatio)||realism.queueFillRatio<0||realism.queueFillRatio>1)throw new Error('invalid simulated fill model');
  }
  place(q:Omit<ReplayOrder,"queueAhead"|"activeAt"|"cancelAt">){
    if(this.orders.has(q.id)||q.remaining<=0||q.tickSize!==undefined&&(!Number.isSafeInteger(q.tickSize)||q.tickSize<=0))throw new Error("invalid replay order");this.orders.set(q.id,{...q,queueAhead:qty(-1),activeAt:this.now+this.placeLatencyMs});
  }
  cancel(id:string){const o=this.orders.get(id);if(o&&o.cancelAt===undefined)o.cancelAt=this.now+this.cancelLatencyMs;}
  get open(){return [...this.orders.values()].map(o=>({...o}));}
  get nowMs(){return this.now;}
  terminal(id:string){return this.terminals.get(id);}
  private finish(id:string,status:ReplayTerminal['status'],reason:string){this.orders.delete(id);this.terminals.set(id,{status,reason,atMs:this.now});}
  private key(venue:Venue,id:string){return venue+":"+id;}
  advance(atMs:number,inclusiveActivation=true){
    if(atMs<this.now)throw new Error("out of order replay event");this.now=atMs;
    for(const [id,o] of this.orders){if(o.cancelAt!==undefined&&o.cancelAt<=this.now&&(o.expireAt===undefined||o.cancelAt<=o.expireAt)){this.orders.delete(id);continue;}
      if(o.expireAt!==undefined&&o.expireAt<=this.now){this.finish(id,'EXPIRED','paper hard quote expiry');continue;}
      if((o.activeAt<this.now||(inclusiveActivation&&o.activeAt===this.now))&&o.queueAhead<0){
        const b=this.markets.get(this.key(o.venue,o.marketId));if(!b){this.finish(id,'REJECTED','post-only activation has no book');continue;}
        if((o.side==="BID"&&b.asks[0]&&o.price>=b.asks[0].price)||(o.side==="ASK"&&b.bids[0]&&o.price<=b.bids[0].price)){this.finish(id,'REJECTED','post-only activation would cross book');continue;}
        const levels=o.side==="BID"?b.bids:b.asks;
        const visible=levels.find(l=>l.price===o.price)?.qty??0;
        const own=[...this.orders.values()].filter(x=>x.id!==o.id&&x.venue===o.venue&&x.marketId===o.marketId&&x.side===o.side&&x.price===o.price&&x.queueAhead>=0).reduce((n,x)=>n+x.remaining,0);
        o.queueAhead=qty(visible+own);
      }
    }
  }
  step(event:ReplayEvent){
    // Orders due strictly before the book event see the prior snapshot; those
    // activating at the event see the new book. Already resting orders stay passive.
    if(event.kind==="book"){
      this.advance(event.atMs,false);
      const key=this.key(event.book.venue,event.book.marketId),prior=this.markets.get(key);
      this.markets.set(key,event.book);this.advance(event.atMs);
      if(this.realism.realism==='brutal')for(const side of ['BID','ASK'] as const){
        const level=(side==='BID'?event.book.asks:event.book.bids)[0],old=(side==='BID'?prior?.asks:prior?.bids)?.[0];
        if(!level)continue;
        // Count only newly visible opposing liquidity, not the same snapshot on every update.
        const amount=old?.price===level.price?Math.max(0,level.qty-old.qty):level.qty;
        if(amount>0)this.match({kind:'trade',atMs:event.atMs,venue:event.book.venue,marketId:event.book.marketId,restingSide:side,price:level.price,qty:qty(amount)},true);
      }
      return;
    }
    this.advance(event.atMs);
    this.match(event,false);
  }
  private match(event:Extract<ReplayEvent,{kind:'trade'}>,bookThrough:boolean){
    const strict=bookThrough||this.realism.realism==='brutal'&&this.realism.requireTradeThrough;
    const eligible=[...this.orders.values()].filter(o=>o.venue===event.venue&&o.marketId===event.marketId&&o.side===event.restingSide&&(o.side==="BID"?o.price-event.price:event.price-o.price)>=(strict?o.tickSize??1:0)&&o.queueAhead>=0);
    if(this.fillModel==='conservative')eligible.sort((a,b)=>(a.side==='BID'?b.price-a.price:a.price-b.price)||a.activeAt-b.activeAt);
    let remainingTradeQty=Math.floor(event.qty*(this.realism.realism==='brutal'?this.realism.queueFillRatio:1)),samePricePrintQty:number|undefined;
    for(const o of eligible){
      const through=o.price!==event.price;const ahead=o.queueAhead;let available:number;
      if(this.fillModel==='legacy'){
        available=through?o.remaining:Math.max(0,event.qty-ahead);o.queueAhead=qty(Math.max(0,ahead-event.qty));
      }else if(through){
        available=remainingTradeQty;if(remainingTradeQty>0)o.queueAhead=qty(0);
      }else{
        // queueAhead includes earlier simulated orders. Consume the external
        // queue only once; do not charge those earlier fills a second time.
        samePricePrintQty??=remainingTradeQty;
        const alreadyConsumed=samePricePrintQty-remainingTradeQty;
        remainingTradeQty-=Math.min(remainingTradeQty,Math.max(0,ahead-alreadyConsumed));
        available=remainingTradeQty;o.queueAhead=qty(Math.max(0,ahead-samePricePrintQty));
      }
      const filled=qty(Math.min(o.remaining,available));if(filled>0){o.remaining=qty(o.remaining-filled);this.fills.push({id:o.id,atMs:this.now,qty:filled,price:o.price});}
      if(this.fillModel==='conservative')remainingTradeQty-=filled;
      if(o.remaining===0)this.orders.delete(o.id);
    }
  }
}
