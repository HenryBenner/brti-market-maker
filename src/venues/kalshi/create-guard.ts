import {parsePrice,type PriceInt} from '../../core/fixed-point.js';
import {actionClock,type ActionTrigger} from '../../core/action-latency.js';
import type {BookSnapshot,Quote,Side} from '../../core/types.js';
import {array,object,string} from '../common.js';

const ROOT='/trade-api/v2/portfolio/events/orders',COOLDOWN_MS=250;
export type CreateSkipReason='skipped_cross_prevented'|'skipped_stale_book'|'skipped_400_cooldown'|'skipped_stale_dispatch';
export function kalshiMaxCreateDispatchLagMs(env:NodeJS.ProcessEnv=process.env){
  const raw=env.KALSHI_MAX_CREATE_DISPATCH_LAG_MS,n=raw===undefined||raw===''?0:Number(raw);
  if(!Number.isSafeInteger(n)||n<0)throw new Error('invalid KALSHI_MAX_CREATE_DISPATCH_LAG_MS');return n;
}
type Target={clientId:string;market:string;side:Side;price:PriceInt};
/** This exception can only be produced before fetch. Its IDs are known unsent,
 * not venue rejections or ambiguous writes. The transport may send other rows. */
export class KalshiCreateSkipped extends Error{
  constructor(readonly unsent:ReadonlyMap<string,CreateSkipReason>){super('Kalshi create skipped before HTTP dispatch');}
}
export function kalshiCreateTargets(method:string,path:string,body:unknown):Target[]{
  if(method!=='POST'||path!==ROOT&&path!==ROOT+'/batched')return [];
  const raw=object(body),rows=path===ROOT?[raw]:array(raw.orders).map(object);
  return rows.filter(x=>x.post_only===true).map(x=>{
    const side=x.side==='bid'?'BID':x.side==='ask'?'ASK':undefined;
    if(!side)throw new Error('invalid Kalshi create side');
    return {clientId:string(x.client_order_id),market:string(x.ticker),side,price:parsePrice(string(x.price))};
  });
}
const signature=(book:BookSnapshot|undefined)=>book?String(book.bids[0]?.price??'-')+':'+String(book.asks[0]?.price??'-'):undefined;
const key=(q:Pick<Target,'side'|'price'>)=>q.side+':'+q.price;
type Rejection={until:number;bbo:string|undefined};
/** Uses the receipt-clock BBO, never a quote-plan snapshot. Depth-only updates
 * must not reset a rejection cooldown. A market price change does. */
export class KalshiCreateGuard{
  private books=new Map<string,BookSnapshot>();
  private rejected=new Map<string,Map<string,Rejection>>();
  private counts:Record<CreateSkipReason,number>={skipped_cross_prevented:0,skipped_stale_book:0,skipped_400_cooldown:0,skipped_stale_dispatch:0};
  constructor(private readonly maxBookAgeMs:number,private readonly clock=Date.now,private readonly maxDispatchLagMs=0){
    if(!Number.isSafeInteger(maxBookAgeMs)||maxBookAgeMs<=0)throw new Error('invalid Kalshi create guard book age');
    if(!Number.isSafeInteger(maxDispatchLagMs)||maxDispatchLagMs<0)throw new Error('invalid KALSHI_MAX_CREATE_DISPATCH_LAG_MS');
  }
  get diagnostics(){return {...this.counts,max_create_dispatch_lag_ms:this.maxDispatchLagMs};}
  /** The WS timestamp and actionClock share a monotonic epoch. Only quote-tick
   * post-only creates are subject to this optional ceiling, never cancels. */
  checkDispatch(targets:readonly Target[],trigger:ActionTrigger|undefined,now?:number){
    if(!targets.length||!this.maxDispatchLagMs||!trigger?.source.startsWith('quote_tick:')||trigger.t_ws_recv===null||!Number.isFinite(trigger.t_ws_recv)||(now??actionClock())-trigger.t_ws_recv<=this.maxDispatchLagMs)return;
    const unsent=new Map<string,CreateSkipReason>(targets.map(q=>[q.clientId,'skipped_stale_dispatch']));this.counts.skipped_stale_dispatch+=unsent.size;
    throw new KalshiCreateSkipped(unsent);
  }
  observe(book:BookSnapshot){
    if(book.venue!=='kalshi')return;
    this.books.set(book.marketId,book);
    const rows=this.rejected.get(book.marketId),bbo=signature(book),now=this.clock();
    if(rows){for(const [k,r] of rows)if(now>=r.until||r.bbo!==bbo)rows.delete(k);if(!rows.size)this.rejected.delete(book.marketId);}
  }
  resetBooks(){this.books.clear();}
  rejected400(targets:readonly Target[]){
    const now=this.clock();
    for(const q of targets){const rows=this.rejected.get(q.market)??new Map<string,Rejection>();rows.set(key(q),{until:now+COOLDOWN_MS,bbo:signature(this.books.get(q.market))});this.rejected.set(q.market,rows);}
  }
  rejectedQuote(q:Quote){this.rejected400([{clientId:q.clientId,market:q.contract.marketId,side:q.side,price:q.price}]);}
  check(targets:readonly Target[]){
    if(!targets.length)return;
    const now=this.clock(),unsent=new Map<string,CreateSkipReason>();
    for(const [market,rows] of this.rejected){for(const [k,r] of rows)if(now>=r.until)rows.delete(k);if(!rows.size)this.rejected.delete(market);}
    for(const q of targets){
      const b=this.books.get(q.market),bid=b?.bids[0]?.price,ask=b?.asks[0]?.price;
      let reason:CreateSkipReason|undefined;
      if(!b||now<b.atMs||now-b.atMs>this.maxBookAgeMs||bid!==undefined&&ask!==undefined&&bid>=ask)reason='skipped_stale_book';
      else if(q.side==='BID'&&ask!==undefined&&q.price>=ask||q.side==='ASK'&&bid!==undefined&&q.price<=bid)reason='skipped_cross_prevented';
      else if(this.rejected.get(q.market)?.has(key(q)))reason='skipped_400_cooldown';
      if(reason){this.counts[reason]++;unsent.set(q.clientId,reason);}
    }
    if(unsent.size)throw new KalshiCreateSkipped(unsent);
  }
}
