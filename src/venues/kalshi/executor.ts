import { formatPrice,formatQty,snap } from "../../core/fixed-point.js";
import { assertNonCrossing,type Quote,type OrderState } from "../../core/types.js";
import { HttpError,type Sender,type RequestPriority } from "../common.js";
import {withOrderRefs} from '../../core/action-latency.js';
const ROOT="/trade-api/v2/portfolio/events/orders";
const GROUP="/trade-api/v2/portfolio/order_groups";
/** A precise rejection, never inferred from a generic HTTP error or message. */
export function isKalshiPostOnlyCross(e:unknown,batch=false):e is HttpError{
  return e instanceof HttpError&&e.method==="POST"&&e.path===ROOT+(batch?"/batched":"")&&e.status===(batch?201:400)&&e.code==="invalid_order"&&typeof e.details==="string"&&/^\s*post[ -]only cross\s*[.!]?\s*$/i.test(e.details);
}
export function kalshiPayload(q:Quote,group:string,now=Date.now()){
  assertNonCrossing([q]);if(q.contract.venue!=="kalshi"||!group)throw new Error("Kalshi active order group required");
  if(snap(q.price,q.contract.ticks,q.side)!==q.price)throw new Error("unsnapped quote");
  const expiry=Math.floor((q.contract.windowEndMs-15_000)/1000);
  if(expiry*1000<=now)throw new Error("quote past expiry cutoff");
  return {ticker:q.contract.marketId,client_order_id:q.clientId,side:q.side.toLowerCase(),count:formatQty(q.qty),price:formatPrice(q.price),time_in_force:"good_till_canceled",expiration_time:expiry,self_trade_prevention_type:"taker_at_cross",post_only:true,cancel_order_on_pause:true,order_group_id:group,exchange_index:q.contract.exchangeIndex??-1};
}
export class KalshiExecutor {
  constructor(private readonly send:Sender,private readonly group:string,private readonly exchangeIndex?:number){}
  create(q:Quote,resting:readonly Quote[]=[]){assertNonCrossing([...resting,q]);return withOrderRefs([{market:q.contract.marketId,client_id:q.clientId}],()=>this.send("POST",ROOT,kalshiPayload(q,this.group)));}
  batchCreate(quotes:readonly Quote[],resting:readonly Quote[]=[]){assertNonCrossing([...resting,...quotes]);if(!quotes.length||quotes.length>4)throw new Error("batch size 1-4 for configured budget");return withOrderRefs(quotes.map(q=>({market:q.contract.marketId,client_id:q.clientId})),()=>this.send("POST",ROOT+"/batched",{orders:quotes.map(q=>kalshiPayload(q,this.group))},false,quotes.length*10));}
  cancel(orderId:string,market:string,priority:RequestPriority=true){return withOrderRefs([{market,order_id:orderId}],()=>this.send("DELETE",ROOT+"/"+encodeURIComponent(orderId)+"?market_ticker="+encodeURIComponent(market)+"&exchange_index=-1",undefined,priority,2));}
  batchCancel(orders:readonly {orderId:string;marketId:string}[],priority:RequestPriority=true){if(!orders.length||orders.length>20)throw new Error("batch size 1-20");return withOrderRefs(orders.map(o=>({market:o.marketId,order_id:o.orderId})),()=>this.send("DELETE",ROOT+"/batched",{orders:orders.map(o=>({order_id:o.orderId,market_ticker:o.marketId,exchange_index:-1}))},priority,orders.length*2));}
  decrease(order:OrderState,remaining:OrderState["remaining"]){if(!order.venueOrderId||remaining<=0||remaining>=order.remaining)throw new Error("invalid decrease");return withOrderRefs([{market:order.contract.marketId,order_id:order.venueOrderId,client_id:order.clientId}],()=>this.send("POST",ROOT+"/"+encodeURIComponent(order.venueOrderId!)+"/decrease",{reduce_to:formatQty(remaining),market_ticker:order.contract.marketId,exchange_index:-1},false));}
  amend(order:OrderState,newRemaining:OrderState["remaining"]){if(!order.venueOrderId||newRemaining<=0||newRemaining>=order.remaining)throw new Error("only queue-preserving reductions supported");return this.send("POST",ROOT+"/"+encodeURIComponent(order.venueOrderId)+"/amend",{ticker:order.contract.marketId,side:order.side.toLowerCase(),price:formatPrice(order.price),count:formatQty((order.filled+newRemaining) as OrderState["remaining"]),exchange_index:-1});}
  createGroup(contractsLimit:OrderState["qty"],exchangeIndex:number){if(!Number.isSafeInteger(exchangeIndex)||exchangeIndex<0)throw new Error("invalid group exchange index");if(!Number.isSafeInteger(contractsLimit)||contractsLimit<100||contractsLimit%100!==0)throw new Error("group limit must be positive whole contracts");return this.send("POST",GROUP+"/create",{contracts_limit_fp:formatQty(contractsLimit),exchange_index:exchangeIndex});}
  emergencyHalt(){if(!this.group||this.exchangeIndex===undefined)throw new Error("missing order group or shard");return this.send("PUT",GROUP+"/"+encodeURIComponent(this.group)+"/trigger?exchange_index="+this.exchangeIndex,undefined,"emergency");}
}
