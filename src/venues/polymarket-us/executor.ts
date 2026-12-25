import { formatPrice,parseQty,snap } from "../../core/fixed-point.js";
import { assertNonCrossing,type Quote } from "../../core/types.js";
import type { Sender,RequestPriority } from "../common.js";
import {withOrderRefs} from '../../core/action-latency.js';
const ROOT="/v1/orders/batched";
export function polyPayload(q:Quote,now=Date.now()){
  assertNonCrossing([q]);if(q.contract.venue!=="polymarket-us"||snap(q.price,q.contract.ticks,q.side)!==q.price)throw new Error("invalid PolyUS tick");
  if(parseQty(String(q.qty/100))!==q.qty)throw new Error("PolyUS V1 numeric quantity cannot round trip exactly");
  const expiry=q.contract.windowEndMs-15_000;if(expiry<=now)throw new Error("quote past expiry cutoff");
  return {marketSlug:q.contract.marketId,type:"ORDER_TYPE_LIMIT",price:{value:formatPrice(q.price),currency:"USD"},quantity:q.qty/100,intent:q.side==="BID"?"ORDER_INTENT_BUY_LONG":"ORDER_INTENT_BUY_SHORT",tif:"TIME_IN_FORCE_GOOD_TILL_DATE",goodTillTime:new Date(expiry).toISOString(),participateDontInitiate:true,synchronousExecution:false,manualOrderIndicator:"MANUAL_ORDER_INDICATOR_AUTOMATIC"};
}
function checkCount(n:number){if(n<1||n>20)throw new Error("PolyUS batch size 1-20");}
export function polyMaintenance(now:number):boolean {
  const p=new Intl.DateTimeFormat("en-US",{timeZone:"America/New_York",weekday:"short",hour:"2-digit",minute:"2-digit",hourCycle:"h23"}).formatToParts(now);
  const get=(key:string)=>p.find(x=>x.type===key)?.value;
  const h=Number(get("hour")),m=Number(get("minute"));
  return (get("weekday")==="Thu"&&h>=6&&h<8)||(h===16&&m>=59)||(h===17&&m<5);
}
export class PolyExecutor{
  constructor(private readonly send:Sender,private readonly ready:()=>boolean){}
  create(quotes:readonly Quote[],resting:readonly Quote[]=[]){
    checkCount(quotes.length);assertNonCrossing([...resting,...quotes]);if(!this.ready()||polyMaintenance(Date.now()))throw new Error("PolyUS not ready");
    return withOrderRefs(quotes.map(q=>({market:q.contract.marketId,client_id:q.clientId})),()=>this.send("POST",ROOT,{orders:quotes.map(q=>polyPayload(q))}));
  }
  modify(entries:readonly {orderId:string;quote:Quote}[],resting:readonly Quote[]=[]){
    checkCount(entries.length);assertNonCrossing([...resting,...entries.map(e=>e.quote)]);if(!this.ready()||polyMaintenance(Date.now()))throw new Error("PolyUS not ready");
    return this.send("POST",ROOT+"/modify",{orders:entries.map(e=>{const p=polyPayload(e.quote);return {orderId:e.orderId,marketSlug:p.marketSlug,price:p.price,quantity:p.quantity,participateDontInitiate:true,goodTillTime:p.goodTillTime};})});
  }
  cancel(orders:readonly {orderId:string;marketId:string}[],priority:RequestPriority=true){checkCount(orders.length);return withOrderRefs(orders.map(o=>({market:o.marketId,order_id:o.orderId})),()=>this.send("POST",ROOT+"/cancel",{orders:orders.map(o=>({orderId:o.orderId,marketSlug:o.marketId}))},priority));}
}
