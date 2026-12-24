import { parseQty,parsePrice,decimalInt } from "../../core/fixed-point.js";
import type { Position,FillEvent } from "../../core/types.js";
import { array,object,string,decimal,nativeSocket,socketJson,type SocketFactory } from "../common.js";
import type { PolyClient } from "./client.js";
import {polyOrder,type OrderObservation} from "../account.js";
export function parsePolyPosition(raw:unknown,marketId?:string):Position{
  const p=object(raw);return {marketId:marketId??string(p.marketSlug),netYes:parseQty(decimal(p.netPositionDecimal??p.netPosition)),available:parseQty(decimal(p.qtyAvailableDecimal??p.qtyAvailable))};
}
export function parsePositionSnapshot(raw:unknown):Position[]{
  const positions=object(raw).positions;
  if(Array.isArray(positions))return positions.map(p=>parsePolyPosition(p));
  return Object.entries(object(positions)).map(([id,p])=>parsePolyPosition(p,id));
}
export function parsePolyFill(raw:unknown):FillEvent|undefined{
  const f=object(raw);if(!f.orderSubscriptionUpdate)return;
  const x=object(object(f.orderSubscriptionUpdate).execution);
  if(x.type!=="EXECUTION_TYPE_PARTIAL_FILL"&&x.type!=="EXECUTION_TYPE_FILL")return;
  const order=object(x.order),intent=string(order.intent);
  const side=intent==="ORDER_INTENT_BUY_LONG"||intent==="ORDER_INTENT_SELL_SHORT"?"BID":intent==="ORDER_INTENT_BUY_SHORT"||intent==="ORDER_INTENT_SELL_LONG"?"ASK":undefined;
  if(!side)throw new Error("unknown PolyUS fill intent");
  // SDK V1 Execution uses optional boolean aggressor and optional Amount commissionNotionalCollected.
  const fee=x.commissionNotionalCollected==null?undefined:object(x.commissionNotionalCollected),px=object(x.lastPx);
  if((fee?.currency!==undefined&&fee.currency!=="USD")||px.currency!=="USD")throw new Error("invalid execution currency");
  const atMs=Date.parse(string(x.transactTime)),size=parseQty(string(x.lastShares));
  if(!Number.isSafeInteger(atMs)||size<=0)throw new Error("invalid PolyUS execution");
  return {venue:"polymarket-us",marketId:string(order.marketSlug),orderId:string(order.id),fillId:string(x.id),side,price:parsePrice(decimal(px.value)),qty:size,fee:BigInt(decimalInt(decimal(fee?.value??0),6)),atMs,maker:typeof x.aggressor==="boolean"?!x.aggressor:undefined};
}
export function parsePolyOrderUpdate(raw:unknown):OrderObservation|undefined{
  const f=object(raw);if(!f.orderSubscriptionUpdate)return;
  const x=object(object(f.orderSubscriptionUpdate).execution),type=string(x.type);
  if(!x.order)throw new Error("PolyUS execution missing order state");
  const obs=polyOrder(x.order);
  // REPLACE is never enabled in the current OMS. Preserve it for fail-closed handling,
  // and never interpret a modify rejection as cancellation of the original resting order.
  return {...obs,executionType:obs.executionType??type};
}
export class PolyPrivateStream{
  private socket?:WebSocket;
  private bootstrapped=false;private ordersReady=false;private balanceReady=false;private generation=0;
  private positions=new Map<string,Position>();
  private queued:Record<string,unknown>[]=[];
  constructor(private readonly client:Pick<PolyClient,"positions"|"auth"|"request">,private readonly onFrame:(frame:Record<string,unknown>)=>void,private readonly onDisconnect:(s:string)=>void,private readonly factory:SocketFactory=nativeSocket){}
  get ready(){return this.bootstrapped&&this.ordersReady&&this.balanceReady&&this.socket?.readyState===WebSocket.OPEN;}
  get snapshot(){return [...this.positions.values()];}
  connect(){
    this.socket?.close();const gen=++this.generation;this.bootstrapped=this.ordersReady=this.balanceReady=false;this.queued=[];this.positions.clear();
    const path="/v1/ws/private",ws=this.factory("wss://api.polymarket.us"+path,this.client.auth.headers("GET",path));this.socket=ws;
    const fail=(reason:string)=>{if(gen!==this.generation)return;this.bootstrapped=this.ordersReady=this.balanceReady=false;this.onDisconnect(reason);ws.close();};
    ws.addEventListener("open",()=>{for(const type of ["ORDER","ORDER_SNAPSHOT","POSITION","ACCOUNT_BALANCE"])ws.send(JSON.stringify({subscribe:{requestId:type,subscriptionType:"SUBSCRIPTION_TYPE_"+type}}));
      void this.client.positions().then(raw=>{if(gen!==this.generation||ws.readyState!==WebSocket.OPEN)return;for(const p of parsePositionSnapshot(raw))this.positions.set(p.marketId,p);this.bootstrapped=true;for(const f of this.queued)this.apply(f);this.queued=[];}).catch(()=>fail("PolyUS REST position bootstrap failed"));
      void this.client.request("GET","/v1/account/balances").then(raw=>{if(gen!==this.generation||ws.readyState!==WebSocket.OPEN)return;if(!array(object(raw).balances).map(object).some(x=>x.currency==="USD"))throw new Error("missing USD account");this.balanceReady=true;}).catch(()=>fail("PolyUS REST balance bootstrap failed"));
    });
    ws.addEventListener("message",evt=>{try{if(gen!==this.generation)return;const f=socketJson(evt.data);if(f.error)throw new Error("subscription error");
      if(f.orderSubscriptionSnapshot&&f.requestId==="ORDER_SNAPSHOT")this.ordersReady=object(f.orderSubscriptionSnapshot).eof===true;
      if(f.accountBalancesSnapshot)this.balanceReady=true;
      if(!this.bootstrapped&&f.positionSubscription)this.queued.push(f);else this.apply(f);
    }catch{fail("PolyUS private frame error");}});
    ws.addEventListener("close",()=>fail("PolyUS private stream closed"));ws.addEventListener("error",()=>fail("PolyUS private stream error"));return ws;
  }
  private apply(f:Record<string,unknown>){
    if(f.positionSubscription){
      const x=object(f.positionSubscription);
      const p=object(x.afterPosition);
      const marketId=string(p.marketSlug??x.marketSlug);
      const pos=parsePolyPosition(p,marketId);
      this.positions.set(pos.marketId,pos);
    }
    this.onFrame(f);
  }
  close(){this.generation++;this.bootstrapped=this.ordersReady=this.balanceReady=false;this.socket?.close();}
}

