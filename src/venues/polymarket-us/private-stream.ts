import { parseQty } from "../../core/fixed-point.js";
import type { Position } from "../../core/types.js";
import { array,object,string,decimal,nativeSocket,socketJson,type SocketFactory } from "../common.js";
import type { PolyClient } from "./client.js";
export function parsePolyPosition(raw:unknown,marketId?:string):Position{
  const p=object(raw);return {marketId:marketId??string(p.marketSlug),netYes:parseQty(decimal(p.netPositionDecimal)),available:parseQty(decimal(p.qtyAvailableDecimal))};
}
export function parsePositionSnapshot(raw:unknown):Position[]{
  const positions=object(raw).positions;
  if(Array.isArray(positions))return positions.map(p=>parsePolyPosition(p));
  return Object.entries(object(positions)).map(([id,p])=>parsePolyPosition(p,id));
}
export class PolyPrivateStream{
  private socket?:WebSocket;
  private bootstrapped=false;private ordersReady=false;private balanceReady=false;private generation=0;
  private positions=new Map<string,Position>();
  private queued:Record<string,unknown>[]=[];
  constructor(private readonly client:Pick<PolyClient,"positions"|"auth">,private readonly onFrame:(frame:Record<string,unknown>)=>void,private readonly onDisconnect:(s:string)=>void,private readonly factory:SocketFactory=nativeSocket){}
  get ready(){return this.bootstrapped&&this.ordersReady&&this.balanceReady&&this.socket?.readyState===WebSocket.OPEN;}
  get snapshot(){return [...this.positions.values()];}
  connect(){
    this.socket?.close();const gen=++this.generation;this.bootstrapped=this.ordersReady=this.balanceReady=false;this.queued=[];this.positions.clear();
    const path="/v1/ws/private",ws=this.factory("wss://api.polymarket.us"+path,this.client.auth.headers("GET",path));this.socket=ws;
    const fail=(reason:string)=>{if(gen!==this.generation)return;this.bootstrapped=this.ordersReady=this.balanceReady=false;this.onDisconnect(reason);ws.close();};
    ws.addEventListener("open",()=>{for(const type of ["ORDER","ORDER_SNAPSHOT","POSITION","ACCOUNT_BALANCE"])ws.send(JSON.stringify({subscribe:{requestId:type,subscriptionType:"SUBSCRIPTION_TYPE_"+type}}));
      void this.client.positions().then(raw=>{if(gen!==this.generation||ws.readyState!==WebSocket.OPEN)return;for(const p of parsePositionSnapshot(raw))this.positions.set(p.marketId,p);this.bootstrapped=true;for(const f of this.queued)this.apply(f);this.queued=[];}).catch(()=>fail("PolyUS REST position bootstrap failed"));
    });
    ws.addEventListener("message",evt=>{try{if(gen!==this.generation)return;const f=socketJson(evt.data);if(f.error)throw new Error("subscription error");
      if(f.orderSubscriptionSnapshot&&f.requestId==="ORDER_SNAPSHOT")this.ordersReady=object(f.orderSubscriptionSnapshot).eof===true;
      if(f.accountBalancesSnapshot)this.balanceReady=true;
      if(!this.bootstrapped&&f.positionSubscription)this.queued.push(f);else this.apply(f);
    }catch{fail("PolyUS private frame error");}});
    ws.addEventListener("close",()=>fail("PolyUS private stream closed"));ws.addEventListener("error",()=>fail("PolyUS private stream error"));return ws;
  }
  private apply(f:Record<string,unknown>){
    if(f.positionSubscription){const x=object(f.positionSubscription);for(const p of array(x.positions??[])){const pos=parsePolyPosition(p);this.positions.set(pos.marketId,pos);}}
    this.onFrame(f);
  }
  close(){this.generation++;this.bootstrapped=this.ordersReady=this.balanceReady=false;this.socket?.close();}
}

