import { parsePrice,parseQty } from "../../core/fixed-point.js";
import type { BookSnapshot,Level } from "../../core/types.js";
import { array,object,decimal,string,nativeSocket,socketJson,type SocketFactory } from "../common.js";
import type { PolyAuth } from "./auth.js";
export function parsePolyBook(raw:unknown,atMs=Date.now()):BookSnapshot{
  const m=object(raw);
  function levels(input:unknown):Level[]{return array(input??[]).map(row=>{const a=object(row),p=object(a.px);const qty=parseQty(decimal(a.qty));if(qty<0)throw new Error("negative book quantity");return {price:parsePrice(decimal(p.value)),qty};}).filter(r=>r.qty>0);}
  const bids=levels(m.bids).sort((a,b)=>b.price-a.price),asks=levels(m.offers).sort((a,b)=>a.price-b.price);
  if(bids[0]&&asks[0]&&bids[0].price>=asks[0].price)throw new Error("crossed PolyUS book");
  return {venue:"polymarket-us",marketId:string(m.marketSlug),atMs,bids,asks};
}
export function openPolyMarketStream(auth:PolyAuth,slugs:string[],onFrame:(x:Record<string,unknown>)=>void,onDisconnect:(s:string)=>void,onOpen:()=>void=()=>{},factory:SocketFactory=nativeSocket){
  const path="/v1/ws/markets",ws=factory("wss://api.polymarket.us"+path,auth.headers("GET",path));
  ws.addEventListener("open",()=>{for(const type of ["MARKET_DATA","TRADE"])ws.send(JSON.stringify({subscribe:{requestId:type,subscriptionType:"SUBSCRIPTION_TYPE_"+type,marketSlugs:slugs}}));onOpen();});
  ws.addEventListener("message",evt=>{try{const f=socketJson(evt.data);if(f.error)throw new Error("subscription error");onFrame(f);}catch{onDisconnect("PolyUS market frame error");ws.close();}});
  ws.addEventListener("error",()=>onDisconnect("PolyUS market error"));ws.addEventListener("close",()=>onDisconnect("PolyUS market closed"));return ws;
}

