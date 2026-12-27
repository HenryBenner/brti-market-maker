import {PolySequence,PolySequenceGap} from './sequence.js';
import {wsReceipt} from '../../core/action-latency.js';
import { parsePrice,parseQty } from "../../core/fixed-point.js";
import type { BookSnapshot,Level } from "../../core/types.js";
import { logThrottled } from "../../core/logger.js";
import type { ReplayEvent } from "../../sim/microstructure-replay.js";
import { array,object,decimal,string,nativeSocket,socketJson,type SocketFactory } from "../common.js";
import type { PolyAuth } from "./auth.js";
import {privateSocketReason} from "../private-schema.js";
import {classifyWsClose,classifyWsError,type WsDisconnect} from "../ws-disconnect.js";
export function parsePolyBook(raw:unknown,atMs=Date.now()):BookSnapshot{
  const m=object(raw);
  function levels(input:unknown):Level[]{return array(input??[]).map(row=>{const a=object(row),p=object(a.px);const qty=parseQty(decimal(a.qty));if(qty<0)throw new Error("negative book quantity");return {price:parsePrice(decimal(p.value)),qty};}).filter(r=>r.qty>0);}
  const bids=levels(m.bids).sort((a,b)=>b.price-a.price),asks=levels(m.offers).sort((a,b)=>a.price-b.price);
  if(bids[0]&&asks[0]&&bids[0].price>=asks[0].price)throw new Error("crossed PolyUS book");
  return {venue:"polymarket-us",marketId:string(m.marketSlug),atMs,bids,asks};
}
export function polyTrade(raw:unknown,atMs:number):Extract<ReplayEvent,{kind:"trade"}>|undefined{
  const f=object(raw);if(!f.trade)return;const t=object(f.trade),m=object(t.maker);
  const intent=m.intent;
  let side:"BID"|"ASK"|undefined;
  if(intent==="ORDER_INTENT_BUY_LONG"||intent==="ORDER_INTENT_SELL_SHORT")side="BID";
  else if(intent==="ORDER_INTENT_BUY_SHORT"||intent==="ORDER_INTENT_SELL_LONG")side="ASK";
  else if(intent==null||intent==="ORDER_INTENT_UNDEFINED"||intent==="ORDER_INTENT_UNSPECIFIED"||intent==="ORDER_INTENT_INVALID"){
    if(m.side==="ORDER_SIDE_BUY")side="BID";
    else if(m.side==="ORDER_SIDE_SELL")side="ASK";
  }
  if(!side)throw new Error("unknown PolyUS trade direction: maker.intent="+(typeof intent==="string"?intent:String(intent??"missing"))+", maker.side="+(typeof m.side==="string"?m.side:"missing or invalid"));
  const taker=t.taker&&typeof t.taker==="object"&&!Array.isArray(t.taker)?t.taker as Record<string,unknown>:undefined;
  const takerSide=taker?.side??t.taker_side??t.takerSide;
  const aggressor=takerSide==="ORDER_SIDE_BUY"||takerSide==="BUY"||takerSide==="buy"?"BID":takerSide==="ORDER_SIDE_SELL"||takerSide==="SELL"||takerSide==="sell"?"ASK":undefined;
  if(aggressor===side)logThrottled("PolyUS maker/taker direction conflict",String(t.marketSlug),{marketSlug:t.marketSlug,tradeId:t.id,makerIntent:intent,makerSide:m.side,takerSide,restingSide:side},5000);
  const quantity=parseQty(decimal(typeof t.quantity==="object"?object(t.quantity).value:t.quantity));
  if(quantity<=0)throw new Error("non-positive PolyUS trade quantity");
  return {kind:"trade",atMs,venue:"polymarket-us",marketId:string(t.marketSlug),restingSide:side,price:parsePrice(decimal(object(t.price).value)),qty:quantity};
}
const errorMessage=(err:unknown)=>err instanceof Error?err.message:String(err);
function marketSlug(raw:unknown):string|undefined{
  if(!raw||typeof raw!=="object"||Array.isArray(raw))return;
  const slug=(raw as Record<string,unknown>).marketSlug;
  return typeof slug==="string"&&slug.length?slug:undefined;
}
export function openPolyMarketStream(auth:PolyAuth,slugs:string[],onFrame:(x:Record<string,unknown>,event:ReplayEvent)=>void,onDisconnect:(s:string,kind?:"sequence_gap",detail?:WsDisconnect)=>void,onOpen:()=>void=()=>{},factory:SocketFactory=nativeSocket){
  const path="/v1/ws/markets",ws=factory("wss://api.polymarket.us"+path,auth.headers("GET",path));
  const subscribed=new Set(slugs),sequence=new PolySequence();let disconnected=false;
  function disconnect(reason:string,close=false,kind?:"sequence_gap",detail:WsDisconnect={kind:"fatal"}){
    if(disconnected)return;disconnected=true;
    try{onDisconnect(reason,kind,detail);}finally{if(close)ws.close();}
  }
  ws.addEventListener("open",()=>{try{for(const type of ["MARKET_DATA","TRADE"])ws.send(JSON.stringify({subscribe:{requestId:type,subscriptionType:"SUBSCRIPTION_TYPE_"+type,marketSlugs:[...subscribed]}}));onOpen();}catch(err){disconnect("PolyUS market subscription error: "+errorMessage(err),true);}});
  ws.addEventListener("message",wsReceipt<MessageEvent>("poly_market",evt=>{
    if(disconnected)return;
    try{
      const f=socketJson(evt.data),atMs=Date.now();
      if(f.error)throw new Error("subscription error: "+(typeof f.error==="string"?f.error:JSON.stringify(f.error)));
      // Envelope sequence is per subscription, including filtered-out broadcast trades.
      const scope="marketData" in f?"MARKET_DATA":"trade" in f?"TRADE":undefined;
      if(scope&&!sequence.accept("subscription:"+scope,f))return;
      if("marketData" in f){
        const slug=marketSlug(f.marketData);
        if(slug&&subscribed.has(slug)){
          // A bad subscribed book must still fail closed; it is not safe to quote stale depth.
          if(!sequence.accept("book:"+slug,object(f.marketData)))return;
          const book=parsePolyBook(f.marketData,atMs);
          onFrame(f,{kind:"book",atMs,book});
        }else if(!slug)logThrottled("PolyUS book ignored","missing-slug",{reason:"missing or invalid marketSlug"});
      }
      if("trade" in f){
        const slug=marketSlug(f.trade);
        if(!slug||!subscribed.has(slug)){
          logThrottled("PolyUS trade ignored",slug?"unsubscribed":"missing-slug",{marketSlug:slug,reason:slug?"unsubscribed market":"missing or invalid marketSlug"});
          return;
        }
        if(!sequence.accept("trade:"+slug,object(f.trade)))return;
        let trade:ReturnType<typeof polyTrade>;
        try{trade=polyTrade(f,atMs);}catch(err){
          // Isolate bad prints, not errors in downstream state or accounting callbacks.
          logThrottled("PolyUS malformed trade ignored","malformed",{marketSlug:slug,reason:errorMessage(err)});
          return;
        }
        if(trade)onFrame(f,trade);
      }
    }catch(err){if(err instanceof PolySequenceGap)disconnect("PolyUS market sequence resync: "+errorMessage(err),true,"sequence_gap",{kind:"transport"});else disconnect("PolyUS market frame error: "+errorMessage(err),true);}
  }));
  ws.addEventListener("error",evt=>{const reason="PolyUS market error"+privateSocketReason(evt);disconnect(reason,true,undefined,classifyWsError(reason));});ws.addEventListener("close",evt=>disconnect("PolyUS market closed"+privateSocketReason(evt),false,undefined,classifyWsClose(evt)));return ws;
}

