import {wsReceipt,actionTrigger} from '../../core/action-latency.js';
import { parsePrice,parseQty,qty,complement,type PriceInt,type QtyInt } from "../../core/fixed-point.js";
import type { BookSnapshot,Level,FillEvent } from "../../core/types.js";
import { array,object,string,nativeSocket,socketJson,type SocketFactory } from "../common.js";
import type { KalshiAuth } from "./auth.js";
import {classifyWsClose,classifyWsError,fatalWsReason,type WsDisconnect} from "../ws-disconnect.js";
import {privateQty,privatePrice,privateMoney,privateId,privateFlag,privateErrorMessage,privateSocketReason,privateSubscriptionError,reportPrivateFrameError} from "../private-schema.js";
function levels(raw:unknown):Map<PriceInt,QtyInt>{
  const result=new Map<PriceInt,QtyInt>();for(const item of array(raw??[])){const [p,q]=array(item);const size=parseQty(string(q));if(size<0)throw new Error("negative book size");if(size>0)result.set(parsePrice(string(p)),size);}return result;
}
function snapshot(marketId:string,yes:Map<PriceInt,QtyInt>,no:Map<PriceInt,QtyInt>,atMs:number,sequence?:number):BookSnapshot{
  const bids:Level[]=[...yes].map(([price,qty])=>({price,qty})).sort((a,b)=>b.price-a.price);
  const asks:Level[]=[...no].map(([price,qty])=>({price:complement(price),qty})).sort((a,b)=>a.price-b.price);
  if(bids[0]&&asks[0]&&bids[0].price>=asks[0].price)throw new Error("crossed Kalshi book");
  return {venue:"kalshi",marketId,atMs,sequence,bids,asks};
}
export function parseOrderbookFp(marketId:string,raw:unknown,atMs=Date.now()):BookSnapshot{
  const book=object(object(raw).orderbook_fp);return snapshot(marketId,levels(book.yes_dollars),levels(book.no_dollars),atMs);
}
export function parseKalshiFill(raw:unknown,localRecvTsMs=actionTrigger()?.localRecvTsMs):FillEvent|undefined{
  const f=object(raw);if(f.type!=="fill")return;
  const m=object(f.msg),side=m.book_side;
  if(side!=="bid"&&side!=="ask")throw new Error("unknown Kalshi fill side");
  const time=m.ts_ms??m.ts,atMs=(typeof time==='number'||typeof time==='string'&&/^\d+$/.test(time))?Number(time)*(m.ts_ms==null?1000:1):NaN,size=privateQty(m.count_fp,'Kalshi count_fp'),taker=privateFlag(m.is_taker,'Kalshi is_taker');
  if(!Number.isSafeInteger(atMs)||atMs<0||size<=0)throw new Error("invalid Kalshi fill");
  return {venue:"kalshi",marketId:privateId(m.market_ticker??m.ticker,'Kalshi market_ticker'),orderId:privateId(m.order_id,'Kalshi order_id'),fillId:privateId(m.trade_id,'Kalshi trade_id'),side:side==="bid"?"BID":"ASK",price:privatePrice(m.yes_price_dollars,'Kalshi yes_price_dollars'),qty:size,fee:privateMoney(m.fee_cost,'Kalshi fee_cost'),atMs,...(localRecvTsMs===undefined?{}:{venueFillTsMs:atMs,localRecvTsMs}),maker:taker===undefined?undefined:!taker};
}
export class KalshiBooks {
  private books=new Map<string,{yes:Map<PriceInt,QtyInt>;no:Map<PriceInt,QtyInt>}>();
  private seq=new Map<number,number>();
  reset(){this.books.clear();this.seq.clear();}
  handle(raw:unknown,atMs=Date.now()):BookSnapshot|undefined{
    const frame=object(raw);
    if(frame.type!=="orderbook_snapshot"&&frame.type!=="orderbook_delta")return;
    const sid=Number(frame.sid),sequence=Number(frame.seq);if(!Number.isSafeInteger(sid)||!Number.isSafeInteger(sequence))throw new Error("missing book sequence");
    const prior=this.seq.get(sid);if(prior!==undefined&&sequence!==prior+1){this.reset();throw new Error("Kalshi book sequence gap");}
    this.seq.set(sid,sequence);
    const m=object(frame.msg),ticker=string(m.market_ticker);
    if(frame.type==="orderbook_snapshot")this.books.set(ticker,{yes:levels(m.yes_dollars_fp),no:levels(m.no_dollars_fp)});
    else{
      const b=this.books.get(ticker);if(!b)throw new Error("delta before snapshot");
      if(m.side!=="yes"&&m.side!=="no")throw new Error("invalid book side");
      const side=b[m.side],p=parsePrice(string(m.price_dollars)),size=qty((side.get(p)??0)+parseQty(string(m.delta_fp)));
      if(size<0)throw new Error("negative book size");if(size===0)side.delete(p);else side.set(p,size);
    }
    const b=this.books.get(ticker)!;return snapshot(ticker,b.yes,b.no,atMs,sequence);
  }
}
export const KALSHI_PRIVATE_CHANNELS=['fill','user_orders','market_positions','market_lifecycle_v2','order_group_updates'] as const;
export class KalshiPrivateSubscriptions{
  private readonly confirmed=new Set<string>();
  observe(f:Record<string,unknown>){if(f.type==='subscribed'){const channel=object(f.msg).channel;if(typeof channel==='string')this.confirmed.add(channel);}}
  get ready(){return KALSHI_PRIVATE_CHANNELS.every(c=>this.confirmed.has(c));}
}
/** Classify only explicit server error frames, never exceptions thrown by a
 * book/fill parser or a strategy callback. Unknown codes remain fail-closed. */
function subscriptionDisconnect(msg:Record<string,unknown>,reason:string):WsDisconnect{
  if(fatalWsReason(reason))return {kind:'fatal'};
  const rawCode=msg.code,code=typeof rawCode==='number'?rawCode:typeof rawCode==='string'&&/^\d+$/.test(rawCode)?Number(rawCode):undefined;
  // Kalshi WS quick start: 10 channel error, 18 command timeout,
  // 25 subscription buffer overflow and 27 transient subscription throttling.
  // These require a fresh subscription, not continued use of the old stream.
  const message=typeof msg.message==='string'?msg.message:typeof msg.msg==='string'?msg.msg:'';
  const recoverable=[10,18,25,27].includes(code??-1)||rawCode==null&&/\bsubscription buffer overflow(?:ed)?\b/i.test(message);
  return {kind:recoverable?'transport':'fatal'};
}
export function openKalshiStream(url:string,auth:KalshiAuth,tickers:string[],onFrame:(frame:Record<string,unknown>)=>void,onDisconnect:(reason:string,detail:WsDisconnect)=>void,onOpen:()=>void=()=>{},factory:SocketFactory=nativeSocket,includePrivate=true){
  const ws=factory(url,auth.headers("GET",new URL(url).pathname));
  let failed=false;
  const fail=(reason:string,detail:WsDisconnect={kind:"fatal"})=>{if(failed)return;failed=true;onDisconnect(reason,detail);ws.close();};
  ws.addEventListener("open",()=>{try{if(failed)return;if(tickers.length)ws.send(JSON.stringify({id:1,cmd:"subscribe",params:{channels:["orderbook_delta","trade"],market_tickers:tickers}}));if(includePrivate)ws.send(JSON.stringify({id:2,cmd:"subscribe",params:{channels:KALSHI_PRIVATE_CHANNELS}}));onOpen();}catch(e){fail('Kalshi subscription failed: '+privateErrorMessage(e));}});
  ws.addEventListener("message",wsReceipt<MessageEvent>(includePrivate?"kalshi_private":"kalshi_market",evt=>{let frame:Record<string,unknown>|undefined;try{if(failed)return;frame=socketJson(evt.data);if(frame.type==="error"){
    const msg=object(frame.msg),error=privateSubscriptionError('exchange subscription error',msg);
    const reason=includePrivate?reportPrivateFrameError('kalshi',frame,error):privateErrorMessage(error);
    fail("Kalshi stream parse/subscription failure: "+reason,subscriptionDisconnect(msg,reason));return;
  }if(includePrivate&&(typeof frame.type!=='string'||!frame.type))throw new Error('missing Kalshi frame type');onFrame(frame);}catch(e){const reason=includePrivate?reportPrivateFrameError('kalshi',frame,e):privateErrorMessage(e);fail("Kalshi stream parse/subscription failure: "+reason);}}));
  ws.addEventListener("error",evt=>{const reason="Kalshi stream error"+privateSocketReason(evt);fail(reason,classifyWsError(reason));});ws.addEventListener("close",evt=>fail("Kalshi stream closed"+privateSocketReason(evt),classifyWsClose(evt)));return ws;
}

