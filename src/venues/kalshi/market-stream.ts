import { parsePrice,parseQty,qty,complement,decimalInt,type PriceInt,type QtyInt } from "../../core/fixed-point.js";
import type { BookSnapshot,Level,FillEvent } from "../../core/types.js";
import { array,object,string,nativeSocket,socketJson,type SocketFactory } from "../common.js";
import type { KalshiAuth } from "./auth.js";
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
export function parseKalshiFill(raw:unknown):FillEvent|undefined{
  const f=object(raw);if(f.type!=="fill")return;
  const m=object(f.msg),side=m.book_side;
  if(side!=="bid"&&side!=="ask")throw new Error("unknown Kalshi fill side");
  const atMs=Number(m.ts_ms),size=parseQty(string(m.count_fp));
  if(!Number.isSafeInteger(atMs)||size<=0)throw new Error("invalid Kalshi fill");
  return {venue:"kalshi",marketId:string(m.market_ticker),orderId:string(m.order_id),fillId:string(m.trade_id),side:side==="bid"?"BID":"ASK",price:parsePrice(string(m.yes_price_dollars)),qty:size,fee:BigInt(decimalInt(string(m.fee_cost),6)),atMs,...(typeof m.is_taker==='boolean'?{maker:!m.is_taker}:{})};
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
export function openKalshiStream(url:string,auth:KalshiAuth,tickers:string[],onFrame:(frame:Record<string,unknown>)=>void,onDisconnect:(reason:string)=>void,onOpen:()=>void=()=>{},factory:SocketFactory=nativeSocket,includePrivate=true){
  const ws=factory(url,auth.headers("GET",new URL(url).pathname));
  ws.addEventListener("open",()=>{if(tickers.length)ws.send(JSON.stringify({id:1,cmd:"subscribe",params:{channels:["orderbook_delta","trade"],market_tickers:tickers}}));if(includePrivate)ws.send(JSON.stringify({id:2,cmd:"subscribe",params:{channels:["fill","user_orders","market_positions","market_lifecycle_v2","order_group_updates"]}}));onOpen();});
  ws.addEventListener("message",evt=>{try{const frame=socketJson(evt.data);if(frame.type==="error")throw new Error("exchange subscription error");onFrame(frame);}catch{onDisconnect("Kalshi stream parse/subscription failure");ws.close();}});
  ws.addEventListener("error",()=>onDisconnect("Kalshi stream error"));ws.addEventListener("close",()=>onDisconnect("Kalshi stream closed"));return ws;
}

