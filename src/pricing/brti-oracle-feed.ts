import {wsReceipt} from '../core/action-latency.js';
import { object,string,decimal,array,nativeSocket,socketJson,errorDetails,redactDiagnosticText,type SocketFactory } from "../venues/common.js";
import {classifyWsClose,classifyWsError,type WsDisconnect} from '../venues/ws-disconnect.js';
import {privateSocketReason} from '../venues/private-schema.js';
import type { SpotAsset } from "./aggressor-flow.js";
import type { KalshiAuth } from "../venues/kalshi/auth.js";
export interface BrtiTick { atMs:number; receivedMs:number; value:number; hz:1|5; trailingAverage?:number; aligned?:{startMs:number;endMs:number;count:number;average:number} }
export function parseBrti(raw:unknown,receivedMs=Date.now()):BrtiTick|undefined{
  const f=object(raw);if(f.type!=="cfbenchmarks_value"&&f.type!=="cfbenchmarks_value_5hz")return;
  const m=object(f.msg);if(m.index_id!=="BRTI")return;
  const inner=typeof m.data==="string"?object(JSON.parse(m.data)):{};
  const hz=f.type==="cfbenchmarks_value_5hz"?5:1;
  const value=Number(decimal(hz===5?m.value_usd:inner.value)),atMs=Number(hz===5?m.source_ts_ms:inner.time);
  if(!Number.isFinite(value)||value<=0||!Number.isSafeInteger(atMs))throw new Error("invalid BRTI tick");
  const result:BrtiTick={value,atMs,receivedMs,hz};
  if(m.avg_60s_data)result.trailingAverage=Number(decimal(object(m.avg_60s_data).value));
  if(m.last_60s_windowed_average_15min){
    const a=object(m.last_60s_windowed_average_15min);
    const count=Number(a.window_size),average=Number(decimal(a.value)),startMs=Number(a.window_start_ts_ms),endMs=Number(a.window_end_ts_exclusive);
    if(!Number.isInteger(count)||count<1||count>60||!Number.isFinite(average)||!Number.isSafeInteger(startMs)||!Number.isSafeInteger(endMs))throw new Error("invalid aligned average");
    result.aligned={count,average,startMs,endMs};
  }
  return result;
}
type FeedDisconnect=(reason:string,detail:WsDisconnect)=>void;
function feedSocketEvents(ws:WebSocket,label:string,disconnected:FeedDisconnect){
  // Preserve close codes/auth details and avoid an error+close double retry.
  // An auth close after a transport error must still reach the runtime.
  ws.addEventListener("close",e=>{const detail=classifyWsClose(e),reason=(e as CloseEvent).reason;disconnected(label+" disconnected"+(reason?": "+redactDiagnosticText(reason):""),detail);});
  ws.addEventListener("error",e=>{const reason=label+" socket error"+privateSocketReason(e);disconnected(reason,classifyWsError(reason));});
}
function subscriptionError(f:Record<string,unknown>,fallback:string){
  const nested=f.error&&typeof f.error==='object'?f.error as Record<string,unknown>:f.msg&&typeof f.msg==='object'?f.msg as Record<string,unknown>:{};
  const hint=[f.code,f.message,typeof f.error==='string'?f.error:undefined,nested.code,nested.message].filter(v=>typeof v==='string'||typeof v==='number').join(' ');
  return new Error(fallback+(hint?": "+redactDiagnosticText(hint):""));
}
export function openBrti(auth:KalshiAuth,onTick:(tick:BrtiTick,raw:unknown)=>void,onDisconnect:FeedDisconnect,factory:SocketFactory=nativeSocket){
  const url="wss://external-feeds.kalshi.com/trade-api/v2/external-feeds",ws=factory(url,auth.headers("GET",new URL(url).pathname));
  ws.addEventListener("open",()=>{for(const [i,channel] of ["cfbenchmarks_value","cfbenchmarks_value_5hz"].entries())ws.send(JSON.stringify({id:i+1,cmd:"subscribe",params:{channels:[channel],index_ids:["BRTI"]}}));});
  ws.addEventListener("message",wsReceipt<MessageEvent>("brti",e=>{try{const f=socketJson(e.data);if(f.type==="error")throw subscriptionError(f,"BRTI subscription failure");const tick=parseBrti(f);if(tick)onTick(tick,f);}catch(e){onDisconnect("BRTI parse error: "+errorDetails(e).message,{kind:'fatal'});ws.close();}}));
  feedSocketEvents(ws,"BRTI",onDisconnect);return ws;
}
export type SpotSource="coinbase"|"kraken"|"binance";
export interface SpotTick { source:SpotSource; atMs:number; bid:number; ask:number; bidQty:number; askQty:number; signedFlow:number; depleted:boolean }
export class OracleState{
  private brti?:BrtiTick;private seconds=new Map<number,number>();
  private spots=new Map<SpotSource,SpotTick>();private returns:{atMs:number;value:number}[]=[];private previousSecond?:number;private previousSecondMs?:number;
  private lastSecondMs=-Infinity;private lastSecondReceivedMs=-Infinity;private lastSampleMs=-Infinity;
  reset(){this.resetGap();this.seconds.clear();this.returns=[];this.lastSampleMs=-Infinity;}
  private prune(now:number){while(this.returns.length&&(this.returns.length>120||now-this.returns[0].atMs>180000))this.returns.shift();while(this.seconds.size&&now-this.seconds.keys().next().value!>180000)this.seconds.delete(this.seconds.keys().next().value!);}
  // Require fresh feeds and do not bridge an outage. Retain recent valid returns and aligned settlement ticks.
  resetGap(){this.brti=undefined;this.spots.clear();this.previousSecond=undefined;this.previousSecondMs=undefined;this.lastSecondMs=-Infinity;this.lastSecondReceivedMs=-Infinity;}
  ingestBrti(t:BrtiTick){
    if(t.hz===5&&(!this.brti||t.atMs>=this.brti.atMs))this.brti=t;
    if(t.hz===1&&t.atMs>this.lastSampleMs){
      this.lastSampleMs=t.atMs;
      this.lastSecondMs=t.atMs;this.lastSecondReceivedMs=t.receivedMs;this.seconds.set(Math.floor(t.atMs/1000)*1000,t.value);
      const dt=this.previousSecondMs===undefined?NaN:(t.atMs-this.previousSecondMs)/1000;
      if(this.previousSecond&&dt>0&&dt<=10)this.returns.push({atMs:t.atMs,value:Math.log(t.value/this.previousSecond)/Math.sqrt(Math.max(1,dt))});
      this.previousSecond=t.value;this.previousSecondMs=t.atMs;this.prune(t.atMs);
      while(this.seconds.size>180)this.seconds.delete(this.seconds.keys().next().value!);
    }
  }
  ingestSpot(t:SpotTick){if(t.bid<=0||t.ask<=t.bid||t.bidQty<0||t.askQty<0||!Number.isFinite(t.signedFlow))throw new Error("invalid spot tick");this.spots.set(t.source,t);}
  diagnostics(now:number){
    this.prune(now);
    const age=(at:number|undefined)=>at!==undefined&&Number.isFinite(at)?now-at:null;
    return {maxAgeMs:1500,brti5SourceAgeMs:age(this.brti?.atMs),brti5ReceivedAgeMs:age(this.brti?.receivedMs),
      brti1SourceAgeMs:age(this.lastSecondMs),brti1ReceivedAgeMs:age(this.lastSecondReceivedMs),
      coinbaseL2AgeMs:age(this.spots.get("coinbase")?.atMs),krakenL2AgeMs:age(this.spots.get("kraken")?.atMs),
      volatilitySamples:this.returns.length,volatilitySamplesRequired:20};
  }
  /** Same transport freshness conditions used by snapshot(), without model warmup. */
  feedsFresh(now:number){
    const d=this.diagnostics(now);
    return [d.brti5SourceAgeMs,d.brti5ReceivedAgeMs,d.brti1SourceAgeMs,d.coinbaseL2AgeMs,d.krakenL2AgeMs].every(age=>age!==null&&age<=d.maxAgeMs);
  }
  snapshot(now:number,endMs:number,beta=0.5){
    this.prune(now);
    if(!this.brti||now-this.brti.receivedMs>1500||now-this.brti.atMs>1500)throw new Error("stale BRTI");
    const fresh=[...this.spots.values()].filter(s=>now-s.atMs<=1500);
    const stale=(["coinbase","kraken"] as const).filter(source=>!fresh.some(s=>s.source===source));
    if(stale.length)throw new Error("stale constituent feeds: "+stale.join(", "));
    if(now-this.lastSecondMs>1500)throw new Error("stale BRTI 1Hz");
    if(this.returns.length<20)throw new Error("volatility warmup");
    const leads=fresh.filter(s=>s.source!=="binance").map(s=>(s.bid+s.ask)/2);
    const lead=leads.reduce((a,b)=>a+b,0)/leads.length;
    const mean=this.returns.reduce((a,b)=>a+b.value,0)/this.returns.length;
    const sigma=Math.sqrt(this.returns.reduce((a,b)=>a+(b.value-mean)**2,0)/(this.returns.length-1));
    const ticks=[...this.seconds].filter(([at])=>at>endMs-60_000&&at<=Math.min(now,endMs)).sort((a,b)=>a[0]-b[0]);
    const expected=Math.max(0,Math.min(60,Math.floor((now-(endMs-60_000))/1000)));
    if(expected>0&&(ticks.length!==expected||ticks.some(([at],i)=>at!==endMs-60_000+(i+1)*1000)))throw new Error("missing aligned settlement ticks");
    return {spot:this.brti.value,nowcast:this.brti.value+beta*(lead-this.brti.value),sigma1s:sigma,printed:ticks.length,realizedAverage:ticks.length?ticks.reduce((sum,[,v])=>sum+v,0)/ticks.length:undefined,spots:fresh};
  }
}
/** Stateful L2 normalizer. Spot quantities and index prices are observational, not order money. */
export class SpotBook{
  private bids=new Map<number,number>();private asks=new Map<number,number>();private previous?:SpotTick;
  constructor(readonly source:SpotSource){}
  update(rows:readonly {side:"bid"|"ask";price:number;qty:number}[],atMs:number,reset=false,signedFlow=0):SpotTick|undefined{
    if(reset){this.bids.clear();this.asks.clear();this.previous=undefined;}
    for(const r of rows){if(!Number.isFinite(r.price)||!Number.isFinite(r.qty)||r.price<=0||r.qty<0)throw new Error("invalid spot level");const m=r.side==="bid"?this.bids:this.asks;if(r.qty===0)m.delete(r.price);else m.set(r.price,r.qty);}
    if(this.source==="kraken"){for(const [levels,descending] of [[this.bids,true],[this.asks,false]] as const)for(const p of [...levels.keys()].sort((a,b)=>descending?b-a:a-b).slice(10))levels.delete(p);}
    if(!this.bids.size||!this.asks.size)return;
    const bid=Math.max(...this.bids.keys()),ask=Math.min(...this.asks.keys()),bidQty=this.bids.get(bid)!,askQty=this.asks.get(ask)!;
    if(bid>=ask)return;
    const old=this.previous;const flow=old?(bid>old.bid?bidQty:bid===old.bid?bidQty-old.bidQty:-old.bidQty)-(ask<old.ask?askQty:ask===old.ask?askQty-old.askQty:-old.askQty):0;
    const tick={source:this.source,atMs,bid,ask,bidQty,askQty,signedFlow:signedFlow||flow,depleted:!!old&&(bid<old.bid||ask>old.ask||bidQty<old.bidQty/2||askQty<old.askQty/2)};
    this.previous=tick;return tick;
  }
}
export function openSpotStreams(onTick:(tick:SpotTick,raw:unknown)=>void,onDisconnect:FeedDisconnect,asset:SpotAsset="BTC",factory:SocketFactory=nativeSocket):WebSocket[]{
  const specs=[
    {source:"coinbase" as const,url:"wss://advanced-trade-ws.coinbase.com",subscribe:{type:"subscribe",product_ids:[asset+"-USD"],channel:"level2"}},
    {source:"kraken" as const,url:"wss://ws.kraken.com/v2",subscribe:{method:"subscribe",params:{channel:"book",symbol:[asset+"/USD"],depth:10}}}
  ];
  return specs.map(spec=>{
    const ws=factory(spec.url,{}),book=new SpotBook(spec.source);
    ws.addEventListener("open",()=>{if(spec.subscribe)ws.send(JSON.stringify(spec.subscribe));});
    ws.addEventListener("message",wsReceipt<MessageEvent>(spec.source+"_l2",e=>{try{
      const f=socketJson(e.data),now=Date.now();if(f.success===false||f.type==="error")throw subscriptionError(f,"spot subscription failure");
      if(spec.source==="coinbase"&&f.channel==="l2_data"){
        for(const event of array(f.events)){const ev=object(event);const rows=array(ev.updates).map(r=>{const x=object(r);return {side:x.side==="bid"?"bid" as const:"ask" as const,price:Number(x.price_level),qty:Number(x.new_quantity)};});const t=book.update(rows,now,ev.type==="snapshot");if(t)onTick(t,f);}
      }else if(spec.source==="kraken"&&f.channel==="book"){
        for(const event of array(f.data)){const ev=object(event);const rows=(["bids","asks"] as const).flatMap(k=>array(ev[k]??[]).map(r=>{const x=object(r);return {side:k==="bids"?"bid" as const:"ask" as const,price:Number(x.price),qty:Number(x.qty)};}));const t=book.update(rows,now,f.type==="snapshot");if(t)onTick(t,f);}
      }
    }catch(e){onDisconnect(spec.source+" spot frame error: "+errorDetails(e).message,{kind:'fatal'});ws.close();}}));
    feedSocketEvents(ws,spec.source+" spot",onDisconnect);return ws;
  });
}
