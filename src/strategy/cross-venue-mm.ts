import {randomUUID} from "node:crypto";
import {price,qty,snap} from "../core/fixed-point.js";
import {assertNonCrossing,type BinaryQuoteTelemetry,type Quote,type Side,type CanonicalContract} from "../core/types.js";
import {binaryVariance,quoteGeometry} from "../risk/inventory-skew.js";
import {binaryQuoteDefense} from '../risk/binary-quote-defense.js';
import {polyMaintenance} from "../venues/polymarket-us/executor.js";
import {marketKey,type IQuotingStrategy,type QuoteContext} from "./interface.js";
import {logThrottled} from "../core/logger.js";
import {cancelLeadMs} from "../config/profiles.js";
import {gammaPaused} from "../config/strategy.js";
import {bookMid,blendFair,inventoryRoom,capQuote,minHalfSpread,tickSize} from "../risk/quote-controls.js";
import {usdOfiAdverseSide} from '../risk/usd-ofi.js';
export function quoteContract(c:CanonicalContract,ctx:QuoteContext):Quote[]{
  if(ctx.profile.liveClipBounds&&Math.ceil(ctx.profile.clipMin/c.minimumQty)*c.minimumQty>ctx.profile.clipMax){
    logThrottled("Live quote skipped: venue minimum/quantity increment incompatible with clip cap",marketKey(c.venue,c.marketId),{venue:c.venue,market:c.marketId,minimumTradeQty:c.minimumQty/100,maxClip:ctx.profile.clipMax/100},15000);return [];
  }
  const market=marketKey(c.venue,c.marketId),book=ctx.books.get(market),fair=ctx.fair.get(c.id);
  if(!book||!fair||!c.active||ctx.now<book.atMs||ctx.now-book.atMs>ctx.profile.maxFeedAgeMs||book.bids[0]&&book.asks[0]&&book.bids[0].price>=book.asks[0].price||ctx.now>=c.windowEndMs-ctx.profile.cutoffSeconds*1000-cancelLeadMs(ctx.profile,c.venue)||ctx.now<c.windowStartMs||ctx.halted)return [];
  if(c.venue==="polymarket-us"&&polyMaintenance(ctx.now))return [];
  const tau=(c.windowEndMs-ctx.now)/1000;
  if(gammaPaused(ctx.profile,tau,fair.probability))return [];
  const net=ctx.netYes.get(c.id)??qty(0),localNet=ctx.venueYes.get(market)??qty(0);
  const settings=ctx.profile.strategy,anchor=blendFair(fair.probability,bookMid(book),settings?.fairMidBlendAlpha??1);
  const halfSpread=minHalfSpread(c,anchor,ctx.profile.minHalfSpreadInt,settings);
  const centers=quoteGeometry(anchor,net,qty(Math.min(ctx.profile.clipMin,settings?.maxNetPosition??ctx.profile.clipMin)),ctx.profile.inventoryGamma,fair.varianceSeconds,halfSpread,ctx.freeRatio.get(c.venue)??0,localNet,ctx.profile.kVolInt?.[c.venue],ctx.profile.toxBufferInt?.[c.venue],ctx.profile.offloadHorizonSeconds);
  // The original reservation (log-odds inventory + scarcity preference) and
  // full half-spread (floor + legacy vol + toxicity) remain intact. The new
  // capped AS component adds only within remaining skew headroom; never
  // weaken a legacy reservation that is already beyond the configured cap.
  let defense:BinaryQuoteTelemetry|undefined,dynamicBid=0,dynamicAsk=0,extraHalfInt=0;
  const dynamic=settings?.dynamicBinaryQuoting;
  if(dynamic?.enabled){
    const d=binaryQuoteDefense(anchor*100,net/100,fair.sigmaBinCents??0,centers.half/100,ctx.rollingCreateErrRate??0,dynamic);
    extraHalfInt=Math.ceil((d.volAddCents+d.errAddCents)*100);
    const baselineReservationMidCents=(centers.center*10000-centers.preference)/100;
    const direction=Math.sign(d.skewCents);
    const priorSkew=Math.max(0,direction*(d.fairMidCents-baselineReservationMidCents));
    const appliedSkewCents=(direction*Math.min(Math.abs(d.skewCents),Math.max(0,dynamic.maxSkewCents-priorSkew)))||0;
    const effectiveReservationMidCents=baselineReservationMidCents-appliedSkewCents;
    const effectiveHalfInt=centers.half+extraHalfInt;
    defense={...d,baselineReservationMidCents,effectiveReservationMidCents,appliedSkewCents,effectiveHalfSpreadCents:effectiveHalfInt/100};
    dynamicBid=Math.floor(centers.center*10000-effectiveHalfInt-centers.preference-appliedSkewCents*100);
    dynamicAsk=Math.ceil(centers.center*10000+effectiveHalfInt-centers.preference-appliedSkewCents*100);
    ctx.binaryDiagnostics?.set(market,defense);
  }
  const toxicSide=usdOfiAdverseSide(ctx.usdOfiSigned??0,settings?.aggressorOfiWidenUsd??0);
  const results:Quote[]=[];
  for(const side of ["BID","ASK"] as const){
    if((side==="BID"&&book.asks.length===0)||(side==="ASK"&&book.bids.length===0))continue;
    const direction=side==="BID"?1:-1;
    const inventoryWiden=settings&&Math.max(direction*net,direction*localNet)>=settings.inventorySkewStart?settings.inventoryWidenInt:0;
    // Flow never shifts the anchor, raises order size or improves the opposite quote.
    const ofiWiden=settings&&toxicSide&&(side===toxicSide||c.kind==='RANGE')?settings.aggressorOfiWidenTicks*tickSize(c,centers[side==='BID'?'bid':'ask']):0;
    const widen=inventoryWiden+ofiWiden;
    const staticCenter=side==='BID'?centers.bid:centers.ask;
    let sideCenter=defense?(side==='BID'?dynamicBid:dynamicAsk):staticCenter;
    // If local and matched-market exposure have opposite signs, the AS
    // shift must never improve a quote that accumulates venue-local risk.
    if(defense&&(direction*net>0||direction*localNet>0))sideCenter=side==='BID'?Math.min(sideCenter,staticCenter-extraHalfInt):Math.max(sideCenter,staticCenter+extraHalfInt);
    let raw=side==="BID"?Math.min(sideCenter-widen,book.asks[0].price-1):Math.max(sideCenter+widen,book.bids[0].price+1);
    if(defense){
      // Inward clamping (a too-low BID raised to 1c, or too-high ASK
      // lowered to 99c) would erase the spread floor. Suppress those sides.
      if(side==='BID'&&raw<100||side==='ASK'&&raw>9900)continue;
      raw=side==='BID'?Math.min(raw,9900):Math.max(raw,100);
    }
    if(raw<=0||raw>=10_000)continue;
    try{
      const p=snap(price(raw),c.ticks,side);
      if(defense&&(p<100||p>9900))continue;
      const free=Math.max(0,Math.min(1,ctx.freeRatio.get(c.venue)??0)),variance=binaryVariance(fair.probability,fair.varianceSeconds,ctx.profile.offloadHorizonSeconds);
      const riskIncreasing=direction*net>0;
      const scale=Math.max(0,Math.min(1,free*2*(1-4*variance)*(riskIncreasing?1/(1+Math.abs(net)/ctx.profile.clipMin):1)));
      const target=ctx.profile.clipMin+(ctx.profile.clipMax-ctx.profile.clipMin)*scale;
      const clip=qty(Math.max(Math.ceil(ctx.profile.clipMin/c.minimumQty),Math.floor(target/c.minimumQty))*c.minimumQty);
      if(clip<c.minimumQty||clip>ctx.profile.clipMax)continue;
      const q={contract:c,side,price:p,qty:clip,clientId:randomUUID(),...(defense?{binaryDefense:defense}:{})};
      if(!settings){results.push(q);continue;}
      const room=inventoryRoom(q,ctx.netYes,ctx.venueYes,[],settings.maxNetPosition);
      const peers=Math.max(1,new Set(ctx.contracts.filter(x=>x.id===c.id).map(x=>x.venue)).size);
      const min=ctx.profile.liveMinClipExplicit?ctx.profile.clipMin:c.minimumQty;
      const limited=capQuote(q,Math.min(room,Math.max(min,room/peers)),min);
      if(limited)results.push(limited);
    }catch{continue;}
  }
  assertNonCrossing(results);return results;
}
export class CrossVenueMM implements IQuotingStrategy{
  readonly name="cross-venue-mm";
  quote(ctx:QuoteContext):Quote[]{
    const venues=ctx.profile.enabledVenues??['kalshi','polymarket-us'];
    const eligible=ctx.contracts.filter(c=>c.kind==="UP_DOWN"&&venues.includes(c.venue));
    const pairs=new Map<string,Set<string>>();
    for(const c of eligible){const v=pairs.get(c.id)??new Set();v.add(c.venue);pairs.set(c.id,v);}
    const candidates=eligible.filter(c=>pairs.get(c.id)?.size===venues.length).flatMap(c=>quoteContract(c,ctx)),result:Quote[]=[];
    for(const q of candidates){
      const settings=ctx.profile.strategy;
      const limited=settings?capQuote(q,inventoryRoom(q,ctx.netYes,ctx.venueYes,result.map(x=>({...x,remaining:x.qty})),settings.maxNetPosition),ctx.profile.liveMinClipExplicit?ctx.profile.clipMin:q.contract.minimumQty):q;
      if(limited)result.push(limited);
    }
    assertNonCrossing(result);return result;
  }
}
