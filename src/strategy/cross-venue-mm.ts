import {randomUUID} from "node:crypto";
import {price,qty,snap} from "../core/fixed-point.js";
import {assertNonCrossing,type Quote,type Side,type CanonicalContract} from "../core/types.js";
import {binaryVariance,quoteCenters} from "../risk/inventory-skew.js";
import {polyMaintenance} from "../venues/polymarket-us/executor.js";
import {marketKey,type IQuotingStrategy,type QuoteContext} from "./interface.js";
import {logThrottled} from "../core/logger.js";
import {cancelLeadMs} from "../config/profiles.js";
export function quoteContract(c:CanonicalContract,ctx:QuoteContext):Quote[]{
  if(ctx.profile.liveClipBounds&&Math.ceil(ctx.profile.clipMin/c.minimumQty)*c.minimumQty>ctx.profile.clipMax){
    logThrottled("Live quote skipped: venue minimum/quantity increment incompatible with clip cap",marketKey(c.venue,c.marketId),{venue:c.venue,market:c.marketId,minimumTradeQty:c.minimumQty/100,maxClip:ctx.profile.clipMax/100},15000);return [];
  }
  const market=marketKey(c.venue,c.marketId),book=ctx.books.get(market),fair=ctx.fair.get(c.id);
  if(!book||!fair||!c.active||ctx.now-book.atMs>ctx.profile.maxFeedAgeMs||ctx.now>=c.windowEndMs-ctx.profile.cutoffSeconds*1000-cancelLeadMs(ctx.profile,c.venue)||ctx.now<c.windowStartMs||ctx.halted)return [];
  if(c.venue==="polymarket-us"&&polyMaintenance(ctx.now))return [];
  const tau=(c.windowEndMs-ctx.now)/1000;
  if(tau<=ctx.profile.gammaPauseSeconds&&(ctx.profile.gammaProtectWings||(fair.probability>.2&&fair.probability<.8)))return [];
  const net=ctx.netYes.get(c.id)??qty(0),localNet=ctx.venueYes.get(market)??qty(0);
  const centers=quoteCenters(fair.probability,net,ctx.profile.clipMin,ctx.profile.inventoryGamma,fair.varianceSeconds,ctx.profile.minHalfSpreadInt,ctx.freeRatio.get(c.venue)??0,localNet,ctx.profile.kVolInt?.[c.venue],ctx.profile.toxBufferInt?.[c.venue],ctx.profile.offloadHorizonSeconds);
  const results:Quote[]=[];
  for(const side of ["BID","ASK"] as const){
    if((side==="BID"&&book.asks.length===0)||(side==="ASK"&&book.bids.length===0))continue;
    const raw=side==="BID"?Math.min(centers.bid,book.asks[0].price-1):Math.max(centers.ask,book.bids[0].price+1);
    if(raw<=0||raw>=10_000)continue;
    try{
      const p=snap(price(raw),c.ticks,side);
      const free=Math.max(0,Math.min(1,ctx.freeRatio.get(c.venue)??0)),variance=binaryVariance(fair.probability,fair.varianceSeconds,ctx.profile.offloadHorizonSeconds);
      const direction=side==="BID"?1:-1,riskIncreasing=direction*net>0;
      const scale=Math.max(0,Math.min(1,free*2*(1-4*variance)*(riskIncreasing?1/(1+Math.abs(net)/ctx.profile.clipMin):1)));
      const target=ctx.profile.clipMin+(ctx.profile.clipMax-ctx.profile.clipMin)*scale;
      const clip=qty(Math.max(Math.ceil(ctx.profile.clipMin/c.minimumQty),Math.floor(target/c.minimumQty))*c.minimumQty);
      if(clip<c.minimumQty||clip>ctx.profile.clipMax)continue;
      results.push({contract:c,side,price:p,qty:clip,clientId:randomUUID()});
    }catch{continue;}
  }
  assertNonCrossing(results);return results;
}
export class CrossVenueMM implements IQuotingStrategy{
  readonly name="cross-venue-mm";
  quote(ctx:QuoteContext):Quote[]{
    const eligible=ctx.contracts.filter(c=>c.kind==="UP_DOWN");
    const pairs=new Map<string,Set<string>>();
    for(const c of eligible){const v=pairs.get(c.id)??new Set();v.add(c.venue);pairs.set(c.id,v);}
    const result=eligible.filter(c=>pairs.get(c.id)?.size===2).flatMap(c=>quoteContract(c,ctx));
    assertNonCrossing(result);return result;
  }
}
