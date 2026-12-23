import {parsePrice,parseQty,price,qty,type TickRange} from "../core/fixed-point.js";
import type {CanonicalContract,ContractKind} from "../core/types.js";
import {array,object,string,decimal} from "../venues/common.js";
export interface SettlementAttestation{
  oracle:"CF_BRTI_60S";tieToYes:true;rangeUpperExclusive?:true;kind:ContractKind;source:string;
}
function verify(a:SettlementAttestation,kind:ContractKind){if(a.oracle!=="CF_BRTI_60S"||a.tieToYes!==true||a.kind!==kind||!a.source.trim()||(kind==="RANGE"&&a.rangeUpperExclusive!==true))throw new Error("unverified settlement conventions");}
function time(v:unknown){const n=Date.parse(string(v));if(!Number.isSafeInteger(n))throw new Error("invalid window timestamp");return n;}
function strike(v:unknown):string{
  const s=decimal(v);if(!/^\d+(\.\d+)?$/.test(s)||!Number.isFinite(Number(s))||Number(s)<=0)throw new Error("invalid strike");
  const [whole,frac=""]=s.split(".");const f=frac.replace(/0+$/,"");return BigInt(whole).toString()+(f?"."+f:"");
}
function canonicalKey(c:Omit<CanonicalContract,"id">){return [c.asset,c.oracle,c.kind,c.windowStartMs,c.windowEndMs,c.strike,c.upperStrike??"",c.tieToYes].join(":");}
function finalize(c:Omit<CanonicalContract,"id">):CanonicalContract{
  if(c.windowStartMs>=c.windowEndMs||c.minimumQty<=0||!c.ticks.length||c.ticks.some(r=>r.step<=0||r.end<r.start||(r.end-r.start)%r.step!==0)||c.kind==="RANGE"&&(!c.upperStrike||Number(c.upperStrike)<=Number(c.strike)))throw new Error("invalid canonical contract");
  return {...c,id:canonicalKey(c)};
}
export function kalshiContract(raw:unknown,a:SettlementAttestation,windowSeconds:number):CanonicalContract{
  const m=object(object(raw).market??raw),ticker=string(m.ticker),kind=a.kind;verify(a,kind);
  if(!/^KXBTC(?:15M|D)?-/.test(ticker))throw new Error("unsupported Kalshi series");
  if((kind==="UP_DOWN")!==ticker.startsWith("KXBTC15M-"))throw new Error("series and contract kind mismatch");
  const windowEndMs=time(m.close_time);
  if(kind==="ABOVE_BELOW"&&m.strike_type!=="greater_or_equal"&&m.strike_type!=="greater")throw new Error("unsupported ladder direction");
  if(kind==="RANGE"&&m.strike_type!=="between")throw new Error("unsupported range type");
  const tickRanges:TickRange[]=array(m.price_ranges).map(r=>{const x=object(r);return {start:parsePrice(string(x.start)),end:parsePrice(string(x.end)),step:parsePrice(string(x.step))};});
  return finalize({venue:"kalshi",marketId:ticker,eventId:string(m.event_ticker),asset:"BTC",kind,windowStartMs:windowEndMs-windowSeconds*1000,windowEndMs,strike:strike(m.floor_strike),upperStrike:kind==="RANGE"?strike(m.cap_strike):undefined,oracle:a.oracle,tieToYes:a.tieToYes,ticks:tickRanges,minimumQty:m.fractional_trading_enabled===true?qty(1):qty(100),active:m.status==="active"||m.status==="open",...(typeof m.exchange_index==="number"&&Number.isSafeInteger(m.exchange_index)&&m.exchange_index>=0?{exchangeIndex:m.exchange_index}:{})});
}
export function polyContract(raw:unknown,a:SettlementAttestation):CanonicalContract{
  const m=object(object(raw).market??raw),terms=object(m.assetPriceTerms),asset=object(terms.asset),kind=a.kind;verify(a,kind);
  if(string(asset.symbol).toUpperCase()!=="BTC"||!["BRTI","CF_BRTI"].includes(string(terms.indexSymbol).toUpperCase()))throw new Error("not a BRTI BTC contract");
  const marketType=string(terms.marketType);if(marketType!==kind&&marketType!=="ASSET_PRICE_MARKET_TYPE_"+kind)throw new Error("asset terms kind mismatch");
  if(kind!=="RANGE"&&typeof terms.direction==='string'&&/(?:DOWN|BELOW|LESS_THAN|LESS_OR_EQUAL)$/.test(terms.direction))throw new Error('unsupported inverse YES direction');
  const getStrike=(field:string)=>strike(object(terms[field]).value);
  const step=parsePrice(decimal(m.orderPriceMinTickSize));if(step<=0)throw new Error("invalid tick size");
  const min=price(step),max=price(Math.floor(9999/step)*step);
  const start=time(terms.windowStart),end=time(terms.windowEnd);
  // The public market schema may omit eventSlug. Group a verified BTC settlement window conservatively.
  const eventId=typeof m.eventSlug==='string'?m.eventSlug:typeof m.eventId==='string'?m.eventId:`BTC:${kind}:${start}:${end}`;
  return finalize({venue:"polymarket-us",marketId:string(m.slug),eventId,asset:"BTC",kind,windowStartMs:start,windowEndMs:end,strike:getStrike(kind==="UP_DOWN"?"priceToBeat":kind==="RANGE"?"rangeLower":"strike"),upperStrike:kind==="RANGE"?getStrike("rangeUpper"):undefined,oracle:a.oracle,tieToYes:a.tieToYes,ticks:[{start:min,end:max,step}],minimumQty:parseQty(decimal(m.minimumTradeQty)),active:m.active===true&&m.closed!==true&&m.tradable!==false});
}
export function matchContracts(contracts:readonly CanonicalContract[]):{kalshi:CanonicalContract;poly:CanonicalContract}[]{
  const groups=new Map<string,CanonicalContract[]>();
  for(const c of contracts){if(!c.active||c.id!==canonicalKey(c))continue;const g=groups.get(c.id)??[];g.push(c);groups.set(c.id,g);}
  return [...groups.values()].filter(g=>g.length===2&&g[0].venue!==g[1].venue).map(g=>({kalshi:g.find(c=>c.venue==="kalshi")!,poly:g.find(c=>c.venue==="polymarket-us")!}));
}
