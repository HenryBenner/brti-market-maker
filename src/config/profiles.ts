import { qty,parseQty } from "../core/fixed-point.js";
import type { ContractKind,Venue } from "../core/types.js";
import type { PaperSettings } from './paper.js';
import {strategySettings,type StrategySettings} from './strategy.js';
export interface MarketProfile {
  id: string; assets?: readonly ["BTC"]; timeframeSeconds: number; kinds: readonly ContractKind[]; referenceKinds?: readonly ContractKind[]; structuralMinEdgeInt?: number;
  kalshiSeries: readonly string[]; capitalCapMicros: bigint; clipMin: ReturnType<typeof qty>; clipMax: ReturnType<typeof qty>;
  gammaPauseSeconds: number; cutoffSeconds: number; maxFeedAgeMs: number; quantileDf: number;
  quoteCancelLeadMs?:number; polyQuoteCancelLeadMs?:number; gammaProtectWings?:boolean;
  /** Set only in live runtime; default discovery and strategy require both venues. */
  enabledVenues?:readonly Venue[];
  liveClipBounds?:boolean;
  liveMinClipExplicit?:boolean;strategy?:StrategySettings;
  inventoryGamma: number; kVolInt?: Partial<Record<"kalshi"|"polymarket-us",number>>; toxBufferInt?: Partial<Record<"kalshi"|"polymarket-us",number>>; offloadHorizonSeconds: number; minHalfSpreadInt: number;
}
const common={assets:["BTC"] as const,kVolInt:{kalshi:100, "polymarket-us":100},toxBufferInt:{kalshi:0,"polymarket-us":0},capitalCapMicros:500_000_000n,clipMin:qty(500),clipMax:qty(1500),gammaPauseSeconds:60,cutoffSeconds:15,maxFeedAgeMs:1500,quantileDf:5,inventoryGamma:0.5,offloadHorizonSeconds:30,minHalfSpreadInt:100};
export const profiles = {
  "15m-canary": {...common,id:"15m-canary",timeframeSeconds:900,kinds:["UP_DOWN"],kalshiSeries:["KXBTC15M"]},
  "1h-ladders": {...common,id:"1h-ladders",timeframeSeconds:3600,kinds:["ABOVE_BELOW"],kalshiSeries:["KXBTCD","KXBTC"]},
  "1h-ranges": {...common,id:"1h-ranges",timeframeSeconds:3600,kinds:["RANGE"],referenceKinds:["ABOVE_BELOW"],structuralMinEdgeInt:200,kalshiSeries:["KXBTCD","KXBTC"]}
} as const satisfies Record<string,MarketProfile>;
export function liveClipBounds(profile:MarketProfile,env:NodeJS.ProcessEnv=process.env){
  const read=(key:string)=>{const raw=env[key];if(raw===undefined||raw==="")return undefined;const n=parseQty(raw);if(n<100)throw new Error("invalid "+key+": at least one contract required");return n;};
  const clipMax=read("LIVE_MAX_CLIP_CONTRACTS")??profile.clipMax;
  const clipMin=read("LIVE_MIN_CLIP_CONTRACTS")??qty(Math.min(profile.clipMin,clipMax));
  if(clipMin<100||clipMin>clipMax)throw new Error("live clip bounds must satisfy 1 <= min <= max");
  return {clipMin,clipMax,liveClipBounds:true};
}
export function getProfile(name: string,paper?:PaperSettings,live=false): MarketProfile {
  if(!Object.hasOwn(profiles,name)) throw new Error("unknown profile");
  const profile:MarketProfile=profiles[name as keyof typeof profiles];
  const strategy=strategySettings();
  const number=(key:string,fallback:number)=>{const raw=process.env[key];if(raw===undefined||raw==="")return fallback;const value=Number(raw);if(!Number.isFinite(value)||value<0||value>10000)throw new Error("invalid "+key);return value;};
  return {...profile,...(live?liveClipBounds(profile):{}),liveMinClipExplicit:live&&!!process.env.LIVE_MIN_CLIP_CONTRACTS,strategy,quantileDf:strategy.modelDf,quoteCancelLeadMs:paper?.quoteCancelLeadMs??0,polyQuoteCancelLeadMs:paper?.polyQuoteCancelLeadMs,gammaProtectWings:paper?.gammaProtectWings??false,kVolInt:{kalshi:number("KALSHI_K_VOL_INT",profile.kVolInt?.kalshi??100),"polymarket-us":number("POLY_K_VOL_INT",profile.kVolInt?.["polymarket-us"]??100)},toxBufferInt:{kalshi:number("KALSHI_TOX_BUFFER_INT",profile.toxBufferInt?.kalshi??0),"polymarket-us":number("POLY_TOX_BUFFER_INT",profile.toxBufferInt?.["polymarket-us"]??0)}};
}
export function cancelLeadMs(profile:Pick<MarketProfile,'quoteCancelLeadMs'|'polyQuoteCancelLeadMs'>,venue:string){return (venue==='polymarket-us'?profile.polyQuoteCancelLeadMs:undefined)??profile.quoteCancelLeadMs??0;}
