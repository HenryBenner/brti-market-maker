import { qty } from "../core/fixed-point.js";
import type { ContractKind } from "../core/types.js";
import type { PaperSettings } from './paper.js';
export interface MarketProfile {
  id: string; assets?: readonly ["BTC"]; timeframeSeconds: number; kinds: readonly ContractKind[]; referenceKinds?: readonly ContractKind[]; structuralMinEdgeInt?: number;
  kalshiSeries: readonly string[]; capitalCapMicros: bigint; clipMin: ReturnType<typeof qty>; clipMax: ReturnType<typeof qty>;
  gammaPauseSeconds: number; cutoffSeconds: number; maxFeedAgeMs: number; quantileDf: number;
  quoteCancelLeadMs?:number; gammaProtectWings?:boolean;
  inventoryGamma: number; kVolInt?: Partial<Record<"kalshi"|"polymarket-us",number>>; toxBufferInt?: Partial<Record<"kalshi"|"polymarket-us",number>>; offloadHorizonSeconds: number; minHalfSpreadInt: number;
}
const common={assets:["BTC"] as const,kVolInt:{kalshi:100, "polymarket-us":100},toxBufferInt:{kalshi:0,"polymarket-us":0},capitalCapMicros:500_000_000n,clipMin:qty(500),clipMax:qty(1500),gammaPauseSeconds:60,cutoffSeconds:15,maxFeedAgeMs:1500,quantileDf:5,inventoryGamma:0.5,offloadHorizonSeconds:30,minHalfSpreadInt:100};
export const profiles = {
  "15m-canary": {...common,id:"15m-canary",timeframeSeconds:900,kinds:["UP_DOWN"],kalshiSeries:["KXBTC15M"]},
  "1h-ladders": {...common,id:"1h-ladders",timeframeSeconds:3600,kinds:["ABOVE_BELOW"],kalshiSeries:["KXBTCD","KXBTC"]},
  "1h-ranges": {...common,id:"1h-ranges",timeframeSeconds:3600,kinds:["RANGE"],referenceKinds:["ABOVE_BELOW"],structuralMinEdgeInt:200,kalshiSeries:["KXBTCD","KXBTC"]}
} as const satisfies Record<string,MarketProfile>;
export function getProfile(name: string,paper?:PaperSettings): MarketProfile {
  if(!Object.hasOwn(profiles,name)) throw new Error("unknown profile");
  const profile:MarketProfile=profiles[name as keyof typeof profiles];
  const number=(key:string,fallback:number)=>{const raw=process.env[key];if(raw===undefined||raw==="")return fallback;const value=Number(raw);if(!Number.isFinite(value)||value<0||value>10000)throw new Error("invalid "+key);return value;};
  return {...profile,quoteCancelLeadMs:paper?.quoteCancelLeadMs??0,gammaProtectWings:paper?.gammaProtectWings??false,kVolInt:{kalshi:number("KALSHI_K_VOL_INT",profile.kVolInt?.kalshi??100),"polymarket-us":number("POLY_K_VOL_INT",profile.kVolInt?.["polymarket-us"]??100)},toxBufferInt:{kalshi:number("KALSHI_TOX_BUFFER_INT",profile.toxBufferInt?.kalshi??0),"polymarket-us":number("POLY_TOX_BUFFER_INT",profile.toxBufferInt?.["polymarket-us"]??0)}};
}
