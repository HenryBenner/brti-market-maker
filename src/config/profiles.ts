import { qty } from "../core/fixed-point.js";
import type { ContractKind } from "../core/types.js";
export interface MarketProfile {
  id: string; timeframeSeconds: number; kinds: readonly ContractKind[];
  kalshiSeries: readonly string[]; capitalCapMicros: bigint; clipMin: ReturnType<typeof qty>; clipMax: ReturnType<typeof qty>;
  gammaPauseSeconds: number; cutoffSeconds: number; maxFeedAgeMs: number; quantileDf: number;
  inventoryGamma: number; offloadHorizonSeconds: number; minHalfSpreadInt: number;
}
const common={capitalCapMicros:500_000_000n,clipMin:qty(500),clipMax:qty(1500),gammaPauseSeconds:60,cutoffSeconds:15,maxFeedAgeMs:1500,quantileDf:5,inventoryGamma:0.5,offloadHorizonSeconds:30,minHalfSpreadInt:100};
export const profiles = {
  "15m-canary": {...common,id:"15m-canary",timeframeSeconds:900,kinds:["UP_DOWN"],kalshiSeries:["KXBTC15M"]},
  "1h-ladders": {...common,id:"1h-ladders",timeframeSeconds:3600,kinds:["ABOVE_BELOW"],kalshiSeries:["KXBTCD","KXBTC"]},
  "1h-ranges": {...common,id:"1h-ranges",timeframeSeconds:3600,kinds:["RANGE"],kalshiSeries:["KXBTCD","KXBTC"]}
} as const satisfies Record<string,MarketProfile>;
export function getProfile(name: string): MarketProfile {
  if(!Object.hasOwn(profiles,name)) throw new Error("unknown profile");
  return profiles[name as keyof typeof profiles];
}

