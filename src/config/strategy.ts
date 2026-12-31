import {parseQty,type QtyInt} from '../core/fixed-point.js';
import type {Venue} from '../core/types.js';

export interface DynamicBinarySettings{
  enabled:boolean;riskAversionGamma:number;volSpreadCoeff:number;errRateThreshold:number;errRateMaxAddCents:number;maxSkewCents:number;
}
export interface StrategySettings{
  dynamicBinaryQuoting?:DynamicBinarySettings;
  fairMidBlendAlpha:number;maxNetPosition:QtyInt;inventorySkewStart:QtyInt;inventoryWidenInt:number;
  maxQuoteAgeMs:number;cancelMidMoveTicks:number;crossVenueCancelTicks:number;spotCancelMoveBps:number;
  softQuoteTtlMs:number;crossVenueFillPullMs:number;postMoveCooldownMs:number;postMoveBps:number;postMoveWindowMs:number;
  expiryPauseSeconds:number;expiryPauseMinProb:number;expiryPauseMaxProb:number;
  modelDf:number;minHalfSpreadTicks?:number;venueMinHalfSpreadTicks:Partial<Record<Venue,number>>;venueSpotCancelMoveBps:Partial<Record<Venue,number>>;
  aggressorOfiWindowMs:number;aggressorOfiPullUsd:number;aggressorOfiWidenUsd:number;aggressorOfiWidenTicks:number;
}
export function strategySettings(env:NodeJS.ProcessEnv=process.env):StrategySettings{
  const number=(key:string,fallback:number,min:number,max:number,integer=false)=>{
    const raw=env[key]??String(fallback),n=Number(raw);
    if(!raw.trim()||!Number.isFinite(n)||n<min||n>max||integer&&!Number.isSafeInteger(n))throw new Error('invalid '+key);
    return n;
  };
  const quantity=(key:string,fallback:string)=>{const n=parseQty(env[key]??fallback);if(n<=0)throw new Error('invalid '+key);return n;};
  const optional=(key:string,min:number,max:number,integer=false)=>env[key]===undefined||env[key]===''?undefined:number(key,0,min,max,integer);
  const modelDf=number('MODEL_DF',5,2,1_000_000);if(modelDf<=2)throw new Error('MODEL_DF must exceed 2 for finite variance');
  const maxQuoteAgeMs=number('MAX_QUOTE_AGE_MS',750,1,86400000,true);
  const expiryPauseMinProb=number('EXPIRY_PAUSE_MIN_PROB',.25,0,1),expiryPauseMaxProb=number('EXPIRY_PAUSE_MAX_PROB',.75,0,1);
  if(expiryPauseMinProb&&expiryPauseMaxProb&&expiryPauseMinProb>=expiryPauseMaxProb)throw new Error('expiry pause probability bounds must be increasing');
  const dynamicFlag=env.ENABLE_DYNAMIC_BINARY_QUOTING??'false';
  if(!/^(true|false)$/i.test(dynamicFlag))throw new Error('invalid ENABLE_DYNAMIC_BINARY_QUOTING');
  const dynamicBinaryQuoting:DynamicBinarySettings={
    enabled:dynamicFlag.toLowerCase()==='true',riskAversionGamma:number('AS_RISK_AVERSION_GAMMA',.5,0,1_000_000),
    volSpreadCoeff:number('AS_VOL_SPREAD_COEFF',1,0,10000),errRateThreshold:number('AS_ERR_RATE_THRESHOLD',.05,0,1),
    errRateMaxAddCents:number('AS_ERR_RATE_MAX_ADD_CENTS',2,0,99),maxSkewCents:number('MAX_SKEW_TICKS',3,0,99)
  };
  return {dynamicBinaryQuoting,fairMidBlendAlpha:number('FAIR_MID_BLEND_ALPHA',0,0,1),maxNetPosition:quantity('MAX_NET_POSITION_CONTRACTS','3'),
    inventorySkewStart:quantity('INVENTORY_SKEW_START_CONTRACTS','2'),inventoryWidenInt:number('INVENTORY_ACCUMULATING_WIDEN_INT',200,0,10000,true),
    maxQuoteAgeMs,cancelMidMoveTicks:number('CANCEL_MID_MOVE_TICKS',1,1,10000,true),
    crossVenueCancelTicks:number('CROSS_VENUE_CANCEL_TICKS',2,1,10000,true),spotCancelMoveBps:number('SPOT_CANCEL_MOVE_BPS',2,0.01,10000),
    softQuoteTtlMs:number('SOFT_QUOTE_TTL_MS',maxQuoteAgeMs,0,86400000,true),crossVenueFillPullMs:number('CROSS_VENUE_FILL_PULL_MS',750,0,86400000,true),
    postMoveCooldownMs:number('POST_MOVE_COOLDOWN_MS',200,0,86400000,true),postMoveBps:number('POST_MOVE_BPS',2,0,10000),postMoveWindowMs:number('POST_MOVE_WINDOW_MS',1000,0,60000,true),
    expiryPauseSeconds:number('EXPIRY_PAUSE_SECONDS',45,0,86400),expiryPauseMinProb,expiryPauseMaxProb,
    modelDf,minHalfSpreadTicks:optional('MIN_HALF_SPREAD_TICKS',0,10000,true),venueMinHalfSpreadTicks:{kalshi:optional('KALSHI_MIN_HALF_SPREAD_TICKS',0,10000,true),'polymarket-us':optional('POLYUS_MIN_HALF_SPREAD_TICKS',0,10000,true)},
    venueSpotCancelMoveBps:{kalshi:optional('KALSHI_SPOT_CANCEL_MOVE_BPS',.01,10000),'polymarket-us':optional('POLYUS_SPOT_CANCEL_MOVE_BPS',.01,10000)},
    aggressorOfiWindowMs:number('AGGRESSOR_OFI_WINDOW_MS',1000,500,2000,true),aggressorOfiPullUsd:number('AGGRESSOR_OFI_PULL_USD',0,0,Number.MAX_SAFE_INTEGER),aggressorOfiWidenUsd:number('AGGRESSOR_OFI_WIDEN_USD',0,0,Number.MAX_SAFE_INTEGER),aggressorOfiWidenTicks:number('AGGRESSOR_OFI_WIDEN_TICKS',1,0,10000,true)};
}

export const venueHalfSpreadTicks=(s:StrategySettings|undefined,venue:Venue)=>s?.venueMinHalfSpreadTicks[venue]??s?.minHalfSpreadTicks;
export const venueSpotCancelBps=(s:StrategySettings,venue:Venue)=>s.venueSpotCancelMoveBps[venue]??s.spotCancelMoveBps;

/** A soft TTL never grants permission to exceed the independently configured hard ceiling. */
export const quoteTtlMs=(s:StrategySettings)=>Math.min(s.maxQuoteAgeMs,s.softQuoteTtlMs||s.maxQuoteAgeMs);
export const expiryPauseEnabled=(s?:StrategySettings)=>!!s&&s.expiryPauseSeconds>0&&s.expiryPauseMinProb>0&&s.expiryPauseMaxProb>0;
export const postMoveEnabled=(s:StrategySettings)=>s.postMoveCooldownMs>0&&s.postMoveBps>0&&s.postMoveWindowMs>0;
export interface GammaPolicy{gammaPauseSeconds:number;gammaProtectWings?:boolean;strategy?:StrategySettings}
/** Zero disables the new band, restoring the original gamma guard. Explicit wing protection remains stronger. */
export function gammaPaused(cfg:GammaPolicy,tau:number,fair:number){
  if(cfg.gammaProtectWings&&tau<=cfg.gammaPauseSeconds)return true;
  const s=cfg.strategy;
  return expiryPauseEnabled(s)&&s?tau<=s.expiryPauseSeconds&&fair>s.expiryPauseMinProb&&fair<s.expiryPauseMaxProb:
    tau<=cfg.gammaPauseSeconds&&fair>.2&&fair<.8;
}
