import {parseQty,type QtyInt} from '../core/fixed-point.js';

export interface StrategySettings{
  fairMidBlendAlpha:number;maxNetPosition:QtyInt;inventorySkewStart:QtyInt;inventoryWidenInt:number;
  maxQuoteAgeMs:number;cancelMidMoveTicks:number;crossVenueCancelTicks:number;spotCancelMoveBps:number;
  softQuoteTtlMs:number;crossVenueFillPullMs:number;postMoveCooldownMs:number;postMoveBps:number;postMoveWindowMs:number;
  expiryPauseSeconds:number;expiryPauseMinProb:number;expiryPauseMaxProb:number;
}
export function strategySettings(env:NodeJS.ProcessEnv=process.env):StrategySettings{
  const number=(key:string,fallback:number,min:number,max:number,integer=false)=>{
    const raw=env[key]??String(fallback),n=Number(raw);
    if(!raw.trim()||!Number.isFinite(n)||n<min||n>max||integer&&!Number.isSafeInteger(n))throw new Error('invalid '+key);
    return n;
  };
  const quantity=(key:string,fallback:string)=>{const n=parseQty(env[key]??fallback);if(n<=0)throw new Error('invalid '+key);return n;};
  const maxQuoteAgeMs=number('MAX_QUOTE_AGE_MS',750,1,86400000,true);
  const expiryPauseMinProb=number('EXPIRY_PAUSE_MIN_PROB',.25,0,1),expiryPauseMaxProb=number('EXPIRY_PAUSE_MAX_PROB',.75,0,1);
  if(expiryPauseMinProb&&expiryPauseMaxProb&&expiryPauseMinProb>=expiryPauseMaxProb)throw new Error('expiry pause probability bounds must be increasing');
  return {fairMidBlendAlpha:number('FAIR_MID_BLEND_ALPHA',0,0,1),maxNetPosition:quantity('MAX_NET_POSITION_CONTRACTS','3'),
    inventorySkewStart:quantity('INVENTORY_SKEW_START_CONTRACTS','2'),inventoryWidenInt:number('INVENTORY_ACCUMULATING_WIDEN_INT',200,0,10000,true),
    maxQuoteAgeMs,cancelMidMoveTicks:number('CANCEL_MID_MOVE_TICKS',1,1,10000,true),
    crossVenueCancelTicks:number('CROSS_VENUE_CANCEL_TICKS',2,1,10000,true),spotCancelMoveBps:number('SPOT_CANCEL_MOVE_BPS',2,0.01,10000),
    softQuoteTtlMs:number('SOFT_QUOTE_TTL_MS',maxQuoteAgeMs,0,86400000,true),crossVenueFillPullMs:number('CROSS_VENUE_FILL_PULL_MS',750,0,86400000,true),
    postMoveCooldownMs:number('POST_MOVE_COOLDOWN_MS',200,0,86400000,true),postMoveBps:number('POST_MOVE_BPS',2,0,10000),postMoveWindowMs:number('POST_MOVE_WINDOW_MS',1000,0,60000,true),
    expiryPauseSeconds:number('EXPIRY_PAUSE_SECONDS',45,0,86400),expiryPauseMinProb,expiryPauseMaxProb};
}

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
