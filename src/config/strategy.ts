import {parseQty,type QtyInt} from '../core/fixed-point.js';

export interface StrategySettings{
  fairMidBlendAlpha:number;maxNetPosition:QtyInt;inventorySkewStart:QtyInt;inventoryWidenInt:number;
  maxQuoteAgeMs:number;cancelMidMoveTicks:number;crossVenueCancelTicks:number;spotCancelMoveBps:number;
}
export function strategySettings(env:NodeJS.ProcessEnv=process.env):StrategySettings{
  const number=(key:string,fallback:number,min:number,max:number,integer=false)=>{
    const raw=env[key]??String(fallback),n=Number(raw);
    if(!raw.trim()||!Number.isFinite(n)||n<min||n>max||integer&&!Number.isSafeInteger(n))throw new Error('invalid '+key);
    return n;
  };
  const quantity=(key:string,fallback:string)=>{const n=parseQty(env[key]??fallback);if(n<=0)throw new Error('invalid '+key);return n;};
  return {fairMidBlendAlpha:number('FAIR_MID_BLEND_ALPHA',0,0,1),maxNetPosition:quantity('MAX_NET_POSITION_CONTRACTS','3'),
    inventorySkewStart:quantity('INVENTORY_SKEW_START_CONTRACTS','2'),inventoryWidenInt:number('INVENTORY_ACCUMULATING_WIDEN_INT',200,0,10000,true),
    maxQuoteAgeMs:number('MAX_QUOTE_AGE_MS',750,1,86400000,true),cancelMidMoveTicks:number('CANCEL_MID_MOVE_TICKS',1,1,10000,true),
    crossVenueCancelTicks:number('CROSS_VENUE_CANCEL_TICKS',2,1,10000,true),spotCancelMoveBps:number('SPOT_CANCEL_MOVE_BPS',2,0.01,10000)};
}
