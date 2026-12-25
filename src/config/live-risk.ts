import {decimalInt} from '../core/fixed-point.js';

export interface LiveRiskConfig{windowMs:number;sessionMaxLossMicros:bigint}
export function liveRiskConfig(timeframeSeconds=900,env=process.env):LiveRiskConfig{
  const windowMs=timeframeSeconds*1000;
  if(!Number.isSafeInteger(windowMs)||windowMs<=0)throw new Error('invalid live risk window');
  let sessionMaxLossMicros:bigint;
  try{sessionMaxLossMicros=BigInt(decimalInt(env.SESSION_MAX_LOSS_DOLLARS??'10',6));}
  catch(e){throw new Error('SESSION_MAX_LOSS_DOLLARS must be positive USD with at most six decimal places',{cause:e});}
  if(sessionMaxLossMicros<=0n)throw new Error('SESSION_MAX_LOSS_DOLLARS must be positive');
  return {windowMs,sessionMaxLossMicros};
}
