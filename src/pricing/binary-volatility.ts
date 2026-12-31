import {digitalFair,type DigitalInput} from './twap-digital-model.js';

/** Finite difference of the exact model with respect to a fractional change
 * in current spot, with realized TWAP observations held fixed. sigma1s is
 * relative BTC volatility per sqrt(second), NOT annual volatility or USD.
 * Therefore dP/d(log S) * sigma1s * sqrt(dt) is a price probability SD.
 * The binary payoff variance cap also bounds near-expiry discontinuities. */
export function binarySigmaCents(input:DigitalInput,probability:number,evaluate:(input:DigitalInput)=>number=x=>digitalFair(x).fair,dtSeconds=1):number{
  if(![input.spot,input.sigma1s,input.tau,probability,dtSeconds].every(Number.isFinite)||input.spot<=0||input.sigma1s<=0||input.tau<=0||dtSeconds<=0||probability<=0||probability>=1)return 0;
  const eps=1e-5; // 0.1 bp of spot, symmetric.
  const cap=100*Math.sqrt(probability*(1-probability));
  try{
    const up=evaluate({...input,spot:input.spot*(1+eps)}),down=evaluate({...input,spot:input.spot*(1-eps)});
    if(![up,down].every(p=>Number.isFinite(p)&&p>=0&&p<=1))return 0;
    const relativeDelta=Math.abs(up-down)/(2*eps);
    const cents=100*relativeDelta*input.sigma1s*Math.sqrt(dtSeconds);
    return Number.isNaN(cents)?0:Math.min(cap,cents);
  }catch{
    // A sensitivity-only failure must never corrupt the original fair mark.
    // The baseline spread and all existing readiness gates remain in force.
    return 0;
  }
}
export function digitalQuoteMark(input:DigitalInput,dynamic=false){
  const d=digitalFair(input);
  return {probability:d.fair,varianceSeconds:d.varianceSeconds,...(dynamic?{sigmaBinCents:binarySigmaCents(input,d.fair)}:{})};
}
