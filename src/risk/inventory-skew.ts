import {price,type PriceInt,type QtyInt} from "../core/fixed-point.js";
import {boundedProbability,logit,sigmoid} from '../pricing/log-odds.js';
/** Acklam normal inverse; probability-space math only. */
export function normalInv(p:number):number{
  if(p<=0)return -Infinity;if(p>=1)return Infinity;
  const a=[-39.6968302866538,220.946098424521,-275.928510446969,138.357751867269,-30.6647980661472,2.50662827745924];
  const b=[-54.4760987982241,161.585836858041,-155.698979859887,66.8013118877197,-13.2806815528857];
  const c=[-.00778489400243029,-.322396458041136,-2.40075827716184,-2.54973253934373,4.37466414146497,2.93816398269878];
  const d=[.00778469570904146,.32246712907004,2.445134137143,3.75440866190742];
  const evalPoly=(xs:number[],x:number)=>xs.reduce((v,k)=>v*x+k,0);
  if(p<.02425){const q=Math.sqrt(-2*Math.log(p));return evalPoly(c,q)/(evalPoly([...d,1],q));}
  if(p>1-.02425){const q=Math.sqrt(-2*Math.log1p(-p));return -evalPoly(c,q)/(evalPoly([...d,1],q));}
  const q=p-.5,r=q*q;return q*evalPoly(a,r)/evalPoly([...b,1],r);
}
export function binaryVariance(p:number,tauEff:number,horizon=30):number{
  if(!Number.isFinite(p)||p<0||p>1||tauEff<0||horizon<0)throw new Error("invalid variance input");
  const phi=Math.exp(-(normalInv(p)**2)/2)/Math.sqrt(2*Math.PI);
  return Math.min(p*(1-p),phi*phi*horizon/Math.max(tauEff,1));
}
export function reservationPrice(p:number,qNet:QtyInt,clip:QtyInt,gamma:number,tauEff:number,horizon=30):number{
  if(clip<=0||!Number.isFinite(gamma)||gamma<0)throw new Error("invalid skew input");
  const anchor=boundedProbability(p),varianceOverHorizon=binaryVariance(anchor,tauEff,horizon);
  // q_inv is the existing clip-normalized net inventory. binaryVariance already
  // integrates sigma_b^2 over H, including the binary-payoff variance cap.
  const skew=(qNet/clip)*gamma*varianceOverHorizon;
  return skew===0?anchor:sigmoid(logit(anchor)-skew);
}
export function quoteGeometry(p:number,qNet:QtyInt,clip:QtyInt,gamma:number,tauEff:number,halfSpreadInt:number,freeRatio:number,localNet:QtyInt,kVolInt=100,toxBufferInt=0,horizon=30){
  const center=reservationPrice(p,qNet,clip,gamma,tauEff,horizon);
  if(![kVolInt,toxBufferInt,halfSpreadInt].every(n=>Number.isFinite(n)&&n>=0))throw new Error("invalid spread configuration");
  const half=Math.ceil(halfSpreadInt+kVolInt*Math.sqrt(binaryVariance(p,tauEff,horizon))+toxBufferInt);
  // Preference stays within 0.10-0.20 cents and shifts toward reducing local exposure.
  const preference=freeRatio<.4?Math.sign(localNet)*Math.min(20,Math.max(10,Math.ceil((.4-freeRatio)*50))):0;
  return {center,half,preference,bid:price(Math.max(1,Math.min(9999,Math.floor(center*10_000-half-preference)))),ask:price(Math.max(1,Math.min(9999,Math.ceil(center*10_000+half-preference))))};
}
export function quoteCenters(...args:Parameters<typeof quoteGeometry>):{bid:PriceInt;ask:PriceInt}{
  const {bid,ask}=quoteGeometry(...args);return {bid,ask};
}
