import type {DynamicBinarySettings} from '../config/strategy.js';
import type {RestActionLatency} from '../core/action-latency.js';

const clamp=(x:number,lo:number,hi:number)=>Math.max(lo,Math.min(hi,x));
const safe=(x:number,otherwise=0)=>Number.isFinite(x)?x:otherwise;

/** All money-like arguments here are CENTS per contract; inventory is whole
 * contracts (the OMS fixed-point QtyInt must be divided by 100 by the caller).
 * The baseline reservation/half-spread is retained by quoteContract. */
export function binaryQuoteDefense(fairMidCents:number,netContracts:number,sigmaBinCents:number,staticHalfSpreadCents:number,rollingCreateErrRate:number,config:DynamicBinarySettings){
  const sigma=clamp(safe(sigmaBinCents),0,50),rate=clamp(safe(rollingCreateErrRate),0,1);
  const floor=Number.isFinite(staticHalfSpreadCents)&&staticHalfSpreadCents>=0?staticHalfSpreadCents:100;
  const mid=clamp(safe(fairMidCents,50),0,100),net=safe(netContracts),cap=clamp(safe(config.maxSkewCents),0,99);
  const gamma=clamp(safe(config.riskAversionGamma),0,1_000_000);
  const skewCents=config.enabled&&net!==0&&sigma>0&&gamma>0?clamp(net*(gamma*sigma*sigma),-cap,cap):0;
  const volAddCents=config.enabled?clamp(safe(config.volSpreadCoeff),0,10000)*sigma:0;
  const errCap=clamp(safe(config.errRateMaxAddCents),0,99),threshold=clamp(safe(config.errRateThreshold,1),0,1);
  const errAddCents=config.enabled&&rate>threshold?Math.min(errCap,(rate-threshold)/.15*errCap):0;
  return {sigmaBinCents:sigma,skewCents:skewCents||0,volAddCents,errAddCents,rollingCreateErrRate:rate,
    fairMidCents:mid,reservationMidCents:mid-skewCents,staticHalfSpreadCents:floor,effectiveHalfSpreadCents:Math.max(floor,floor+volAddCents+errAddCents)};
}

/** Last 50 completed, actually dispatched Kalshi order attempts (not requests).
 * Batch outcomes retain wire order; overlapping requests are ordered by send
 * time, not by whichever HTTP response happened to finish first.
 * Locally prevented/stale dispatches and cancels have no sample. */
export class RollingCreateErrorRate{
  private samples:{at:number;seq:number;error:boolean}[]=[];
  private seq=0;
  observe(event:RestActionLatency){
    if(event.venue!=='kalshi'||event.action!=='create'||!event.create_outcomes?.length||!Number.isFinite(event.t_send))return;
    for(const outcome of event.create_outcomes)this.samples.push({at:event.t_send,seq:++this.seq,error:outcome==='error'});
    this.samples.sort((a,b)=>a.at-b.at||a.seq-b.seq);
    if(this.samples.length>50)this.samples.splice(0,this.samples.length-50);
  }
  get diagnostics(){const attempts=this.samples.length,errors=this.samples.filter(x=>x.error).length;return {attempts,errors,rollingCreateErrRate:attempts?errors/attempts:0};}
}
