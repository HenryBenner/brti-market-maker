import {actionClock,type ActionTrigger} from '../../core/action-latency.js';

export function polyMaxCreateDispatchLagMs(env:NodeJS.ProcessEnv=process.env){
  const raw=env.POLY_MAX_CREATE_DISPATCH_LAG_MS,n=raw===undefined||raw===''?0:Number(raw);
  if(!Number.isSafeInteger(n)||n<0)throw new Error('invalid POLY_MAX_CREATE_DISPATCH_LAG_MS');return n;
}
/** Produced only before fetch, for an entire request that was never sent. */
export class PolyCreateSkipped extends Error{
  constructor(readonly orderCount:number){super('PolyUS create skipped before HTTP dispatch');}
}
export class PolyCreateGuard{
  private skipped=0;
  constructor(private readonly maxDispatchLagMs:number){
    if(!Number.isSafeInteger(maxDispatchLagMs)||maxDispatchLagMs<0)throw new Error('invalid POLY_MAX_CREATE_DISPATCH_LAG_MS');
  }
  get diagnostics(){return {skipped_stale_dispatch:this.skipped,max_create_dispatch_lag_ms:this.maxDispatchLagMs};}
  checkDispatch(orderCount:number,trigger:ActionTrigger|undefined,now=actionClock()){
    if(!this.maxDispatchLagMs||!trigger?.source.startsWith('quote_tick:')||trigger.t_ws_recv===null||!Number.isFinite(trigger.t_ws_recv)||now-trigger.t_ws_recv<=this.maxDispatchLagMs)return;
    this.skipped+=orderCount;throw new PolyCreateSkipped(orderCount);
  }
}
