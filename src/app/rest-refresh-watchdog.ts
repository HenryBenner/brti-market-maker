/** Independent of in-flight promises: a wedged single-flight refresh cannot keep
 * an old snapshot eligible forever. Stale ages also remain runtime quote gates. */
export const DISCOVERY_STALE_MS=60_000,ACCOUNT_SYNC_STALE_MS=15_000;
type RefreshKind='discovery'|'account';
interface RefreshState{
  stopping:boolean;halted:boolean;live:boolean;maintenance:boolean;
  privateRecovery:boolean;inDiscovery:boolean;inReconcile:boolean;
}
export class RestRefreshWatchdog{
  private warned=new Set<RefreshKind>();
  private lastMaintenanceMs?:number;
  private lastAccountAttemptFinishedMs:number;
  constructor(public lastSuccessfulDiscoveryMs:number,public lastSuccessfulAccountSyncMs:number,
    private readonly warn:(message:string,data:Record<string,unknown>)=>void,private readonly halt:(reason:string)=>void){this.lastAccountAttemptFinishedMs=lastSuccessfulAccountSyncMs;}
  discoverySucceeded(now:number){this.lastSuccessfulDiscoveryMs=now;this.warned.delete('discovery');}
  accountSucceeded(now:number){this.lastSuccessfulAccountSyncMs=now;this.accountAttemptFinished(now);this.warned.delete('account');}
  accountAttemptFinished(now:number){this.lastAccountAttemptFinishedMs=now;}
  poll(now:number,state:RefreshState){
    if(state.stopping||state.halted)return;
    if(state.maintenance)this.lastMaintenanceMs=now;
    const checks:{kind:RefreshKind;last:number;limit:number;inFlight:boolean}[]=[{kind:'discovery',last:this.lastSuccessfulDiscoveryMs,limit:DISCOVERY_STALE_MS,inFlight:state.inDiscovery}];
    if(state.live)checks.push({kind:'account',last:this.lastSuccessfulAccountSyncMs,limit:ACCOUNT_SYNC_STALE_MS,inFlight:state.inReconcile});
    for(const {kind,last,limit,inFlight} of checks){
      const ageMs=now-last;
      if(ageMs<limit)continue;
      // During a confirmed maintenance pause, quoting is blocked and scheduled
      // retries continue. Give post-pause reads a bounded fresh interval.
      // While venue WS recovery is pending, both gates stay closed and bounded
      // REST requests retry. Routine server rotations do not have a deadline.
      // A completed but incomplete reconciliation (e.g. the existing settlement
      // grace) must keep retrying every 5s with quotes blocked. Do not turn that
      // bounded OMS deferral into a false watchdog halt. No completion for 15s
      // is a stalled sync, not a normal deferral.
      const deferred=state.maintenance||state.privateRecovery||now-Math.max(last,this.lastMaintenanceMs??last)<limit||kind==='account'&&now-this.lastAccountAttemptFinishedMs<ACCOUNT_SYNC_STALE_MS;
      if(!this.warned.has(kind)){
        this.warned.add(kind);
        this.warn('REST refresh watchdog: stale '+kind,{kind,ageMs,thresholdMs:limit,inFlight,lastSuccessfulDiscoveryMs:this.lastSuccessfulDiscoveryMs,lastSuccessfulAccountSyncMs:this.lastSuccessfulAccountSyncMs,action:deferred?'quoting paused; scheduled refresh/reconciliation retries':'controlled halt and managed cancellation'});
      }
      if(!deferred){this.halt('REST refresh watchdog: '+kind+' stale for '+ageMs+'ms (inFlight='+inFlight+')');return;}
    }
  }
}
