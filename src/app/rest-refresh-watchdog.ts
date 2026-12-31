/** Independent freshness gates must remain closed even while read retries are
 * backlogged. The retry scheduler and request deadlines handle recovery. */
export const DISCOVERY_STALE_MS=60_000,ACCOUNT_SYNC_STALE_MS=15_000;
type RefreshKind='discovery'|'account';
interface RefreshState{
  stopping:boolean;halted:boolean;live:boolean;maintenance:boolean;
  privateRecovery:boolean;inDiscovery:boolean;inReconcile:boolean;
}
export class RestRefreshWatchdog{
  private warned=new Set<RefreshKind>();
  private lastAccountAttemptFinishedMs:number;
  constructor(public lastSuccessfulDiscoveryMs:number,public lastSuccessfulAccountSyncMs:number,
    private readonly warn:(message:string,data:Record<string,unknown>)=>void){this.lastAccountAttemptFinishedMs=lastSuccessfulAccountSyncMs;}
  discoverySucceeded(now:number){this.lastSuccessfulDiscoveryMs=now;this.warned.delete('discovery');}
  accountSucceeded(now:number){this.lastSuccessfulAccountSyncMs=now;this.accountAttemptFinished(now);this.warned.delete('account');}
  accountAttemptFinished(now:number){this.lastAccountAttemptFinishedMs=now;}
  poll(now:number,state:RefreshState){
    if(state.stopping||state.halted)return;
    const checks:{kind:RefreshKind;last:number;limit:number;inFlight:boolean}[]=[{kind:'discovery',last:this.lastSuccessfulDiscoveryMs,limit:DISCOVERY_STALE_MS,inFlight:state.inDiscovery}];
    if(state.live)checks.push({kind:'account',last:this.lastSuccessfulAccountSyncMs,limit:ACCOUNT_SYNC_STALE_MS,inFlight:state.inReconcile});
    for(const {kind,last,limit,inFlight} of checks){
      const ageMs=now-last;
      if(ageMs<limit||this.warned.has(kind))continue;
      this.warned.add(kind);
      this.warn('REST refresh watchdog: stale '+kind,{kind,ageMs,thresholdMs:limit,inFlight,lastSuccessfulDiscoveryMs:this.lastSuccessfulDiscoveryMs,lastSuccessfulAccountSyncMs:this.lastSuccessfulAccountSyncMs,lastAccountAttemptFinishedMs:this.lastAccountAttemptFinishedMs,action:'quoting paused; scheduled refresh/reconciliation retries'});
    }
  }
}
