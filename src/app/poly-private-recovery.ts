import type {Venue} from '../core/types.js';
import type {WsDisconnect} from '../venues/ws-disconnect.js';
import {errorDetails} from '../venues/common.js';

const CONNECT_TIMEOUT_MS=10_000,RECOVERY_TIMEOUT_MS=60_000,STABILITY_MS=10_000;
export interface WsReconnectSettings{maxAttempts:number;baseMs:number;maxMs:number;}
export function wsReconnectSettings(venue:Venue,env:NodeJS.ProcessEnv=process.env):WsReconnectSettings{
  const prefix=venue==='kalshi'?'KALSHI':'POLYUS';
  function read(key:string,fallback:number,min:number){
    const name=prefix+'_WS_RECONNECT_'+key,global='WS_RECONNECT_'+key;
    const raw=env[name]??env[global],n=raw===undefined?fallback:Number(raw);
    if(raw!==undefined&&!/^\d+$/.test(raw)||!Number.isSafeInteger(n)||n<min)throw new Error('invalid '+name);
    return n;
  }
  const maxAttempts=read('MAX_ATTEMPTS',5,0),baseMs=read('BASE_MS',500,1),maxMs=read('MAX_MS',10000,1);
  if(maxMs<baseMs)throw new Error(prefix+'_WS_RECONNECT_MAX_MS must be >= BASE_MS');
  return {maxAttempts,baseMs,maxMs};
}
interface RecoveryHooks{
  connect:()=>void;
  close:()=>void;
  subscribed:()=>boolean;
  stopped:()=>boolean;
  pause:(reason:string)=>void;
  halt:(reason:string)=>void;
  report:(message:string,data:Record<string,unknown>)=>void;
}
/** One bounded controller per venue, shared by private and public live sockets.
 * A subscription is not enough: discovery and then clean reconciliation must
 * complete in this generation. A flaky recovered connection retains its budget. */
export class VenueWsRecovery{
  private version=0;
  private since?:number;
  private attempts=0;
  private next?:number;
  private connectBy?:number;
  private discovered=false;
  private stableSince?:number;
  private closeCode?:number;
  private backoffMs=0;
  private readonly label:string;
  constructor(readonly venue:Venue,private readonly hooks:RecoveryHooks,private readonly settings=wsReconnectSettings(venue),private readonly clock=Date.now){this.label=venue==='kalshi'?'Kalshi':'PolyUS';}
  get pending(){return this.since!==undefined;}
  get generation(){return this.version;}
  get fromMs(){return this.since;}
  get diagnostics(){return {pending:this.pending,attempts:this.attempts,maxAttempts:this.settings.maxAttempts,fromMs:this.since,nextAttemptMs:this.next,closeCode:this.closeCode,discoveryConfirmed:this.discovered,stableSinceMs:this.stableSince};}
  private report(outcome:string,extra:Record<string,unknown>={}){
    this.hooks.report(this.label+' WS reconnect '+outcome,{venue:this.venue,attempt:this.attempts,closeCode:this.closeCode,backoffMs:this.backoffMs,outcome,...extra});
  }
  private terminal(reason:string){
    this.version++;this.next=this.connectBy=undefined;this.stableSince=undefined;
    this.report('failure',{reason,terminal:true});this.hooks.halt(reason);
  }
  private exhausted(reason:string){
    this.report('exhausted',{reason});
    this.terminal(this.label+' stream closed (code '+(this.closeCode??1006)+') - reconnect exhausted');
  }
  disconnected(reason:string,detail:WsDisconnect){
    if(this.hooks.stopped())return;
    this.version++;this.discovered=false;this.stableSince=undefined;
    if(detail.closeCode!==undefined)this.closeCode=detail.closeCode;
    if(detail.kind==='fatal'||this.settings.maxAttempts===0){this.terminal(reason);return;}
    const now=this.clock();
    if(!this.pending){
      this.since=now;this.hooks.pause(reason);
    }else if(this.next===undefined)this.report('failure',{reason});
    if(this.hooks.stopped())return;
    if(this.attempts>=this.settings.maxAttempts){this.exhausted(reason);return;}
    // A sibling socket may fail during the same backoff; it joins the one
    // attempt rather than starting another timer or consuming another slot.
    if(this.next!==undefined)return;
    this.backoffMs=Math.min(this.settings.maxMs,this.settings.baseMs*2**this.attempts);
    this.next=now+this.backoffMs;this.connectBy=undefined;
    this.report('scheduled',{attempt:this.attempts+1,reason});
  }
  poll(){
    if(this.hooks.stopped())return;
    const now=this.clock();
    if(!this.pending){
      if(this.attempts>0){if(!this.hooks.subscribed())this.stableSince=undefined;
        else if(this.stableSince===undefined)this.stableSince=now;
        else if(now-this.stableSince>=STABILITY_MS){this.attempts=0;this.stableSince=undefined;this.closeCode=undefined;}
      }
      return;
    }
    if(now-this.since!>=RECOVERY_TIMEOUT_MS){this.exhausted('recovery deadline exceeded before clean reconciliation');return;}
    if(this.next!==undefined&&now>=this.next){
      this.next=undefined;this.connectBy=now+CONNECT_TIMEOUT_MS;this.attempts++;this.version++;
      this.report('start',{maxAttempts:this.settings.maxAttempts});
      try{this.hooks.connect();}catch(e){this.terminal(this.label+' WS reconnect failed: '+errorDetails(e).message);}
    }else if(this.next===undefined&&this.connectBy!==undefined){
      if(this.hooks.subscribed())this.connectBy=undefined;
      else if(now>=this.connectBy){this.hooks.close();this.disconnected(this.label+' WS reconnect bootstrap timed out',{kind:'transport'});}
    }
  }
  /** Take a ticket BEFORE starting the REST request. Stale promises cannot unlock readiness. */
  discoveryTicket(){return this.pending&&this.next===undefined&&!this.discovered&&this.hooks.subscribed()&&!this.hooks.stopped()?this.version:undefined;}
  discoverySucceeded(generation:number|undefined){
    if(generation===undefined||generation!==this.discoveryTicket())return false;
    this.discovered=true;return true;
  }
  invalidateDiscovery(){if(this.pending){this.version++;this.discovered=false;}}
  reconciliationTicket(){return this.pending&&this.next===undefined&&this.discovered&&this.hooks.subscribed()&&!this.hooks.stopped()?this.version:undefined;}
  confirm(generation:number|undefined,clean:boolean){
    if(generation===undefined||generation!==this.reconciliationTicket()||!clean)return false;
    if(this.clock()-this.since!>=RECOVERY_TIMEOUT_MS){this.exhausted('recovery deadline exceeded before clean reconciliation');return false;}
    this.report('success',{downtimeMs:this.clock()-this.since!});
    this.since=this.next=this.connectBy=undefined;this.discovered=false;this.stableSince=this.clock();
    return true;
  }
}
