import type {Venue} from '../core/types.js';
import type {WsDisconnect} from '../venues/ws-disconnect.js';
import {errorDetails} from '../venues/common.js';

const CONNECT_TIMEOUT_MS=10_000,STABILITY_MS=10_000;
export interface WsReconnectSettings{maxAttempts:number;baseMs:number;maxMs:number;}
export function wsReconnectSettings(venue:Venue,env:NodeJS.ProcessEnv=process.env):WsReconnectSettings{
  const prefix=venue==='kalshi'?'KALSHI':'POLYUS';
  function read(key:string,fallback:number,min:number){
    const name=prefix+'_WS_RECONNECT_'+key,global='WS_RECONNECT_'+key;
    const raw=env[name]??env[global],n=raw===undefined?fallback:Number(raw);
    if(raw!==undefined&&!/^\d+$/.test(raw)||!Number.isSafeInteger(n)||n<min)throw new Error('invalid '+name);
    return n;
  }
  // Read the legacy attempt setting for compatibility/validation only. A
  // transport error often precedes close 1006, so both must retry indefinitely.
  const maxAttempts=read('MAX_ATTEMPTS',5,0),baseMs=read('BASE_MS',1000,1),maxMs=read('MAX_MS',30000,1);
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
/** One controller per venue, shared by private and public live sockets.
 * Routine rotation/abnormal closes retain capped retries until clean reconciliation.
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
  get diagnostics(){return {pending:this.pending,attempts:this.attempts,maxAttempts:null,unbounded:true,fromMs:this.since,nextAttemptMs:this.next,closeCode:this.closeCode,discoveryConfirmed:this.discovered,stableSinceMs:this.stableSince};}
  private report(outcome:string,extra:Record<string,unknown>={}){
    this.hooks.report(this.label+' WS reconnect '+outcome,{venue:this.venue,attempt:this.attempts,closeCode:this.closeCode,backoffMs:this.backoffMs,outcome,...extra});
  }
  private terminal(reason:string){
    this.version++;this.next=this.connectBy=undefined;this.stableSince=undefined;
    this.report('failure',{reason,terminal:true});this.hooks.halt(reason);
  }
  disconnected(reason:string,detail:WsDisconnect){
    if(this.hooks.stopped())return;
    this.version++;this.discovered=false;this.stableSince=undefined;
    if(detail.closeCode!==undefined)this.closeCode=detail.closeCode;
    if(detail.kind==='fatal'){this.terminal(reason);return;}
    // Rotation and transport errors, including error-before-close 1006,
    // never consume a terminal retry budget. Quotes stay blocked throughout.
    const now=this.clock();
    if(!this.pending){
      this.since=now;this.hooks.pause(reason);
    }else if(this.next===undefined)this.report('failure',{reason});
    if(this.hooks.stopped())return;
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
    if(this.next!==undefined&&now>=this.next){
      this.next=undefined;this.connectBy=now+CONNECT_TIMEOUT_MS;this.attempts++;this.version++;
      this.report('start',{maxAttempts:null,unbounded:true});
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
    this.report('success',{downtimeMs:this.clock()-this.since!});
    this.since=this.next=this.connectBy=undefined;this.discovered=false;this.stableSince=this.clock();
    return true;
  }
}

/** A disabled venue has no controller. Ignore even late callbacks before
 * they can change shared readiness, cancel orders or invoke a halt. */
export function dispatchVenueDisconnect(recoveries:ReadonlyMap<Venue,VenueWsRecovery>,venue:Venue,reason:string,detail:WsDisconnect,before:()=>void){
  const recovery=recoveries.get(venue);if(!recovery)return false;before();recovery.disconnected(reason,detail);return true;
}
