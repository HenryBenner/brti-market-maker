import {errorDetails,sleepMs,transientPollError} from '../venues/common.js';

export interface BackoffSettings{baseMs:number;maxMs:number;}
export function backoffSettings(prefix:'HTTP_RETRY'|'WS_RECONNECT',env:NodeJS.ProcessEnv=process.env):BackoffSettings{
  const read=(suffix:string,fallback:number)=>{
    const key=prefix+'_'+suffix,raw=env[key],n=raw===undefined?fallback:Number(raw);
    if((raw!==undefined&&!/^\d+$/.test(raw))||!Number.isSafeInteger(n)||n<1||n>2_147_483_647)throw new Error('invalid '+key);
    return n;
  };
  const baseMs=read('BASE_MS',1000),maxMs=read('MAX_MS',30000);
  if(maxMs<baseMs)throw new Error(prefix+'_MAX_MS must be >= BASE_MS');
  return {baseMs,maxMs};
}
/** One schedule per independent read loop. Only a successful read resets the retry budget.
 * A requested early refresh (e.g. WS recovery) cannot jump an active error backoff. */
export class PollRetry{
  private failures=0;private next:number;
  constructor(private readonly intervalMs:number,now:number,private readonly settings=backoffSettings('HTTP_RETRY')){this.next=now+intervalMs;}
  due(now:number,expedite=false){return now>=this.next||expedite&&this.failures===0;}
  succeeded(now:number){this.failures=0;this.next=now+this.intervalMs;}
  deferred(now:number){this.next=now+this.intervalMs;}
  failed(now:number){const delayMs=Math.min(this.settings.maxMs,this.settings.baseMs*2**Math.min(this.failures,52));this.failures++;this.next=now+delayMs;return {attempt:this.failures,delayMs,nextAttemptMs:this.next};}
  get diagnostics(){return {attempts:this.failures,nextAttemptMs:this.next};}
}
/** Retry only the read itself, never startup validation or an order write. */
export async function retryStartupRead<T>(read:()=>Promise<T>,report:(message:string,data:Record<string,unknown>)=>void,label:string,settings:BackoffSettings):Promise<T>{
  const retry=new PollRetry(0,Date.now(),settings);
  for(;;){try{return await read();}catch(e){if(!transientPollError(e))throw e;const next=retry.failed(Date.now());report(label+' retry scheduled',{...errorDetails(e),...next});await sleepMs(next.delayMs);}}
}

interface FeedHooks{
  connect:()=>void;close:()=>void;fresh:(now:number)=>boolean;stopped:()=>boolean;
  pause:(reason:string)=>void;halt:(reason:string)=>void;report:(message:string,data:Record<string,unknown>)=>void;
}
/** Grouped pricing feed recovery: no socket-open signal can reopen the quote gate.
 * Every constituent must deliver fresh data. The existing pricing warmup and
 * aligned-tick checks remain separate. Stale-but-open sockets also get recycled. */
export class PricingFeedRecovery{
  private retry:PollRetry;private waiting=true;private connectBy?:number;private staleSince?:number;private stableSince?:number;private reasonText='awaiting fresh constituent feeds';private terminal=false;
  constructor(private readonly hooks:FeedHooks,settings=backoffSettings('WS_RECONNECT'),private readonly clock=Date.now){this.retry=new PollRetry(0,clock(),settings);}
  get pending(){return this.waiting;}
  get reason(){return this.reasonText;}
  get diagnostics(){return {pending:this.pending,reason:this.reason,...this.retry.diagnostics,connectByMs:this.connectBy};}
  start(){if(this.hooks.stopped()||this.terminal)return;this.waiting=true;this.connectBy=this.clock()+10_000;this.hooks.report('Pricing feed reconnect started',this.diagnostics);
    try{this.hooks.connect();}catch(e){this.disconnected('Pricing feed connection failed: '+errorDetails(e).message,!transientPollError(e));}}
  disconnected(reason:string,fatal=false){
    if(this.hooks.stopped()||this.terminal)return;
    // A closing sibling socket must not consume another retry or delay the next attempt.
    if(fatal){this.terminal=true;this.waiting=true;this.reasonText=reason;this.connectBy=undefined;this.hooks.close();this.hooks.halt(reason);return;}
    if(this.waiting&&this.connectBy===undefined)return;
    this.waiting=true;this.reasonText=reason;this.connectBy=undefined;this.staleSince=undefined;this.stableSince=undefined;
    const next=this.retry.failed(this.clock());this.hooks.close();this.hooks.pause(reason);this.hooks.report('Pricing feed reconnect scheduled',{reason,...next});
  }
  poll(){
    if(this.hooks.stopped()||this.terminal)return;
    const now=this.clock();
    if(this.waiting){
      if(this.connectBy!==undefined){
        if(this.hooks.fresh(now)){this.waiting=false;this.connectBy=undefined;this.staleSince=undefined;this.stableSince=now;this.reasonText='fresh constituent feeds';this.hooks.report('Pricing feed recovery complete',this.diagnostics);}
        else if(now>=this.connectBy)this.disconnected('pricing feed freshness deadline exceeded');
      }else if(this.retry.due(now))this.start();
    }else if(this.hooks.fresh(now)){
      this.staleSince=undefined;this.stableSince??=now;
      // Resume promptly, but require a stable connection before resetting a
      // flap's retry budget, as in the venue WS recovery controller.
      if(now-this.stableSince>=10_000&&this.retry.diagnostics.attempts)this.retry.succeeded(now);
    }else{
      this.stableSince=undefined;
      // Freshness already blocks quoting; recycle only a persistently silent connection.
      this.staleSince??=now;
      if(now-this.staleSince>=10_000)this.disconnected('stale constituent feeds');
    }
  }
}
