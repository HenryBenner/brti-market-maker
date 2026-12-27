import type {PolyPrivateDisconnect} from '../venues/polymarket-us/private-stream.js';
import {errorDetails} from '../venues/common.js';

const MAX_ATTEMPTS=5,CONNECT_TIMEOUT_MS=10_000,RECOVERY_TIMEOUT_MS=60_000;
interface RecoveryHooks{
  connect:()=>void;
  close:()=>void;
  subscribed:()=>boolean;
  stopped:()=>boolean;
  pause:(reason:string)=>void;
  halt:(reason:string)=>void;
  report:(message:string,data:Record<string,unknown>)=>void;
}
/** Only a documented routine rotation starts recovery. Transient reconnect failures
 * may retry, but schema/auth errors, risk halts and missing executions never do. */
export class PolyPrivateRecovery{
  private version=0;
  private since?:number;
  private attempts=0;
  private next?:number;
  private connectBy?:number;
  constructor(private readonly hooks:RecoveryHooks,private readonly clock=Date.now){}
  get pending(){return this.since!==undefined;}
  get generation(){return this.version;}
  get fromMs(){return this.since;}
  get diagnostics(){return {pending:this.pending,attempts:this.attempts,maxAttempts:MAX_ATTEMPTS,fromMs:this.since,nextAttemptMs:this.next};}
  private terminal(reason:string){
    this.version++;this.next=this.connectBy=undefined;
    this.hooks.halt(reason);
  }
  disconnected(reason:string,detail:PolyPrivateDisconnect){
    if(this.hooks.stopped())return;
    this.version++;
    if(detail.kind==='fatal'||!this.pending&&detail.kind!=='rotation'){
      this.terminal(reason);return;
    }
    const now=this.clock();
    if(!this.pending){
      this.since=now;this.attempts=0;
      this.hooks.pause(reason);
    }
    if(this.hooks.stopped())return;
    if(this.attempts>=MAX_ATTEMPTS){this.terminal('PolyUS private reconnect retry budget exhausted: '+reason);return;}
    const delayMs=Math.min(4000,250*2**this.attempts);
    this.next=now+delayMs;this.connectBy=undefined;
    this.hooks.report('PolyUS private reconnect scheduled',{reason,closeCode:detail.closeCode,attempt:this.attempts+1,delayMs});
  }
  poll(){
    if(!this.pending||this.hooks.stopped())return;
    const now=this.clock();
    if(now-this.since!>=RECOVERY_TIMEOUT_MS){this.terminal('PolyUS private recovery deadline exceeded before clean reconciliation');return;}
    if(this.next!==undefined&&now>=this.next){
      this.next=undefined;this.connectBy=now+CONNECT_TIMEOUT_MS;this.attempts++;this.version++;
      this.hooks.report('PolyUS private reconnect attempt',{attempt:this.attempts,maxAttempts:MAX_ATTEMPTS});
      try{this.hooks.connect();}catch(e){
        // Synchronous construction/signing errors are not established transient
        // transport failures. Fail closed instead of retrying invalid credentials.
        this.terminal('PolyUS private reconnect failed: '+errorDetails(e).message);
      }
    }else if(this.next===undefined&&this.connectBy!==undefined&&now>=this.connectBy&&!this.hooks.subscribed()){
      this.hooks.close();
      this.disconnected('PolyUS private reconnect bootstrap timed out',{kind:'transport'});
    }
  }
  confirm(generation:number,clean:boolean){
    if(!this.pending||generation!==this.version||this.next!==undefined||!clean||!this.hooks.subscribed()||this.hooks.stopped())return false;
    if(this.clock()-this.since!>=RECOVERY_TIMEOUT_MS){this.terminal('PolyUS private recovery deadline exceeded before clean reconciliation');return false;}
    this.hooks.report('PolyUS private stream recovered after clean reconciliation',{attempts:this.attempts,downtimeMs:this.clock()-this.since!});
    this.since=this.next=this.connectBy=undefined;this.attempts=0;
    return true;
  }
}
