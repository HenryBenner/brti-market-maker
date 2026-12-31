import {object,readContext,errorDetails,type Sender} from '../common.js';

type Status={globalPaused:boolean;shards:Map<number,boolean>;resumeTime?:string};
function parse(raw:unknown):Status{
  const x=object(raw);
  const paused=(v:Record<string,unknown>)=>{
    if(typeof v.exchange_active!=='boolean'||typeof v.trading_active!=='boolean')throw new Error('invalid Kalshi exchange status flags');
    return !v.exchange_active||!v.trading_active;
  };
  const shards=new Map<number,boolean>();
  if(x.exchange_index_statuses!==undefined){
    if(!Array.isArray(x.exchange_index_statuses))throw new Error('invalid exchange_index_statuses');
    for(const raw of x.exchange_index_statuses){const s=object(raw),i=s.exchange_index;if(typeof i!=='number'||!Number.isSafeInteger(i)||i<0)throw new Error('invalid exchange_index');shards.set(i,paused(s));}
  }
  return {globalPaused:paused(x),shards,resumeTime:typeof x.exchange_estimated_resume_time==='string'?x.exchange_estimated_resume_time:undefined};
}
/** Only successful status reads can establish or clear a pause. Failure never fabricates one. */
export class KalshiMaintenance {
  private globalPaused=false;private pausedShards=new Set<number>();private lastSuccess?:number;private pending=false;private epoch=0;
  private needsReconcile=false;private resumeTime?:string;
  lastPollError?:unknown;
  constructor(private readonly send:Sender,private readonly report:(message:string,data:Record<string,unknown>)=>void,private readonly clock=Date.now){}
  get paused(){return this.globalPaused||this.pausedShards.size>0;}
  get recovering(){return !this.paused&&this.needsReconcile;}
  get generation(){return this.epoch;}
  get busy(){return this.pending;}
  get known(){return this.lastSuccess!==undefined&&this.clock()-this.lastSuccess<=30000;}
  get diagnostics(){return {paused:this.paused,recovering:this.recovering,known:this.known,checkedAtMs:this.lastSuccess,pausedShards:[...this.pausedShards],estimatedResumeTime:this.resumeTime};}
  confirmReconciled(epoch:number){if(epoch===this.epoch&&this.known&&!this.paused)this.needsReconcile=false;}
  async poll(){
    if(this.pending)return false;this.pending=true;this.lastPollError=undefined;
    try{
      const read=()=>readContext({venue:'kalshi',operation:'exchange-status'},async()=>parse(await this.send('GET','/trade-api/v2/exchange/status')));
      const first=await read(),wasPaused=this.paused;
      let latest=first;
      const suspect=[...first.shards].filter(([i,p])=>i!==0&&p).map(([i])=>i);
      if(suspect.length&&!first.globalPaused&&first.shards.get(0)!==true){
        try{latest=await read();}catch(e){this.lastPollError=e;this.report('Kalshi status confirmation failed',errorDetails(e));}
      }
      // A nonzero shard requires two matching false responses. Previously confirmed pauses
      // require an explicit true response to clear, not an omitted or failed status.
      for(const [i,p] of latest.shards){
        if(i===0)continue;
        if(!p)this.pausedShards.delete(i);
        else if(latest!==first&&first.shards.get(i)===true)this.pausedShards.add(i);
      }
      this.globalPaused=latest.globalPaused||latest.shards.get(0)===true;
      this.resumeTime=latest.resumeTime;if(this.lastPollError===undefined)this.lastSuccess=this.clock();
      if(this.paused){if(!wasPaused){this.epoch++;this.needsReconcile=true;}this.report('Kalshi exchange maintenance paused',this.diagnostics);}
      else if(wasPaused){this.epoch++;this.needsReconcile=true;this.report('Kalshi maintenance cleared; awaiting reconciliation',this.diagnostics);}
      return this.lastPollError===undefined;
    }catch(e){this.lastPollError=e;this.report('Kalshi exchange status read failed',errorDetails(e));return false;}
    finally{this.pending=false;}
  }
}
