import type { Side,Venue } from "../core/types.js";
export interface CancelTarget { cancelSide:(side:Side,reason:string)=>Promise<unknown>; cancelAll:(reason:string)=>Promise<unknown>; triggerGroup?:()=>Promise<unknown> }
export interface GuardConfig { gammaPauseSeconds:number; maxFeedAgeMs:number; halfSpread:number }
export class ToxicityGuard{
  private marks:{time:number;fair:number}[]=[];
  private last=new Map<string,number>();private disconnected=new Set<Venue>();
  private halted=false;
  constructor(private readonly targets:readonly CancelTarget[],private readonly cfg:GuardConfig,private readonly onError:(e:unknown)=>void=()=>{}){}
  get isHalted(){return this.halted;}
  touch(feed:string,now:number){this.last.set(feed,now);}
  connected(venue:Venue,value:boolean){if(value)this.disconnected.delete(venue);else{this.disconnected.add(venue);this.halt("venue disconnect");}}
  private dispatch(tasks:Promise<unknown>[]){void Promise.allSettled(tasks).then(results=>{for(const r of results)if(r.status==="rejected")this.onError(r.reason);});}
  halt(reason:string){if(this.halted)return;this.halted=true;this.dispatch(this.targets.flatMap(t=>[Promise.resolve().then(()=>t.cancelAll(reason)),...(t.triggerGroup?[Promise.resolve().then(()=>t.triggerGroup!())]:[])]));}
  reset(){if(this.disconnected.size)throw new Error("venues disconnected");this.halted=false;this.marks=[];}
  inspect(now:number,fair:number,tau:number,ofiZ:number,depleted:boolean){
    if(this.halted)return;
    if(tau<=this.cfg.gammaPauseSeconds&&fair>0.2&&fair<0.8){this.halt("peak gamma");return;}
    const previous=this.marks.find(m=>now-m.time>=250&&now-m.time<=1000);
    this.marks=this.marks.filter(m=>now-m.time<=1000);this.marks.push({time:now,fair});
    let side:Side|undefined;
    if(previous&&Math.abs(fair-previous.fair)>0.6*this.cfg.halfSpread)side=fair>previous.fair?"ASK":"BID";
    if(Math.abs(ofiZ)>3&&depleted){const ofiSide=ofiZ>0?"ASK":"BID";if(side&&side!==ofiSide){this.halt("conflicting toxicity");return;}side=ofiSide;}
    if(side)this.dispatch(this.targets.map(t=>Promise.resolve().then(()=>t.cancelSide(side!,"toxic flow"))));
  }
  watchdog(now:number,requiredFeeds:readonly string[]){
    if(this.disconnected.size||requiredFeeds.some(feed=>now-(this.last.get(feed)??-Infinity)>this.cfg.maxFeedAgeMs))this.halt("feed deadman");
  }
}
export class FlowZScore{
  private samples:{time:number;flow:number}[]=[];private windows:number[]=[];
  private previousBucket=-1;
  update(t:number,signedFlow:number):number{
    this.samples.push({time:t,flow:signedFlow});this.samples=this.samples.filter(s=>t-s.time<=500);
    const sum=this.samples.reduce((a,b)=>a+b.flow,0),bucket=Math.floor(t/500);
    if(bucket!==this.previousBucket){this.previousBucket=bucket;if(this.windows.length>=120)this.windows.shift();this.windows.push(sum);}
    if(this.windows.length<20)return 0;const mean=this.windows.reduce((a,b)=>a+b,0)/this.windows.length;
    const std=Math.sqrt(this.windows.reduce((a,b)=>a+(b-mean)**2,0)/(this.windows.length-1));return std? (sum-mean)/std:0;
  }
}

