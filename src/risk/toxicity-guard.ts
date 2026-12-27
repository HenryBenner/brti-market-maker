import type { Side,Venue } from "../core/types.js";
import {gammaPaused,type GammaPolicy} from '../config/strategy.js';
import {usdOfiAdverseSide,type UsdOfiSnapshot} from './usd-ofi.js';
export interface CancelTarget { cancelSide:(side:Side,reason:string)=>Promise<unknown>; cancelAll:(reason:string)=>Promise<unknown>; triggerGroup?:()=>Promise<unknown> }
export interface GuardConfig extends GammaPolicy { maxFeedAgeMs:number; halfSpread:number; externalGamma?:boolean }
export class ToxicityGuard{
  private marks=new Map<string,{time:number;fair:number}[]>();
  private last=new Map<string,number>();private disconnected=new Set<Venue>();
  private halted=false;private blocked=new Map<Side,number>();
  blockedSide(side:Side,now:number){return this.halted||(this.blocked.get(side)??-Infinity)>now;}
  block(side:Side,now:number,reason='toxic flow'){if(this.halted)return false;const already=this.blockedSide(side,now);this.blocked.set(side,Math.max(this.blocked.get(side)??0,now+1000));if(!already)this.dispatch(this.targets.map(t=>Promise.resolve().then(()=>t.cancelSide(side,reason))));return !already;}
  blockUsdOfi(s:UsdOfiSnapshot,threshold:number,now:number,range=false):Side[]{
    const side=usdOfiAdverseSide(s.signedUsd,threshold);if(!side)return [];
    const sides:Side[]=range?['BID','ASK']:[side];return sides.filter(side=>this.block(side,now,'USD aggressor imbalance'));
  }
  constructor(private readonly targets:readonly CancelTarget[],private readonly cfg:GuardConfig,private readonly onError:(e:unknown)=>void=()=>{}){}
  get isHalted(){return this.halted;}
  touch(feed:string,now:number){this.last.set(feed,now);}
  connected(venue:Venue,value:boolean){if(value)this.disconnected.delete(venue);else{this.disconnected.add(venue);this.halt("venue disconnect");}}
  private dispatch(tasks:Promise<unknown>[]){void Promise.allSettled(tasks).then(results=>{for(const r of results)if(r.status==="rejected")this.onError(r.reason);});}
  halt(reason:string){if(this.halted)return;this.halted=true;this.dispatch(this.targets.flatMap(t=>[Promise.resolve().then(()=>t.cancelAll(reason)),...(t.triggerGroup?[Promise.resolve().then(()=>t.triggerGroup!())]:[])]));}
  reset(){if(this.disconnected.size)throw new Error("venues disconnected");this.halted=false;this.marks.clear();this.blocked.clear();this.last.clear();}
  inspect(now:number,fair:number,tau:number,ofiZ:number,depleted:boolean,scope?:string){
    if(this.halted)return;
    if(gammaPaused(this.cfg,tau,fair)){
      // Phase 1 handles scoped gamma pauses at the OMS (or replay strategy) so
      // an unrelated strike/window is not blocked by the global toxicity timer.
      if(scope!==undefined&&this.cfg.externalGamma)return;
      if(scope===undefined)this.halt("peak gamma");else{this.block("BID",now);this.block("ASK",now);}return;
    }
    const key=scope??'default',history=(this.marks.get(key)??[]).filter(m=>now-m.time<=1000),previous=history.find(m=>now-m.time>=250&&now-m.time<=1000)??history.find(m=>now>m.time);
    history.push({time:now,fair});this.marks.set(key,history);
    let side:Side|undefined;
    if(previous&&Math.abs(fair-previous.fair)>0.6*this.cfg.halfSpread)side=fair>previous.fair?"ASK":"BID";
    if(Math.abs(ofiZ)>3&&depleted){const ofiSide=ofiZ>0?"ASK":"BID";if(side&&side!==ofiSide){this.halt("conflicting toxicity");return;}side=ofiSide;}
    if(side)this.block(side,now);
  }
  watchdog(now:number,requiredFeeds:readonly string[]){
    if(this.disconnected.size||requiredFeeds.some(feed=>now-(this.last.get(feed)??-Infinity)>this.cfg.maxFeedAgeMs))this.halt("feed deadman");
  }
}
export class FlowZScore{
  private windows:number[]=[];private current=0;private previousBucket=-1;
  update(t:number,signedFlow:number):number{
    const bucket=Math.floor(t/500);if(!Number.isFinite(signedFlow)||bucket<this.previousBucket)throw new Error('invalid flow observation');
    if(bucket!==this.previousBucket){if(this.previousBucket>=0){this.windows.push(this.current);for(let i=1;i<Math.min(120,bucket-this.previousBucket);i++)this.windows.push(0);this.windows=this.windows.slice(-120);}this.previousBucket=bucket;this.current=0;}
    this.current+=signedFlow;const sum=this.current;
    if(this.windows.length<20)return 0;const mean=this.windows.reduce((a,b)=>a+b,0)/this.windows.length;
    const std=Math.sqrt(this.windows.reduce((a,b)=>a+(b-mean)**2,0)/(this.windows.length-1));return std? (sum-mean)/std:sum===mean?0:Math.sign(sum-mean)*10;
  }
}
