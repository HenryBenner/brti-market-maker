import {isPolyProcessingDelay} from './processing-delay.js';
import {logThrottled} from '../../core/logger.js';
import { PolyAuth } from "./auth.js";
import { requestJson,configuredBucket,rateLimited,object,string,type RequestPriority } from "../common.js";
import {actionClock,actionTrigger,restAction,type CreateActionTiming,type LatencyObserver} from '../../core/action-latency.js';
import {PolyCreateGuard,polyMaxCreateDispatchLagMs} from './create-guard.js';
export class PolyClient{
  private readonly rate;private blocked=false;
  private latency?:LatencyObserver;
  private createGuard:PolyCreateGuard;
  readonly auth:PolyAuth;
  constructor(keyId:string,secretKey:string,private readonly fetcher=fetch,private readonly allowWrites=false){
    this.auth=new PolyAuth(keyId,secretKey);
    this.rate=configuredBucket("POLY",allowWrites?[20,20,10]:[20,40,10],allowWrites);
    this.createGuard=new PolyCreateGuard(allowWrites?polyMaxCreateDispatchLagMs():0);
  }
  async publicGet(path:string){if(!path.startsWith("/v1/"))throw new Error("invalid public path");return rateLimited(this.rate,1,false,this.allowWrites,()=>requestJson(this.fetcher,"https://gateway.polymarket.us"+path,"GET",{}),1000);}
  blockPlacements(){this.blocked=true;}
  observeLatency(observer:LatencyObserver){this.latency=observer;}
  configureCreateGuard(maxDispatchLagMs=polyMaxCreateDispatchLagMs()){this.createGuard=new PolyCreateGuard(maxDispatchLagMs);}
  get createGuardDiagnostics(){return this.createGuard.diagnostics;}
  // Warm the authenticated trading origin, not the separate public gateway.
  warmup(){return this.request('GET','/v1/account/balances');}
  request=async(method:string,path:string,body?:unknown,urgent:RequestPriority=false,cost=1):Promise<unknown>=>{
    if(!path.startsWith("/v1/"))throw new Error("expected asynchronous V1 path");
    if(method!=="GET"&&!this.allowWrites)throw new Error("Polymarket US writes are disabled");
    const create=restAction(path,method)==='create',trigger=actionTrigger();
    const rows=body&&typeof body==='object'?(body as {orders?:unknown}).orders:undefined;
    const orderCount=Math.max(1,Array.isArray(rows)?rows.length:1);
    const timing:CreateActionTiming|undefined=this.allowWrites&&this.latency&&create?{t_enqueue:trigger?.t_enqueue??actionClock(),queue_ms:trigger?.create_queue_ms??0,throttle_ms:0}:undefined;
    const checkDispatch=()=>this.createGuard.checkDispatch(orderCount,trigger);
    if(create)checkDispatch();
    // A create is never retried; a local skip must prove no HTTP attempt occurred.
    // Recheck after limiter waits, signing and serialization at the actual fetch boundary.
    return rateLimited(this.rate,cost,urgent,this.allowWrites&&!create&&(method==="GET"||!!urgent),()=>{
      if(this.blocked&&method!=="GET"&&!urgent)throw new Error("PolyUS placements blocked by emergency halt");
      return requestJson(this.fetcher,"https://api.polymarket.us"+path,method,this.auth.headers(method,path),body,this.allowWrites&&this.latency?{venue:'polymarket-us',observe:this.latency,createTiming:timing}:undefined,create?checkDispatch:undefined);
    },1000,e=>method==="GET"||!isPolyProcessingDelay(e),timing?ms=>{timing.throttle_ms+=ms;}:undefined).catch(e=>{
      if(method!=="GET"&&isPolyProcessingDelay(e))logThrottled("PolyUS exchange processing delay (not rate limit)",path.split("?")[0],{method,path:path.split("?")[0],status:e.status},5000);
      throw e;
    });
  };
  async positions():Promise<unknown>{
    // Same V1 portfolio endpoint as the SDK, using the shared authenticated pool and rate limiter.
    const first=object(await this.request('GET','/v1/portfolio/positions?limit=100'));if(first.eof===true||(!first.nextCursor&&first.eof!==false))return first;
    const positions={...object(first.positions)},seen=new Set<string>();let cursor=string(first.nextCursor);
    for(let i=0;i<100;i++){if(seen.has(cursor))throw new Error('SDK position pagination repeated');seen.add(cursor);const next=object(await this.request('GET','/v1/portfolio/positions?limit=100&cursor='+encodeURIComponent(cursor)));Object.assign(positions,object(next.positions));if(next.eof===true||(!next.nextCursor&&next.eof!==false))return {positions,eof:true};cursor=string(next.nextCursor);}
    throw new Error('SDK position pagination incomplete');
  }
}

