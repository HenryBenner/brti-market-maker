import { KalshiAuth } from "./auth.js";
import { requestJson,configuredBucket,rateLimited,HttpError,type RequestPriority } from "../common.js";
import {KalshiCreateGuard,kalshiCreateTargets} from './create-guard.js';
import type {BookSnapshot,Quote} from '../../core/types.js';
import type {LatencyObserver} from '../../core/action-latency.js';
export const KALSHI_DEMO={readRest:"https://external-api-read.demo.kalshi.co",writeRest:"https://external-api.demo.kalshi.co",ws:"wss://demo-api.kalshi.co/trade-api/ws/v2"};
export const KALSHI_PROD={readRest:"https://external-api-read.kalshi.com",writeRest:"https://external-api.kalshi.com",ws:"wss://external-api-ws.kalshi.com/trade-api/ws/v2"};
export class KalshiClient {
  private readonly reads;private readonly writes;private blocked=false;
  private latency?:LatencyObserver;
  private createGuard?:KalshiCreateGuard;
  configureCreateGuard(maxBookAgeMs:number,clock=Date.now){this.createGuard=new KalshiCreateGuard(maxBookAgeMs,clock);}
  observeBook(book:BookSnapshot){this.createGuard?.observe(book);}
  resetBooks(){this.createGuard?.resetBooks();}
  noteCreateRejected(q:Quote){this.createGuard?.rejectedQuote(q);}
  get createGuardDiagnostics(){return this.createGuard?.diagnostics;}
  constructor(readonly auth:KalshiAuth,readonly env=KALSHI_DEMO,private readonly fetcher=fetch,private readonly allowWrites=false){
    this.reads=configuredBucket("KALSHI_READ",allowWrites?[200,600,20]:[20,40,0],allowWrites,10);
    this.writes=configuredBucket("KALSHI_WRITE",allowWrites?[100,100,20]:[20,60,20],allowWrites,10);
  }
  get cancelBatchSize(){return Math.min(20,Math.max(1,Math.floor(this.writes.urgentChunkCapacity/2)));}
  get createBatchSize(){return Math.min(4,Math.floor(this.writes.ordinaryCapacity/10));}
  blockPlacements(){this.blocked=true;}
  observeLatency(observer:LatencyObserver){this.latency=observer;}
  async warmup(){
    const path='/trade-api/v2/exchange/status';
    // GET only on the read host. A non-mutating HEAD warms the write origin
    // without a production order, even if that endpoint does not support HEAD.
    const results=await Promise.allSettled([this.request('GET',path),
      rateLimited(this.writes,10,false,false,async()=>{
        try{await requestJson(this.fetcher,this.env.writeRest+path,'HEAD',this.auth.headers('HEAD',path));}
        catch(e){if(!(e instanceof HttpError)||![404,405].includes(e.status))throw e;}
      })]);
    for(const r of results)if(r.status==='rejected')throw r.reason;
  }
  request=async(method:string,path:string,body?:unknown,urgent:RequestPriority=false,cost=10):Promise<unknown>=>{
    if(!path.startsWith("/trade-api/v2/")) throw new Error("Kalshi path must include V2 prefix");
    if(!["GET","POST","PUT","DELETE"].includes(method))throw new Error("unsupported Kalshi REST method");
    if(method!=="GET"&&!this.allowWrites) throw new Error("Kalshi writes are disabled");
    const targets=this.createGuard?kalshiCreateTargets(method,path,body):[];
    this.createGuard?.check(targets); // Avoid spending tokens on a known skip.
    return rateLimited(method==="GET"?this.reads:this.writes,cost,urgent,this.allowWrites&&(method==="GET"||!!urgent),()=>{
      if(this.blocked&&method!=="GET"&&!urgent)throw new Error("Kalshi placements blocked by emergency halt");
      this.createGuard?.check(targets); // BBO can change while queued in the limiter.
      return requestJson(this.fetcher,(method==="GET"?this.env.readRest:this.env.writeRest)+path,method,this.auth.headers(method,path),body,this.allowWrites&&this.latency?{venue:'kalshi',observe:this.latency}:undefined).catch(e=>{if(e instanceof HttpError&&e.status===400&&targets.length)this.createGuard?.rejected400(targets);throw e;});
    });
  };
  markets(series:string){return this.request("GET","/trade-api/v2/markets?status=open&series_ticker="+encodeURIComponent(series));}
  market(ticker:string){return this.request("GET","/trade-api/v2/markets/"+encodeURIComponent(ticker));}
  orderbook(ticker:string){return this.request("GET","/trade-api/v2/markets/"+encodeURIComponent(ticker)+"/orderbook");}
}

