import { KalshiAuth } from "./auth.js";
import { requestJson,TokenBucket } from "../common.js";
export const KALSHI_DEMO={rest:"https://demo-api.kalshi.co",ws:"wss://demo-api.kalshi.co/trade-api/ws/v2"};
export const KALSHI_PROD={rest:"https://external-api.kalshi.com",ws:"wss://external-api-ws.kalshi.com/trade-api/ws/v2"};
export class KalshiClient {
  private readonly reads=new TokenBucket(20,40);
  private readonly writes=new TokenBucket(20,60,20);
  constructor(readonly auth:KalshiAuth,readonly env=KALSHI_DEMO,private readonly fetcher=fetch,private readonly allowWrites=false){}
  request=async(method:string,path:string,body?:unknown,urgent=false,cost=10):Promise<unknown>=>{
    if(!path.startsWith("/trade-api/v2/")) throw new Error("Kalshi path must include V2 prefix");
    if(method!=="GET"&&!this.allowWrites) throw new Error("Kalshi writes are disabled");
    await (method==="GET"?this.reads:this.writes).take(cost,urgent);
    return requestJson(this.fetcher,this.env.rest+path,method,this.auth.headers(method,path),body);
  };
  markets(series:string){return this.request("GET","/trade-api/v2/markets?status=open&series_ticker="+encodeURIComponent(series));}
  market(ticker:string){return this.request("GET","/trade-api/v2/markets/"+encodeURIComponent(ticker));}
  orderbook(ticker:string){return this.request("GET","/trade-api/v2/markets/"+encodeURIComponent(ticker)+"/orderbook");}
}

