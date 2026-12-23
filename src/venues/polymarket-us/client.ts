import { PolyAuth } from "./auth.js";
import { requestJson,TokenBucket } from "../common.js";
interface PortfolioSDK { portfolio:{positions:()=>Promise<unknown>} }
export class PolyClient{
  private readonly rate=new TokenBucket(20,40,10);
  readonly auth:PolyAuth;
  constructor(private readonly keyId:string,private readonly secretKey:string,private readonly fetcher=fetch,private readonly allowWrites=false){
    this.auth=new PolyAuth(keyId,secretKey);
  }
  async publicGet(path:string){if(!path.startsWith("/v1/"))throw new Error("invalid public path");await this.rate.take();return requestJson(this.fetcher,"https://gateway.polymarket.us"+path,"GET",{});}
  request=async(method:string,path:string,body?:unknown,urgent=false,cost=1):Promise<unknown>=>{
    if(!path.startsWith("/v1/"))throw new Error("expected asynchronous V1 path");
    if(method!=="GET"&&!this.allowWrites)throw new Error("Polymarket US writes are disabled");
    await this.rate.take(cost,urgent);
    return requestJson(this.fetcher,"https://api.polymarket.us"+path,method,this.auth.headers(method,path),body);
  };
  async positions():Promise<unknown>{
    // Load only on authenticated bootstrap. No Global SDK or wallet dependencies.
    const packageName="polymarket-us";
    const {PolymarketUS}=await import(packageName) as {PolymarketUS:new (opts:{keyId:string;secretKey:string})=>PortfolioSDK};
    const sdk=new PolymarketUS({keyId:this.keyId,secretKey:this.secretKey});
    return sdk.portfolio.positions();
  }
}

