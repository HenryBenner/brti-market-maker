import { PolyAuth } from "./auth.js";
import { requestJson,configuredBucket,rateLimited,object,string,type RequestPriority } from "../common.js";
interface PortfolioSDK { portfolio:{positions:()=>Promise<unknown>} }
export class PolyClient{
  private readonly rate;private blocked=false;
  readonly auth:PolyAuth;
  constructor(private readonly keyId:string,private readonly secretKey:string,private readonly fetcher=fetch,private readonly allowWrites=false){
    this.auth=new PolyAuth(keyId,secretKey);
    this.rate=configuredBucket("POLY",allowWrites?[20,20,10]:[20,40,10],allowWrites);
  }
  async publicGet(path:string){if(!path.startsWith("/v1/"))throw new Error("invalid public path");return rateLimited(this.rate,1,false,this.allowWrites,()=>requestJson(this.fetcher,"https://gateway.polymarket.us"+path,"GET",{}),1000);}
  blockPlacements(){this.blocked=true;}
  request=async(method:string,path:string,body?:unknown,urgent:RequestPriority=false,cost=1):Promise<unknown>=>{
    if(!path.startsWith("/v1/"))throw new Error("expected asynchronous V1 path");
    if(method!=="GET"&&!this.allowWrites)throw new Error("Polymarket US writes are disabled");
    return rateLimited(this.rate,cost,urgent,this.allowWrites&&(method==="GET"||!!urgent),()=>{
      if(this.blocked&&method!=="GET"&&!urgent)throw new Error("PolyUS placements blocked by emergency halt");
      return requestJson(this.fetcher,"https://api.polymarket.us"+path,method,this.auth.headers(method,path),body);
    },1000);
  };
  async positions():Promise<unknown>{
    // Load only on authenticated bootstrap. No Global SDK or wallet dependencies.
    const packageName="polymarket-us";
    const {PolymarketUS}=await import(packageName) as {PolymarketUS:new (opts:{keyId:string;secretKey:string})=>PortfolioSDK};
    const sdk=new PolymarketUS({keyId:this.keyId,secretKey:this.secretKey});
    const first=object(await sdk.portfolio.positions());if(first.eof===true||(!first.nextCursor&&first.eof!==false))return first;
    const positions={...object(first.positions)},seen=new Set<string>();let cursor=string(first.nextCursor);
    for(let i=0;i<100;i++){if(seen.has(cursor))throw new Error('SDK position pagination repeated');seen.add(cursor);const next=object(await this.request('GET','/v1/portfolio/positions?limit=100&cursor='+encodeURIComponent(cursor)));Object.assign(positions,object(next.positions));if(next.eof===true||(!next.nextCursor&&next.eof!==false))return {positions,eof:true};cursor=string(next.nextCursor);}
    throw new Error('SDK position pagination incomplete');
  }
}

