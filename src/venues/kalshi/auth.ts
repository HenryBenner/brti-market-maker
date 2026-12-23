import { edKey,signature } from "../common.js";
export class KalshiAuth {
  private readonly key;
  constructor(private readonly id:string,secret:string){if(!id)throw new Error("Kalshi key ID required");this.key=edKey(secret);}
  headers(method:string,path:string,now=Date.now()):Record<string,string>{
    const ts=String(now);return {"KALSHI-ACCESS-KEY":this.id,"KALSHI-ACCESS-TIMESTAMP":ts,"KALSHI-ACCESS-SIGNATURE":signature(this.key,ts,method,path)};
  }
  static fromEnv(env=process.env){
    return new KalshiAuth(env.KALSHI_KEY_ID??"",env.KALSHI_PRIVATE_KEY_PEM||env.KALSHI_ED25519_SEED||"");
  }
}

