import { edKey,signature } from "../common.js";
import {createPrivateKey,sign,constants} from "node:crypto";
import {readFileSync} from "node:fs";
export class KalshiAuth {
  private readonly key;
  constructor(private readonly id:string,secret:string){if(!id)throw new Error("Kalshi key ID required");this.key=secret.includes('PRIVATE KEY')?createPrivateKey(secret.replace(/\\n/g,'\n')):edKey(secret);if(!['rsa','ed25519'].includes(this.key.asymmetricKeyType??''))throw new Error('unsupported Kalshi key algorithm');}
  headers(method:string,path:string,now=Date.now()):Record<string,string>{
    const ts=String(now),sig=this.key.asymmetricKeyType==='rsa'?sign('sha256',Buffer.from(ts+method.toUpperCase()+path.split('?')[0]),{key:this.key,padding:constants.RSA_PKCS1_PSS_PADDING,saltLength:constants.RSA_PSS_SALTLEN_DIGEST}).toString('base64'):signature(this.key,ts,method,path);return {"KALSHI-ACCESS-KEY":this.id,"KALSHI-ACCESS-TIMESTAMP":ts,"KALSHI-ACCESS-SIGNATURE":sig};
  }
  static fromEnv(env=process.env){
    return new KalshiAuth(env.KALSHI_KEY_ID??"",env.KALSHI_PRIVATE_KEY_FILE?readFileSync(env.KALSHI_PRIVATE_KEY_FILE,'utf8'):env.KALSHI_PRIVATE_KEY_PEM||env.KALSHI_ED25519_SEED||"");
  }
}

