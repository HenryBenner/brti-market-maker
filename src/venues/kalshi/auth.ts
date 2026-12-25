import {createPrivateKey,sign,constants,type KeyObject} from "node:crypto";
import {readFileSync} from "node:fs";
export class KalshiAuth {
  private readonly key:KeyObject;
  constructor(private readonly id:string,secret:string){
    if(!id)throw new Error("Kalshi key ID required");
    let key:KeyObject;
    try{key=createPrivateKey(secret.replace(/\\n/g,'\n'));}
    catch(e){
      // Existing raw Ed25519 seed configuration remains supported. Do not infer
      // the signing algorithm from PEM text; inspect the parsed KeyObject.
      if(!/^[A-Za-z0-9+/]+={0,2}$/.test(secret))throw e;
      const raw=Buffer.from(secret,'base64');
      if(raw.length!==32&&raw.length!==64)throw e;
      key=createPrivateKey({key:Buffer.concat([Buffer.from('302e020100300506032b657004220420','hex'),raw.subarray(0,32)]),format:'der',type:'pkcs8'});
    }
    if(key.asymmetricKeyType!=='rsa'&&key.asymmetricKeyType!=='ed25519')throw new Error('unsupported Kalshi key algorithm');
    this.key=key;
  }
  headers(method:string,path:string,now=Date.now()):Record<string,string>{
    const ts=String(now),text=Buffer.from(ts+method.toUpperCase()+path.split('?')[0],'utf8');
    const sig=(this.key.asymmetricKeyType==='ed25519'?sign(null,text,this.key):sign('sha256',text,{key:this.key,padding:constants.RSA_PKCS1_PSS_PADDING,saltLength:constants.RSA_PSS_SALTLEN_DIGEST})).toString('base64');
    return {"KALSHI-ACCESS-KEY":this.id,"KALSHI-ACCESS-TIMESTAMP":ts,"KALSHI-ACCESS-SIGNATURE":sig};
  }
  static fromEnv(env=process.env){
    return new KalshiAuth(env.KALSHI_KEY_ID??"",env.KALSHI_PRIVATE_KEY_FILE?readFileSync(env.KALSHI_PRIVATE_KEY_FILE,'utf8'):env.KALSHI_PRIVATE_KEY_PEM||env.KALSHI_ED25519_SEED||"");
  }
}

