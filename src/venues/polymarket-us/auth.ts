import { edKey,signature } from "../common.js";
export class PolyAuth{
  private readonly key;
  constructor(private readonly id:string,secret:string){if(!id)throw new Error("Polymarket US key ID required");this.key=edKey(secret);}
  headers(method:string,path:string,now=Date.now()):Record<string,string>{
    const ts=String(now);return {"X-PM-Access-Key":this.id,"X-PM-Timestamp":ts,"X-PM-Signature":signature(this.key,ts,method,path)};
  }
}

