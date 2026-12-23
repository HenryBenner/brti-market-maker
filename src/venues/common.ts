import { createPrivateKey,sign,type KeyObject } from "node:crypto";
import { setTimeout as sleep } from "node:timers/promises";
export function edKey(secret: string): KeyObject {
  if(secret.includes("PRIVATE KEY")) {
    const key=createPrivateKey(secret.replace(/\\n/g,"\n"));
    if(key.asymmetricKeyType!=="ed25519") throw new Error("Ed25519 key required");
    return key;
  }
  const raw=Buffer.from(secret,"base64");
  if(raw.length!==32 && raw.length!==64) throw new Error("invalid Ed25519 seed length");
  return createPrivateKey({key:Buffer.concat([Buffer.from("302e020100300506032b657004220420","hex"),raw.subarray(0,32)]),format:"der",type:"pkcs8"});
}
export function signature(key: KeyObject,ts: string,method: string,path: string): string {
  return sign(null,Buffer.from(ts+method.toUpperCase()+path.split("?")[0]),key).toString("base64");
}
export class TokenBucket {
  private tokens:number; private last=performance.now();
  constructor(private readonly rate:number,private readonly capacity:number,private readonly reserve=0) {
    if(rate<=0||capacity<=0||reserve<0||reserve>=capacity) throw new Error("invalid token budget");
    this.tokens=capacity;
  }
  async take(cost=1,urgent=false):Promise<void> {
    if(cost<=0||cost>this.capacity-(urgent?0:this.reserve)) throw new Error("request exceeds token budget");
    while(true) {
      const now=performance.now();this.tokens=Math.min(this.capacity,this.tokens+(now-this.last)*this.rate/1000);this.last=now;
      const required=cost+(urgent?0:this.reserve);
      if(this.tokens>=required){this.tokens-=cost;return;}
      await sleep(Math.max(1,Math.ceil((required-this.tokens)*1000/this.rate)));
    }
  }
}
export type Sender = (method:string,path:string,body?:unknown,urgent?:boolean,cost?:number)=>Promise<unknown>;
export class HttpError extends Error {
  constructor(readonly status:number,readonly method:string,readonly path:string){super(method+" "+path.split("?")[0]+" failed ("+status+")");}
}
export async function requestJson(fetcher:typeof fetch,url:string,method:string,headers:Record<string,string>,body?:unknown):Promise<unknown>{
  const result=await fetcher(url,{method,headers:{"Content-Type":"application/json",...headers},body:body===undefined?undefined:JSON.stringify(body),signal:AbortSignal.timeout(8000)});
  if(!result.ok) throw new HttpError(result.status,method,new URL(url).pathname);
  const text=await result.text();return text?JSON.parse(text):null;
}
export function object(v:unknown):Record<string,unknown>{if(!v||typeof v!=="object"||Array.isArray(v))throw new Error("expected object");return v as Record<string,unknown>;}
export function string(v:unknown):string{if(typeof v!=="string"||!v)throw new Error("expected string");return v;}
export function decimal(v:unknown):string {
  if(typeof v==="string")return v;
  if(typeof v==="number"&&Number.isFinite(v))return String(v);
  throw new Error("expected decimal value");
}
export function array(v:unknown):unknown[]{if(!Array.isArray(v))throw new Error("expected array");return v;}
export type SocketFactory=(url:string,headers:Record<string,string>)=>WebSocket;
export const nativeSocket:SocketFactory=(url,headers)=>new WebSocket(url,{headers} as unknown as string[]);
export function socketJson(data:unknown):Record<string,unknown>{
  if(typeof data!=="string")throw new Error("non-text WebSocket frame");return object(JSON.parse(data));
}
export const sleepMs=sleep;

