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
export type RequestPriority=boolean|"emergency";
type Waiter={cost:number;priority:number;resolve:()=>void};
export class TokenBucket {
  private tokens:number; private last=performance.now();
  private queue:Waiter[]=[];private timer?:ReturnType<typeof setTimeout>;
  constructor(private readonly rate:number,private readonly capacity:number,private readonly reserve=0) {
    if(![rate,capacity,reserve].every(Number.isFinite)||rate<=0||capacity<=0||reserve<0||reserve>=capacity) throw new Error("invalid token budget");
    this.tokens=capacity;
  }
  get ordinaryCapacity(){return this.capacity-this.reserve;}
  get urgentChunkCapacity(){return this.reserve||this.capacity;}
  async take(cost=1,urgent:RequestPriority=false):Promise<void> {
    if(cost<=0||cost>this.capacity-(urgent?0:this.reserve)) throw new Error("request exceeds token budget");
    return new Promise(resolve=>{this.queue.push({cost,priority:urgent==="emergency"?2:urgent?1:0,resolve});this.pump();});
  }
  private pump(){
    clearTimeout(this.timer);
    const now=performance.now();this.tokens=Math.min(this.capacity,this.tokens+(now-this.last)*this.rate/1000);this.last=now;
    while(this.queue.length){
      // Stable sort: preserve FIFO within each priority, never let placements jump a cancel.
      this.queue.sort((a,b)=>b.priority-a.priority);
      const first=this.queue[0],required=first.cost+(first.priority?0:this.reserve);
      if(this.tokens<required){this.timer=setTimeout(()=>this.pump(),Math.max(1,Math.ceil((required-this.tokens)*1000/this.rate)));return;}
      this.tokens-=first.cost;this.queue.shift();first.resolve();
    }
  }
}
export function configuredBucket(prefix:string,defaults:readonly [number,number,number],live:boolean,minimumCost=1){
  const keys=["_RATE","_CAPACITY","_URGENT_RESERVE"],values=defaults.map((d,i)=>{const raw=live?process.env[prefix+keys[i]]:undefined;if(raw===undefined||raw==="")return d;const n=Number(raw);if(!Number.isSafeInteger(n)||n<(i===2?0:1))throw new Error("invalid "+prefix+keys[i]);return n;});
  const bucket=new TokenBucket(values[0],values[1],values[2]);if(bucket.ordinaryCapacity<minimumCost||live&&values[2]<minimumCost)throw new Error(prefix+" ordinary capacity or live urgent reserve too small");return bucket;
}
export type Sender = (method:string,path:string,body?:unknown,urgent?:RequestPriority,cost?:number)=>Promise<unknown>;
export class HttpError extends Error {
  constructor(readonly status:number,readonly method:string,readonly path:string,readonly retryAfterMs?:number){super(method+" "+path.split("?")[0]+" failed ("+status+")");}
}
export function rateLimitDelay(headers:Headers,now=Date.now()):number|undefined{
  const retry=headers.get("Retry-After"),reset=headers.get("X-RateLimit-Reset");
  const delay=(raw:string|null,allowDate:boolean)=>{if(raw===null)return undefined;const n=Number(raw);if(Number.isFinite(n)&&n>=0)return Math.max(0,n>1e12?n-now:n>1e9?n*1000-now:n*1000);if(allowDate){const t=Date.parse(raw);if(Number.isFinite(t))return Math.max(0,t-now);}return undefined;};
  const a=delay(retry,true),b=delay(reset,false);return a===undefined?b:b===undefined?a:Math.max(a,b);
}
export async function rateLimited(bucket:TokenBucket,cost:number,priority:RequestPriority,retry429:boolean,send:()=>Promise<unknown>,baseBackoffMs=100){
  for(let attempt=0;;attempt++){
    await bucket.take(cost,priority);
    try{return await send();}catch(e){
      if(!retry429||!(e instanceof HttpError)||e.status!==429||attempt>=2)throw e;
      const delay=Math.max(baseBackoffMs*2**attempt,e.retryAfterMs??0);if(delay>5000)throw e;
      await sleep(delay);
    }
  }
}
export async function requestJson(fetcher:typeof fetch,url:string,method:string,headers:Record<string,string>,body?:unknown):Promise<unknown>{
  const result=await fetcher(url,{method,headers:{"Content-Type":"application/json",...headers},body:body===undefined?undefined:JSON.stringify(body),signal:AbortSignal.timeout(8000)});
  if(!result.ok) throw new HttpError(result.status,method,new URL(url).pathname,rateLimitDelay(result.headers));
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

