import { createPrivateKey,sign,type KeyObject } from "node:crypto";
import { setTimeout as sleep } from "node:timers/promises";
import {AsyncLocalStorage} from 'node:async_hooks';
import {Agent} from 'undici';
import {actionClock,actionLatency,actionTrigger,restAction,kalshiCreateOutcomes,type CreateOutcome,type LatencyObserver,type RestActionLatency,type CreateActionTiming} from '../core/action-latency.js';
/** A single persistent pool per origin, shared by both venue clients. */
export const restDispatcher=new Agent({keepAliveTimeout:30_000,keepAliveMaxTimeout:60_000,connections:10,pipelining:1});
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
const readDeadline=new AsyncLocalStorage<AbortSignal>();
export class TokenBucket {
  private tokens:number; private last=performance.now();
  private queue:Waiter[]=[];private timer?:ReturnType<typeof setTimeout>;
  constructor(private readonly rate:number,private readonly capacity:number,private readonly reserve=0) {
    if(![rate,capacity,reserve].every(Number.isFinite)||rate<=0||capacity<=0||reserve<0||reserve>=capacity) throw new Error("invalid token budget");
    this.tokens=capacity;
  }
  get ordinaryCapacity(){return this.capacity-this.reserve;}
  get urgentChunkCapacity(){return this.reserve||this.capacity;}
  private refill(){const now=performance.now();this.tokens=Math.min(this.capacity,this.tokens+(now-this.last)*this.rate/1000);this.last=now;}
  /** Immediate dispatch when capacity is available; never jump an existing priority queue. */
  tryTake(cost=1,urgent:RequestPriority=false){
    if(cost<=0||cost>this.capacity-(urgent?0:this.reserve))throw new Error('request exceeds token budget');
    const priority=urgent==='emergency'?2:urgent?1:0;
    this.refill();if(this.queue.some(w=>w.priority>=priority)||this.tokens<cost+(urgent?0:this.reserve))return false;
    this.tokens-=cost;if(this.queue.length)this.pump();return true;
  }
  async take(cost=1,urgent:RequestPriority=false,signal?:AbortSignal):Promise<void> {
    if(cost<=0||cost>this.capacity-(urgent?0:this.reserve)) throw new Error("request exceeds token budget");
    signal?.throwIfAborted();
    return new Promise((resolve,reject)=>{
      const abort=()=>{this.queue=this.queue.filter(w=>w!==waiter);signal?.removeEventListener('abort',abort);this.pump();reject(signal!.reason);};
      const waiter:Waiter={cost,priority:urgent==="emergency"?2:urgent?1:0,resolve:()=>{signal?.removeEventListener('abort',abort);resolve();}};
      signal?.addEventListener('abort',abort,{once:true});this.queue.push(waiter);this.pump();
    });
  }
  private pump(){
    clearTimeout(this.timer);
    this.refill();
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
  constructor(readonly status:number,readonly method:string,readonly path:string,readonly retryAfterMs?:number,readonly code?:string,readonly details?:string,readonly serverMessage?:string,readonly simpleError=false){super(method+" "+path.split("?")[0]+" failed ("+status+")"+(serverMessage?": "+serverMessage:"")+(details?": "+details:""));}
}
export type ReadContext={venue:'kalshi'|'polymarket-us';market?:string;operation:'settlement'|'discovery'|'account'|'order-status'|'exchange-status'};
export class VenueReadError extends Error{
  constructor(readonly context:ReadContext,cause:unknown){super(cause instanceof Error?cause.message:String(cause),{cause});}
}
export const REST_READ_TIMEOUT_MS=5000;
/** Bound discovery pages, account snapshots and order-status reads, including token
 * waits, retries, response bodies and adapters that fail to honor AbortSignal. */
export async function readContext<T>(context:ReadContext,fn:()=>Promise<T>):Promise<T>{
  try{
    const signal=readDeadline.getStore()??AbortSignal.timeout(REST_READ_TIMEOUT_MS);
    signal.throwIfAborted();
    return await readDeadline.run(signal,()=>new Promise<T>((resolve,reject)=>{
      const abort=()=>reject(signal.reason);
      signal.addEventListener('abort',abort,{once:true});
      // The caller never receives a late result after timeout. Read context contains
      // no writes, so abandoning a timed-out adapter cannot mutate OMS state.
      Promise.resolve().then(()=>{signal.throwIfAborted();return fn();}).then(value=>{
        if(signal.aborted)reject(signal.reason);else resolve(value);
      },reject).finally(()=>signal.removeEventListener('abort',abort));
    }));
  }catch(e){throw new VenueReadError(context,e);}
}
/** Diagnostics must never include credential-bearing headers or URL query parameters. */
export function redactDiagnosticText(value:string){
  return value.replace(/-----BEGIN [^-]+-----[\s\S]*?-----END [^-]+-----/g,'[redacted]')
    .replace(/\b(Bearer|Basic)\s+\S+/gi,'$1 [redacted]')
    .replace(/((?:authorization|(?:x-pm-|kalshi-)?(?:api[_ -]?key|access[_ -]?key|access[_ -]?signature|signature)|secret(?:[_ -]?key)?|password|token)\s*["']?\s*[:=]\s*)(?:"[^"\r\n]*"|'[^'\r\n]*'|[^\s,;}]+)/gi,'$1[redacted]')
    .replace(/(https?:\/\/[^\s?]+)\?[^\s]+/gi,'$1?[redacted]').slice(0,2048);
}
export function errorDetails(error:unknown){
  const outer=error instanceof VenueReadError?error.context:undefined;
  const chain:unknown[]=[];let e=error;
  while(e!==undefined&&e!==null&&!chain.includes(e)&&chain.length<8){chain.push(e);e=typeof e==='object'?(e as {cause?:unknown}).cause:undefined;}
  const field=(key:string)=>chain.map(x=>x!==null&&typeof x==='object'?(x as Record<string,unknown>)[key]:undefined).find(v=>typeof v==='string'||typeof v==='number');
  const safe=(key:string)=>{const v=field(key);return typeof v==='string'?redactDiagnosticText(v):v;};
  const path=field('path');
  return {...outer,message:redactDiagnosticText(error instanceof Error?error.message:String(error)),status:field('status'),code:safe('code'),details:safe('details'),serverMessage:safe('serverMessage'),cause:chain.length>1?redactDiagnosticText(String(chain.at(-1))):undefined,path:typeof path==='string'?path.split('?')[0]:path};
}
/** A missing status code must never override an explicit non-404 HTTP response. */
export function isNotFound(error:unknown){const d=errorDetails(error);return d.status===404||(d.status===undefined&&d.code==='not_found');}
/** This policy is for order-status reads only, on either supported venue. */
export function freshOrderStatusNotFound(venue:ReadContext['venue'],ageMs:number,error:unknown){
  return (venue==='kalshi'||venue==='polymarket-us')&&Number.isFinite(ageMs)&&ageMs>=0&&ageMs<5000&&isNotFound(error);
}
export function transientReadError(e:unknown){
  if(!(e instanceof VenueReadError))return false;
  const d=errorDetails(e),root=e.cause;
  return [408,429,500,502,503,504].includes(Number(d.status))||['ETIMEDOUT','ECONNRESET','ECONNREFUSED','EAI_AGAIN','UND_ERR_CONNECT_TIMEOUT','UND_ERR_HEADERS_TIMEOUT','UND_ERR_SOCKET'].includes(String(d.code))||(root instanceof Error&&['TimeoutError','AbortError'].includes(root.name));
}
/** Only use at known non-order, read-only polling boundaries. An explicit HTTP
 * status takes precedence over a nested timeout or network cause. */
export function transientPollError(e:unknown){
  if(e instanceof VenueReadError&&e.context.operation==='order-status')return false;
  const d=errorDetails(e);
  if(d.status!==undefined)return [408,429,500,502,503,504].includes(Number(d.status));
  let cause=e;const seen=new Set<unknown>();
  while(cause!==null&&cause!==undefined&&!seen.has(cause)&&seen.size<8){
    seen.add(cause);const x=typeof cause==='object'?cause as {name?:unknown;code?:unknown;message?:unknown;cause?:unknown}:undefined;
    if(['TimeoutError','AbortError'].includes(String(x?.name))||['ETIMEDOUT','ECONNRESET','ECONNREFUSED','EAI_AGAIN','ENETUNREACH','UND_ERR_CONNECT_TIMEOUT','UND_ERR_HEADERS_TIMEOUT','UND_ERR_BODY_TIMEOUT','UND_ERR_SOCKET'].includes(String(x?.code))||/\b(?:the operation was aborted due to timeout|fetch failed|socket hang up)\b/i.test(String(x?.message??cause)))return true;
    cause=x?.cause;
  }
  return false;
}
export function rateLimitDelay(headers:Headers,now=Date.now()):number|undefined{
  const retry=headers.get("Retry-After"),reset=headers.get("X-RateLimit-Reset");
  const delay=(raw:string|null,allowDate:boolean)=>{if(raw===null)return undefined;const n=Number(raw);if(Number.isFinite(n)&&n>=0)return Math.max(0,n>1e12?n-now:n>1e9?n*1000-now:n*1000);if(allowDate){const t=Date.parse(raw);if(Number.isFinite(t))return Math.max(0,t-now);}return undefined;};
  const a=delay(retry,true),b=delay(reset,false);return a===undefined?b:b===undefined?a:Math.max(a,b);
}
export async function rateLimited(bucket:TokenBucket,cost:number,priority:RequestPriority,retry429:boolean,send:()=>Promise<unknown>,baseBackoffMs=100,shouldBackoff:(e:HttpError)=>boolean=()=>true,onWait?:(ms:number)=>void){
  const signal=readDeadline.getStore();
  for(let attempt=0;;attempt++){
    signal?.throwIfAborted();
    if(!bucket.tryTake(cost,priority)){const started=onWait?actionClock():0;await bucket.take(cost,priority,signal);onWait?.(actionClock()-started);}
    signal?.throwIfAborted();
    try{return await send();}catch(e){
      if(!retry429||!(e instanceof HttpError)||e.status!==429||attempt>=2||!shouldBackoff(e))throw e;
      const delay=Math.max(baseBackoffMs*2**attempt,e.retryAfterMs??0);if(delay>5000)throw e;
      const started=onWait?actionClock():0;await sleep(delay,undefined,{signal});onWait?.(actionClock()-started);
    }
  }
}
export async function requestJson(fetcher:typeof fetch,url:string,method:string,headers:Record<string,string>,body?:unknown,telemetry?:{venue:RestActionLatency['venue'];observe:LatencyObserver;createTiming?:CreateActionTiming},beforeDispatch?:()=>void):Promise<unknown>{
  const options:RequestInit&{dispatcher:Agent}={method,headers:{"Content-Type":"application/json",...headers},body:body===undefined?undefined:JSON.stringify(body),signal:method==="GET"?(readDeadline.getStore()??AbortSignal.timeout(8000)):AbortSignal.timeout(8000),dispatcher:restDispatcher};
  const path=new URL(url).pathname;
  const action=telemetry?restAction(path,method):undefined,trigger=action?actionTrigger():undefined;
  const kalshiCreate=action==='create'&&telemetry?.venue==='kalshi';
  const failedOutcomes=()=>kalshiCreate?kalshiCreateOutcomes(path,body,undefined,false):undefined;
  let result:Response;
  // Proven local skips occur outside the HTTP try/catch and generate no HTTP attempt.
  beforeDispatch?.();
  const sent=actionClock();
  try{result=await fetcher(url,options);}catch(e){if(action&&telemetry)telemetry.observe(actionLatency(telemetry.venue,action,path,method,body,trigger,sent,null,null,redactDiagnosticText(errorDetails(e).message),telemetry.createTiming,failedOutcomes()));throw e;}
  const ack=actionClock(),observe=(err='',outcomes:CreateOutcome[]|undefined=failedOutcomes())=>{if(action&&telemetry)telemetry.observe(actionLatency(telemetry.venue,action,path,method,body,trigger,sent,ack,result.status,err,telemetry.createTiming,outcomes));};
  if(!result.ok||(path==='/trade-api/v2/exchange/status'&&result.status!==200)||(method==='POST'&&path==='/trade-api/v2/portfolio/events/orders/batched'&&result.status!==201)){
    let code:string|undefined,details:string|undefined,message:string|undefined,simpleError=false,rawText='';
    try{rawText=await result.text();const raw=object(JSON.parse(rawText)),e=raw.error&&typeof raw.error==='object'?object(raw.error):raw;const errorFields=new Set(['status','statusCode','code','message','details','error']),plain=(x:Record<string,unknown>,outer=false)=>Object.entries(x).every(([k,v])=>errorFields.has(k)&&(v==null||typeof v==='string'||typeof v==='number'&&(!['status','statusCode'].includes(k)||v===result.status)||outer&&k==='error'&&v===e));simpleError=plain(raw,true)&&plain(e);if(typeof e.code==='string')code=e.code;if(typeof e.message==='string')message=e.message;else if(typeof e.error==='string')message=e.error;if(typeof e.details==='string')details=e.details;}catch{/* status alone is authoritative */}
    // Keep the HTTP acknowledgement clock at header receipt; body parsing must
    // not inflate measured network latency. Prefer allowlisted exchange diagnostics.
    observe(redactDiagnosticText(code!==undefined||details!==undefined||message!==undefined?JSON.stringify({code,message,details}):rawText||('HTTP '+result.status+' (empty/unavailable error body)')));
    throw new HttpError(result.status,method,new URL(url).pathname,rateLimitDelay(result.headers),code,details,message,simpleError);
  }
  let diagnostic='',outcomes=failedOutcomes();
  try{
    const text=await result.text(),raw=text?JSON.parse(text):null;
    if(kalshiCreate)outcomes=kalshiCreateOutcomes(path,body,raw,true);
    // Kalshi batch creates may return 201 with individual rejected rows. Retain
    // their error codes/details as well, without mislabeling the HTTP status.
    if(action==='create'&&telemetry?.venue==='kalshi'&&path.endsWith('/batched')&&raw&&Array.isArray(raw.orders)){
      const errors=raw.orders.flatMap((row:unknown)=>{
        if(!row||typeof row!=='object')return [];
        const x=row as Record<string,unknown>,e=x.error;if(!e||typeof e!=='object')return [];
        const y=e as Record<string,unknown>,str=(v:unknown)=>typeof v==='string'?v:undefined;
        return [{client_order_id:str(x.client_order_id),code:str(y.code),message:str(y.message),details:str(y.details)}];
      });
      if(errors.length)diagnostic=redactDiagnosticText(JSON.stringify(errors));
    }
    return raw;
  }catch(e){diagnostic=redactDiagnosticText('response body read/parse failed: '+(e instanceof SyntaxError?'invalid JSON':errorDetails(e).message));throw e;}
  finally{observe(diagnostic,outcomes);}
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

