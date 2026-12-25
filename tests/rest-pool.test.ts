import {test} from 'node:test';
import assert from 'node:assert/strict';
import {KalshiClient,KALSHI_PROD,KALSHI_DEMO} from '../src/venues/kalshi/client.js';
import {KalshiAuth} from '../src/venues/kalshi/auth.js';
import {PolyClient} from '../src/venues/polymarket-us/client.js';
import {restDispatcher} from '../src/venues/common.js';
import {nextWarmupAt} from '../src/app/socket-warmup.js';

test('both venues use one shared dispatcher, and PolyUS portfolio reads use that same pool',async()=>{
  const calls:{url:string;options:RequestInit&{dispatcher?:unknown}}[]=[];
  const send=async(input:URL|RequestInfo,options?:RequestInit)=>{const url=String(input);calls.push({url,options:options!});return Response.json(url.includes('/positions')?{positions:{},eof:true}:{});};
  const seed=Buffer.alloc(32,1).toString('base64'),k=new KalshiClient(new KalshiAuth('unit-test',seed),undefined,send),p=new PolyClient('unit-test',seed,send);
  await k.warmup();await p.warmup();await p.positions();await p.publicGet('/v1/markets');
  assert.equal(calls.length,5);assert(calls.every(c=>c.options.dispatcher===restDispatcher));assert(calls.every(c=>new Headers(c.options.headers).get('Connection')!=='close'));
  assert(calls[2].url.startsWith('https://api.polymarket.us/'));assert(calls[3].url.includes('/v1/portfolio/positions'));
});
test('warmup targets two seconds before each window and never repeats the same boundary',()=>{
  assert.equal(nextWarmupAt(1000,900000),898000);assert.equal(nextWarmupAt(898000,900000),1798000);assert.equal(nextWarmupAt(899999,900000),1798000);
});

for(const [label,env] of [['production',KALSHI_PROD],['demo',KALSHI_DEMO]] as const)test('Kalshi '+label+' routes authenticated reads and writes separately and warms safely',async()=>{
  const calls:{url:URL;method:string;headers:Headers;dispatcher:unknown}[]=[];
  const auth=new KalshiAuth('test',Buffer.alloc(32,2).toString('base64'));
  const send=async(input:URL|RequestInfo,opts?:RequestInit)=>{
    const url=new URL(String(input)),method=opts!.method!;
    calls.push({url,method,headers:new Headers(opts!.headers),dispatcher:(opts as RequestInit&{dispatcher?:unknown}).dispatcher});
    return method==='HEAD'?new Response(null,{status:405}):Response.json({});
  };
  const k=new KalshiClient(auth,env,send,true);
  await k.warmup();await k.request('GET','/trade-api/v2/portfolio/balance?subaccount=0');
  for(const method of ['POST','PUT','DELETE'])await k.request(method,'/trade-api/v2/portfolio/order_groups/example',undefined,true,2);
  assert.deepEqual(calls.map(c=>c.method),['GET','HEAD','GET','POST','PUT','DELETE']);
  for(const c of calls){assert.equal(c.url.origin,c.method==='GET'?env.readRest:env.writeRest);assert.equal(c.dispatcher,restDispatcher);assert.equal(c.headers.get('KALSHI-ACCESS-KEY'),'test');}
  assert.equal(calls[2].url.search,'?subaccount=0');assert.equal(calls[1].url.pathname,'/trade-api/v2/exchange/status');
  const readOnly=new KalshiClient(auth,env,send);await assert.rejects(readOnly.request('POST','/trade-api/v2/portfolio/order_groups/create'),/disabled/);
});
