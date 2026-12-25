import {test} from 'node:test';
import assert from 'node:assert/strict';
import {KalshiClient} from '../src/venues/kalshi/client.js';
import {KalshiAuth} from '../src/venues/kalshi/auth.js';
import {PolyClient} from '../src/venues/polymarket-us/client.js';
import {restDispatcher} from '../src/venues/common.js';
import {nextWarmupAt} from '../src/app/socket-warmup.js';

test('both venues use one shared dispatcher, and PolyUS portfolio reads use that same pool',async()=>{
  const calls:{url:string;options:RequestInit&{dispatcher?:unknown}}[]=[];
  const send=async(input:URL|RequestInfo,options?:RequestInit)=>{const url=String(input);calls.push({url,options:options!});return Response.json(url.includes('/positions')?{positions:{},eof:true}:{});};
  const seed=Buffer.alloc(32,1).toString('base64'),k=new KalshiClient(new KalshiAuth('unit-test',seed),undefined,send),p=new PolyClient('unit-test',seed,send);
  await k.warmup();await p.warmup();await p.positions();await p.publicGet('/v1/markets');
  assert.equal(calls.length,4);assert(calls.every(c=>c.options.dispatcher===restDispatcher));assert(calls.every(c=>new Headers(c.options.headers).get('Connection')!=='close'));
  assert(calls[1].url.startsWith('https://api.polymarket.us/'));assert(calls[2].url.includes('/v1/portfolio/positions'));
});
test('warmup targets two seconds before each window and never repeats the same boundary',()=>{
  assert.equal(nextWarmupAt(1000,900000),898000);assert.equal(nextWarmupAt(898000,900000),1798000);assert.equal(nextWarmupAt(899999,900000),1798000);
});
