import {test} from 'node:test';
import assert from 'node:assert/strict';
import {PollRetry,PricingFeedRecovery,backoffSettings,retryStartupRead} from '../src/app/runtime-retry.js';
import {RestRefreshWatchdog,DISCOVERY_STALE_MS,ACCOUNT_SYNC_STALE_MS} from '../src/app/rest-refresh-watchdog.js';
import {runtimeQuoteBlocks,type RuntimeQuoteState} from '../src/app/quote-readiness.js';
import {VenueReadError,HttpError,transientPollError} from '../src/venues/common.js';
import {KalshiMaintenance} from '../src/venues/kalshi/maintenance.js';
import {OracleState,openSpotStreams} from '../src/pricing/brti-oracle-feed.js';
import {LiveManager,type LiveTransport} from '../src/oms/live-manager.js';
import {Ledger} from '../src/accounting/ledger.js';
import type {WsDisconnect} from '../src/venues/ws-disconnect.js';
import {contract} from './helpers.js';

const timeout=()=>new DOMException('The operation was aborted due to timeout','AbortError');
const settings={baseMs:1000,maxMs:30000};
const good:RuntimeQuoteState={stopping:false,managerHalted:false,guardHalted:false,marketFailure:false,feedFailure:false,privateReady:true,live:true,discoveryAgeMs:0,accountAgeMs:0,maintenance:false};
test('read-only polling classifier handles nested timeouts and network errors but excludes order status and auth',()=>{
  assert(transientPollError(timeout()));
  assert(transientPollError(new DOMException('The operation was aborted due to timeout','TimeoutError')));
  assert(transientPollError(new Error('The operation was aborted due to timeout')));
  assert(transientPollError(new Error('network failure',{cause:Object.assign(new Error('reset'),{code:'ECONNRESET'})})));
  for(const status of [500,502,503,504])assert(transientPollError(new HttpError(status,'GET','/status')));
  for(const status of [400,401,403,404])assert(!transientPollError(new Error('wrapped',{cause:new HttpError(status,'GET','/account')})));
  assert(!transientPollError(new VenueReadError({venue:'kalshi',operation:'order-status'},timeout())));
  assert(!transientPollError(new Error('invalid balance')));
});
test('discovery and account schedules cap backoff, never jump failures for expedited discovery, reset on success',()=>{
  let now=0;const retry=new PollRetry(15000,now,settings);
  assert(!retry.due(now));now=15000;
  for(const ms of [1000,2000,4000,8000,16000,30000,30000]){
    assert(retry.due(now));const r=retry.failed(now);assert.equal(r.delayMs,ms);assert(!retry.due(now+ms-1,true));now+=ms;
  }
  retry.succeeded(now);assert.equal(retry.diagnostics.attempts,0);assert(!retry.due(now));assert(retry.due(now,true));assert.equal(retry.failed(now).delayMs,1000);
  assert.deepEqual(backoffSettings('HTTP_RETRY',{}),settings);
  assert.deepEqual(backoffSettings('HTTP_RETRY',{HTTP_RETRY_BASE_MS:'25',HTTP_RETRY_MAX_MS:'100'}),{baseMs:25,maxMs:100});
  assert.throws(()=>backoffSettings('HTTP_RETRY',{HTTP_RETRY_BASE_MS:'1000',HTTP_RETRY_MAX_MS:'10'}));
});
test('startup discovery timeout retries and returns successful response without retrying auth',async()=>{
  let attempts=0;const logs:Record<string,unknown>[]=[];
  const result=await retryStartupRead(async()=>{if(++attempts===1)throw timeout();return ['market'];},(_m,d)=>logs.push(d),'Market discovery',{baseMs:1,maxMs:2});
  assert.deepEqual(result,['market']);assert.equal(attempts,2);assert.equal(logs[0].delayMs,1);
  await assert.rejects(retryStartupRead(async()=>{throw new HttpError(401,'GET','/markets');},()=>assert.fail('retry on auth'),'Market discovery',settings),/401/);
});

for(const venue of ['kalshi','polymarket-us'] as const)test(venue+' transient account timeout leaves freshness unchanged and recovers without halt',async t=>{
  let now=100000;const ledger=new Ledger(':memory:');t.after(()=>ledger.close());
  const cap=500_000_000n,account={venue,total:cap,free:cap,orders:[],positions:[]};
  let fail=true;const logs:string[]=[];
  const transport:LiveTransport={enabledVenues:[venue],place:async()=>assert.fail('unexpected placement'),cancel:async()=>assert.fail('unexpected cancel'),inspect:async()=>assert.fail('unexpected order read'),emergency:async()=>assert.fail('unexpected emergency'),accounts:async()=>{if(fail)throw timeout();return [account];}};
  const m=new LiveManager(transport,ledger,cap,()=>now,s=>logs.push(s));m.bootstrap([account]);m.track([contract(venue)]);
  const refresh=new RestRefreshWatchdog(now-DISCOVERY_STALE_MS,now-ACCOUNT_SYNC_STALE_MS,()=>{}),retry=new PollRetry(0,now,settings);
  const ready=()=>runtimeQuoteBlocks({...good,managerHalted:m.halted,discoveryAgeMs:now-refresh.lastSuccessfulDiscoveryMs,accountAgeMs:now-refresh.lastSuccessfulAccountSyncMs});
  assert(ready().includes('market discovery stale (60s)'));assert(ready().includes('account reconciliation stale (15s)'));
  assert.equal(await m.reconcile(),false);assert(!m.halted);assert(m.lastReconcileReadError);assert.equal(retry.failed(now).delayMs,1000);assert(!retry.due(now+999));assert(logs.some(l=>l.includes('aborted due to timeout')));
  assert.equal(refresh.lastSuccessfulAccountSyncMs,now-ACCOUNT_SYNC_STALE_MS);
  now+=1000;fail=false;assert(retry.due(now));assert(await m.reconcile());assert.equal(m.lastReconcileReadError,undefined);
  retry.succeeded(now);refresh.accountSucceeded(now);refresh.discoverySucceeded(now);assert.deepEqual(ready(),[]);assert(!m.halted);assert.equal(retry.diagnostics.attempts,0);
});
test('account authorization failures retain permanent halt and no retry signal',async t=>{
  const ledger=new Ledger(':memory:');t.after(()=>ledger.close());
  const account={venue:'kalshi' as const,total:100000000n,free:100000000n,orders:[],positions:[]};
  const transport:LiveTransport={enabledVenues:['kalshi'],place:async()=>assert.fail('unexpected placement'),cancel:async()=>{},inspect:async()=>assert.fail('unexpected inspect'),emergency:async()=>{},accounts:async()=>{throw new HttpError(403,'GET','/account');}};
  const m=new LiveManager(transport,ledger,100000000n,()=>1000,()=>{});m.bootstrap([account]);assert.equal(await m.reconcile(),false);assert(m.halted);assert.match(m.reason!,/403/);assert.equal(m.lastReconcileReadError,undefined);await m.waitEmergency();
});
test('Kalshi status timeout cannot fabricate a pause or refresh status; next success clears retry',async()=>{
  let now=1000,fail=false;const status=new KalshiMaintenance(async()=>{if(fail)throw timeout();return {exchange_active:true,trading_active:true};},()=>{},()=>now);
  const retry=new PollRetry(5000,now,settings);
  assert(await status.poll());assert(status.known);const checked=status.diagnostics.checkedAtMs;
  now+=31000;fail=true;assert.equal(await status.poll(),false);assert(transientPollError(status.lastPollError));assert.equal(status.diagnostics.checkedAtMs,checked);assert(!status.known);assert(!status.paused);
  assert.equal(retry.failed(now).delayMs,1000);now+=1000;fail=false;assert(await status.poll());retry.succeeded(now);assert(status.known);assert.equal(retry.diagnostics.attempts,0);
});

class Socket extends EventTarget {
  send(_body:string){}close(){}
  disconnect(){this.dispatchEvent(Object.assign(new Event('close'),{code:1006,reason:''}));}
}
test('Kraken disconnect pauses all quoting and retries to cap; fresh constituent messages resume without halt',()=>{
  let now=1000,connects=0,pulls=0,generation=0;const halts:string[]=[],scheduled:number[]=[];
  const oracle=new OracleState();let sockets:Socket[]=[];
  let recovery:PricingFeedRecovery;
  const connect=()=>{
    connects++;const gen=++generation;sockets=[];
    openSpotStreams(t=>oracle.ingestSpot(t),(reason:string,detail:WsDisconnect)=>{if(gen===generation)recovery.disconnected(reason,detail.kind==='fatal');},'BTC',()=>{const s=new Socket();sockets.push(s);return s as unknown as WebSocket;});
  };
  const fresh=()=>{
    oracle.ingestBrti({atMs:now,receivedMs:now,value:80000,hz:1});oracle.ingestBrti({atMs:now,receivedMs:now,value:80000,hz:5});
    for(const source of ['coinbase','kraken'] as const)oracle.ingestSpot({source,atMs:now,bid:79999,ask:80001,bidQty:1,askQty:1,signedFlow:0,depleted:false});
  };
  recovery=new PricingFeedRecovery({connect,close:()=>{generation++;oracle.resetGap();},fresh:n=>oracle.feedsFresh(n),stopped:()=>false,pause:()=>pulls++,halt:r=>halts.push(r),report:(_m,d)=>{if(d.delayMs!==undefined)scheduled.push(Number(d.delayMs));}},settings,()=>now);
  const blocks=()=>runtimeQuoteBlocks({...good,feedFailure:recovery.pending||!oracle.feedsFresh(now),feedFailureReason:recovery.reason});
  recovery.start();assert(blocks().length);fresh();recovery.poll();assert.deepEqual(blocks(),[]);
  for(const delay of [1000,2000,4000,8000,16000,30000,30000]){
    sockets[1].disconnect();assert(recovery.pending);assert.match(recovery.reason,/kraken spot disconnected/);assert(blocks().length);const before=connects;
    now+=delay-1;recovery.poll();assert.equal(connects,before);now++;recovery.poll();assert.equal(connects,before+1);assert(blocks().length);
  }
  assert.deepEqual(scheduled,[1000,2000,4000,8000,16000,30000,30000]);assert.equal(pulls,7);assert.deepEqual(halts,[]);
  fresh();recovery.poll();assert.deepEqual(blocks(),[]);assert.equal(recovery.diagnostics.attempts,7);
  for(let i=0;i<10;i++){now+=1000;fresh();recovery.poll();}assert.equal(recovery.diagnostics.attempts,0);
  now+=1501;assert(blocks().length,'a silent stale feed blocks quoting before reconnect');recovery.poll();now+=10_000;recovery.poll();assert(recovery.pending);assert.equal(scheduled.at(-1),1000);assert.deepEqual(halts,[]);
});
