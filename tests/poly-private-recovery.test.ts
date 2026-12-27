import {test} from 'node:test';
import assert from 'node:assert/strict';
import {setImmediate} from 'node:timers/promises';
import {PolyPrivateStream,parsePolyFill,parsePolyOrderUpdate} from '../src/venues/polymarket-us/private-stream.js';
import {PolyPrivateRecovery} from '../src/app/poly-private-recovery.js';
import {runtimeQuoteBlocks,type RuntimeQuoteState} from '../src/app/quote-readiness.js';
import {PolyAuth} from '../src/venues/polymarket-us/auth.js';
import {HttpError} from '../src/venues/common.js';
import {btc15mScope} from '../src/venues/market-scope.js';
import {LiveManager,type LiveTransport} from '../src/oms/live-manager.js';
import {liveRiskConfig} from '../src/config/live-risk.js';
import {Ledger} from '../src/accounting/ledger.js';
import {qty,price} from '../src/core/fixed-point.js';
import type {AccountSnapshot,OrderObservation} from '../src/venues/account.js';
import type {Venue} from '../src/core/types.js';
import {contract,quote} from './helpers.js';

class FakeSocket extends EventTarget{
  readyState:number=WebSocket.CONNECTING;
  open(){this.readyState=WebSocket.OPEN;this.dispatchEvent(new Event('open'));}
  send(_data:string){}
  frame(data:unknown){this.dispatchEvent(new MessageEvent('message',{data:JSON.stringify(data)}));}
  close(code=1000,reason=''){if(this.readyState===WebSocket.CLOSED)return;this.readyState=WebSocket.CLOSED;this.dispatchEvent(Object.assign(new Event('close'),{code,reason}));}
  error(message:string){this.dispatchEvent(Object.assign(new Event('error'),{message}));}
}
const slug='cpc-btc-updown-15m-2026-12-25-0245z';
const good:RuntimeQuoteState={stopping:false,managerHalted:false,guardHalted:false,marketFailure:false,feedFailure:false,privateReady:true,live:true,discoveryAgeMs:0,accountAgeMs:0,maintenance:false};
function harness(){
  let now=1000,emergencies=0,placements=0,paused=0,stopped=false,bootstrapError:Error|undefined,liveReconciled=true;
  const c=contract('polymarket-us',{marketId:slug}),l=new Ledger(':memory:'),sockets:FakeSocket[]=[],cancels:string[]=[],logs:string[]=[];
  const manual:OrderObservation={venue:'polymarket-us',id:'manual',marketId:'soccer-example',status:'RESTING',filled:qty(0),remaining:qty(300)};
  const open=new Map<string,OrderObservation>([['manual',manual]]);
  const snapshots:AccountSnapshot[]=(['kalshi','polymarket-us'] as const).map(venue=>({venue,total:250_000_000n,free:200_000_000n,orders:[],positions:venue==='polymarket-us'?[{marketId:'soccer-example',netYes:qty(300),available:qty(300)}]:[]}));
  const accounts=()=>snapshots.map(a=>({...a,orders:[...open.values()].filter(o=>o.venue===a.venue&&o.status==='RESTING')}));
  const t:LiveTransport={marketScope:btc15mScope,deferCancelConfirmation:true,accounts:async()=>accounts(),place:async q=>{
    const id='oid-'+ ++placements;open.set(id,{venue:q.contract.venue,marketId:q.contract.marketId,id,clientId:q.clientId,status:'RESTING',filled:qty(0),remaining:q.qty});return id;
  },cancel:async(_v:Venue,id:string)=>{cancels.push(id);},inspect:async(_v,id)=>open.get(id)!,emergency:async()=>{emergencies++;}};
  const m=new LiveManager(t,l,500_000_000n,()=>now,s=>logs.push(s),liveRiskConfig(900,{SESSION_MAX_LOSS_DOLLARS:'10'}));m.bootstrap(accounts());m.track([c]);
  const stream=new PolyPrivateStream({auth:new PolyAuth('test',Buffer.alloc(32).toString('base64')),positions:async()=>({positions:{'soccer-example':{netPositionDecimal:'3.00'}},eof:true}),request:async()=>{if(bootstrapError)throw bootstrapError;return {balances:[{currency:'USD'}]};}},f=>{const fill=parsePolyFill(f);if(fill)m.onFill(fill);const obs=parsePolyOrderUpdate(f);if(obs)m.onOrder(obs);},(reason,detail)=>{liveReconciled=false;recovery.disconnected(reason,detail);},()=>{const ws=new FakeSocket();sockets.push(ws);return ws as unknown as WebSocket;},btc15mScope,()=>m.noteUnrelatedActivity('polymarket-us'));
  const recovery=new PolyPrivateRecovery({connect:()=>{stream.connect();},close:()=>stream.close(),subscribed:()=>stream.ready,stopped:()=>stopped||m.halted,pause:()=>{paused++;void m.cancelAll('rotation');},halt:r=>m.halt(r),report:s=>logs.push(s)},()=>now);
  const ready=()=>runtimeQuoteBlocks({...good,managerHalted:m.halted,haltReason:m.reason,privateReady:stream.ready&&liveReconciled&&!recovery.pending,polyPrivateRecovery:recovery.pending}).length===0;
  const bootstrap=async()=>{const ws=sockets.at(-1)!;ws.open();ws.frame({requestId:'ORDER_SNAPSHOT',orderSubscriptionSnapshot:{eof:true}});await setImmediate();return ws;};
  const advance=(ms:number)=>{now+=ms;recovery.poll();};
  const reconcile=async()=>{const gen=recovery.generation,from=recovery.fromMs,subscribed=stream.ready;if(!subscribed)return false;const ok=await m.reconcile(undefined,from);if(ok&&!m.halted&&recovery.confirm(gen,!m.submitting&&!m.registry.active.length))liveReconciled=true;return ok;};
  stream.connect();
  return {m,l,c,stream,recovery,open,snapshots,sockets,cancels,logs,ready,bootstrap,advance,reconcile,counts:()=>({emergencies,placements,paused}),setBootstrapError:(e:Error)=>{bootstrapError=e;},stop:()=>{stopped=true;stream.close();},newQuote:(clientId:string)=>quote('polymarket-us',{contract:c,clientId,qty:qty(100),price:price(5000)})};
}
test('1001 max connection age pauses and cancels managed orders, reconnects, waits for clean reconciliation, then resumes',async t=>{
  const h=harness();t.after(()=>{h.stop();h.l.close();});const ws=await h.bootstrap();assert(h.ready());
  await h.m.quote([h.newQuote('first')],h.ready);h.m.onOrder(h.open.get('oid-1')!);assert.equal(h.m.registry.active.length,1);
  const generation=h.recovery.generation;ws.close(1001,'max connection age');await setImmediate();
  assert(!h.ready());assert(h.recovery.pending);assert(!h.m.halted);assert.deepEqual(h.cancels,['oid-1']);assert(h.open.has('manual'));
  assert.equal(h.counts().emergencies,0);
  h.advance(249);assert.equal(h.sockets.length,1);h.advance(1);assert.equal(h.sockets.length,2);assert(!h.ready());
  await h.bootstrap();assert(h.stream.ready);assert(!h.ready(),'raw private subscription is not manager readiness');
  assert(!h.recovery.confirm(generation,true),'old reconciliation cannot unlock a newer connection');
  assert.equal(await h.reconcile(),false,'still-resting managed order prevents clean recovery');
  assert(!h.m.halted);assert(!h.ready());
  await h.m.quote([h.newQuote('blocked')],h.ready);assert.equal(h.counts().placements,1);
  h.open.set('oid-1',{...h.open.get('oid-1')!,status:'CANCELED',remaining:qty(0)});
  assert.equal(await h.reconcile(),true);assert(h.ready());assert(!h.m.halted);assert(!h.recovery.pending);
  await h.m.quote([h.newQuote('resumed')],h.ready);assert.equal(h.counts().placements,2);assert.deepEqual(h.cancels,['oid-1']);assert.equal(h.snapshots[1].positions[0].marketId,'soccer-example');assert.equal(h.open.get('manual')!.status,'RESTING');
  assert.deepEqual(h.counts(),{emergencies:0,placements:2,paused:1});
});
test('reason-only max connection age starts recovery, code-only 1001 also starts recovery after a clean session',async t=>{
  const h=harness();t.after(()=>{h.stop();h.l.close();});(await h.bootstrap()).close(1000,'Max Connection Age');
  h.advance(250);const ws=await h.bootstrap();assert.equal(await h.reconcile(),true);assert(h.ready());
  ws.close(1001);assert(h.recovery.pending);assert(!h.m.halted);assert.equal(h.recovery.diagnostics.attempts,0);assert.equal(h.counts().paused,2);
});
test('bounded reconnect retries increase backoff and eventually hard halt',async t=>{
  const h=harness();t.after(()=>{h.stop();h.l.close();});(await h.bootstrap()).close(1001);
  for(const backoff of [250,500,1000,2000,4000]){
    const n=h.sockets.length;h.advance(backoff-1);assert.equal(h.sockets.length,n);h.advance(1);assert.equal(h.sockets.length,n+1);
    h.sockets.at(-1)!.error('socket connection reset');
  }
  await h.m.waitEmergency();assert(h.m.halted);assert.match(h.m.reason!,/retry budget exhausted/);assert(!h.ready());assert.equal(h.counts().emergencies,1);h.advance(60000);assert.equal(h.sockets.length,6);
});
test('silent reconnect attempts time out and total clean-reconciliation deadline cannot be extended',async t=>{
  const h=harness();t.after(()=>{h.stop();h.l.close();});(await h.bootstrap()).close(1001);
  h.advance(250);const stalled=h.sockets.at(-1)!;h.advance(10000);assert.equal(stalled.readyState,WebSocket.CLOSED);assert(!h.m.halted);
  h.advance(500);await h.bootstrap();assert(h.stream.ready);assert(!h.ready());h.advance(49250);
  await h.m.waitEmergency();assert(h.m.halted);assert.match(h.m.reason!,/recovery deadline exceeded/);assert(!h.ready());
});
test('fatal REST 401 on reconnect halts immediately, without further retry',async t=>{
  const h=harness();t.after(()=>{h.stop();h.l.close();});(await h.bootstrap()).close(1001);
  h.setBootstrapError(new HttpError(401,'GET','/v1/account/balances'));h.advance(250);await h.bootstrap();await h.m.waitEmergency();
  assert(h.m.halted);assert.match(h.m.reason!,/401/);h.advance(60000);assert.equal(h.sockets.length,2);
});
test('authentication close cannot be disguised as a routine 1001 rotation',async t=>{
  const h=harness();t.after(()=>{h.stop();h.l.close();});(await h.bootstrap()).close(1001,'invalid API key');await h.m.waitEmergency();
  assert(h.m.halted);assert.match(h.m.reason!,/invalid API key/);assert(!h.recovery.pending);
});
test('unexpected disconnect outside a recovery stays fail-closed',async t=>{
  const h=harness();t.after(()=>{h.stop();h.l.close();});(await h.bootstrap()).close(1006,'abnormal');await h.m.waitEmergency();assert(h.m.halted);assert(!h.recovery.pending);
});
test('private frame parse error during reconnect is fatal, not retried',async t=>{
  const h=harness();t.after(()=>{h.stop();h.l.close();});(await h.bootstrap()).close(1001);
  h.advance(250);const ws=await h.bootstrap();ws.frame({orderSubscriptionUpdate:{execution:{type:'EXECUTION_TYPE_FILL'}}});await h.m.waitEmergency();
  assert(h.m.halted);assert.match(h.m.reason!,/private frame error/);h.advance(60000);assert.equal(h.sockets.length,2);
});
test('unreconciled managed position mismatch on replacement session still halts',async t=>{
  const h=harness();t.after(()=>{h.stop();h.l.close();});(await h.bootstrap()).close(1001);
  h.advance(250);await h.bootstrap();h.snapshots[1].positions.push({marketId:slug,netYes:qty(100),available:qty(100)});
  assert.equal(await h.reconcile(),false);await h.m.waitEmergency();assert(h.m.halted);assert.match(h.m.reason!,/position discrepancy/);assert(!h.ready());assert(!h.recovery.confirm(h.recovery.generation,true));
});
test('session max-loss halt during recovery cannot be cleared',async t=>{
  const h=harness();t.after(()=>{h.stop();h.l.close();});(await h.bootstrap()).close(1001);
  h.l.addPnl('loss',1001,'fees_pnl',-10_000_000n);h.m.checkSessionLoss();await h.m.waitEmergency();
  assert(h.m.halted);assert.match(h.m.reason!,/session max loss/);h.advance(1000);assert.equal(h.sockets.length,1);assert(!h.recovery.confirm(h.recovery.generation,true));assert(!h.ready());
});
test('shutdown while backoff is pending prevents new socket creation',async t=>{
  const h=harness();t.after(()=>h.l.close());(await h.bootstrap()).close(1001);h.stop();h.advance(60000);assert.equal(h.sockets.length,1);assert(!h.m.halted);
});
