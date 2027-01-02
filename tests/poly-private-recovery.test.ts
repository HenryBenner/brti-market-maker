import {test} from 'node:test';
import assert from 'node:assert/strict';
import {setImmediate} from 'node:timers/promises';
import {PolyPrivateStream,parsePolyFill,parsePolyOrderUpdate} from '../src/venues/polymarket-us/private-stream.js';
import {VenueWsRecovery,wsReconnectSettings} from '../src/app/poly-private-recovery.js';
import {KalshiAuth} from '../src/venues/kalshi/auth.js';
import {openKalshiStream,KalshiBooks,KalshiPrivateSubscriptions,KALSHI_PRIVATE_CHANNELS,parseKalshiFill} from '../src/venues/kalshi/market-stream.js';
import {kalshiOrder} from '../src/venues/account.js';
import {classifyWsClose,classifyWsError,type WsDisconnect} from '../src/venues/ws-disconnect.js';
import {openPolyMarketStream} from '../src/venues/polymarket-us/market-stream.js';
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
  sent:string[]=[];
  send(data:string){this.sent.push(data);}
  frame(data:unknown){this.dispatchEvent(new MessageEvent('message',{data:JSON.stringify(data)}));}
  close(code=1000,reason=''){if(this.readyState===WebSocket.CLOSED)return;this.readyState=WebSocket.CLOSED;this.dispatchEvent(Object.assign(new Event('close'),{code,reason}));}
  error(message:string){this.dispatchEvent(Object.assign(new Event('error'),{message}));}
}
const slug='cpc-btc-updown-15m-2026-12-25-0245z';
const good:RuntimeQuoteState={stopping:false,managerHalted:false,guardHalted:false,marketFailure:false,feedFailure:false,privateReady:true,live:true,discoveryAgeMs:0,accountAgeMs:0,maintenance:false};
function harness(venue:Venue='polymarket-us',maxAttempts=5,kalshiMarket=false){
  let now=1000,emergencies=0,placements=0,paused=0,stopped=false,bootstrapError:Error|undefined,accountError:Error|undefined,liveReconciled=true;
  const market=venue==='kalshi'?'KXBTC15M-TEST':slug,c=contract(venue,{marketId:market}),l=new Ledger(':memory:'),sockets:FakeSocket[]=[],cancels:string[]=[],logs:string[]=[];
  const manual:OrderObservation={venue:'polymarket-us',id:'manual',marketId:'soccer-example',status:'RESTING',filled:qty(0),remaining:qty(300)};
  const open=new Map<string,OrderObservation>([['manual',manual]]);
  const snapshots:AccountSnapshot[]=(['kalshi','polymarket-us'] as const).map(venue=>({venue,total:250_000_000n,free:200_000_000n,orders:[],positions:venue==='polymarket-us'?[{marketId:'soccer-example',netYes:qty(300),available:qty(300)}]:[]}));
  const accounts=()=>snapshots.map(a=>({...a,orders:[...open.values()].filter(o=>o.venue===a.venue&&o.status==='RESTING')}));
  const t:LiveTransport={marketScope:btc15mScope,deferCancelConfirmation:true,accounts:async()=>{if(accountError)throw accountError;return accounts();},place:async q=>{
    const id='oid-'+ ++placements;open.set(id,{venue:q.contract.venue,marketId:q.contract.marketId,id,clientId:q.clientId,status:'RESTING',filled:qty(0),remaining:q.qty});return id;
  },cancel:async(_v:Venue,id:string)=>{cancels.push(id);},inspect:async(_v,id)=>open.get(id)!,emergency:async()=>{emergencies++;}};
  const m=new LiveManager(t,l,500_000_000n,()=>now,s=>logs.push(s),liveRiskConfig(900,{SESSION_MAX_LOSS_DOLLARS:'10'}));m.bootstrap(accounts());m.track([c]);
  const poly=new PolyPrivateStream({auth:new PolyAuth('test',Buffer.alloc(32).toString('base64')),positions:async()=>({positions:{'soccer-example':{netPositionDecimal:'3.00'}},eof:true}),request:async()=>{if(bootstrapError)throw bootstrapError;return {balances:[{currency:'USD'}]};}},f=>{const fill=parsePolyFill(f);if(fill)m.onFill(fill);const obs=parsePolyOrderUpdate(f);if(obs)m.onOrder(obs);},(reason,detail)=>{liveReconciled=false;recovery.disconnected(reason,detail);},()=>{const ws=new FakeSocket();sockets.push(ws);return ws as unknown as WebSocket;},btc15mScope,()=>m.noteUnrelatedActivity('polymarket-us'));
  let kalshiSocket:FakeSocket|undefined,subscriptions=new KalshiPrivateSubscriptions(),kalshiGen=0,bookReady=false,books=new KalshiBooks();
  const kalshi={
    get ready(){return (kalshiMarket?bookReady:subscriptions.ready)&&kalshiSocket?.readyState===WebSocket.OPEN;},
    connect(){
      const gen=++kalshiGen;subscriptions=new KalshiPrivateSubscriptions();books=new KalshiBooks();bookReady=false;
      openKalshiStream('wss://test.invalid/trade-api/ws/v2',new KalshiAuth('test',Buffer.alloc(32).toString('base64')),kalshiMarket?[market]:[],f=>{
        if(gen!==kalshiGen)return;
        if(kalshiMarket){const b=books.handle(f,now);if(b){bookReady=true;m.setBook(b);}return;}
        subscriptions.observe(f);const fill=parseKalshiFill(f);if(fill)m.onFill(fill);if(f.type==='user_order')m.onOrder(kalshiOrder(f.msg));
      },(reason,detail)=>{
        if(gen!==kalshiGen)return;liveReconciled=false;bookReady=false;books.reset();m.resetBooks();recovery.disconnected(reason,detail);
      },()=>{},()=>{kalshiSocket=new FakeSocket();sockets.push(kalshiSocket);return kalshiSocket as unknown as WebSocket;},!kalshiMarket);
    },
    close(){kalshiGen++;bookReady=false;books.reset();kalshiSocket?.close();}
  };
  const stream=venue==='kalshi'?kalshi:poly;
  const recovery=new VenueWsRecovery(venue,{connect:()=>{stream.connect();},close:()=>stream.close(),subscribed:()=>stream.ready,stopped:()=>stopped||m.halted,pause:()=>{paused++;void m.cancelAll('rotation');},halt:r=>m.halt(r),report:s=>logs.push(s)},{...wsReconnectSettings(venue,{}),maxAttempts,baseMs:500,maxMs:10000},()=>now);
  const ready=()=>runtimeQuoteBlocks({...good,managerHalted:m.halted,haltReason:m.reason,privateReady:stream.ready&&liveReconciled&&!recovery.pending,polyPrivateRecovery:venue==='polymarket-us'&&recovery.pending,kalshiPrivateRecovery:venue==='kalshi'&&recovery.pending}).length===0;
  const bootstrap=async()=>{const ws=sockets.at(-1)!;ws.open();if(venue==='kalshi'){if(kalshiMarket)ws.frame({type:'orderbook_snapshot',sid:1,seq:1,msg:{market_ticker:market,yes_dollars_fp:[['0.40','1.00']],no_dollars_fp:[['0.40','1.00']]}});else for(const channel of KALSHI_PRIVATE_CHANNELS)ws.frame({type:'subscribed',msg:{channel}});}else ws.frame({requestId:'ORDER_SNAPSHOT',orderSubscriptionSnapshot:{eof:true}});await setImmediate();return ws;};
  const advance=(ms:number)=>{now+=ms;recovery.poll();};
  const discover=()=>recovery.discoverySucceeded(recovery.discoveryTicket());
  const reconcile=async(withDiscovery=true)=>{if(withDiscovery)discover();const gen=recovery.reconciliationTicket(),from=recovery.fromMs,subscribed=stream.ready;if(!subscribed)return false;const ok=await m.reconcile(undefined,from);if(ok&&!m.halted&&recovery.confirm(gen,!m.submitting&&!m.registry.active.length))liveReconciled=true;return ok;};
  stream.connect();
  return {m,l,c,stream,recovery,open,snapshots,sockets,cancels,logs,ready,bootstrap,advance,reconcile,discover,counts:()=>({emergencies,placements,paused}),setBootstrapError:(e:Error)=>{bootstrapError=e;},setAccountError:(e:Error)=>{accountError=e;},stop:()=>{stopped=true;stream.close();},newQuote:(clientId:string)=>quote(venue,{contract:c,clientId,qty:qty(100),price:price(5000)})};
}
test('1001 max connection age pauses and cancels managed orders, reconnects, waits for clean reconciliation, then resumes',async t=>{
  const h=harness();t.after(()=>{h.stop();h.l.close();});const ws=await h.bootstrap();assert(h.ready());
  await h.m.quote([h.newQuote('first')],h.ready);h.m.onOrder(h.open.get('oid-1')!);assert.equal(h.m.registry.active.length,1);
  const generation=h.recovery.generation;ws.close(1001,'max connection age');await setImmediate();
  assert(!h.ready());assert(h.recovery.pending);assert(!h.m.halted);assert.deepEqual(h.cancels,['oid-1']);assert(h.open.has('manual'));
  assert.equal(h.counts().emergencies,0);
  h.advance(499);assert.equal(h.sockets.length,1);h.advance(1);assert.equal(h.sockets.length,2);assert(!h.ready());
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
  h.advance(500);const ws=await h.bootstrap();assert.equal(await h.reconcile(),true);assert(h.ready());
  ws.close(1001);assert(h.recovery.pending);assert(!h.m.halted);assert.equal(h.recovery.diagnostics.attempts,1,'an unstable recovered connection retains its attempt budget');assert.equal(h.counts().paused,2);
});
test('reconnect retries past legacy five-attempt budget and caps exponential backoff',async t=>{
  const h=harness();t.after(()=>{h.stop();h.l.close();});(await h.bootstrap()).close(1001);
  for(const backoff of [500,1000,2000,4000,8000,10000,10000,10000,10000,10000]){
    const n=h.sockets.length;h.advance(backoff-1);assert.equal(h.sockets.length,n);h.advance(1);assert.equal(h.sockets.length,n+1);
    h.sockets.at(-1)!.error('socket connection reset');
  }
  assert(!h.m.halted);assert(!h.ready());assert.equal(h.counts().emergencies,0);assert(h.recovery.pending);assert.equal(h.recovery.diagnostics.maxAttempts,null);
  h.advance(10000);await h.bootstrap();assert(!h.ready());assert.equal(await h.reconcile(false),true);assert(!h.ready());assert(h.discover());assert.equal(await h.reconcile(false),true);assert(h.ready());
});
test('silent reconnect attempts time out but recovery may wait beyond sixty seconds for clean reconciliation',async t=>{
  const h=harness();t.after(()=>{h.stop();h.l.close();});(await h.bootstrap()).close(1001);
  h.advance(500);const stalled=h.sockets.at(-1)!;h.advance(10000);assert.equal(stalled.readyState,WebSocket.CLOSED);assert(!h.m.halted);
  h.advance(1000);await h.bootstrap();assert(h.stream.ready);assert(!h.ready());h.advance(48500);
  assert(!h.m.halted);assert(!h.ready());h.advance(60000);assert(h.recovery.pending);assert.equal(await h.reconcile(),true);assert(h.ready());
});
test('fatal REST 401 on reconnect halts immediately, without further retry',async t=>{
  const h=harness();t.after(()=>{h.stop();h.l.close();});(await h.bootstrap()).close(1001);
  h.setBootstrapError(new HttpError(401,'GET','/v1/account/balances'));h.advance(500);await h.bootstrap();await h.m.waitEmergency();
  assert(h.m.halted);assert.match(h.m.reason!,/401/);h.advance(60000);assert.equal(h.sockets.length,2);
});
test('authentication close cannot be disguised as a routine 1001 rotation',async t=>{
  const h=harness();t.after(()=>{h.stop();h.l.close();});(await h.bootstrap()).close(1001,'invalid API key');await h.m.waitEmergency();
  assert(h.m.halted);assert.match(h.m.reason!,/invalid API key/);assert(!h.recovery.pending);
});

test('private frame parse error during reconnect is fatal, not retried',async t=>{
  const h=harness();t.after(()=>{h.stop();h.l.close();});(await h.bootstrap()).close(1001);
  h.advance(500);const ws=await h.bootstrap();ws.frame({orderSubscriptionUpdate:{execution:{type:'EXECUTION_TYPE_FILL'}}});await h.m.waitEmergency();
  assert(h.m.halted);assert.match(h.m.reason!,/private frame error/);h.advance(60000);assert.equal(h.sockets.length,2);
});
test('unreconciled managed position mismatch on replacement session still halts',async t=>{
  const h=harness();t.after(()=>{h.stop();h.l.close();});(await h.bootstrap()).close(1001);
  h.advance(500);await h.bootstrap();h.snapshots[1].positions.push({marketId:slug,netYes:qty(100),available:qty(100)});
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

for(const venue of ['kalshi','polymarket-us'] as const){
  test(venue+' 1006 pauses, cancels managed orders, waits for discovery and clean REST reconciliation, then resumes',async t=>{
    const h=harness(venue);t.after(()=>{h.stop();h.l.close();});
    const ws=await h.bootstrap();assert(h.ready());
    await h.m.quote([h.newQuote('fresh')],h.ready);h.m.onOrder(h.open.get('oid-1')!);
    ws.close(1006,'abnormal');await setImmediate();assert(!h.ready());assert(!h.m.halted);assert(h.recovery.pending);assert.deepEqual(h.cancels,['oid-1']);assert(h.open.has('manual'));
    h.advance(499);assert.equal(h.sockets.length,1);h.advance(1);const replacement=await h.bootstrap();assert(h.stream.ready);
    if(venue==='kalshi')assert.deepEqual(JSON.parse(replacement.sent[0]).params.channels,KALSHI_PRIVATE_CHANNELS);
    else assert.equal(replacement.sent.length,4);
    assert(!h.ready());assert(!h.recovery.confirm(h.recovery.generation,true),'WS alone cannot unlock');
    assert(h.discover());assert.equal(await h.reconcile(),false,'managed order still resting');
    h.open.set('oid-1',{...h.open.get('oid-1')!,status:'CANCELED',remaining:qty(0)});
    // Invalidate the completed discovery to simulate a market subscription rollover.
    h.recovery.invalidateDiscovery();assert.equal(await h.reconcile(false),true);assert(!h.ready(),'clean account without fresh discovery cannot unlock');
    assert(h.discover());assert.equal(await h.reconcile(false),true);assert(h.ready());assert(!h.m.halted);
    assert.equal(h.recovery.diagnostics.attempts,1);h.advance(9999);assert.equal(h.recovery.diagnostics.attempts,1);h.advance(1);assert.equal(h.recovery.diagnostics.attempts,0);
    assert.equal(h.open.get('manual')!.status,'RESTING');assert.equal(h.counts().emergencies,0);
  });
  test(venue+' 1006 survives legacy two-attempt budget',async t=>{
    const h=harness(venue,2);t.after(()=>{h.stop();h.l.close();});(await h.bootstrap()).close(1006);
    h.advance(500);h.sockets.at(-1)!.close(1006);h.advance(1000);h.sockets.at(-1)!.close(1006);
    assert(!h.m.halted);assert(!h.ready());h.advance(2000);await h.bootstrap();assert.equal(await h.reconcile(),true);assert(h.ready());assert.equal(h.sockets.length,4);
  });
  test(venue+' legacy zero retry budget cannot halt transient 1006',async t=>{
    const h=harness(venue,0);t.after(()=>{h.stop();h.l.close();});(await h.bootstrap()).close(1006);
    assert(!h.m.halted);assert(!h.ready());assert(h.recovery.pending);h.advance(500);await h.bootstrap();assert.equal(await h.reconcile(),true);assert(h.ready());
  });
  test(venue+' cannot resume when REST reconciliation fails',async t=>{
    const h=harness(venue);t.after(()=>{h.stop();h.l.close();});(await h.bootstrap()).close(1006);h.advance(500);await h.bootstrap();assert(h.discover());
    h.setAccountError(new HttpError(401,'GET','/account'));assert.equal(await h.reconcile(),false);await h.m.waitEmergency();assert(h.m.halted);assert(!h.ready());assert(!h.recovery.confirm(h.recovery.generation,true));
  });
}
test('global reconnect defaults, venue overrides and zero attempts are validated',()=>{
  assert.deepEqual(wsReconnectSettings('kalshi',{}),{maxAttempts:5,baseMs:1000,maxMs:30000});
  const env={WS_RECONNECT_MAX_ATTEMPTS:'3',WS_RECONNECT_BASE_MS:'250',WS_RECONNECT_MAX_MS:'2000',KALSHI_WS_RECONNECT_MAX_ATTEMPTS:'0',POLYUS_WS_RECONNECT_BASE_MS:'750'};
  assert.deepEqual(wsReconnectSettings('kalshi',env),{maxAttempts:0,baseMs:250,maxMs:2000});
  assert.deepEqual(wsReconnectSettings('polymarket-us',env),{maxAttempts:3,baseMs:750,maxMs:2000});
  assert.throws(()=>wsReconnectSettings('kalshi',{KALSHI_WS_RECONNECT_MAX_ATTEMPTS:'-1'}));assert.throws(()=>wsReconnectSettings('kalshi',{WS_RECONNECT_MAX_MS:'100'}));
});
test('shared close classifier distinguishes transient and fatal closes on both venue sockets',()=>{
  for(const code of [1001,1006,1011,1012,1013])assert.notEqual(classifyWsClose(Object.assign(new Event('close'),{code,reason:''})).kind,'fatal');
  for(const reason of ['invalid credentials','exchange halted','maintenance','401 unauthorized'])assert.equal(classifyWsClose(Object.assign(new Event('close'),{code:1006,reason})).kind,'fatal');
  for(const reason of ['socket timeout','EOF','connection reset'])assert.equal(classifyWsError(reason).kind,'transport');
  assert.equal(classifyWsError('401 unauthorized').kind,'fatal');
  for(const venue of ['kalshi','polymarket-us'] as const){
    const ws=new FakeSocket(),faults:WsDisconnect[]=[];
    const factory=()=>ws as unknown as WebSocket;
    if(venue==='kalshi')openKalshiStream('wss://test.invalid/trade-api/ws/v2',new KalshiAuth('test',Buffer.alloc(32).toString('base64')),['KXBTC15M-TEST'],()=>{},(_reason,detail)=>faults.push(detail),()=>{},factory,false);
    else openPolyMarketStream(new PolyAuth('test',Buffer.alloc(32).toString('base64')),[slug],()=>{},(_reason,_kind,detail)=>{if(detail)faults.push(detail);},()=>{},factory);
    ws.open();ws.close(1006,'EOF');assert.deepEqual(faults,[{kind:'transport',closeCode:1006}]);
  }
});
test('one venue recovery coalesces sibling socket failures and invalidates old discovery tickets',()=>{
  let now=0,connected=false,attempts=0,pauses=0,halted=false;
  const r=new VenueWsRecovery('kalshi',{connect:()=>{attempts++;connected=true;},close:()=>{connected=false;},subscribed:()=>connected,stopped:()=>halted,pause:()=>{pauses++;},halt:()=>{halted=true;},report:()=>{}},{...wsReconnectSettings('kalshi',{}),baseMs:500,maxMs:10000},()=>now);
  r.disconnected('private EOF',{kind:'transport',closeCode:1006});r.disconnected('market EOF',{kind:'transport',closeCode:1006});now=500;r.poll();assert.equal(attempts,1);assert.equal(pauses,1);
  const old=r.discoveryTicket();connected=false;r.disconnected('market EOF',{kind:'transport',closeCode:1006});assert(!r.discoverySucceeded(old));now=1500;r.poll();assert(!r.discoverySucceeded(old));assert(r.discoverySucceeded(r.discoveryTicket()));assert(r.confirm(r.reconciliationTicket(),true));
});

for(const marketStream of [false,true]){
  test('Kalshi '+(marketStream?'market':'private')+' subscription overflow pauses, cancels and re-subscribes with capped backoff',async t=>{
    const h=harness('kalshi',5,marketStream);t.after(()=>{h.stop();h.l.close();});
    const ws=await h.bootstrap();assert(h.ready());
    await h.m.quote([h.newQuote('first')],h.ready);h.m.onOrder(h.open.get('oid-1')!);
    ws.frame({type:'error',sid:1,msg:{code:25,msg:'Subscription buffer overflow'}});await setImmediate();
    assert.equal(ws.readyState,WebSocket.CLOSED);assert(!h.ready());assert(!h.stream.ready);assert(!h.m.halted);
    assert(h.recovery.pending);assert.deepEqual(h.cancels,['oid-1']);assert.equal(h.counts().emergencies,0);
    // The close notification and following unsubscribe from the old socket
    // must not start competing reconnect attempts.
    ws.frame({type:'unsubscribed',sid:1});
    await h.m.quote([h.newQuote('blocked')],h.ready);assert.equal(h.counts().placements,1);
    const backoffs=[500,1000,2000,4000,8000,10000,10000];
    for(const [i,backoff] of backoffs.entries()){
      const count=h.sockets.length;h.advance(backoff-1);assert.equal(h.sockets.length,count);
      h.advance(1);assert.equal(h.sockets.length,count+1);assert(!h.ready());
      const replacement=await h.bootstrap();
      assert.deepEqual(JSON.parse(replacement.sent[0]).params.channels,marketStream?['orderbook_delta','trade']:KALSHI_PRIVATE_CHANNELS);
      assert(h.stream.ready);assert(!h.ready());
      if(i===0){
        assert(h.discover());assert.equal(await h.reconcile(false),false,'cancel still not confirmed');
        // Confirm cancellation before the existing 7s safety deadline, even
        // though subsequent connection attempts continue failing.
        h.open.set('oid-1',{...h.open.get('oid-1')!,status:'CANCELED',remaining:qty(0)});
      }
      if(i<backoffs.length-1){
        replacement.frame({type:'error',sid:1,msg:{code:'25',message:'Subscription buffer overflow'}});assert(!h.m.halted);
      }
    }
    assert(h.discover());assert(!h.ready());
    assert.equal(await h.reconcile(false),true);assert(h.ready());assert(!h.m.halted);
    await h.m.quote([h.newQuote('resumed')],h.ready);assert.equal(h.counts().placements,2);
    assert.equal(h.counts().emergencies,0);assert.equal(h.open.get('manual')!.status,'RESTING');
  });
}

test('Kalshi recovers only explicit transient server subscription errors, not auth, configuration or parser faults',()=>{
  const auth=new KalshiAuth('test',Buffer.alloc(32).toString('base64'));
  const cases=[
    [{code:25,msg:'Subscription buffer overflow'},'transport'],
    [{message:'Subscription buffer overflow'},'transport'],
    [{code:10,msg:'Channel error'},'transport'],
    [{code:18,msg:'Command timeout'},'transport'],
    [{code:27,msg:'Too many requests'},'transport'],
    [{code:9,msg:'Authentication required'},'fatal'],
    [{code:11,msg:'Invalid parameter'},'fatal'],
    [{code:26,msg:'Subscription market limit exceeded'},'fatal'],
    [{code:25,msg:'invalid API key'},'fatal'],
    [{code:99,msg:'Subscription buffer overflow'},'fatal']
  ] as const;
  for(const [msg,kind] of cases){
    const ws=new FakeSocket(),faults:WsDisconnect[]=[],reasons:string[]=[];
    openKalshiStream('wss://test.invalid/trade-api/ws/v2',auth,['KXBTC15M-TEST'],()=>assert.fail('server error delivered to parser'),(reason,detail)=>{faults.push(detail);reasons.push(reason);},()=>{},()=>ws as unknown as WebSocket,false);
    ws.open();ws.frame({type:'error',msg});
    assert.equal(ws.readyState,WebSocket.CLOSED);assert.deepEqual(faults,[{kind}]);assert.match(reasons[0],/exchange subscription error/);
  }
  const ws=new FakeSocket(),faults:WsDisconnect[]=[];
  openKalshiStream('wss://test.invalid/trade-api/ws/v2',auth,[],()=>{throw new Error('Subscription buffer overflow');},(_reason,detail)=>faults.push(detail),()=>{},()=>ws as unknown as WebSocket);
  ws.open();ws.frame({type:'fill',msg:{}});
  assert.deepEqual(faults,[{kind:'fatal'}],'parser exceptions remain fatal even if their message looks recoverable');
});
