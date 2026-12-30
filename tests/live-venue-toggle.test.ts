import {test} from 'node:test';
import assert from 'node:assert/strict';
import {ALL_VENUES,liveVenues,enabledPrivateSubscribed} from '../src/config/live-venues.js';
import {getProfile} from '../src/config/profiles.js';
import {discoverMarkets,type DiscoveryRule} from '../src/markets/discovery.js';
import {CrossVenueMM} from '../src/strategy/cross-venue-mm.js';
import {createLiveTransport,readEnabledAccounts} from '../src/venues/live-transport.js';
import type {KalshiClient} from '../src/venues/kalshi/client.js';
import type {PolyClient} from '../src/venues/polymarket-us/client.js';
import {checkLiveStartup,btc15mScope} from '../src/venues/market-scope.js';
import {LiveManager} from '../src/oms/live-manager.js';
import {Ledger} from '../src/accounting/ledger.js';
import {price,qty} from '../src/core/fixed-point.js';
import type {BookSnapshot,Venue} from '../src/core/types.js';
import {VenueWsRecovery,dispatchVenueDisconnect,wsReconnectSettings} from '../src/app/poly-private-recovery.js';
import {runtimeQuoteBlocks,type RuntimeQuoteState} from '../src/app/quote-readiness.js';
import {HttpError} from '../src/venues/common.js';
import {authoritativeShutdownOrders} from '../src/app/streaming-runtime.js';
import {contract,quote} from './helpers.js';

test('live venue flags default to both, support either alone and reject both disabled or invalid strings',()=>{
  assert.deepEqual(liveVenues({}),ALL_VENUES);assert.deepEqual(liveVenues({ENABLE_POLY:'false'}),['kalshi']);
  assert.deepEqual(liveVenues({ENABLE_KALSHI:'false'}),['polymarket-us']);
  assert.throws(()=>liveVenues({ENABLE_KALSHI:'false',ENABLE_POLY:'false'}),/at least one/);
  assert.throws(()=>liveVenues({ENABLE_POLY:'flase'}),/invalid ENABLE_POLY/);
});
const state:RuntimeQuoteState={stopping:false,managerHalted:false,guardHalted:false,marketFailure:false,feedFailure:false,privateReady:true,live:true,discoveryAgeMs:0,accountAgeMs:0,maintenance:false};
test('Kalshi-only live discovery, strategy, private readiness, account reconciliation, placement and emergency cleanup ignore PolyUS',async t=>{
  const now=Date.parse('2026-12-28T15:00:00Z');t.mock.method(Date,'now',()=>now);
  const venues=liveVenues({ENABLE_POLY:'false'}),market='KXBTC15M-TEST',calls:string[]=[];
  const raw={ticker:market,event_ticker:'EV',close_time:new Date(now+900000).toISOString(),floor_strike:100000,status:'active',rules_primary:'reviewed text',price_ranges:[{start:'0.01',end:'0.99',step:'0.01'}],exchange_index:3};
  const rules:DiscoveryRule[]=[{venue:'kalshi',prefix:'KXBTC15M-',windowSeconds:900,attestation:{oracle:'CF_BRTI_60S',kind:'UP_DOWN',tieToYes:true,source:'reviewed'},ruleContains:'reviewed text'}];
  let open=false,placed=0,cancelled=0,failAccount=false;
  const k={blockPlacements(){},cancelBatchSize:20,createBatchSize:4,request:async(method:string,path:string,body?:any)=>{
    calls.push(method+' '+path);
    if(path.includes('/markets?'))return {markets:[raw],cursor:''};
    if(path.includes('/order_groups/create'))return {order_group_id:'group-3',exchange_index:3};
    if(path.includes('/trigger'))return {};
    if(path.includes('/balance')){if(failAccount)throw new HttpError(503,'GET',path);return {balance_dollars:'400',portfolio_value_dollars:'0'};}
    if(path.includes('/positions'))return {market_positions:[],cursor:''};
    if(path.includes('/orders?'))return {orders:open?[{order_id:'oid',ticker:market,status:'resting',fill_count_fp:'0',remaining_count_fp:'1'}]:[],cursor:''};
    if(method==='POST'&&path.endsWith('/orders')){placed++;open=true;assert.equal(body.post_only,true);return {order_id:'oid'};}
    if(method==='DELETE'&&path.endsWith('/batched')){cancelled++;open=false;return {orders:[{order_id:'oid'}]};}
    if(method==='DELETE'){cancelled++;open=false;return {};}
    throw new Error('unexpected Kalshi call '+method+' '+path);
  }} as unknown as KalshiClient;
  const p=new Proxy({},{get(){throw new Error('disabled PolyUS was accessed');}}) as PolyClient;
  const profile={...getProfile('15m-canary'),enabledVenues:venues,clipMin:qty(100),clipMax:qty(100)};
  const cs=await discoverMarkets(k,p,rules,profile,now);assert.equal(cs.length,1);const c=cs[0];assert.equal(c.venue,'kalshi');
  assert.equal((await discoverMarkets(k,undefined,rules,profile,now)).length,1);
  const book:BookSnapshot={venue:'kalshi',marketId:market,atMs:now,bids:[{price:price(4900),qty:qty(500)}],asks:[{price:price(5100),qty:qty(500)}]};
  const context={now,profile,contracts:cs,books:new Map([['kalshi:'+market,book]]),fair:new Map([[c.id,{probability:.5,varianceSeconds:800}]]),netYes:new Map(),venueYes:new Map(),freeRatio:new Map<Venue,number>([['kalshi',1]]),halted:false};
  const wanted=new CrossVenueMM().quote(context);assert(wanted.length>0);assert(wanted.every(q=>q.contract.venue==='kalshi'&&q.qty===100));
  assert.equal(new CrossVenueMM().quote({...context,profile:{...profile,enabledVenues:ALL_VENUES}}).length,0);
  const snapshots=checkLiveStartup(await readEnabledAccounts(k,p,venues,btc15mScope),btc15mScope,()=>{});assert.equal(snapshots.length,1);
  const transport=await createLiveTransport(k,p,()=>false,10,()=>cs,qty(100),undefined,btc15mScope,qty(300),venues);
  const ledger=new Ledger(':memory:');t.after(()=>ledger.close());
  const m=new LiveManager(transport,ledger,500_000_000n,()=>now,()=>{});m.bootstrap(snapshots);m.track(cs);
  assert.equal(m.capital.available('kalshi'),250_000_000n);assert.equal(m.capital.available('polymarket-us'),0n);
  assert(await m.reconcile(undefined,now));
  const ready=()=>runtimeQuoteBlocks({...state,privateReady:enabledPrivateSubscribed(venues,v=>v==='kalshi'),managerHalted:m.halted,haltReason:m.reason}).length===0;
  assert(ready());
  const recoveries=new Map<Venue,VenueWsRecovery>();recoveries.set('kalshi',new VenueWsRecovery('kalshi',{connect(){},close(){},subscribed:()=>true,stopped:()=>m.halted,pause:()=>{throw new Error('Kalshi unexpectedly paused');},halt:r=>m.halt(r),report(){}},undefined,()=>now));
  for(const code of [1001,1006])assert.equal(dispatchVenueDisconnect(recoveries,'polymarket-us','disabled socket',{kind:'transport',closeCode:code},()=>{throw new Error('disabled callback changed readiness');}),false);
  assert(ready());await m.quote([wanted[0]],ready);assert.equal(placed,1);assert(!m.halted);
  m.onOrder({venue:'kalshi',marketId:market,id:'oid',clientId:wanted[0].clientId,status:'RESTING',filled:qty(0),remaining:qty(100)});
  const pq=quote('polymarket-us',{contract:contract('polymarket-us',{marketId:'cpc-btc-updown-15m-test'}),clientId:'disabled'});
  assert.equal(transport.readyForQuote!(pq),false);await assert.rejects(transport.place(pq));await assert.rejects(async()=>transport.cancel('polymarket-us','x',pq.contract.marketId));
  m.wsRecoveryPending=()=>true;failAccount=true;assert.equal(await m.reconcile(),false);assert(!m.halted);failAccount=false;
  await transport.emergency();assert.equal(cancelled,1);assert.equal((await authoritativeShutdownOrders(transport)).openOrders,0);
  assert(calls.every(call=>!call.includes('/v1/')));
});
test('enabled venue set must match authoritative account snapshot, and disabled venue exposure cannot be installed',async t=>{
  const venues=liveVenues({ENABLE_POLY:'false'}),l=new Ledger(':memory:');t.after(()=>l.close());
  const k={venue:'kalshi' as const,total:250_000_000n,free:250_000_000n,orders:[],positions:[]},p={...k,venue:'polymarket-us' as const};
  const transport={enabledVenues:venues,accounts:async()=>[p],place:async()=>'',cancel:async()=>{},inspect:async()=>{throw new Error('unexpected inspect');},emergency:async()=>{}};
  const m=new LiveManager(transport,l,500_000_000n,()=>1000,()=>{});
  assert.throws(()=>m.bootstrap([p]));assert.throws(()=>m.bootstrap([k,p]));
  m.bootstrap([k]);assert.equal(await m.reconcile(),false);assert(m.halted);assert.match(m.reason!,/incomplete account reconciliation snapshot/);await m.waitEmergency();
});
for(const venue of ALL_VENUES)test(venue+' default recovery backs off 1-30s, waits for fresh discovery and clean reconciliation beyond attempt five',()=>{
  let now=0,connected=false,attempts=0,halted=false,pauses=0;
  const r=new VenueWsRecovery(venue,{connect(){attempts++;},close(){connected=false;},subscribed:()=>connected,stopped:()=>halted,pause(){pauses++;},halt(){halted=true;},report(){}},wsReconnectSettings(venue,{}),()=>now);
  r.disconnected('going away',{kind:'rotation',closeCode:1001});
  for(const wait of [1000,2000,4000,8000,16000,30000,30000]){
    assert.equal(r.diagnostics.nextAttemptMs,now+wait);
    now+=wait-1;r.poll();const prior=attempts;now++;r.poll();assert.equal(attempts,prior+1);
    r.disconnected('connection reset',{kind:'transport'});assert(!halted);
  }
  now+=30000;r.poll();connected=true;r.poll();assert(r.pending);assert(!r.confirm(r.reconciliationTicket(),true));
  assert(r.discoverySucceeded(r.discoveryTicket()));assert(!r.confirm(r.reconciliationTicket(),false));assert(r.pending);
  assert(r.confirm(r.reconciliationTicket(),true));assert(!r.pending);assert(!halted);assert.equal(pauses,1);
});
