import {test} from 'node:test';
import assert from 'node:assert/strict';
import {generateKeyPairSync,verify,constants} from 'node:crypto';
import {Ledger} from '../src/accounting/ledger.js';
import {LiveManager,type LiveTransport} from '../src/oms/live-manager.js';
import type {FillEvent,Venue} from '../src/core/types.js';
import {price,qty} from '../src/core/fixed-point.js';
import {type AccountSnapshot,type OrderObservation,kalshiOrder,polyOrder} from '../src/venues/account.js';
import {executionCap} from '../src/app/streaming-runtime.js';
import {selectMarkets,subscriptionKey,type DiscoveryRule} from '../src/markets/discovery.js';
import {getProfile} from '../src/config/profiles.js';
import {parseAggressors} from '../src/pricing/aggressor-flow.js';
import {paperSettings} from '../src/config/paper.js';
import {PaperTransport} from '../src/sim/streaming-paper.js';
import {KalshiAuth} from '../src/venues/kalshi/auth.js';
import {contract,quote} from './helpers.js';
const accounts:AccountSnapshot[]=(['kalshi','polymarket-us'] as const).map(venue=>({venue,total:250_000_000n,free:250_000_000n,positions:[],orders:[]}));
function harness(){
 let time=1000,emergencies=0,cancels=0,placements=0;
 const l=new Ledger(':memory:'),q=quote(),obs:OrderObservation={venue:'kalshi',id:'oid',marketId:q.contract.marketId,status:'RESTING',filled:qty(0),remaining:q.qty};
 const transport:LiveTransport={place:async()=>{placements++;return 'oid';},cancel:async()=>{cancels++;},inspect:async()=>({...obs}),emergency:async()=>{emergencies++;},accounts:async()=>accounts};
 const m=new LiveManager(transport,l,500_000_000n,()=>++time,()=>{});m.bootstrap(accounts);m.track([q.contract]);
 const fill:FillEvent={venue:'kalshi',marketId:q.contract.marketId,side:'BID',orderId:'oid',fillId:'fill',price:q.price,qty:qty(100),fee:300n,atMs:1000};
 return {m,l,q,transport,obs,fill,counts:()=>({placements,cancels,emergencies})};
}
test('live gate requires permission, dedicated account and a bounded capital cap',()=>{
 assert.throws(()=>executionCap({}));assert.throws(()=>executionCap({LIVE_TRADING_ENABLED:'I_ACCEPT_REAL_ORDER_RISK',LIVE_DEDICATED_ACCOUNT:'1',LIVE_MAX_CAPITAL_USD:'501'}));
 assert.equal(executionCap({LIVE_TRADING_ENABLED:'I_ACCEPT_REAL_ORDER_RISK',LIVE_DEDICATED_ACCOUNT:'1',LIVE_MAX_CAPITAL_USD:'25'}),25_000_000n);
});
test('RSA-PSS Kalshi key support signs path without query',()=>{
 const {privateKey,publicKey}=generateKeyPairSync('rsa',{modulusLength:2048}),pem=privateKey.export({format:'pem',type:'pkcs8'}).toString();
 const headers=new KalshiAuth('id',pem).headers('GET','/trade-api/v2/markets?limit=1',100);
 assert(verify('sha256',Buffer.from('100GET/trade-api/v2/markets'),{key:publicKey,padding:constants.RSA_PKCS1_PSS_PADDING,saltLength:constants.RSA_PSS_SALTLEN_DIGEST},Buffer.from(headers['KALSHI-ACCESS-SIGNATURE'],'base64')));
});
test('live OMS buffers fill before acknowledgement and persists true fee only once',async()=>{
 const h=harness();h.transport.place=async()=>{h.m.onFill(h.fill);return 'oid';};await h.m.quote([h.q],()=>true);h.m.onFill(h.fill);
 assert.equal(h.m.registry.get(h.q.clientId)?.filled,100);assert.equal(h.l.summary().fees_pnl,-300n);assert.equal(h.m.venueNet.get('kalshi:'+h.q.contract.marketId),100);assert.equal(h.m.halted,false);h.l.close();
});
test('pending cancellation keeps reservation, waits for late execution, then releases',async()=>{
 const h=harness();await h.m.quote([h.q],()=>true);h.m.onOrder(h.obs);
 h.obs.status='CANCELED';h.obs.filled=qty(100);h.obs.remaining=qty(0);
 await h.m.quote([],()=>true);assert.equal(h.m.registry.get(h.q.clientId)?.status,'CANCEL_PENDING');assert.equal(h.m.registry.active.length,1);
 h.m.onFill(h.fill);assert.equal(h.m.registry.get(h.q.clientId)?.status,'CANCELED');assert.equal(h.m.registry.active.length,0);assert.equal(h.m.halted,false);h.l.close();
});
test('ambiguous creation is not retried or reallocated',async()=>{
 const h=harness();let calls=0;h.transport.place=async()=>{calls++;throw new Error('timeout');};await h.m.quote([h.q],()=>true);await h.m.quote([h.q],()=>true);await h.m.waitEmergency();
 assert.equal(calls,1);assert.equal(h.m.halted,true);assert.equal(h.m.registry.get(h.q.clientId)?.status,'PENDING');assert.equal(h.counts().emergencies,1);h.l.close();
});
test('unknown account position stops quoting and triggers emergency',async()=>{
 const h=harness();h.transport.accounts=async()=>[{...accounts[0],positions:[{marketId:'unknown',netYes:qty(100),available:qty(100)}]},accounts[1]];await h.m.reconcile();await h.m.waitEmergency();assert(h.m.halted);assert.match(h.m.reason!,/position/);h.l.close();
});
test('halt during in-flight submission cancels newly acknowledged order',async()=>{
 const h=harness();let release!:(id:string)=>void;h.transport.place=()=>new Promise<string>(r=>{release=r;});const job=h.m.quote([h.q],()=>true);h.m.halt('feed deadman');release('oid');await job;await h.m.waitEmergency();assert(h.counts().cancels>=1);assert(h.m.halted);h.l.close();
});
test('paper transport shares OMS and makes only observed trade fills',async()=>{
 const l=new Ledger(':memory:'),t=new PaperTransport(500_000_000n,()=>0n,paperSettings('paper',{PAPER_REALISM:'standard'})!),m=new LiveManager(t,l,500_000_000n,()=>1000,()=>{});t.manager=m;m.bootstrap(await t.accounts());const q=quote();m.track([q.contract]);
 t.step({kind:'book',atMs:1,book:{venue:'kalshi',marketId:q.contract.marketId,atMs:1,bids:[{price:q.price,qty:qty(100)}],asks:[{price:price(5300),qty:qty(100)}]}});await m.quote([q],()=>true);
 t.step({kind:'clock',atMs:60});assert.equal(m.registry.get(q.clientId)?.status,'RESTING');t.step({kind:'trade',atMs:70,venue:'kalshi',marketId:q.contract.marketId,price:q.price,restingSide:'BID',qty:qty(200)});assert.equal(m.registry.get(q.clientId)?.filled,100);assert.equal(m.halted,false);l.close();
});
test('discovery matches only reviewed rules, exact strike and exact settlement window',()=>{
 const end='2026-12-22T15:15:00Z',start='2026-12-22T15:00:00Z',now=Date.parse(start),attestation={oracle:'CF_BRTI_60S' as const,tieToYes:true as const,kind:'UP_DOWN' as const,source:'reviewed rule'};
 const k={ticker:'KXBTC15M-X',event_ticker:'EV',close_time:end,floor_strike:100000,status:'active',rules_primary:'reviewed text',price_ranges:[{start:'0.01',end:'0.99',step:'0.01'}]};
 const p={slug:'btc-x',active:true,description:'reviewed text',minimumTradeQty:1,orderPriceMinTickSize:.01,assetPriceTerms:{marketType:'ASSET_PRICE_MARKET_TYPE_UP_DOWN',asset:{symbol:'BTC'},indexSymbol:'BRTI',windowStart:start,windowEnd:end,priceToBeat:{value:100000}}};
 const rules:DiscoveryRule[]=[{venue:'kalshi',prefix:'KXBTC15M-',windowSeconds:900,attestation,ruleContains:'reviewed text'},{venue:'polymarket-us',prefix:'btc-',windowSeconds:900,attestation,ruleContains:'reviewed text'}];
 const source=[{venue:'kalshi' as const,market:k},{venue:'polymarket-us' as const,market:p}];const result=selectMarkets(source,rules,getProfile('15m-canary'),now);assert.equal(result.length,2);assert.equal(subscriptionKey(result),subscriptionKey([...result].reverse()));
 assert.equal(selectMarkets([{venue:'kalshi',market:{...k,rules_primary:'unreviewed'}},source[1]],rules,getProfile('15m-canary'),now).length,0);
 assert.equal(selectMarkets([source[0],{venue:'polymarket-us',market:{...p,assetPriceTerms:{...p.assetPriceTerms,direction:'ASSET_PRICE_DIRECTION_DOWN'}}}],rules,getProfile('15m-canary'),now).length,0);
 assert.equal(selectMarkets(source,rules,getProfile('15m-canary'),Date.parse(end)).length,0);
});
test('aggressor direction is taker side and historical Coinbase snapshot ignored',()=>{
 assert.equal(parseAggressors('coinbase',{channel:'market_trades',events:[{type:'update',trades:[{side:'SELL',size:'2',trade_id:'1'}]}]},1)[0].signedFlow,2);
 assert.equal(parseAggressors('binance',{e:'aggTrade',q:'1.5',m:true,a:1},1)[0].signedFlow,-1.5);
 assert.equal(parseAggressors('coinbase',{channel:'market_trades',events:[{type:'snapshot',trades:[]}]},1).length,0);
});
test('authoritative order state adapters use fixed point counts',()=>{
 assert.equal(kalshiOrder({order_id:'a',ticker:'x',status:'executed',fill_count_fp:'5.00',remaining_count_fp:'0.00'}).status,'FILLED');
 assert.equal(polyOrder({id:'a',marketSlug:'x',state:'ORDER_STATE_PARTIALLY_FILLED',cumQuantity:'1.23',leavesQuantity:'2.77'}).filled,123);
});
