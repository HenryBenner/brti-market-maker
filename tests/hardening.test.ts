import {test} from 'node:test';
import assert from 'node:assert/strict';
import {price,qty} from '../src/core/fixed-point.js';
import {aggressorSources,openAggressorStreams,parseAggressors} from '../src/pricing/aggressor-flow.js';
import {openSpotStreams} from '../src/pricing/brti-oracle-feed.js';
import {QuotePlanner} from '../src/app/quote-planner.js';
import {getProfile} from '../src/config/profiles.js';
import {ToxicityGuard} from '../src/risk/toxicity-guard.js';
import {MicrostructureReplay} from '../src/sim/microstructure-replay.js';
import {Ledger} from '../src/accounting/ledger.js';
import {LiveManager,type LiveTransport} from '../src/oms/live-manager.js';
import {polyPayload} from '../src/venues/polymarket-us/executor.js';
import {crossStrikeSignal,fitSurface,skewedTail,StructuralLadderQuoter} from '../src/strategy/structural-ladder-quoter.js';
import {quoteContract} from '../src/strategy/cross-venue-mm.js';
import {quoteCenters} from '../src/risk/inventory-skew.js';
import type {BookSnapshot,Quote,Venue} from '../src/core/types.js';
import {contract,quote} from './helpers.js';
const accounts=(['kalshi','polymarket-us'] as const).map(venue=>({venue,total:250000000n,free:250000000n,positions:[],orders:[]}));
test('US feed defaults and symbol mapping never require Binance',()=>{
 const urls:string[]=[],subscriptions:unknown[]=[];
 const factory=(url:string)=>{urls.push(url);return {addEventListener:(name:string,cb:()=>void)=>{if(name==='open')cb();},send:(msg:string)=>subscriptions.push(JSON.parse(msg))} as unknown as WebSocket;};
 assert.deepEqual(aggressorSources('coinbase,kraken'),['coinbase','kraken']);
 assert.throws(()=>aggressorSources('wrong'));
 openAggressorStreams(()=>{},()=>{},'ETH',['coinbase','kraken'],factory);
 openSpotStreams(()=>{},()=>{},'SOL',factory);
 assert(urls.every(u=>!u.includes('binance')));
 assert.match(JSON.stringify(subscriptions),/ETH-USD/);assert.match(JSON.stringify(subscriptions),/ETH\/USD/);assert.match(JSON.stringify(subscriptions),/SOL\/USD/);
 assert.equal(parseAggressors('kraken',{channel:'trade',type:'update',data:[{qty:2,side:'buy',trade_id:1}]},1)[0].signedFlow,2);
 assert.equal(parseAggressors('kraken',{channel:'trade',type:'snapshot',data:[{qty:2,side:'buy',trade_id:1}]},1).length,0);
});
test('planner becomes ready with Coinbase/Kraken L2 and a single fresh aggressor',()=>{
 const p=new QuotePlanner(getProfile('15m-canary'),['coinbase','kraken']),c=contract('kalshi',{strike:'100'});
 for(let i=1;i<=25;i++){const atMs=i*1000,value=100+Math.sin(i)*.01;
 for(const hz of [1,5] as const)p.brti({atMs,receivedMs:atMs,value,hz});
 for(const source of ['coinbase','kraken'] as const)p.spot({source,atMs,bid:99.9,ask:100.1,bidQty:1,askQty:1,signedFlow:0,depleted:false});
 }
 p.trade({source:'coinbase',id:'x',atMs:25000,signedFlow:1});assert(p.calculate(25000,[c]).ready);
 p.forgetTrades('coinbase');assert(!p.calculate(25000,[c]).ready);
});
test('legacy strict trade-through fills both sides, respects activation and cancel latency',()=>{
 for(const side of ['BID','ASK'] as const){const sim=new MicrostructureReplay(75,0,'legacy');
 const b:BookSnapshot={venue:'kalshi',marketId:'x',atMs:0,bids:[{price:price(4900),qty:qty(10000)}],asks:[{price:price(5100),qty:qty(10000)}]};
 sim.step({kind:'book',atMs:0,book:b});const limit=side==='BID'?4900:5100;
 sim.place({id:'x',venue:'kalshi',marketId:'x',side,price:price(limit),remaining:qty(500)});sim.cancel('x');
 sim.step({kind:'trade',atMs:10,venue:'kalshi',marketId:'x',restingSide:side,price:price(side==='BID'?4800:5200),qty:qty(1)});
 assert.equal(sim.fills[0].qty,500);assert.equal(sim.fills[0].price,limit);assert.equal(sim.open.length,0);}
});
test('missed markout windows record once and do not overwrite',()=>{
 const l=new Ledger(':memory:');l.recordFill({venue:'kalshi',marketId:'x',orderId:'o',fillId:'f',side:'BID',price:price(4900),qty:qty(100),fee:0n,atMs:1000},price(5000));
 l.markout('kalshi','x',price(4800),10000);l.markout('kalshi','x',price(4700),40000);l.markout('kalshi','x',price(4500),50000);
 assert.equal(l.summary().markout_5s,-20000n);assert.equal(l.summary().markout_30s,-30000n);l.close();
});
test('fast guard blocks and cancels side before next planner cycle',async()=>{
 const calls:string[]=[];const g=new ToxicityGuard([{cancelSide:async s=>{calls.push(s);},cancelAll:async()=>{calls.push('all');}}],{gammaPauseSeconds:60,maxFeedAgeMs:1500,halfSpread:.01});
 g.inspect(1000,.5,200,0,false);g.inspect(1200,.52,200,0,false);assert(g.blockedSide('ASK',1200));assert(!g.blockedSide('BID',1200));
 await Promise.resolve();assert.deepEqual(calls,['ASK']);assert(!g.blockedSide('ASK',2300));
});
test('batch OMS confirms cancels via private events and preserves reservations',async()=>{
 const l=new Ledger(':memory:');let n=0,batches=0,cancels=0,reads=0;
 const a=quote(),b=quote('kalshi',{side:'ASK',price:price(5300),clientId:'b'}),qs=[a,b];
 const t:LiveTransport={place:async()=>{throw Error('expected batch');},placeBatch:async(_v,xs)=>{batches++;return {accepted:new Map(xs.map(q=>[q.clientId,q.clientId])),rejected:new Map()};},cancel:async()=>{},cancelBatch:async()=>{cancels++;},deferCancelConfirmation:true,inspect:async()=>{reads++;throw Error('unnecessary read');},emergency:async()=>{},accounts:async()=>accounts};
 const m=new LiveManager(t,l,500000000n,()=>++n,()=>{});m.bootstrap(accounts);await m.quote(qs,()=>true);assert.equal(batches,1);const locked=m.capital.available('kalshi');
 await m.quote([],()=>true);assert.equal(cancels,1);assert.equal(reads,0);assert.equal(m.capital.available('kalshi'),locked);
 for(const q of qs)m.onOrder({venue:'kalshi',id:q.clientId,marketId:q.contract.marketId,status:'CANCELED',filled:qty(0),remaining:qty(0)});
 assert.equal(m.registry.active.length,0);assert(m.capital.available('kalshi')>locked);assert(!m.halted);l.close();
});
test('same-price reduction keeps exchange order ID until authoritative update',async()=>{
 const l=new Ledger(':memory:');let n=0,decreases=0;const q=quote();
 const t:LiveTransport={place:async()=>q.clientId,cancel:async()=>{},inspect:async()=>{throw Error('unneeded');},decrease:async()=>{decreases++;},emergency:async()=>{},accounts:async()=>accounts};
 const m=new LiveManager(t,l,500000000n,()=>++n,()=>{});m.bootstrap(accounts);await m.quote([q],()=>true);
 const obs={venue:'kalshi' as const,id:q.clientId,marketId:q.contract.marketId,status:'RESTING' as const,filled:qty(0),remaining:q.qty};
 m.onOrder(obs);const before=m.capital.available('kalshi');await m.quote([{...q,qty:qty(300),clientId:'new'}],()=>true);
 assert.equal(decreases,1);assert.equal(m.capital.available('kalshi'),before);m.onOrder({...obs,remaining:qty(300)});assert.equal(m.registry.active[0].venueOrderId,q.clientId);assert.equal(m.registry.active[0].remaining,300);assert(m.capital.available('kalshi')>before);assert(!m.halted);l.close();
});
test('toxicity cancellation invalidates a pending placement',async()=>{
 const l=new Ledger(':memory:');let n=0,cancels=0,ack!:(id:string)=>void;
 const q=quote(),t:LiveTransport={place:()=>new Promise(r=>{ack=r;}),cancel:async()=>{cancels++;},inspect:async()=>({venue:'kalshi',id:'id',marketId:q.contract.marketId,status:'CANCELED',filled:qty(0),remaining:qty(0)}),emergency:async()=>{},accounts:async()=>accounts};
 const m=new LiveManager(t,l,500000000n,()=>++n,()=>{});m.bootstrap(accounts);const job=m.quote([q],()=>true);await m.cancelSide('BID');ack('id');await job;assert.equal(cancels,1);assert.equal(m.registry.active.length,0);l.close();
});
test('structural signal matches same window and fits monotone two-parameter surface',()=>{
 const lo=contract('kalshi',{kind:'ABOVE_BELOW',id:'lo',marketId:'lo',strike:'99'}),hi=contract('kalshi',{kind:'ABOVE_BELOW',id:'hi',marketId:'hi',strike:'101'}),range=contract('kalshi',{kind:'RANGE',id:'r',marketId:'r',strike:'99',upperStrike:'101'}),contracts=[lo,hi,range];
 const books=new Map<string,BookSnapshot>();for(const [c,p] of [[lo,7000],[hi,3000],[range,3500]] as const)books.set('kalshi:'+c.marketId,{venue:'kalshi',marketId:c.marketId,atMs:1000,bids:[{price:price(p-100),qty:qty(100)}],asks:[{price:price(p+100),qty:qty(100)}]});
 const signal=crossStrikeSignal(range,contracts,books,1000,1500)!;assert(Math.abs(signal.edge-.05)<1e-8);assert.equal(crossStrikeSignal({...range,windowEndMs:range.windowEndMs+1},contracts,books,1000,1500),undefined);
 const fit=fitSurface(contracts,{spot:100,sigma1s:.002,tau:120},books,1000,1500)!;assert(fit.probability(lo)>fit.probability(hi));assert(Math.abs(fit.probability(range)-(fit.probability(lo)-fit.probability(hi)))<1e-9);
 assert(skewedTail(99,100,1,5,1,.4)>skewedTail(101,100,1,5,1,.4));
 const fair=new Map([['r',{probability:.4,varianceSeconds:100}]]),ctx={now:1000,profile:getProfile('1h-ranges'),contracts,books,fair,netYes:new Map(),venueYes:new Map(),freeRatio:new Map<Venue,number>([['kalshi',1]]),halted:false};
 const quotes=new StructuralLadderQuoter().quote(ctx);assert(quotes.length>0&&quotes.every(q=>q.side==='BID'&&q.price<=3800));
});
test('clip scales, volatility buffer configurable, subpenny PolyUS prices respect grid',()=>{
 const c=contract('polymarket-us',{ticks:[{start:price(10),end:price(9990),step:price(10)}]});const q=quote('polymarket-us',{contract:c,price:price(10),qty:qty(501)});
 // V1 accepts numeric quantity. Fractional order sizes must satisfy the market minimum.
 assert.equal(polyPayload({...q,contract:{...c,minimumQty:qty(1)}},0).quantity,5.01);
 assert.equal(polyPayload({...q,qty:qty(500)},0).price.value,'0.0010');
 const ctx={now:1000,profile:{...getProfile('15m-canary'),strategy:undefined},contracts:[c],books:new Map([['polymarket-us:'+c.marketId,{venue:c.venue,marketId:c.marketId,atMs:1000,bids:[{price:price(4000),qty:qty(100)}],asks:[{price:price(6000),qty:qty(100)}]}]]),fair:new Map([[c.id,{probability:.5,varianceSeconds:800}]]),netYes:new Map(),venueYes:new Map(),freeRatio:new Map<Venue,number>([['polymarket-us',1]]),halted:false};
 assert(quoteContract(c,ctx).every(q=>q.qty>ctx.profile.clipMin&&q.qty<=ctx.profile.clipMax));
 assert(quoteCenters(.5,qty(0),qty(500),.5,30,100,1,qty(0),500,50).bid<quoteCenters(.5,qty(0),qty(500),.5,30,100,1,qty(0),100,0).bid);
});

test('post-settlement markout completes at its due horizon using the fixed terminal mark',()=>{
 const l=new Ledger(':memory:');l.recordFill({venue:'kalshi',marketId:'m',orderId:'o',fillId:'settled',side:'BID',price:price(5000),qty:qty(100),fee:0n,atMs:1000},price(5000));l.settle('kalshi','m',false,17000);l.markoutSettled(31000);l.markoutSettled(40000);assert.equal(l.summary().markout_30s,-500000n);l.close();
});
