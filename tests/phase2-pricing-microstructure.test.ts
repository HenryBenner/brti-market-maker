import {test} from 'node:test';
import assert from 'node:assert/strict';
import {digitalFair,remainingVarianceSeconds,studentTCdf} from '../src/pricing/twap-digital-model.js';
import {logit,sigmoid,poolLogOdds} from '../src/pricing/log-odds.js';
import {binaryVariance,reservationPrice} from '../src/risk/inventory-skew.js';
import {strategySettings,venueHalfSpreadTicks,venueSpotCancelBps} from '../src/config/strategy.js';
import {getProfile} from '../src/config/profiles.js';
import {parseAggressors} from '../src/pricing/aggressor-flow.js';
import {RollingUsdOfi} from '../src/risk/usd-ofi.js';
import {ToxicityGuard} from '../src/risk/toxicity-guard.js';
import {QuotePlanner} from '../src/app/quote-planner.js';
import {quoteContract} from '../src/strategy/cross-venue-mm.js';
import {blendFair,minHalfSpread,QuoteMotion} from '../src/risk/quote-controls.js';
import {marketKey} from '../src/strategy/interface.js';
import {price,qty} from '../src/core/fixed-point.js';
import type {OrderState,Side} from '../src/core/types.js';
import {contract,quote} from './helpers.js';

const close=(a:number,b:number,tol=1e-12)=>assert(Math.abs(a-b)<tol,`${a} != ${b}`);
test('exact pre-minute TWAP variance and continuous boundary',()=>{
  for(const tau of [60,60.001,90,120,900])close(remainingVarianceSeconds(tau),tau-60+20.50277777777778);
  const input={strike:80000,spot:80001,nowcast:80500,sigma1s:.0001,printed:0};
  const pre=digitalFair({...input,tau:60.0001}),boundary=digitalFair({...input,tau:60});
  close(pre.varianceSeconds-boundary.varianceSeconds,.0001,1e-10);assert.equal(pre.mean,80001);assert.equal(boundary.mean,80001);
  assert.throws(()=>remainingVarianceSeconds(30,30.5));assert.throws(()=>remainingVarianceSeconds(30,61));
});

test('30 realized prints reference vector, Gaussian limit and Student-t variance matching',()=>{
  const sigma1s=.50/Math.sqrt(365*24*3600),input={strike:80000,spot:79990,nowcast:80500,sigma1s,tau:30,printed:30,realizedAverage:80050};
  const g=digitalFair({...input,df:100000}),t=digitalFair({...input,df:5});
  close(g.mean,80020,1e-3);close(g.std,11.5420,1e-3);close(g.z,1.7328,1e-3);close(g.fair,.9584,1e-3);
  close(t.scale,t.std*Math.sqrt(3/5));close(t.fair,studentTCdf(t.z*Math.sqrt(5/3),5));close(t.scale*t.scale*5/3,t.std*t.std,1e-10);
  assert.equal(digitalFair({...input,tau:0,printed:60,realizedAverage:80000,tieToYes:true}).fair,1);
  assert.equal(digitalFair({...input,tau:0,printed:60,realizedAverage:80000,tieToYes:false}).fair,0);
  assert.throws(()=>digitalFair({...input,tau:0}));
});

test('streaming paired contracts share realized BRTI TWAP moments and configured df',()=>{
  const original=process.env.MODEL_DF;process.env.MODEL_DF='9';
  try{
    const profile=getProfile('15m-canary'),planner=new QuotePlanner(profile,['coinbase','kraken']),now=870000;
    assert.equal(profile.quantileDf,9);assert.equal(profile.strategy!.modelDf,9);
    for(let i=810;i<=870;i++)planner.brti({atMs:i*1000,receivedMs:i*1000,hz:1,value:i<=840?80000+(i%2):80050});
    planner.brti({atMs:now,receivedMs:now,hz:5,value:79990});
    for(const source of ['coinbase','kraken'] as const)planner.spot({source,atMs:now,bid:80500,ask:80501,bidQty:1,askQty:1,signedFlow:0,depleted:false});
    planner.trade({source:'coinbase',id:'a',atMs:now,signedFlow:1,signedUsd:80000});
    const k=contract('kalshi',{strike:'80000'}),p=contract('polymarket-us',{strike:'80000'}),oracle=planner.oracle.snapshot(now,k.windowEndMs);
    assert.equal(oracle.printed,30);assert.equal(oracle.realizedAverage,80050);
    const plan=planner.calculate(now,[k,p]);assert(plan.ready);const expected=digitalFair({strike:80000,spot:79990,printed:30,realizedAverage:80050,tau:30,sigma1s:oracle.sigma1s,df:9});
    for(const c of [k,p]){const f=plan.fair.get(c.id)!;close(f.probability,expected.fair);assert.equal(f.pricing!.modelDf,9);close(f.pricing!.tauEff,expected.varianceSeconds);}
    assert.throws(()=>strategySettings({MODEL_DF:'2'}));assert.equal(strategySettings({}).modelDf,5);assert.equal(strategySettings({}).fairMidBlendAlpha,0);
  }finally{if(original===undefined)delete process.env.MODEL_DF;else process.env.MODEL_DF=original;}
});

test('log-odds pooling is bounded and monotone, with exact endpoint weights and midpoint fallback',()=>{
  for(const p of [0,.01,.5,.99,1]){const clamped=Math.max(1e-6,Math.min(1-1e-6,p));close(sigmoid(logit(p)),clamped);}
  assert.equal(sigmoid(-Infinity),1e-6);assert.equal(sigmoid(Infinity),1-1e-6);
  const increasing=[0,.1,.25,.5,.75,1].map(alpha=>poolLogOdds(.99,.01,alpha));assert(increasing.every((p,i)=>i===0||p>increasing[i-1]));close(increasing[3],.5);
  const decreasing=[0,.1,.5,.9,1].map(alpha=>poolLogOdds(.01,.99,alpha));assert(decreasing.every((p,i)=>i===0||p<decreasing[i-1]));
  assert.equal(blendFair(.99,100,0),.01);assert.equal(blendFair(.99,100,1),.99);assert.equal(blendFair(.99,undefined,0),.99);
  assert.throws(()=>logit(NaN));assert.throws(()=>poolLogOdds(.5,.5,1.1));
});

test('inventory shifts log odds by clip-normalized inventory times horizon variance exactly once',()=>{
  for(const p of [.01,.5,.99]){
    const h=30,v=binaryVariance(p,20,h),gamma=.5;
    close(reservationPrice(p,qty(200),qty(100),gamma,20,h),sigmoid(logit(p)-2*gamma*v));
    assert(reservationPrice(p,qty(100),qty(100),gamma,20,h)<p);assert(reservationPrice(p,qty(-100),qty(100),gamma,20,h)>p);
    assert.equal(reservationPrice(p,qty(100),qty(100),gamma,20,0),p);
  }
});

test('optional per-venue spread ticks inherit global ticks or retain legacy price-unit spread',()=>{
  const k=contract('kalshi'),p=contract('polymarket-us',{ticks:[{start:price(10),end:price(9990),step:price(10)}]});
  const defaults=strategySettings({}),global=strategySettings({MIN_HALF_SPREAD_TICKS:'3'}),overrides=strategySettings({MIN_HALF_SPREAD_TICKS:'3',KALSHI_MIN_HALF_SPREAD_TICKS:'5'});
  assert.equal(venueHalfSpreadTicks(defaults,'kalshi'),undefined);assert.equal(minHalfSpread(p,.5,100,defaults),100);
  assert.equal(minHalfSpread(k,.5,100,global),300);assert.equal(minHalfSpread(p,.5,100,global),30);
  assert.equal(minHalfSpread(k,.5,100,overrides),500);assert.equal(minHalfSpread(p,.5,100,overrides),30);
  assert.equal(venueHalfSpreadTicks(strategySettings({POLYUS_MIN_HALF_SPREAD_TICKS:'2'}),'polymarket-us'),2);
  assert.throws(()=>strategySettings({KALSHI_MIN_HALF_SPREAD_TICKS:'1.5'}));
  for(const c of [k,p]){const ctx={now:1000,profile:{...getProfile('15m-canary'),strategy:overrides,kVolInt:{kalshi:0,'polymarket-us':0}},contracts:[c],books:new Map([[marketKey(c.venue,c.marketId),{venue:c.venue,marketId:c.marketId,atMs:1000,bids:[{price:price(4800),qty:qty(100)}],asks:[{price:price(5200),qty:qty(100)}]}]]),fair:new Map([[c.id,{probability:.5,varianceSeconds:500}]]),netYes:new Map(),venueYes:new Map(),freeRatio:new Map([[c.venue,1]]),halted:false};
    const qs=quoteContract(c,ctx);assert.equal(qs.find(q=>q.side==='ASK')!.price,c===k?5500:5030);assert.equal(qs.find(q=>q.side==='BID')!.price,c===k?4500:4970);}
});

test('per-venue underlying move cancel thresholds retain global fallback and affect only that venue',()=>{
  const s=strategySettings({SPOT_CANCEL_MOVE_BPS:'3',KALSHI_SPOT_CANCEL_MOVE_BPS:'1'}),m=new QuoteMotion(s);
  assert.equal(venueSpotCancelBps(s,'kalshi'),1);assert.equal(venueSpotCancelBps(s,'polymarket-us'),3);assert.equal(venueSpotCancelBps(strategySettings({POLYUS_SPOT_CANCEL_MOVE_BPS:'4'}),'polymarket-us'),4);
  const k=quote('kalshi',{clientId:'k'}),p=quote('polymarket-us',{clientId:'p'});m.spot('brti',100000,1000);for(const q of [k,p])m.capture(q,[k.contract,p.contract],1000,1500);
  const order=(q:typeof k):OrderState=>({...q,remaining:q.qty,filled:qty(0),status:'RESTING',createdMs:1000,updatedMs:1000});
  m.spot('brti',99980,1100);assert.equal(m.reason(order(k),1100),'underlying price move');assert.equal(m.reason(order(p),1100),undefined);
  assert.throws(()=>strategySettings({POLYUS_SPOT_CANCEL_MOVE_BPS:'-1'}));
});

test('Coinbase maker inversion and Kraken taker side yield actual signed USD, legacy and USDT excluded',()=>{
  const cb=parseAggressors('coinbase',{channel:'market_trades',events:[{type:'update',trades:[{trade_id:'1',side:'SELL',size:'2',price:'80000'},{trade_id:'2',side:'BUY',size:'.5',price:'80000'},{trade_id:'3',side:'SELL',size:'1'}]}]},1000);
  const kr=parseAggressors('kraken',{channel:'trade',type:'update',data:[{trade_id:1,side:'buy',qty:1,price:81000},{trade_id:2,side:'sell',qty:2,price:79000}]},1500);
  assert.deepEqual(cb.map(t=>t.signedUsd),[160000,-40000,undefined]);assert.deepEqual(kr.map(t=>t.signedUsd),[81000,-158000]);
  const w=new RollingUsdOfi(1000);for(const t of cb)w.add(t);w.add(cb[0]);for(const t of kr)w.add(t);
  w.add({source:'binance',id:'x',atMs:1500,signedFlow:1,signedUsd:1000000});
  assert.deepEqual(w.snapshot(1500),{windowMs:1000,buyUsd:241000,sellUsd:198000,signedUsd:43000,trades:4});
  assert.equal(w.snapshot(2000).signedUsd,-77000);w.forget('kraken');assert.equal(w.snapshot(2000).signedUsd,0);
  assert.throws(()=>new RollingUsdOfi(499));assert.throws(()=>strategySettings({AGGRESSOR_OFI_WINDOW_MS:'2001'}));
});

test('USD OFI pulls only adverse quotes, respects the cooldown and is disabled by default',async()=>{
  const calls:Side[]=[],g=new ToxicityGuard([{cancelSide:async side=>{calls.push(side);},cancelAll:async()=>assert.fail('unexpected halt')}],{gammaPauseSeconds:60,maxFeedAgeMs:1500,halfSpread:.01});
  const flow={windowMs:1000,buyUsd:100000,sellUsd:0,signedUsd:100000,trades:1};const defaults=strategySettings({});
  assert.equal(defaults.aggressorOfiPullUsd,0);assert.equal(defaults.aggressorOfiWidenUsd,0);assert.deepEqual(g.blockUsdOfi(flow,defaults.aggressorOfiPullUsd,1000),[]);
  assert.deepEqual(g.blockUsdOfi(flow,100000,1000),['ASK']);assert(g.blockedSide('ASK',1000));assert(!g.blockedSide('BID',1000));
  await Promise.resolve();assert.deepEqual(calls,['ASK']);assert.deepEqual(g.blockUsdOfi(flow,100000,1100),[]);assert(g.blockedSide('ASK',2099));assert(!g.blockedSide('ASK',2100));
  assert.deepEqual(g.blockUsdOfi({...flow,buyUsd:0,sellUsd:100000,signedUsd:-100000},100000,2100),['BID']);await Promise.resolve();assert.deepEqual(calls,['ASK','BID']);
});

test('USD OFI widening moves only the exposed side outward, without shifting model fair or increasing quantity',()=>{
  const c=contract(),profile={...getProfile('15m-canary'),strategy:strategySettings({AGGRESSOR_OFI_WIDEN_USD:'50000',AGGRESSOR_OFI_WIDEN_TICKS:'2'})};
  const ctx={now:1000,profile,contracts:[c],books:new Map([[marketKey(c.venue,c.marketId),{venue:c.venue,marketId:c.marketId,atMs:1000,bids:[{price:price(4800),qty:qty(100)}],asks:[{price:price(5200),qty:qty(100)}]}]]),fair:new Map([[c.id,{probability:.7,varianceSeconds:500}]]),netYes:new Map(),venueYes:new Map(),freeRatio:new Map([[c.venue,1]]),halted:false};
  const quotes=(usdOfiSigned:number)=>quoteContract(c,{...ctx,usdOfiSigned});const base=quotes(0),buy=quotes(50000),sell=quotes(-50000),q=(qs:typeof base,s:Side)=>qs.find(o=>o.side===s)!;
  assert.equal(q(buy,'ASK').price,q(base,'ASK').price+200);assert.equal(q(buy,'BID').price,q(base,'BID').price);
  assert.equal(q(sell,'BID').price,q(base,'BID').price-200);assert.equal(q(sell,'ASK').price,q(base,'ASK').price);
  for(const side of ['BID','ASK'] as const){assert.equal(q(buy,side).qty,q(base,side).qty);assert.equal(q(sell,side).qty,q(base,side).qty);}
  assert.equal(ctx.fair.get(c.id)!.probability,.7);
});
