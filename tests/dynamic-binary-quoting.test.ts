import {test} from 'node:test';
import assert from 'node:assert/strict';
import {mkdtempSync,rmSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {DatabaseSync} from 'node:sqlite';
import {strategySettings} from '../src/config/strategy.js';
import {getProfile} from '../src/config/profiles.js';
import {digitalFair} from '../src/pricing/twap-digital-model.js';
import {binarySigmaCents,digitalQuoteMark} from '../src/pricing/binary-volatility.js';
import {binaryQuoteDefense,RollingCreateErrorRate} from '../src/risk/binary-quote-defense.js';
import {quoteContract} from '../src/strategy/cross-venue-mm.js';
import {marketKey,type QuoteContext} from '../src/strategy/interface.js';
import {price,qty} from '../src/core/fixed-point.js';
import type {CanonicalContract,Quote,Venue} from '../src/core/types.js';
import {actionLatency,type CreateOutcome,type RestActionLatency} from '../src/core/action-latency.js';
import {requestJson} from '../src/venues/common.js';
import {QuotePlanner} from '../src/app/quote-planner.js';
import {OrderRegistry} from '../src/oms/order-registry.js';
import {Ledger} from '../src/accounting/ledger.js';
import {contract} from './helpers.js';

const enabled=(extra:NodeJS.ProcessEnv={})=>strategySettings({ENABLE_DYNAMIC_BINARY_QUOTING:'true',...extra});
const config=enabled().dynamicBinaryQuoting!;
const close=(a:number,b:number,tol=1e-9)=>assert(Math.abs(a-b)<=tol,`${a} != ${b}`);
const normalize=(quotes:Quote[])=>quotes.map(({clientId,...q})=>({...q,clientId:'generated-'+q.side}));
function context(c=contract(),net=0,sigma=2,dynamic=true):QuoteContext{
  const now=120000;
  const profile={...getProfile('15m-canary'),strategy:dynamic?enabled():strategySettings({ENABLE_DYNAMIC_BINARY_QUOTING:'false'}),clipMin:qty(100),clipMax:qty(100)};
  return {now,profile,contracts:[c],books:new Map([[marketKey(c.venue,c.marketId),{venue:c.venue,marketId:c.marketId,atMs:now,bids:[{price:price(2000),qty:qty(1000)}],asks:[{price:price(8000),qty:qty(1000)}]}]]),
    fair:new Map([[c.id,{probability:.5,varianceSeconds:500,sigmaBinCents:sigma}]]),netYes:new Map([[c.id,qty(net)]]),venueYes:new Map([[marketKey(c.venue,c.marketId),qty(net)]]),freeRatio:new Map([[c.venue,1]]),halted:false};
}

test('binary defense settings default off and validate independently of existing strategy defaults',()=>{
  assert.deepEqual(strategySettings({}).dynamicBinaryQuoting,{enabled:false,riskAversionGamma:.5,volSpreadCoeff:1,errRateThreshold:.05,errRateMaxAddCents:2,maxSkewCents:3});
  assert.equal(enabled().fairMidBlendAlpha,0);assert.equal(enabled().maxNetPosition,300);
  assert.throws(()=>strategySettings({ENABLE_DYNAMIC_BINARY_QUOTING:'maybe'}));
  assert.throws(()=>enabled({AS_RISK_AVERSION_GAMMA:'-1'}));assert.throws(()=>enabled({AS_VOL_SPREAD_COEFF:'NaN'}));
  assert.throws(()=>enabled({AS_ERR_RATE_THRESHOLD:'1.1'}));assert.throws(()=>enabled({AS_ERR_RATE_MAX_ADD_CENTS:'-1'}));assert.throws(()=>enabled({MAX_SKEW_TICKS:'Infinity'}));
});

test('disabled layer reproduces baseline serialized quotes (except independent UUIDs) without metadata',()=>{
  for(const venue of ['kalshi','polymarket-us'] as const)for(const net of [-300,-250,-100,0,100,250,300]){
    const c=contract(venue),ctx=context(c,net,40,false);
    const {dynamicBinaryQuoting:_,...legacy}=ctx.profile.strategy!;
    const actual=normalize(quoteContract(c,{...ctx,rollingCreateErrRate:1})),expected=normalize(quoteContract(c,{...ctx,profile:{...ctx.profile,strategy:legacy}}));
    assert.equal(JSON.stringify(actual),JSON.stringify(expected));assert(actual.every(q=>!Object.hasOwn(q,'binaryDefense')));
  }
  // Golden prices from the pre-feature static path, independent of the new helper.
  const c=contract(),ctx=context(c,0,50,false);
  assert.deepEqual(normalize(quoteContract(c,ctx)),[
    {contract:c,side:'BID',price:4800,qty:100,clientId:'generated-BID'},
    {contract:c,side:'ASK',price:5200,qty:100,clientId:'generated-ASK'}
  ]);
});

test('finite difference uses the existing Student-t TWAP model and relative volatility with correct seconds units',()=>{
  for(const input of [{strike:80000,spot:80000,sigma1s:.0001,tau:600,df:5},{strike:80000,spot:80000,sigma1s:.0001,tau:30,printed:30,realizedAverage:80000,df:5}]){
    const base=digitalFair(input),eps=1e-5,up=digitalFair({...input,spot:input.spot*(1+eps)}).fair,down=digitalFair({...input,spot:input.spot*(1-eps)}).fair;
    const expected=Math.abs(up-down)/(2*eps)*input.sigma1s*100;
    close(binarySigmaCents(input,base.fair),expected);
    close(binarySigmaCents(input,base.fair,undefined,4),expected*2);
    assert(expected>0);
    assert(!Object.hasOwn(digitalQuoteMark(input,false),'sigmaBinCents'));
    close(digitalQuoteMark(input,true).sigmaBinCents!,expected);
  }
  const input={strike:80000,spot:80000,sigma1s:.0001,tau:.1,printed:59,realizedAverage:80000,df:5};
  const near=binarySigmaCents(input,.5);assert(Number.isFinite(near)&&near>=0&&near<=50);
  for(const p of [0,1,NaN,Infinity])assert.equal(binarySigmaCents(input,p),0);
  for(const sigma1s of [0,-1,NaN,Infinity])assert.equal(binarySigmaCents({...input,sigma1s},.5),0);
  assert.equal(binarySigmaCents({...input,tau:0},.5),0);
  assert.equal(binarySigmaCents(input,.5,()=>NaN),0);
});

test('A-S component uses whole contracts, zero inventory is neutral, and both signs clamp at configured cents',()=>{
  for(const [n,expected] of [[0,0],[.5,1],[-.5,-1],[1,2],[-1,-2],[3,3],[-3,-3]]){
    const d=binaryQuoteDefense(50,n,2,1.1,0,config);
    assert.equal(d.skewCents,expected);assert.equal(d.reservationMidCents,50-expected);
    assert.equal(d.volAddCents,2);close(d.effectiveHalfSpreadCents,3.1);
  }
  const cfg=enabled({MAX_SKEW_TICKS:'1'}).dynamicBinaryQuoting!;
  assert.equal(binaryQuoteDefense(50,300,50,1,0,cfg).skewCents,1);
  assert.equal(binaryQuoteDefense(50,-300,50,1,0,cfg).skewCents,-1);
});
test('dynamic half-spread never narrows legacy floor and invalid/near-expiry inputs cannot make nonfinite quotes',()=>{
  for(const staticHalf of [0,1.1,99])for(const sigma of [NaN,Infinity,-1,0,.001,1,50,1000])for(const net of [NaN,-3,0,3,Number.MAX_VALUE])for(const err of [NaN,0,.05,.051,.2,1]){
    const d=binaryQuoteDefense(50,net,sigma,staticHalf,err,config);
    assert(d.effectiveHalfSpreadCents>=staticHalf);assert(Object.values(d).every(Number.isFinite));assert(Math.abs(d.skewCents)<=3);
  }
  for(const floor of [NaN,Infinity,-1])assert(binaryQuoteDefense(50,0,NaN,floor,NaN,config).effectiveHalfSpreadCents>=100);
});
test('error buffer turns on strictly above 5 percent, rises linearly and caps per side at 2 cents',()=>{
  for(const r of [0,.05])assert.equal(binaryQuoteDefense(50,0,0,1,r,config).errAddCents,0);
  close(binaryQuoteDefense(50,0,0,1,.10,config).errAddCents,2/3);
  close(binaryQuoteDefense(50,0,0,1,.20,config).errAddCents,2);
  assert.equal(binaryQuoteDefense(50,0,0,1,.90,config).errAddCents,2);
});

test('enabled quotes shift in risk-reducing direction without changing sizes, and retain legacy half-spread',()=>{
  for(const venue of ['kalshi','polymarket-us'] as const)for(const net of [-100,100]){
    const c=contract(venue),ctx=context(c,net,3,true);
    ctx.profile.strategy=enabled({AS_VOL_SPREAD_COEFF:'0',AS_ERR_RATE_MAX_ADD_CENTS:'0'});
    const before=quoteContract(c,{...ctx,profile:{...ctx.profile,strategy:strategySettings({})}});
    const after=quoteContract(c,ctx);
    assert.equal(before.length,2);assert.equal(after.length,2);
    for(const q of after){const old=before.find(x=>x.side===q.side)!;assert(q.binaryDefense);assert.equal(q.qty,old.qty);
      assert(net>0?q.price<old.price:q.price>old.price);
      assert.equal(q.binaryDefense.skewCents,net>0?3:-3);
      assert(Math.abs(q.binaryDefense.fairMidCents-q.binaryDefense.effectiveReservationMidCents)<=3+1e-9);
      assert(q.binaryDefense.effectiveHalfSpreadCents>=q.binaryDefense.staticHalfSpreadCents);
    }
  }
  // Matched and venue-local inventories of opposite sign: do not improve the
  // locally accumulating side relative to the baseline.
  const c=contract(),ctx=context(c,100,3,true);ctx.profile.strategy=enabled({AS_VOL_SPREAD_COEFF:'0'});
  ctx.venueYes=new Map([[marketKey(c.venue,c.marketId),qty(-100)]]);
  const before=quoteContract(c,{...ctx,profile:{...ctx.profile,strategy:strategySettings({})}}),after=quoteContract(c,ctx);
  assert(after.find(q=>q.side==='ASK')!.price>=before.find(q=>q.side==='ASK')!.price);
});
test('dynamic prices obey venue grids, 1-99c, post-only limits, cap, stale and expiry gates',()=>{
  const c=contract('kalshi',{ticks:[{start:price(10),end:price(9990),step:price(10)}]}),ctx=context(c,0,8,true);
  const original=quoteContract(c,{...ctx,profile:{...ctx.profile,strategy:strategySettings({})}});
  const wider=quoteContract(c,{...ctx,rollingCreateErrRate:.2});
  assert.equal(wider.length,2);for(const q of wider){const base=original.find(x=>x.side===q.side)!;assert(q.side==='BID'?q.price<base.price:q.price>base.price);assert(q.price>=100&&q.price<=9900&&q.price%10===0);}
  assert.deepEqual(quoteContract(c,{...ctx,halted:true}),[]);
  assert.deepEqual(quoteContract(c,{...ctx,now:ctx.now+10000}),[]);
  const cap=context(c,300,2,true);assert(quoteContract(c,cap).length>0&&quoteContract(c,cap).every(q=>q.side==='ASK'));
  const wing=context(c,0,8,true);wing.books=new Map([[marketKey(c.venue,c.marketId),{venue:c.venue,marketId:c.marketId,atMs:wing.now,bids:[{price:price(10),qty:qty(100)}],asks:[{price:price(20),qty:qty(100)}]}]]);
  const quoted=quoteContract(c,wing);assert(quoted.every(q=>q.price>=100&&q.price<=9900&&q.side==='ASK'),'do not clamp a too-low BID inward across the spread floor');
  const near=900000-30_000,closing={...ctx,now:near,books:new Map([[marketKey(c.venue,c.marketId),{venue:c.venue,marketId:c.marketId,atMs:near,bids:[{price:price(2000),qty:qty(100)}],asks:[{price:price(8000),qty:qty(100)}]}]])};
  assert.deepEqual(quoteContract(c,closing),[]);
});

function sample(t:number,outcomes:CreateOutcome[],venue:Venue='kalshi',action='create'){
  return actionLatency(venue,action,'/orders','POST',{},undefined,t,t+1,200,'',undefined,outcomes);
}
test('error rate counts last 50 dispatched Kalshi order attempts and orders samples by send time',()=>{
  const tracker=new RollingCreateErrorRate();
  for(let i=0;i<47;i++)tracker.observe(sample(i,['accepted']));
  tracker.observe(sample(47,['error','error','error']));
  close(tracker.diagnostics.rollingCreateErrRate,.06);assert.equal(tracker.diagnostics.attempts,50);
  assert(binaryQuoteDefense(50,0,0,1,tracker.diagnostics.rollingCreateErrRate,config).errAddCents>0);
  tracker.observe(sample(49,['error'],'polymarket-us'));
  tracker.observe(sample(49,['error'],'kalshi','cancel'));
  tracker.observe(sample(-1,['error'])); // late response from before the window
  assert.equal(tracker.diagnostics.errors,3);
  for(let i=50;i<100;i++)tracker.observe(sample(i,['accepted']));
  assert.deepEqual(tracker.diagnostics,{attempts:50,errors:0,rollingCreateErrRate:0});
});
test('HTTP telemetry distinguishes accepted/rejected batch rows, transport failure and local unsent create',async()=>{
  const root='https://example.test/trade-api/v2/portfolio/events/orders',tracker=new RollingCreateErrorRate(),events:RestActionLatency[]=[];
  const observe=(event:RestActionLatency)=>{events.push(event);tracker.observe(event);},telemetry={venue:'kalshi' as const,observe};
  const orders=[{client_order_id:'a'},{client_order_id:'b'},{client_order_id:'c'}];
  await requestJson(async()=>Response.json({orders:[{client_order_id:'b',error:{code:'invalid_order'}},{client_order_id:'a',order_id:'oid-a'},{client_order_id:'c',order_id:'oid-c'}]},{status:201}),root+'/batched','POST',{}, {orders},telemetry);
  assert.deepEqual(events[0].create_outcomes,['accepted','error','accepted']);
  await assert.rejects(requestJson(async()=>Response.json({error:{code:'invalid_order'}},{status:400}),root,'POST',{},orders[0],telemetry));
  await assert.rejects(requestJson(async()=>{throw new Error('network timeout');},root,'POST',{},orders[0],telemetry));
  await assert.rejects(requestJson(async()=>assert.fail('no HTTP dispatch'),root,'POST',{},orders[0],telemetry,()=>{throw new Error('stale dispatch');}));
  await requestJson(async()=>Response.json({order_id:'ok'}),root,'POST',{},orders[0],telemetry);
  assert.deepEqual(events.map(e=>e.create_outcomes),[['accepted','error','accepted'],['error'],['error'],['accepted']]);
  assert.deepEqual(tracker.diagnostics,{attempts:6,errors:3,rollingCreateErrRate:.5});
});

test('planner computes sensitivity and consumes real error samples; enabled order metadata persists without migration',t=>{
  const c=contract(),peer=contract('polymarket-us'),profile={...context(c).profile,enabledVenues:['kalshi','polymarket-us'] as const},planner=new QuotePlanner(profile,['coinbase']),now=120000;
  for(let i=91;i<=120;i++)planner.brti({atMs:i*1000,receivedMs:i*1000,value:100000+(i%2===0?2:-2),hz:1});
  planner.brti({atMs:now,receivedMs:now,value:100000,hz:5});
  for(const source of ['coinbase','kraken'] as const)planner.spot({source,atMs:now,bid:99999,ask:100001,bidQty:1,askQty:1,signedFlow:0,depleted:false});
  planner.trade({source:'coinbase',id:'trade',atMs:now,signedFlow:1,signedUsd:100000});
  for(const m of [c,peer])planner.book({venue:m.venue,marketId:m.marketId,atMs:now,bids:[{price:price(4000),qty:qty(100)}],asks:[{price:price(6000),qty:qty(100)}]});
  planner.observeRestAction(sample(1,['accepted','accepted','accepted','error']));
  const plan=planner.quotes(now,[c,peer],new Map(),new Map(),new Map([['kalshi',1],['polymarket-us',1]]),false);
  assert(plan.ready);assert(plan.wanted.length>0);assert(plan.fair.get(c.id)!.sigmaBinCents!>0);
  const diagnostics=planner.binaryQuoteDiagnostics;assert.equal(diagnostics.rollingCreateErrRate,.25);assert.equal(diagnostics.markets.length,2);
  for(const d of diagnostics.markets){assert(d.sigmaBinCents>0);assert.equal(d.errAddCents,2);assert.equal(d.skewCents,0);}
  const dir=mkdtempSync(join(tmpdir(),'binary-defense-')),path=join(dir,'orders.db'),ledger=new Ledger(path),registry=new OrderRegistry(o=>ledger.order(o));
  t.after(()=>{ledger.close();rmSync(dir,{recursive:true,force:true});});
  registry.submit([plan.wanted[0]],now);
  const db=new DatabaseSync(path,{readOnly:true});try{const row=db.prepare("SELECT payload FROM events WHERE kind='order'").get()!;const payload=JSON.parse(String(row.payload));assert.deepEqual(payload.binaryDefense,plan.wanted[0].binaryDefense);}finally{db.close();}
});
