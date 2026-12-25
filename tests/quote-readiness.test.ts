import {MarketSequenceRecovery} from '../src/app/market-sequence-recovery.js';
import {test} from 'node:test';
import assert from 'node:assert/strict';
import {runtimeQuoteBlocks,type RuntimeQuoteState} from '../src/app/quote-readiness.js';
import {QuotePlanner} from '../src/app/quote-planner.js';
import {getProfile} from '../src/config/profiles.js';
import {price,qty} from '../src/core/fixed-point.js';
import {contract} from './helpers.js';

const good:RuntimeQuoteState={stopping:false,managerHalted:false,guardHalted:false,marketFailure:false,feedFailure:false,privateReady:true,live:false,discoveryAgeMs:0,accountAgeMs:0,maintenance:false};
test('accounting halt alone blocks quotes even with healthy feeds and is identified by reason',()=>{
  assert.deepEqual(runtimeQuoteBlocks(good),[]);
  assert.deepEqual(runtimeQuoteBlocks({...good,managerHalted:true,haltReason:'paper accounting circuit breaker: negative spread plus 30s markout'}),['manager halted: paper accounting circuit breaker: negative spread plus 30s markout']);
  assert.deepEqual(runtimeQuoteBlocks({...good,accountAgeMs:20000}),[]); // Paper has no account freshness requirement.
});
test('adverse selection cooldown blocks quoting until explicitly cleared, without a manager halt',()=>{
  assert.deepEqual(runtimeQuoteBlocks({...good,live:true,adverseSelectionCooldownUntil:900000}),['adverse selection cooldown until 1970-01-01T00:15:00.000Z (awaiting clean rollover reconciliation)']);
  assert.deepEqual(runtimeQuoteBlocks({...good,live:true}),[]);
});
test('runtime diagnostics distinguish socket, discovery, maintenance and live account failures',()=>{
  assert.deepEqual(runtimeQuoteBlocks({...good,live:true,guardHalted:true,marketFailure:true,marketFailureReason:'PolyUS closed',feedFailure:true,feedFailureReason:'BRTI disconnected',privateReady:false,discoveryAgeMs:60000,accountAgeMs:15000,maintenance:true}),[
    'toxicity guard halted','market connection failed: PolyUS closed','pricing feed failed: BRTI disconnected','private account feeds not ready','market discovery stale (60s)','account reconciliation stale (15s)','PolyUS maintenance window'
  ]);
});
test('planner diagnostics identify stale and missing individual feeds and books',()=>{
  const p=new QuotePlanner(getProfile('15m-canary'),['coinbase','kraken']),k=contract('kalshi',{marketId:'k',strike:'100'}),poly=contract('polymarket-us',{marketId:'p',strike:'100'}),contracts=[k,poly];
  let d=p.diagnostics(1000,contracts,p.calculate(1000,contracts));
  assert(d.reasons.includes('stale BRTI'));assert(d.reasons.includes('no aggressor trade within 10s'));
  assert.equal(d.oracle.brti5SourceAgeMs,null);assert.equal(d.oracle.coinbaseL2AgeMs,null);assert.equal(d.books[0].state,'missing');
  for(let i=1;i<=25;i++){
    const atMs=i*1000,value=100+Math.sin(i)*.01;
    for(const hz of [1,5] as const)p.brti({atMs,receivedMs:atMs+20,value,hz});
    for(const source of ['coinbase','kraken'] as const)p.spot({source,atMs,bid:99.9,ask:100.1,bidQty:1,askQty:1,signedFlow:0,depleted:false});
  }
  p.trade({source:'coinbase',id:'x',atMs:25000,signedFlow:1});
  const book=(c:typeof k,atMs:number)=>({venue:c.venue,marketId:c.marketId,atMs,bids:[{price:price(4900),qty:qty(100)}],asks:[{price:price(5100),qty:qty(100)}]});
  p.book(book(k,23000));p.book(book(poly,25000));
  d=p.diagnostics(25100,contracts,p.calculate(25100,contracts));
  assert.deepEqual(d.reasons,['stale book: kalshi:k']);assert.equal(d.books[0].ageMs,2100);assert.equal(d.books[1].state,'fresh');
  assert.equal(d.oracle.brti5SourceAgeMs,100);assert.equal(d.oracle.brti5ReceivedAgeMs,80);assert.equal(d.oracle.volatilitySamples,24);
  p.book(book(k,25100));const plan=p.calculate(25100,contracts);assert(plan.ready);assert.equal(plan.eligible.length,2);
  assert.deepEqual(p.diagnostics(25100,contracts,plan).reasons,[]);
  for(const hz of [1,5] as const)p.brti({atMs:27000,receivedMs:27000,value:100,hz});
  p.spot({source:'coinbase',atMs:27000,bid:99.9,ask:100.1,bidQty:1,askQty:1,signedFlow:0,depleted:false});
  d=p.diagnostics(27000,contracts,p.calculate(27000,contracts));
  assert(d.reasons.includes('stale constituent feeds: kraken'));
  assert.equal(d.oracle.krakenL2AgeMs,2000);assert.equal(d.oracle.coinbaseL2AgeMs,0);
});

test('market sequence recovery blocks quotes until new books and a clean post-gap reconciliation',()=>{
  const recovery=new MarketSequenceRecovery();recovery.invalidate(1000);const previous=recovery.generation;
  assert.equal(recovery.fromMs,1000);assert(runtimeQuoteBlocks({...good,marketSequenceRecovery:recovery.pending}).length);
  assert(!recovery.confirm(previous,false,true));assert(!recovery.confirm(previous,true,false));
  recovery.invalidate(2000);assert(!recovery.confirm(previous,true,true));
  assert(recovery.confirm(recovery.generation,true,true));assert.deepEqual(runtimeQuoteBlocks({...good,marketSequenceRecovery:recovery.pending}),[]);
  assert(runtimeQuoteBlocks({...good,managerHalted:true,marketSequenceRecovery:recovery.pending}).length);
});
