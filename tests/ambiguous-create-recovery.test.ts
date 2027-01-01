import {test} from 'node:test';
import assert from 'node:assert/strict';
import {Ledger} from '../src/accounting/ledger.js';
import {LiveManager,type LiveTransport} from '../src/oms/live-manager.js';
import {kalshiRecentFillEvidence,type AccountSnapshot,type KalshiCreateEvidence,type OrderObservation} from '../src/venues/account.js';
import {HttpError} from '../src/venues/common.js';
import {runtimeQuoteBlocks,type RuntimeQuoteState} from '../src/app/quote-readiness.js';
import {qty} from '../src/core/fixed-point.js';
import {quote} from './helpers.js';

function harness(){
  let now=1000,creates=0,cancels=0,emergencies=0;
  const q=quote('kalshi',{qty:qty(100)}),ledger=new Ledger(':memory:'),messages:string[]=[];
  const account:AccountSnapshot={venue:'kalshi',total:250000000n,free:250000000n,orders:[],positions:[]};
  let evidence:KalshiCreateEvidence={account,orders:[],fills:[]};
  const transport:LiveTransport={enabledVenues:['kalshi'],
    place:async()=>{creates++;throw new DOMException('The operation was aborted due to timeout','TimeoutError');},
    cancel:async()=>{cancels++;},inspect:async()=>{throw new Error('unexpected inspect');},emergency:async()=>{emergencies++;},
    accounts:async()=>[evidence.account],kalshiCreateEvidence:async()=>evidence};
  const manager=new LiveManager(transport,ledger,500000000n,()=>now,s=>messages.push(s));
  manager.bootstrap([account]);manager.track([q.contract]);
  const observe=(status:OrderObservation['status'],filled=0,remaining=0):OrderObservation=>({venue:'kalshi',id:'landed',clientId:q.clientId,marketId:q.contract.marketId,status,filled:qty(filled),remaining:qty(remaining)});
  return {manager,ledger,q,account,transport,messages,observe,setTime:(n:number)=>{now=n;},setEvidence:(e:KalshiCreateEvidence)=>{evidence=e;},counts:()=>({creates,cancels,emergencies})};
}
test('ambiguous create with no order requires separated clean reads and never retries the ID',async t=>{
  const h=harness();t.after(()=>h.ledger.close());
  const before=h.manager.capital.available('kalshi');
  await h.manager.quote([h.q],()=>true);
  assert(h.manager.ambiguousCreatePending);assert(!h.manager.halted);assert(h.manager.capital.available('kalshi')<before);
  assert.equal(await h.manager.reconcile(),false);
  await h.manager.quote([{...h.q,clientId:'blocked'}],()=>true);assert.equal(h.counts().creates,1);
  h.setTime(11000);assert.equal(await h.manager.reconcile(),false);
  assert.equal(h.manager.registry.get(h.q.clientId)?.status,'PENDING');
  h.setTime(15999);assert.equal(await h.manager.reconcile(),false);
  h.setTime(16000);assert.equal(await h.manager.reconcile(),true);
  assert(!h.manager.ambiguousCreatePending);assert(!h.manager.halted);assert.equal(h.manager.registry.get(h.q.clientId)?.status,'REJECTED');
  assert.equal(h.manager.capital.available('kalshi'),before);assert.equal(h.counts().creates,1);assert.equal(h.counts().emergencies,0);
  let next=0;h.transport.place=async q=>{assert.equal(q.clientId,'fresh');next++;return 'new-order';};
  await h.manager.quote([{...h.q,clientId:'fresh'}],()=>true);assert.equal(next,1);
});
test('landed resting create binds exact client ID, cancels and waits for clean account before resuming',async t=>{
  const h=harness();t.after(()=>h.ledger.close());const resting=h.observe('RESTING',0,100),canceled=h.observe('CANCELED');
  await h.manager.quote([h.q],()=>true);
  h.setEvidence({account:{...h.account,orders:[resting]},orders:[resting],fills:[]});
  h.transport.inspect=async()=>canceled;
  h.setTime(1200);assert.equal(await h.manager.reconcile(),false);
  assert.equal(h.manager.registry.get(h.q.clientId)?.venueOrderId,'landed');assert.equal(h.counts().cancels,1);assert(!h.manager.halted);
  await h.manager.quote([{...h.q,clientId:'blocked'}],()=>true);assert.equal(h.counts().creates,1);
  h.setEvidence({account:h.account,orders:[canceled],fills:[]});
  assert.equal(await h.manager.reconcile(),true);assert(!h.manager.ambiguousCreatePending);assert.equal(h.counts().emergencies,0);
  let next=0;h.transport.place=async()=>{next++;return 'new-order';};
  await h.manager.quote([{...h.q,clientId:'fresh'}],()=>true);assert.equal(next,1);
});
test('landed filled create reconciles exact REST execution and deduplicates delayed WS fill',async t=>{
  const h=harness();t.after(()=>h.ledger.close());await h.manager.quote([h.q],()=>true);
  const filled=h.observe('FILLED',100),f={venue:'kalshi' as const,marketId:h.q.contract.marketId,orderId:'landed',fillId:'trade-id',side:h.q.side,price:h.q.price,qty:qty(100),fee:0n,atMs:1001,maker:true};
  h.setEvidence({account:{...h.account,positions:[{marketId:h.q.contract.marketId,netYes:qty(100),available:qty(100)}]},orders:[filled],fills:[f]});
  h.setTime(2000);assert.equal(await h.manager.reconcile(),true);assert(!h.manager.halted);assert(!h.manager.ambiguousCreatePending);
  assert.equal(h.manager.registry.get(h.q.clientId)?.filled,100);assert.equal(h.manager.venueNet.get('kalshi:'+h.q.contract.marketId),100);
  h.manager.onFill(f);assert.equal(h.manager.venueNet.get('kalshi:'+h.q.contract.marketId),100);assert(!h.manager.halted);assert.equal(h.counts().creates,1);
});
test('incomplete and failed evidence stays paused; auth failure halts',async t=>{
  const h=harness();t.after(()=>h.ledger.close());await h.manager.quote([h.q],()=>true);
  h.setTime(11000);assert.equal(await h.manager.reconcile(),false);
  h.transport.kalshiCreateEvidence=async()=>{throw new DOMException('timeout','TimeoutError');};
  h.setTime(16000);assert.equal(await h.manager.reconcile(),false);assert(!h.manager.halted);assert(h.manager.lastReconcileReadError);assert.equal(h.manager.registry.get(h.q.clientId)?.status,'PENDING');
  h.transport.kalshiCreateEvidence=async()=>({account:h.account,orders:[],fills:[]});
  h.setTime(20000);assert.equal(await h.manager.reconcile(),false);
  h.transport.kalshiCreateEvidence=async()=>{throw new HttpError(401,'GET','/portfolio/orders');};
  assert.equal(await h.manager.reconcile(),false);assert(h.manager.halted);await h.manager.waitEmergency();assert.equal(h.counts().emergencies,1);assert.equal(h.counts().creates,1);
});
test('REST fill evidence requires complete pages and uses the same trade ID as WS',async()=>{
  const raw={ticker:'market',order_id:'order',trade_id:'trade',book_side:'bid',count_fp:'1.00',yes_price_dollars:'0.5000',fee_cost:'0.0000',is_taker:false,ts:1};
  let requests=0;const k={request:async(_method:string,path:string)=>{requests++;assert(path.includes('ticker=market'));return path.includes('cursor=next')?{fills:[],cursor:''}:{fills:[raw],cursor:'next'};}};
  const fills=await kalshiRecentFillEvidence(k as never,'market',1000);
  assert.equal(requests,2);assert.equal(fills[0].fillId,'trade');assert.equal(fills[0].qty,100);assert.equal(fills[0].maker,true);
  await assert.rejects(kalshiRecentFillEvidence({request:async()=>({fills:[]})} as never,'market',1000),/pagination/);
});
test('runtime readiness explicitly shows the ambiguous create pause',()=>{
  const state:RuntimeQuoteState={stopping:false,managerHalted:false,guardHalted:false,marketFailure:false,feedFailure:false,privateReady:true,live:true,discoveryAgeMs:0,accountAgeMs:0,maintenance:false,ambiguousCreatePending:true};
  assert.deepEqual(runtimeQuoteBlocks(state),['Kalshi ambiguous create awaiting clean account reconciliation']);
});
