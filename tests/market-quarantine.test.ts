import {test} from 'node:test';
import assert from 'node:assert/strict';
import {Ledger} from '../src/accounting/ledger.js';
import {LiveManager,type LiveTransport} from '../src/oms/live-manager.js';
import {qty,price} from '../src/core/fixed-point.js';
import type {AccountSnapshot,OrderObservation} from '../src/venues/account.js';
import type {Venue} from '../src/core/types.js';
import {HttpError} from '../src/venues/common.js';
import {contract,quote} from './helpers.js';

function harness(venue:Venue){
  const sibling:Venue=venue==='kalshi'?'polymarket-us':'kalshi',ledger=new Ledger(':memory:'),logs:string[]=[];
  const old=contract(venue,{marketId:venue+'-old',id:'old'}),other=contract(sibling,{marketId:sibling+'-old',id:'old'});
  const next=contract(venue,{marketId:venue+'-new',id:'new',windowStartMs:900000,windowEndMs:1800000}),otherNext=contract(sibling,{marketId:sibling+'-new',id:'new',windowStartMs:900000,windowEndMs:1800000});
  let now=1000,position=0,total=100000000n,emergencies=0;
  const orders=new Map<string,OrderObservation>(),cancels:string[]=[];
  const snapshots=():AccountSnapshot[]=>[venue,sibling].map(v=>({venue:v,free:v===venue?total:100000000n,total:v===venue?total:100000000n,
    positions:v===venue&&position!==0?[{marketId:old.marketId,netYes:qty(position),available:qty(position)}]:[],
    orders:[...orders.values()].filter(o=>o.venue===v&&o.status==='RESTING')}));
  const transport:LiveTransport={
    accounts:async()=>snapshots(),positionRecoveryEvidence:async()=>({venueQty:qty(position),recentFillCount:1}),
    place:async q=>{const id='oid:'+q.clientId;orders.set(id,{venue:q.contract.venue,marketId:q.contract.marketId,id,clientId:q.clientId,status:'RESTING',filled:qty(0),remaining:q.qty});return id;},
    cancel:async(v,id,m)=>{const o=orders.get(id)!;assert.equal(o.venue,v);assert.equal(o.marketId,m);cancels.push(id);orders.set(id,{...o,status:'CANCELED',remaining:qty(0)});},
    inspect:async(_v,id)=>orders.get(id)!,emergency:async()=>{emergencies++;}
  };
  const m=new LiveManager(transport,ledger,500000000n,()=>now,s=>logs.push(s));m.bootstrap(snapshots());m.track([old,other]);
  const q=(clientId:string,c=old)=>quote(c.venue,{clientId,contract:c,price:price(5000),qty:qty(100)});
  return {m,ledger,old,other,next,otherNext,q,logs,cancels,transport,orders,at:(ms:number)=>{now=ms;},position:(qty:number)=>{position=qty;},equity:(x:bigint)=>{total=x;},emergencies:()=>emergencies};
}

for(const venue of ['kalshi','polymarket-us'] as const){
  test(venue+' quarantines a persistent position discrepancy, cancels only that market and resumes after verified rollover',async t=>{
    const h=harness(venue);t.after(()=>h.ledger.close());
    const oldQuote=h.q('affected'),healthy=h.q('healthy',h.other);
    await h.m.quote([oldQuote,healthy],()=>true);
    h.m.onOrder(h.orders.get('oid:affected')!);h.m.onOrder(h.orders.get('oid:healthy')!);
    h.at(9020);h.position(100);
    assert.equal(await h.m.reconcile(),true);assert(!h.m.halted);
    assert.deepEqual(h.cancels,['oid:affected']);assert.equal(h.m.registry.get('healthy')?.status,'RESTING');assert.equal(h.emergencies(),0);
    await h.m.quote([h.q('blocked'),healthy],()=>true);
    assert.equal(h.m.registry.get('blocked'),undefined);assert.equal(h.m.registry.get('healthy')?.status,'RESTING');
    // Old unresolved exposure remains reserved and does not prevent the healthy
    // market from entering the next 15m window after a confirmed order pull.
    await h.m.cancelAll('market rollover');h.at(900001);h.m.track([h.next,h.otherNext]);
    assert.equal(await h.m.reconcile(async()=>undefined,900000),true);
    assert(h.m.isMarketQuotePaused({contract:h.next}));
    assert(!h.m.isMarketQuotePaused({contract:h.otherNext}));
    const healthyNext=h.q('healthy-next',h.otherNext);
    await h.m.quote([h.q('blocked-next',h.next),healthyNext],()=>true);
    assert.equal(h.m.registry.get('blocked-next'),undefined);assert(h.m.registry.get('healthy-next'));
    // A vanishing old position on its own is not a verified settlement.
    h.position(0);
    assert.equal(await h.m.reconcile(async()=>undefined),true);
    assert(h.m.isMarketQuotePaused({contract:h.next}));
    assert.equal(await h.m.reconcile(async()=>true),true);
    assert(!h.m.halted);assert.equal(h.emergencies(),0);
    assert(!h.m.isMarketQuotePaused({contract:h.next}));assert.equal(h.m.defenseCooldowns.marketQuarantines.length,0);
    await h.m.quote([h.q('recovered-next',h.next),healthyNext],()=>true);
    assert(h.m.registry.get('recovered-next'));assert(h.m.registry.get('healthy-next')?.status!=='CANCELED');
    assert.equal(h.logs.filter(x=>x.startsWith('market_quarantined ')).length,1);
    assert.equal(h.logs.filter(x=>x.startsWith('market_quarantine_released ')).length,1);
  });
}
test('unexplained settlement equity keeps affected venue locked and counts against session max loss',async t=>{
  const h=harness('kalshi');t.after(()=>h.ledger.close());h.position(100);
  assert.equal(await h.m.reconcile(),true);assert(!h.m.halted);
  h.at(900001);h.m.track([h.next,h.otherNext]);h.position(0);h.equity(99000000n);
  assert.equal(await h.m.reconcile(async()=>true,900000),true);
  assert(h.m.isMarketQuotePaused({contract:h.next}));assert(!h.m.isMarketQuotePaused({contract:h.otherNext}));
  assert.equal(h.m.sessionPnlMicros,-1000000n);assert(!h.m.halted);
  h.equity(89000000n);assert.equal(await h.m.reconcile(async()=>true),false);await h.m.waitEmergency();
  assert(h.m.halted);assert.match(h.m.reason!,/session max loss cap exceeded/);assert.equal(h.emergencies(),1);
});
test('market-local stale order 404 quarantines without releasing an unverified reservation; auth still halts',async t=>{
  const h=harness('kalshi');t.after(()=>h.ledger.close());await h.m.quote([h.q('local')],()=>true);h.at(7000);
  const before=h.m.capital.available('kalshi');
  h.transport.inspect=async()=>{throw new HttpError(404,'GET','/orders');};h.transport.deferCancelConfirmation=true;
  assert.equal(await h.m.reconcile(),true);assert(!h.m.halted);
  assert(h.m.isMarketQuotePaused({contract:h.old}));assert.equal(h.m.capital.available('kalshi'),before);assert.equal(h.m.registry.get('local')?.status,'CANCEL_PENDING');
  h.transport.inspect=async()=>{throw new HttpError(401,'GET','/orders');};
  assert.equal(await h.m.reconcile(),false);await h.m.waitEmergency();assert(h.m.halted);assert.match(h.m.reason!,/401/);
});

test('position recovery inside a window cannot clear a quarantine with an unexplained equity loss',async t=>{
  const h=harness('kalshi');t.after(()=>h.ledger.close());h.position(100);
  assert.equal(await h.m.reconcile(),true);assert(!h.m.halted);
  h.at(10000);h.position(0);h.equity(99000000n);
  assert.equal(await h.m.reconcile(),true);assert(!h.m.halted);
  assert.equal(h.m.sessionPnlMicros,-1000000n);
  assert(h.m.defenseCooldowns.marketQuarantines[0].needsReconciliation);assert(!h.m.isMarketQuotePaused({contract:h.other}));
  h.equity(100000000n);assert.equal(await h.m.reconcile(),true);assert(!h.m.halted);
  assert.equal(h.m.sessionPnlMicros,0n);assert(!h.m.defenseCooldowns.marketQuarantines[0].needsReconciliation);
  assert(h.m.isMarketQuotePaused({contract:h.old}));
});
