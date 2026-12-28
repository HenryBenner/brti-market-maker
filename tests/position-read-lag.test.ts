import {test} from 'node:test';
import assert from 'node:assert/strict';
import {Ledger} from '../src/accounting/ledger.js';
import {LiveManager,type LiveTransport} from '../src/oms/live-manager.js';
import {price,qty} from '../src/core/fixed-point.js';
import type {FillEvent,Position,Venue} from '../src/core/types.js';
import {positionRecoveryEvidence,type AccountSnapshot,type OrderObservation} from '../src/venues/account.js';
import {HttpError} from '../src/venues/common.js';
import {contract,quote} from './helpers.js';

function harness(venue:Venue){
  const l=new Ledger(':memory:'),logs:string[]=[],c=contract(venue,{marketId:'market:one'}),key=venue+':'+c.marketId;
  let now=1000,emergencies=0,positions:Position[]=[],free=100000000n,total=100000000n;
  let observation:OrderObservation|undefined;
  const accounts=():AccountSnapshot[]=>(['kalshi','polymarket-us'] as const).map(v=>({venue:v,free:v===venue?free:100000000n,total:v===venue?total:100000000n,orders:[],positions:v===venue?positions:[]}));
  const transport:LiveTransport={
    place:async q=>{observation={venue,id:'oid:'+q.clientId,marketId:c.marketId,clientId:q.clientId,status:'RESTING',filled:qty(0),remaining:q.qty};return observation.id;},
    cancel:async()=>{},inspect:async()=>observation!,emergency:async()=>{emergencies++;},accounts:async()=>accounts()
  };
  const m=new LiveManager(transport,l,500000000n,()=>now,s=>logs.push(s));m.bootstrap(accounts());m.track([c]);
  async function fill(side:'ASK'|'BID'='ASK',id='first',size=100,fillAt=now){
    const q=quote(venue,{clientId:id,contract:c,side,price:price(3800),qty:qty(size)});
    await m.quote([q],()=>true);m.onOrder(observation!);
    now=fillAt;const f:FillEvent={venue,marketId:c.marketId,orderId:observation!.id,fillId:id,side,price:q.price,qty:qty(100),fee:0n,atMs:now,maker:true};
    m.onFill(f);observation={...observation!,status:size===100?'FILLED':'PARTIAL',filled:qty(100),remaining:qty(size-100)};return f;
  }
  return {l,m,c,key,transport,accounts,logs,fill,at:(ms:number)=>{now=ms;},positions:(p:Position[])=>{positions=p;},balance:(f:bigint,t=f)=>{free=f;total=t;},emergencies:()=>emergencies,position:(n:number,marketId=c.marketId):Position=>({marketId,netYes:qty(n),available:qty(n)})};
}

for(const venue of ['kalshi','polymarket-us'] as const){
  test(venue+' fresh ASK fill defers stale position and balance without releasing collateral',async t=>{
    const h=harness(venue);t.after(()=>h.l.close());
    await h.fill();h.positions([h.position(0)]);h.balance(150000000n);
    const available=h.m.capital.available(venue);
    h.at(1203);assert.equal(await h.m.reconcile(),false);assert(!h.m.halted);assert.equal(h.emergencies(),0);
    assert.equal(h.m.venueNet.get(h.key),-100);assert.equal(h.m.capital.available(venue),available);
    const log=h.logs.find(s=>s.startsWith('Deferring position discrepancy during async read lag '))!;
    assert.deepEqual(JSON.parse(log.slice(log.indexOf('{'))),{venue,market:h.c.marketId,ledgerNetYes:-100,venueNetYes:0,lastFillAgeMs:203,missing:false,quantityUnit:'0.01 contract'});
    h.at(5999);assert.equal(await h.m.reconcile(),false);assert(!h.m.halted);
    h.at(6000);h.positions([h.position(-100)]);assert.equal(await h.m.reconcile(),true);assert(!h.m.halted);assert.equal(h.m.capital.available(venue),150000000n-620000n);
  });
  test(venue+' missing fresh position is deferred, then confirmed normally',async t=>{
    const h=harness(venue);t.after(()=>h.l.close());await h.fill('BID');const available=h.m.capital.available(venue);
    h.at(1400);assert.equal(await h.m.reconcile(),false);assert(!h.m.halted);assert.equal(h.m.capital.available(venue),available);
    assert(h.logs.some(s=>s.includes('"missing":true')&&s.includes('"ledgerNetYes":100')&&s.includes('"venueNetYes":0')&&s.includes('"lastFillAgeMs":400')));
    h.positions([h.position(100)]);h.at(6400);assert.equal(await h.m.reconcile(),true);assert(!h.m.halted);
  });
  test(venue+' exactly 5000ms mismatch hard-halts and duplicate fills cannot renew grace',async t=>{
    const h=harness(venue);t.after(()=>h.l.close());const f=await h.fill();
    h.positions([h.position(0)]);h.at(5999);h.m.onFill(f);assert.equal(await h.m.reconcile(),false);assert(!h.m.halted);
    h.at(6000);assert.equal(await h.m.reconcile(),false);await h.m.waitEmergency();
    assert.equal(h.m.reason,'position discrepancy '+h.key+' (ledger=-100, venue=0, lastFillAgeMs=5000)');assert(h.m.halted);assert.equal(h.emergencies(),1);
    h.at(11000);assert.equal(await h.m.reconcile(),false);
    assert.equal(h.logs.filter(s=>s.startsWith('Account reconciliation failed')).length,1);
    assert.equal(h.logs.filter(s=>s.startsWith('Post-halt reconciliation issue')).length,0);
    h.positions([h.position(-100)]);assert.equal(await h.m.reconcile(),false);assert(h.m.halted);
  });
  test(venue+' missing position at 5000ms halts with exact quantities and age',async t=>{
    const h=harness(venue);t.after(()=>h.l.close());await h.fill('BID');
    h.at(6000);assert.equal(await h.m.reconcile(),false);await h.m.waitEmergency();
    assert.equal(h.m.reason,'account position missing '+h.key+' (ledger=100, venue=0, lastFillAgeMs=5000)');assert(h.m.halted);
  });
  test(venue+' discrepancy without a recent fill is immediately fail-closed',async t=>{
    const h=harness(venue);t.after(()=>h.l.close());h.positions([h.position(100)]);
    assert.equal(await h.m.reconcile(),false);await h.m.waitEmergency();
    assert.equal(h.m.reason,'position discrepancy '+h.key+' (ledger=0, venue=100, lastFillAgeMs=null)');assert(h.m.halted);
  });
  test(venue+' a recent fill cannot hide a different market or venue discrepancy',async t=>{
    const h=harness(venue);t.after(()=>h.l.close());await h.fill('BID');h.positions([h.position(0),h.position(100,'unrelated')]);
    assert.equal(await h.m.reconcile(),false);await h.m.waitEmergency();
    assert.equal(h.m.reason,'position discrepancy '+venue+':unrelated (ledger=0, venue=100, lastFillAgeMs=null)');assert(h.m.halted);
    const other=harness(venue);t.after(()=>other.l.close());await other.fill('BID');
    other.transport.accounts=async()=>other.accounts().map(a=>a.venue===venue?a:{...a,positions:[other.position(100)]});
    assert.equal(await other.m.reconcile(),false);await other.m.waitEmergency();
    const sibling=venue==='kalshi'?'polymarket-us':'kalshi';
    assert.equal(other.m.reason,'position discrepancy '+sibling+':'+other.c.marketId+' (ledger=0, venue=100, lastFillAgeMs=null)');
  });
  test(venue+' fresh order-status 404 and position discrepancy can both defer on one tick',async t=>{
    const h=harness(venue);t.after(()=>h.l.close());await h.fill('ASK','partial',200);
    h.transport.inspect=async()=>{throw new HttpError(404,'GET','/order');};
    h.positions([h.position(0)]);h.at(1203);
    assert.equal(await h.m.reconcile(),false);assert(!h.m.halted);
    assert(h.logs.some(s=>s.startsWith('Deferring order-status 404')));
    assert(h.logs.some(s=>s.startsWith('Deferring position discrepancy')));
    assert.equal(h.m.registry.active[0].remaining,100);
    h.transport.inspect=async()=>({venue,id:'oid:partial',marketId:h.c.marketId,status:'PARTIAL',filled:qty(100),remaining:qty(100)});
    h.at(6203);h.positions([h.position(-100)]);assert.equal(await h.m.reconcile(),true);assert(!h.m.halted);
  });
  test(venue+' stale position on a closing fill cannot create an unexplained equity halt',async t=>{
    const h=harness(venue);t.after(()=>h.l.close());await h.fill('BID');h.at(2000);await h.fill('ASK','close');
    h.positions([h.position(100)]);h.balance(80000000n);h.at(2200);
    assert.equal(await h.m.reconcile(),false);assert(!h.m.halted);assert.equal(h.l.unexplainedPnl(),0n);
    h.positions([]);h.balance(100000000n);h.at(7000);assert.equal(await h.m.reconcile(),true);assert(!h.m.halted);
  });
  test(venue+' invalid clock age cannot permit a position mismatch',async t=>{
    const h=harness(venue);t.after(()=>h.l.close());await h.fill();h.positions([h.position(0)]);
    h.at(999);assert.equal(await h.m.reconcile(),false);await h.m.waitEmergency();
    assert.match(h.m.reason!,/lastFillAgeMs=-1/);assert(h.m.halted);
  });
  test(venue+' fresh missing position at rollover does not release settlement collateral ahead of verification',async t=>{
    const h=harness(venue);t.after(()=>h.l.close());h.at(880000);await h.fill('BID','late',100,899900);
    let settlementReads=0;const settle=async()=>{settlementReads++;return true;};
    const available=h.m.capital.available(venue);h.at(900100);
    assert.equal(await h.m.reconcile(settle),false);assert(!h.m.halted);assert.equal(settlementReads,0);
    assert(h.m.hasExposure(h.c));assert.equal(h.m.capital.available(venue),available);
    h.at(904900);h.balance(100620000n);
    assert.equal(await h.m.reconcile(settle),true);assert(!h.m.halted);assert.equal(settlementReads,1);assert(!h.m.hasExposure(h.c));
    assert.equal(h.m.venueNet.get(h.key),0);assert.equal(h.m.capital.available(venue),100620000n);
  });
  test(venue+' expired missing position with no orders waits for confirmed settlement and logs once',async t=>{
    const h=harness(venue);t.after(()=>h.l.close());await h.fill('BID');
    const available=h.m.capital.available(venue);let outcome:boolean|undefined;
    const settle=async()=>outcome;
    h.at(h.c.windowEndMs);
    assert.equal(await h.m.reconcile(settle),false);assert(!h.m.halted);
    h.at(h.c.windowEndMs+8000);assert.equal(await h.m.reconcile(settle),false);assert(!h.m.halted);
    h.at(h.c.windowEndMs+124108);assert.equal(await h.m.reconcile(settle),false);assert(!h.m.halted);
    assert.equal(h.emergencies(),0);assert(h.m.hasExposure(h.c));assert.equal(h.m.venueNet.get(h.key),100);assert.equal(h.m.capital.available(venue),available);
    const logs=h.logs.filter(s=>s.startsWith('Deferring expired position pending settlement '));
    assert.equal(logs.length,1);
    assert.deepEqual(JSON.parse(logs[0].slice(logs[0].indexOf('{'))),{venue,market:h.c.marketId,ledgerNetYes:100,expiredAgeMs:0});
    h.at(h.c.windowEndMs+300000);outcome=true;h.balance(100620000n);
    assert.equal(await h.m.reconcile(settle),true);assert(!h.m.halted);assert(!h.m.hasExposure(h.c));assert.equal(h.m.venueNet.get(h.key),0);
    assert.equal(h.m.capital.available(venue),100620000n);
  });
  test(venue+' explicitly zero expired position has a strict 600s grace deadline',async t=>{
    const h=harness(venue);t.after(()=>h.l.close());await h.fill('BID');h.positions([h.position(0)]);
    const available=h.m.capital.available(venue);h.at(h.c.windowEndMs+599999);
    assert.equal(await h.m.reconcile(),false);assert(!h.m.halted);assert.equal(h.m.capital.available(venue),available);
    h.at(h.c.windowEndMs+600000);assert.equal(await h.m.reconcile(),false);await h.m.waitEmergency();
    assert(h.m.halted);assert.equal(h.emergencies(),1);assert.match(h.m.reason!,/position discrepancy .*\(ledger=100, venue=0, lastFillAgeMs=1499000, expiredAgeMs=600000\)/);
    assert.equal(h.logs.filter(s=>s.startsWith('Deferring expired position pending settlement')).length,1);
  });
  test(venue+' active missing position just before expiration remains fail-closed',async t=>{
    const h=harness(venue);t.after(()=>h.l.close());await h.fill('BID');
    h.at(h.c.windowEndMs-1);assert.equal(await h.m.reconcile(),false);await h.m.waitEmergency();
    assert.equal(h.m.reason,'account position missing '+h.key+' (ledger=100, venue=0, lastFillAgeMs=898999)');assert(h.m.halted);
  });
  test(venue+' expired missing position with a locally active order cannot use settlement grace',async t=>{
    const h=harness(venue);t.after(()=>h.l.close());h.at(880000);await h.fill('BID','partial',200,899900);
    h.at(h.c.windowEndMs+100);let reads=0;
    assert.equal(await h.m.reconcile(async()=>{reads++;return true;}),false);await h.m.waitEmergency();
    assert(h.m.halted);assert.match(h.m.reason!,/account position missing .*expiredAgeMs=100/);
    assert.equal(reads,0);assert(h.m.hasExposure(h.c));
  });
  test(venue+' expired missing position with an exchange open order cannot settle or defer',async t=>{
    const h=harness(venue);t.after(()=>h.l.close());await h.fill('BID');
    h.transport.accounts=async()=>h.accounts().map(a=>a.venue===venue?{...a,orders:[{venue,id:'oid:first',clientId:'first',marketId:h.c.marketId,status:'RESTING',remaining:qty(100),filled:qty(0)}]}:a);
    h.at(h.c.windowEndMs+8000);let reads=0;
    assert.equal(await h.m.reconcile(async()=>{reads++;return true;}),false);await h.m.waitEmergency();
    assert(h.m.halted);assert.match(h.m.reason!,/account position missing .*expiredAgeMs=8000/);
    assert.equal(reads,0);assert(h.m.hasExposure(h.c));
  });
  test(venue+' an expired nonzero position discrepancy cannot use settlement grace',async t=>{
    const h=harness(venue);t.after(()=>h.l.close());await h.fill('BID');h.positions([h.position(200)]);
    h.at(h.c.windowEndMs+8000);assert.equal(await h.m.reconcile(),false);await h.m.waitEmergency();
    assert(h.m.halted);assert.match(h.m.reason!,/position discrepancy .*ledger=100, venue=200/);
  });
}

for(const venue of ['kalshi','polymarket-us'] as const){
  test(venue+' position mismatch pauses the market, pulls REST evidence and resumes after a delayed verified fill',async t=>{
    const h=harness(venue);t.after(()=>h.l.close());
    const resting=quote(venue,{clientId:'delayed',contract:h.c,side:'BID',price:price(3800),qty:qty(100)});
    await h.m.quote([resting],()=>true);h.at(9020);
    h.positions([h.position(100)]);
    h.transport.deferCancelConfirmation=true;
    let cancels=0,pulls=0,accountReads=0;
    h.transport.cancel=async(v,id,market)=>{assert.equal(v,venue);assert.equal(id,'oid:delayed');assert.equal(market,h.c.marketId);cancels++;};
    h.transport.accounts=async()=>{accountReads++;return h.accounts();};
    const available=h.m.capital.available(venue);
    h.transport.positionRecoveryEvidence=async(v,market,sinceMs)=>{
      assert.equal(v,venue);assert.equal(market,h.c.marketId);assert.equal(sinceMs,h.c.windowStartMs);pulls++;
      assert.equal(cancels,1);assert.equal(h.m.registry.get('delayed')!.status,'CANCEL_PENDING');
      assert.equal(h.m.capital.available(venue),available);
      await h.m.quote([quote(venue,{clientId:'blocked',contract:h.c,side:'ASK',price:price(6200),qty:qty(100)})],()=>true);
      assert.equal(h.m.registry.get('blocked'),undefined);
      h.m.onFill({venue,marketId:h.c.marketId,orderId:'oid:delayed',fillId:'delayed-fill',side:'BID',price:resting.price,qty:qty(100),fee:0n,atMs:9020,maker:true});
      return {venueQty:qty(100),recentFillCount:1};
    };
    assert.equal(await h.m.reconcile(),true);assert(!h.m.halted);assert.equal(h.emergencies(),0);assert.equal(pulls,1);assert.equal(accountReads,2);
    assert.equal(h.m.venueNet.get(h.key),100);
    assert(h.logs.some(s=>s.startsWith('position_discrepancy_retry ')&&s.includes('"ledger":0')&&s.includes('"venue_qty":100')));
    assert(h.logs.some(s=>s.startsWith('position_discrepancy_reconciled ')&&s.includes('"ledger":100')&&s.includes('"venue_qty":100')));
    await h.m.quote([quote(venue,{clientId:'resumed',contract:h.c,side:'ASK',price:price(6200),qty:qty(100)})],()=>true);
    assert(h.m.registry.get('resumed'));
  });
  test(venue+' persistent position mismatch quarantines only the affected market after exactly two forced retries',async t=>{
    const h=harness(venue);t.after(()=>h.l.close());h.positions([h.position(100)]);h.at(9020);
    let pulls=0,accountReads=0;
    h.transport.accounts=async()=>{accountReads++;return h.accounts();};
    // Even a matching targeted read cannot override the full position snapshot.
    h.transport.positionRecoveryEvidence=async()=>{pulls++;assert(!h.m.halted);return {venueQty:qty(0),recentFillCount:1};};
    assert.equal(await h.m.reconcile(),true);
    assert.equal(pulls,2);assert.equal(accountReads,4);assert(!h.m.halted);assert.equal(h.emergencies(),0);
    assert.match(h.m.defenseCooldowns.marketQuarantines[0].reason,/position discrepancy .*ledger=0, venue=100/);
    assert.equal(h.m.defenseCooldowns.marketQuarantines[0].needsReconciliation,true);
    assert(h.m.isMarketQuotePaused({contract:h.c}));
    assert(!h.m.isMarketQuotePaused({contract:contract(venue==='kalshi'?'polymarket-us':'kalshi')}));
    assert(h.logs.some(s=>s.startsWith('market_quarantined ')));
    h.positions([]);assert.equal(await h.m.reconcile(),true);assert(!h.m.halted);
    assert(h.m.isMarketQuotePaused({contract:h.c}),'do not resume the poisoned window even if positions catch up');
    const next=contract(venue,{marketId:'next',id:'next',windowStartMs:900000,windowEndMs:1800000});
    h.m.track([next]);h.at(900001);
    assert.equal(await h.m.reconcile(async()=>true,900000),true);assert(!h.m.halted);
    assert(!h.m.isMarketQuotePaused({contract:next}));assert(h.logs.some(s=>s.startsWith('market_quarantine_released ')));
    assert.equal(h.logs.filter(s=>s.startsWith('position_discrepancy_retry ')).length,2);
    assert(!h.logs.some(s=>s.startsWith('position_discrepancy_reconciled ')));
    assert.equal(h.m.venueNet.get(h.key)??0,0);
  });
  test(venue+' stale REST position clears on the next full account snapshot without a synthetic fill',async t=>{
    const h=harness(venue);t.after(()=>h.l.close());h.positions([h.position(100)]);
    let pulls=0;
    h.transport.positionRecoveryEvidence=async()=>{pulls++;h.positions([]);return {venueQty:qty(0),recentFillCount:0};};
    assert.equal(await h.m.reconcile(),true);assert(!h.m.halted);assert.equal(pulls,1);
    assert.equal(h.m.venueNet.get(h.key)??0,0);assert(h.logs.some(s=>s.startsWith('position_discrepancy_reconciled ')));
  });
  test(venue+' forced position recovery read failure remains fail-closed',async t=>{
    const h=harness(venue);t.after(()=>h.l.close());h.positions([h.position(100)]);
    h.transport.positionRecoveryEvidence=async()=>{throw new HttpError(401,'GET','/positions');};
    assert.equal(await h.m.reconcile(),false);await h.m.waitEmergency();
    assert(h.m.halted);assert.match(h.m.reason!,/401/);
  });
}
test('Kalshi position recovery evidence reads recent fills and positions on the affected ticker only',async()=>{
  const paths:string[]=[],market='KXBTC15M-test';
  const result=await positionRecoveryEvidence({request:async(method,path)=>{
    assert.equal(method,'GET');paths.push(path);
    return path.includes('/fills?')?{fills:[{fill_id:'recent-fill'}]}:{market_positions:[{ticker:market,position_fp:'1.00'}],cursor:''};
  }},{request:async()=>{throw new Error('unexpected PolyUS call');}},'kalshi',market,1234000);
  assert.deepEqual(result,{venueQty:100,recentFillCount:1});assert.equal(paths.length,2);
  assert(paths.some(p=>p.includes('/fills?')&&p.includes('ticker='+market)&&p.includes('min_ts=1234')));
  assert(paths.some(p=>p.includes('/positions?')&&p.includes('ticker='+market)));
});
