import {test} from 'node:test';
import assert from 'node:assert/strict';
import {Ledger} from '../src/accounting/ledger.js';
import {LiveManager,type LiveTransport} from '../src/oms/live-manager.js';
import {liveRiskConfig} from '../src/config/live-risk.js';
import {price,qty} from '../src/core/fixed-point.js';
import type {AccountSnapshot,OrderObservation} from '../src/venues/account.js';
import {contract,quote} from './helpers.js';

function harness(){
  const ledger=new Ledger(':memory:'),logs:string[]=[];
  const c=contract(),next=contract('kalshi',{id:'next',marketId:'next-market',windowStartMs:900000,windowEndMs:1800000});
  const orders=new Map<string,OrderObservation>();
  let now=1000,emergencies=0,cancels=0;
  const flat:AccountSnapshot[]=(['kalshi','polymarket-us'] as const).map(venue=>({venue,total:250000000n,free:250000000n,orders:[],positions:[]}));
  const transport:LiveTransport={
    place:async q=>{const id='oid:'+q.clientId;orders.set(id,{venue:q.contract.venue,marketId:q.contract.marketId,id,clientId:q.clientId,status:'RESTING',remaining:q.qty,filled:qty(0)});return id;},
    cancel:async(_venue,id)=>{cancels++;const o=orders.get(id)!;orders.set(id,{...o,status:'CANCELED',remaining:qty(0)});},
    inspect:async(_venue,id)=>orders.get(id)!,
    emergency:async()=>{emergencies++;},
    accounts:async()=>flat.map(a=>({...a,orders:[...orders.values()].filter(o=>o.venue===a.venue&&o.status==='RESTING'),positions:ledger.positions().filter(p=>p.venue===a.venue&&p.net!==0).map(p=>({marketId:p.market,netYes:qty(p.net),available:qty(Math.abs(p.net))})),free:a.free-50000000n,total:a.total+(a.venue==='kalshi'?ledger.netPnl():0n)}))
  };
  const m=new LiveManager(transport,ledger,500000000n,()=>now,s=>logs.push(s),liveRiskConfig(900,{}));
  m.bootstrap(flat);m.track([c]);
  const q=(clientId:string,market=c)=>quote('kalshi',{clientId,contract:market,price:price(4900),qty:qty(100)});
  async function fill(clientId:string,market=c){
    const order=q(clientId,market);await m.quote([order],()=>true);const obs=orders.get('oid:'+clientId)!;m.onOrder(obs);
    m.onFill({venue:market.venue,marketId:market.marketId,orderId:obs.id,fillId:clientId,side:'BID',price:order.price,qty:order.qty,fee:0n,atMs:now,maker:true});
    orders.set(obs.id,{...obs,status:'FILLED',filled:order.qty,remaining:qty(0)});
  }
  async function adverse(){
    m.setFair(c.venue,c.marketId,price(5000),now);
    for(let i=0;i<30;i++)await fill('fill-'+i);
    now=31000;m.setFair(c.venue,c.marketId,price(4500),now);
  }
  return {ledger,m,transport,c,next,orders,q,fill,adverse,logs,at:(ms:number)=>{now=ms;},counts:()=>({emergencies,cancels})};
}
test('negative edge cancels resting orders once and blocks direct OMS quotes until a clean next window',async t=>{
  const h=harness();t.after(()=>h.ledger.close());await h.adverse();
  const resting=h.q('resting');await h.m.quote([resting],()=>true);h.m.onOrder(h.orders.get('oid:resting')!);
  assert.equal(await h.m.reconcile(),false);assert(!h.m.halted);
  assert.equal(h.m.adverseSelectionCooldownUntil,900000);
  assert.deepEqual(h.counts(),{emergencies:0,cancels:1});
  assert.equal(h.m.registry.get('resting')!.status,'CANCELED');
  await h.m.quote([h.q('blocked')],()=>true);assert.equal(h.m.registry.get('blocked'),undefined);
  assert.equal(await h.m.reconcile(),true);assert.equal(h.logs.filter(s=>s.startsWith('Adverse selection cooldown entered')).length,1);
  const event=JSON.parse(h.logs.find(s=>s.startsWith('Adverse selection cooldown entered '))!.slice('Adverse selection cooldown entered '.length));
  assert.equal(event.spread_pnl,'300000');assert.equal(event.markout_30s,'-1500000');assert.equal(event.inventory_pnl,'-1500000');assert.equal(event.nextWindowStartMs,900000);
  h.at(900001);await h.m.reconcile();assert.equal(h.m.adverseSelectionCooldownUntil,900000,'time alone does not unlock');
  h.m.track([h.next]);assert.equal(await h.m.reconcile(),true);assert.equal(h.m.adverseSelectionCooldownUntil,undefined);
  await h.m.quote([h.q('next-order',h.next)],()=>true);assert(h.m.registry.get('next-order'));
  assert.equal(await h.m.reconcile(),true);assert.equal(h.m.adverseSelectionCooldownUntil,undefined,'old edge must not immediately re-trigger');
  assert.equal(h.logs.filter(s=>s.startsWith('Adverse selection cooldown cleared')).length,1);
});
test('cooldown requires snapshot begun after the boundary',async t=>{
  const h=harness();t.after(()=>h.ledger.close());await h.adverse();
  h.at(899000);await h.m.reconcile();h.m.track([h.next]);
  const read=h.transport.accounts;h.transport.accounts=async()=>{h.at(900001);return read();};
  assert.equal(await h.m.reconcile(),true);assert.equal(h.m.adverseSelectionCooldownUntil,900000);
  h.transport.accounts=read;
  assert.equal(await h.m.reconcile(),true);assert.equal(h.m.adverseSelectionCooldownUntil,undefined);
});
test('cooldown cannot resume with an unconfirmed cancel even after rollover',async t=>{
  const h=harness();t.after(()=>h.ledger.close());await h.adverse();
  h.at(884000);const resting=h.q('late-order');await h.m.quote([resting],()=>true);h.m.onOrder(h.orders.get('oid:late-order')!);
  h.transport.deferCancelConfirmation=true;h.transport.cancel=async()=>{};
  h.at(899000);await h.m.reconcile();assert.equal(h.m.registry.get('late-order')!.status,'CANCEL_PENDING');
  h.m.track([h.next]);h.at(900001);await h.m.reconcile();assert(!h.m.halted);assert.equal(h.m.adverseSelectionCooldownUntil,900000);
  await h.m.quote([h.q('blocked-next',h.next)],()=>true);assert.equal(h.m.registry.get('blocked-next'),undefined);
  const obs={...h.orders.get('oid:late-order')!,status:'CANCELED' as const,remaining:qty(0)};h.orders.set(obs.id,obs);h.m.onOrder(obs);
  assert.equal(await h.m.reconcile(),true);assert.equal(h.m.adverseSelectionCooldownUntil,undefined);
});
test('late prior-window markouts cannot contaminate a new edge cohort',t=>{
  const l=new Ledger(':memory:');t.after(()=>l.close());
  const old=contract(),next=contract('kalshi',{marketId:'new',windowStartMs:900000,windowEndMs:1800000});
  l.recordFill({venue:old.venue,marketId:old.marketId,orderId:'o',fillId:'old',side:'BID',price:price(9000),qty:qty(1000),fee:0n,atMs:899000},price(9000),{contract:old});
  l.markout(old.venue,old.marketId,price(0),930000);
  for(let i=0;i<30;i++)l.recordFill({venue:next.venue,marketId:next.marketId,orderId:'o',fillId:String(i),side:'BID',price:price(4900),qty:qty(100),fee:0n,atMs:901000},price(5000),{contract:next});
  l.markout(next.venue,next.marketId,price(5000),931000);
  const edge=l.adverseSelectionSnapshot(0,900000);
  assert.equal(edge.matureFillCount,30);assert.equal(edge.fillCount,30);assert.equal(edge.pnl.markout_30s,0n);assert.equal(edge.pnl.spread_pnl,300000n);
  assert(l.summary().markout_30s<0n,'diagnostic history is retained');
});
test('session cap is permanent, includes previous windows and fees, and ignores markouts',async t=>{
  const h=harness();t.after(()=>h.ledger.close());await h.adverse();await h.m.reconcile();
  h.at(900001);h.m.track([h.next]);await h.m.reconcile();assert(!h.m.halted);assert.equal(h.m.adverseSelectionCooldownUntil,undefined);
  h.ledger.addPnl('diagnostic',900001,'markout_30s',-100000000n);h.m.checkSessionLoss();assert(!h.m.halted);
  const resting=h.q('next-resting',h.next);await h.m.quote([resting],()=>true);h.m.onOrder(h.orders.get('oid:next-resting')!);
  h.ledger.addPnl('further-loss',900002,'inventory_pnl',-8700000n);h.ledger.addPnl('fee',900002,'fees_pnl',-100000n);
  assert.equal(h.m.sessionPnlMicros,-10000000n);
  h.m.checkSessionLoss();await h.m.waitEmergency();assert(h.m.halted);assert.match(h.m.reason!,/session max loss cap exceeded/);assert.equal(h.counts().emergencies,1);assert.equal(h.m.registry.active.length,0);
  h.at(1800001);h.m.track([contract('kalshi',{id:'later',marketId:'later',windowStartMs:1800000,windowEndMs:2700000})]);
  assert.equal(await h.m.reconcile(),false);assert(h.m.halted);assert.match(h.m.reason!,/session max loss cap exceeded/);
});
test('account mismatch during cooldown halts permanently; subsequent failed reconciliations stay quiet',async t=>{
  const h=harness();t.after(()=>h.ledger.close());await h.adverse();await h.m.reconcile();
  const read=h.transport.accounts;h.transport.accounts=async()=>{const xs=await read();xs[0].positions=[];return xs;};
  h.at(1500000);h.m.track([h.next]);assert.equal(await h.m.reconcile(),false);await h.m.waitEmergency();assert(h.m.halted);assert.match(h.m.reason!,/account position missing/);
  for(let i=0;i<3;i++)assert.equal(await h.m.reconcile(),false);
  assert.equal(h.logs.filter(s=>s.startsWith('Account reconciliation failed')).length,1);
  assert.equal(h.logs.filter(s=>s.startsWith('HALTED:')).length,1);
  h.transport.accounts=read;assert.equal(await h.m.reconcile(),false);assert.equal(h.m.adverseSelectionCooldownUntil,900000);assert(h.m.halted);
});
test('session loss configuration is positive exact USD and ledger net survives deduplication and rollback',t=>{
  assert.deepEqual(liveRiskConfig(900,{}),{windowMs:900000,sessionMaxLossMicros:10000000n});
  assert.equal(liveRiskConfig(900,{SESSION_MAX_LOSS_DOLLARS:'2.50'}).sessionMaxLossMicros,2500000n);
  for(const value of ['','0','-1','NaN','0.0000001'])assert.throws(()=>liveRiskConfig(900,{SESSION_MAX_LOSS_DOLLARS:value}),/SESSION_MAX_LOSS_DOLLARS/);
  const l=new Ledger(':memory:');t.after(()=>l.close());
  l.addPnl('spread',1,'spread_pnl',100n);l.addPnl('spread',1,'spread_pnl',100n);
  l.addPnl('markout',1,'markout_30s',-10000n);
  assert.throws(()=>l.transaction(()=>{l.addPnl('fee',1,'fees_pnl',-10n);throw Error('rollback');}),/rollback/);
  assert.equal(l.netPnl(),100n);assert.equal(l.summary().fees_pnl,0n);
});
