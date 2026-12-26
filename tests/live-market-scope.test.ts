import {test} from 'node:test';
import assert from 'node:assert/strict';
import {qty,price} from '../src/core/fixed-point.js';
import type {Venue} from '../src/core/types.js';
import {btc15mScope,checkLiveStartup} from '../src/venues/market-scope.js';
import {kalshiAccount,polyAccount,type AccountSnapshot,type OrderObservation} from '../src/venues/account.js';
import {createLiveTransport} from '../src/venues/live-transport.js';
import type {KalshiClient} from '../src/venues/kalshi/client.js';
import type {PolyClient} from '../src/venues/polymarket-us/client.js';
import {authoritativeShutdownOrders} from '../src/app/streaming-runtime.js';
import {LiveManager,type LiveTransport} from '../src/oms/live-manager.js';
import {Ledger} from '../src/accounting/ledger.js';
import {contract} from './helpers.js';

const venues=['kalshi','polymarket-us'] as const;
const target=(v:Venue)=>v==='kalshi'?'KXBTC15M-EXPIRED':'cpc-btc-updown-15m-2026-12-25-0315z';
const manual=(v:Venue)=>v==='kalshi'?'KXSOC-EXAMPLE':'soccer-example';
const obs=(venue:Venue,marketId=manual(venue),id='manual'):OrderObservation=>({venue,marketId,id,status:'RESTING',filled:qty(0),remaining:qty(100)});
const position=(marketId:string)=>({marketId,netYes:qty(-100),available:qty(-100)});
function flat():AccountSnapshot[]{return venues.map(venue=>({venue,total:250_000_000n,free:200_000_000n,orders:[],positions:[]}));}
function shared():AccountSnapshot[]{return flat().map(a=>({...a,orders:[obs(a.venue)],positions:[position(manual(a.venue))]}));}
const scope=btc15mScope;

test('scoped startup reports unrelated orders and positions on both venues and retains actual balances',()=>{
  const reported:unknown[]=[],accounts=checkLiveStartup(shared(),scope,(venue,ignored)=>reported.push({venue,...ignored}));
  assert.deepEqual(reported,venues.map(venue=>({venue,positions:1,orders:1})));
  assert(accounts.every(a=>!a.orders.length&&!a.positions.length&&a.free===200_000_000n));
  assert.throws(()=>checkLiveStartup(shared(),undefined,()=>{}),/flat dedicated accounts/);
});
for(const venue of venues)for(const kind of ['order','position'] as const){
  test('scoped startup rejects undiscovered/expired '+venue+' BTC 15m '+kind,()=>{
    const accounts=shared(),a=accounts.find(x=>x.venue===venue)!;
    if(kind==='order')a.orders.push(obs(venue,target(venue),'target'));else a.positions.push(position(target(venue)));
    assert.throws(()=>checkLiveStartup(accounts,scope,()=>{}),/flat dedicated accounts/);
    const l=new Ledger(':memory:'),t=transport(accounts),m=new LiveManager(t,l,500_000_000n,()=>1000,()=>{});
    try{assert.throws(()=>m.bootstrap(accounts),/flat dedicated venue accounts/);}finally{l.close();}
  });
}
function transport(accounts:AccountSnapshot[]):LiveTransport{return {marketScope:scope,accounts:async()=>accounts,place:async()=>{throw new Error('unexpected place');},cancel:async()=>{throw new Error('unexpected cancel');},inspect:async()=>{throw new Error('unexpected inspect');},emergency:async()=>{}};}
test('runtime ignores unrelated private executions, orders, positions and externally driven equity changes',async()=>{
  const accounts=shared(),t=transport(accounts),l=new Ledger(':memory:'),logs:string[]=[],m=new LiveManager(t,l,500_000_000n,()=>1000,s=>logs.push(s));m.bootstrap(accounts);
  try{
    for(const venue of venues){
      m.onOrder(obs(venue));m.onFill({venue,marketId:manual(venue),orderId:'manual',fillId:'manual-fill',side:'BID',qty:qty(100),price:price(5000),fee:0n,atMs:1000,maker:false});
    }
    // Manual sports orders and positions disappear at settlement; external equity changes.
    for(const a of accounts){a.positions=[];a.orders=[];a.total+=20_000_000n;}
    assert.equal(await m.reconcile(undefined,0),true);assert(!m.halted);assert.equal(l.summary().unexplained_pnl,0n);assert.equal(l.positions().length,0);
    assert.equal(logs.filter(s=>s.includes('Account-wide equity check unavailable')).length,2);
    assert.equal((await authoritativeShutdownOrders(t)).openOrders,0);
  }finally{l.close();}
});
for(const venue of venues)for(const kind of ['order','position'] as const){
  test('runtime still halts on unknown managed '+venue+' '+kind,async()=>{
    const accounts=shared(),t=transport(accounts),l=new Ledger(':memory:'),m=new LiveManager(t,l,500_000_000n,()=>1000,()=>{});m.bootstrap(accounts);
    try{
      const a=accounts.find(x=>x.venue===venue)!;
      if(kind==='order')a.orders.push(obs(venue,target(venue),'target'));else a.positions.push(position(target(venue)));
      assert.equal(await m.reconcile(),false);assert(m.halted);assert.match(m.reason!,kind==='order'?/external or ambiguous resting order/:/position discrepancy/);await m.waitEmergency();
    }finally{l.close();}
  });
}
test('clean venue retains independent unexplained equity breaker even when sibling has unrelated exposure',async()=>{
  const accounts=flat();accounts[1].orders.push(obs('polymarket-us'));const l=new Ledger(':memory:'),m=new LiveManager(transport(accounts),l,500_000_000n,()=>1000,()=>{});m.bootstrap(accounts);
  try{accounts[0].total+=10_000_000n;assert.equal(await m.reconcile(),false);assert.match(m.reason!,/unexplained PnL/);await m.waitEmergency();}finally{l.close();}
});
test('known order identity with unrelated market label is never ignored',async()=>{
  const accounts=flat(),l=new Ledger(':memory:'),m=new LiveManager(transport(accounts),l,500_000_000n,()=>1000,()=>{});m.bootstrap(accounts);
  try{const c=contract('kalshi',{marketId:target('kalshi')});m.track([c]);m.transport.place=async()=>'known';await m.quote([{contract:c,clientId:'cid',qty:qty(100),price:price(5000),side:'BID'}],()=>true);
    m.onOrder(obs('kalshi',manual('kalshi'),'known'));assert(m.halted);assert.match(m.reason!,/identity mismatch/);await m.waitEmergency();
  }finally{l.close();}
});

test('venue account adapters skip unrelated order/position schemas and emergency cancels only matching BTC orders, including undiscovered orphans',async()=>{
  let ko=[{order_id:'k-btc',ticker:target('kalshi'),status:'resting',fill_count_fp:'0',remaining_count_fp:'1'},{order_id:'k-sports',ticker:manual('kalshi'),status:'external-schema'}];
  let po=[{id:'p-btc',marketSlug:target('polymarket-us'),state:'ORDER_STATE_NEW',cumQuantity:0,leavesQuantity:1},{id:'p-sports',marketSlug:manual('polymarket-us'),state:'external-schema'}];
  const canceled:string[]=[];
  const k={cancelBatchSize:20,blockPlacements(){},request:async(method:string,path:string,body:any)=>{
    if(method==='DELETE'){const ids=body.orders.map((x:any)=>x.order_id as string);canceled.push(...ids);ko=ko.filter(x=>!ids.includes(x.order_id));return {orders:ids.map((order_id:string)=>({order_id}))};}
    if(path.includes('/balance'))return {balance_dollars:'200',portfolio_value_dollars:'50'};
    if(path.includes('/positions'))return {market_positions:[{ticker:manual('kalshi'),position_fp:'1.23456'}],cursor:''};
    if(path.includes('/orders?'))return {orders:ko,cursor:''};
    throw new Error('unexpected Kalshi request '+method+' '+path);
  }} as unknown as KalshiClient;
  const p={blockPlacements(){},request:async(method:string,path:string,body:any)=>{
    if(method==='POST'){assert(path.endsWith('/cancel'));const ids=body.orders.map((x:any)=>x.orderId as string);canceled.push(...ids);po=po.filter(x=>!ids.includes(x.id));return {canceledOrderIds:ids};}
    if(path.includes('/balances'))return {balances:[{currency:'USD',buyingPower:'200',currentBalance:'200',assetNotional:'50'}]};
    if(path.includes('/positions'))return {positions:[{marketMetadata:{slug:manual('polymarket-us')},netPositionDecimal:'1.23456'}],eof:true};
    if(path.includes('/orders/open'))return {orders:po};
    throw new Error('unexpected PolyUS request '+method+' '+path);
  }} as unknown as PolyClient;
  const snapshots=await Promise.all([kalshiAccount(k,scope),polyAccount(p,scope)]);
  assert(snapshots.every(a=>a.ignored?.positions===1&&a.ignored.orders===1&&a.orders.length===1&&a.positions.length===0));
  const t=await createLiveTransport(k,p,()=>true,100,()=>[],qty(100),undefined,scope);
  assert.equal((await authoritativeShutdownOrders(t)).openOrders,2);
  for(const venue of venues)await assert.rejects(async()=>t.cancel(venue,'manual',manual(venue)),/outside managed market scope/);
  await t.emergency();
  assert.deepEqual(canceled.sort(),['k-btc','p-btc']);
  assert.deepEqual(ko.map(x=>x.order_id),['k-sports']);assert.deepEqual(po.map(x=>x.id),['p-sports']);
  assert.equal((await authoritativeShutdownOrders(t)).openOrders,0);
  const after=await t.accounts();assert.equal(checkLiveStartup(after,scope,()=>{}).length,2);
});
