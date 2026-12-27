import {test,type TestContext} from 'node:test';
import assert from 'node:assert/strict';
import {mkdtempSync,rmSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {DatabaseSync} from 'node:sqlite';
import {Ledger} from '../src/accounting/ledger.js';
import {LiveManager,type LiveTransport} from '../src/oms/live-manager.js';
import {strategySettings,quoteTtlMs,gammaPaused} from '../src/config/strategy.js';
import {getProfile} from '../src/config/profiles.js';
import {quoteContract} from '../src/strategy/cross-venue-mm.js';
import {QuoteMotion,spotMicroprice} from '../src/risk/quote-controls.js';
import {price,qty} from '../src/core/fixed-point.js';
import type {Quote,Side,Venue} from '../src/core/types.js';
import {btc15mScope} from '../src/venues/market-scope.js';
import {marketKey} from '../src/strategy/interface.js';
import {contract,quote} from './helpers.js';

const venues=['kalshi','polymarket-us'] as const;
const cap=500_000_000n,flat=venues.map(venue=>({venue,total:cap/2n,free:cap/2n,orders:[],positions:[]}));
function harness(t:TestContext,env:NodeJS.ProcessEnv={},opts:{paper?:boolean;pending?:string}={}){
  const dir=mkdtempSync(join(tmpdir(),'brti-phase1-')),path=join(dir,'test.db'),ledger=new Ledger(path);
  const contracts=[contract('kalshi',{marketId:'KXBTC15M-TEST'}),contract('polymarket-us',{marketId:'cpc-btc-updown-15m-2026-12-26-0000z'})];
  const settings=strategySettings({MAX_QUOTE_AGE_MS:'5000',...env}),sent:Quote[]=[],cancels:{venue:Venue;id:string;market:string}[]=[],logs:string[]=[];
  let now=1000,ack:(id:string)=>void=()=>assert.fail('no pending create');
  const transport:LiveTransport={marketScope:btc15mScope,deferCancelConfirmation:true,place:q=>{sent.push(q);return q.clientId===opts.pending?new Promise<string>(r=>{ack=r;}):Promise.resolve(q.clientId);},cancel:async(venue,id,market)=>{cancels.push({venue,id,market});},inspect:async()=>assert.fail('unexpected REST inspection'),emergency:async()=>{},accounts:async()=>flat,...(opts.paper?{paperTrackBankroll:false}:{})};
  const manager=new LiveManager(transport,ledger,cap,()=>now,s=>logs.push(s));manager.configureQuoteControls(settings,1500);manager.bootstrap(flat);manager.track(contracts);
  const find=(v:Venue)=>contracts.find(c=>c.venue===v)!;
  const book=(v:Venue,mid=5000)=>manager.setBook({venue:v,marketId:find(v).marketId,atMs:now,bids:[{price:price(mid-200),qty:qty(100)}],asks:[{price:price(mid+200),qty:qty(100)}]});
  const time=(n:number)=>{now=n;for(const v of venues)book(v);};time(now);
  const q=(venue:Venue,side:Side,id:string):Quote=>quote(venue,{contract:find(venue),side,clientId:id,price:price(side==='ASK'?5100:4900),qty:qty(100)});
  const fill=(o:Quote,id='fill')=>manager.onFill({venue:o.contract.venue,marketId:o.contract.marketId,orderId:o.clientId,fillId:id,side:o.side,price:o.price,qty:o.qty,fee:0n,atMs:now,localRecvTsMs:now,maker:true});
  const confirm=(o:Quote)=>manager.onOrder({venue:o.contract.venue,marketId:o.contract.marketId,id:o.clientId,clientId:o.clientId,status:'CANCELED',filled:qty(0),remaining:qty(0)});
  const rest=(o:Quote)=>manager.onOrder({venue:o.contract.venue,marketId:o.contract.marketId,id:o.clientId,clientId:o.clientId,status:'RESTING',filled:qty(0),remaining:o.qty});
  const quoteMany=(...qs:Quote[])=>manager.quote(qs,()=>true);
  const events=(kind:string)=>{const db=new DatabaseSync(path,{readOnly:true});try{return db.prepare('SELECT payload FROM events WHERE kind=?').all(kind).map(r=>JSON.parse(String(r.payload)));}finally{db.close();}};
  t.after(()=>{ledger.close();rmSync(dir,{recursive:true,force:true});});
  return {manager,settings,contracts,q,fill,confirm,rest,quoteMany,time,book,sent,cancels,logs,events,ack:(id:string)=>ack(id)};
}

for(const [venue,side] of [['kalshi','ASK'],['polymarket-us','BID']] as const)test(venue+' '+side+' fill pulls only the opposite venue same side and blocks exactly the cooldown',async t=>{
  const h=harness(t),peer=venue==='kalshi'?'polymarket-us':'kalshi',opposite=side==='ASK'?'BID':'ASK';
  const a=h.q(venue,side,'trigger'),b=h.q(peer,side,'pull'),keep=h.q(peer,opposite,'keep');
  await h.quoteMany(a,b,keep);assert.equal(h.sent.length,3);for(const q of [a,b,keep])h.rest(q);
  h.manager.onFill({venue,marketId:'manual-sports',orderId:'unrelated',fillId:'unrelated',side,price:price(5000),qty:qty(100),fee:0n,atMs:1000});assert.equal(h.cancels.length,0);
  h.time(1100);h.fill(a);
  assert.deepEqual(h.cancels,[{venue:peer,id:b.clientId,market:b.contract.marketId}]); // synchronous dispatch
  assert.equal(h.manager.registry.get(b.clientId)!.status,'CANCEL_PENDING');assert.equal(h.manager.registry.get(keep.clientId)!.status,'RESTING');
  h.fill(a); // duplicate private execution must not extend or repeat the event.
  const es=h.events('cross_venue_fill_pull');assert.equal(es.length,1);assert.equal(es[0].triggerVenue,venue);assert.equal(es[0].targetVenue,peer);assert.equal(es[0].side,side);assert.equal(es[0].fillId,'fill');assert.equal(es[0].cooldownUntilMs,1850);
  h.confirm(b);const next=h.q(peer,side,'next');h.time(1849);await h.quoteMany(next,keep);assert.equal(h.sent.length,3);assert.equal(h.cancels.length,1);
  h.time(1850);await h.quoteMany(next,keep);assert.equal(h.sent.at(-1)?.clientId,'next');assert.equal(h.cancels.length,1);assert(!h.manager.halted);
});

test('same-side fill invalidates an in-flight create even if its WS order ID arrives after the cooldown',async t=>{
  const h=harness(t,{},{pending:'pending'}),a=h.q('kalshi','ASK','trigger'),b=h.q('polymarket-us','ASK','pending');
  const placing=h.quoteMany(a,b);await new Promise<void>(r=>setImmediate(r));assert.equal(h.sent.length,2);
  h.time(1100);h.fill(a);assert.equal(h.cancels.length,0);h.time(1900);
  h.manager.onOrder({venue:b.contract.venue,id:b.clientId,clientId:b.clientId,marketId:b.contract.marketId,status:'RESTING',filled:qty(0),remaining:b.qty});
  assert.equal(h.cancels.length,1);assert.equal(h.manager.registry.get(b.clientId)!.status,'CANCEL_PENDING');
  h.ack(b.clientId);await placing;assert.equal(h.cancels.length,1);assert(!h.manager.halted);
});

test('fill received before source HTTP acknowledgement pulls immediately and does not restart cooldown on replay',async t=>{
  const h=harness(t,{},{pending:'trigger'}),a=h.q('kalshi','ASK','trigger'),b=h.q('polymarket-us','ASK','peer');
  const placing=h.quoteMany(a,b);await new Promise<void>(r=>setImmediate(r));h.rest(b);
  h.time(1100);h.fill(a);assert.equal(h.cancels[0]?.id,'peer');assert.equal(h.events('cross_venue_fill_pull').length,1);
  h.time(1300);h.ack(a.clientId);await placing;
  assert.equal(h.events('cross_venue_fill_pull').length,1);assert.equal(h.manager.defenseCooldowns.crossVenueFillUntilMs['polymarket-us:ASK'],1850);assert(!h.manager.halted);
});

test('unrelated manual fill and disabled/live-only pull leave sibling quotes intact',async t=>{
  for(const opts of [{paper:true},{paper:false}] as const){
    const h=harness(t,opts.paper?{}:{CROSS_VENUE_FILL_PULL_MS:'0'},opts);
    const a=h.q('kalshi','ASK','trigger'),b=h.q('polymarket-us','ASK','resting');await h.quoteMany(a,b);
    h.manager.onFill({venue:'kalshi',marketId:'KXSOC-MANUAL',orderId:'manual',fillId:'manual',side:'ASK',price:price(5000),qty:qty(100),fee:0n,atMs:1000});
    h.fill(a);assert.equal(h.cancels.length,0);assert.equal(h.events('cross_venue_fill_pull').length,0);assert(!h.manager.halted);
  }
});

test('calm quote preserves queue beyond 750ms, expires at the soft TTL, and hard ceiling still wins',async t=>{
  const h=harness(t,{MAX_QUOTE_AGE_MS:'3000',SOFT_QUOTE_TTL_MS:'2500'}),q=h.q('kalshi','BID','rest');
  await h.quoteMany(q);h.rest(q);
  for(const now of [1750,2200,3499]){h.time(now);await h.manager.cancelStaleQuotes();await h.quoteMany({...q,clientId:'desired-'+now});assert.equal(h.cancels.length,0);assert.equal(h.sent.length,1);}
  h.time(3500);await h.manager.cancelStaleQuotes();assert.equal(h.cancels.length,1);
  assert.equal(quoteTtlMs(strategySettings({MAX_QUOTE_AGE_MS:'750',SOFT_QUOTE_TTL_MS:'2500'})),750);
  assert.equal(quoteTtlMs(strategySettings({MAX_QUOTE_AGE_MS:'900',SOFT_QUOTE_TTL_MS:'0'})),900);
  assert.equal(strategySettings({MAX_QUOTE_AGE_MS:'900'}).softQuoteTtlMs,900);
});

test('adverse cross-venue midpoint still cancels immediately within a longer calm TTL',async t=>{
  const h=harness(t,{MAX_QUOTE_AGE_MS:'3000',SOFT_QUOTE_TTL_MS:'2500'}),q=h.q('kalshi','BID','rest');await h.quoteMany(q);
  h.time(1800);h.book('polymarket-us',4800);const pull=h.manager.cancelStaleQuotes();assert.equal(h.cancels.length,1);await pull;assert(!h.manager.halted);
});

test('2 bps spot jump blocks fresh creates for 200ms but cancels adverse quotes immediately',async t=>{
  const h=harness(t),bid=h.q('kalshi','BID','bid'),ask=h.q('kalshi','ASK','ask');h.manager.observeUnderlying('brti-5',100000);await h.quoteMany(bid,ask);
  h.time(1050);h.manager.observeUnderlying('brti-5',100010);assert.equal(h.manager.defenseCooldowns.postMoveUntilMs,undefined);
  h.time(1100);h.manager.observeUnderlying('brti-5',100020);assert.equal(h.manager.defenseCooldowns.postMoveUntilMs,1300);
  const pull=h.manager.cancelStaleQuotes();assert.deepEqual(h.cancels.map(c=>c.id),['ask']);await pull;h.confirm(ask);
  const next=h.q('polymarket-us','BID','fresh');h.time(1299);h.manager.observeUnderlying('brti-5',100020);await h.quoteMany(bid,next);assert.equal(h.sent.length,2);assert.equal(h.cancels.length,1);
  h.time(1300);await h.quoteMany(bid,next);assert.equal(h.sent.at(-1)?.clientId,'fresh');assert(!h.manager.halted);
});

test('post-move detection neither bridges sources or old ticks nor triggers when disabled',()=>{
  const m=new QuoteMotion(strategySettings({POST_MOVE_WINDOW_MS:'500'}));m.spot('a',100000,1000);m.spot('b',100100,1100);m.spot('a',100030,1501);assert(!m.postMoveBlocked(1501));
  const off=new QuoteMotion(strategySettings({POST_MOVE_BPS:'0'}));off.spot('a',100000,1000);off.spot('a',100100,1100);assert(!off.postMoveBlocked(1100));
  assert.equal(spotMicroprice({bid:99,ask:101,bidQty:3,askQty:1}),100.5);
});

test('gamma guard uses strict configured probability band and keeps legacy policy when disabled',()=>{
  const c=contract(),profile={...getProfile('15m-canary'),strategy:strategySettings({})};
  const wanted=(tau:number,probability:number,p=profile)=>{const now=c.windowEndMs-tau*1000;return quoteContract(c,{now,profile:p,contracts:[c],books:new Map([[marketKey(c.venue,c.marketId),{venue:c.venue,marketId:c.marketId,atMs:now,bids:[{price:price(4800),qty:qty(100)}],asks:[{price:price(5200),qty:qty(100)}]}]]),fair:new Map([[c.id,{probability,varianceSeconds:tau}]]),netYes:new Map(),venueYes:new Map(),freeRatio:new Map([[c.venue,1]]),halted:false});};
  assert.equal(wanted(30,.5).length,0);assert.equal(wanted(45,.5).length,0);assert.equal(wanted(30,.05).length,2);assert.equal(wanted(30,.25).length,2);assert.equal(wanted(30,.75).length,2);assert.equal(wanted(120,.5).length,2);assert.equal(wanted(50,.5).length,2);
  assert.equal(wanted(10,.05).length,0);assert.equal(wanted(50,.5,{...profile,strategy:strategySettings({EXPIRY_PAUSE_SECONDS:'0'})}).length,0);
  assert(gammaPaused({...profile,gammaProtectWings:true},30,.05));assert.throws(()=>strategySettings({EXPIRY_PAUSE_MIN_PROB:'.8'}));
});

test('gamma transition pulls both resting sides and blocks stale desired creates until outside the band',async t=>{
  const h=harness(t),bid=h.q('kalshi','BID','bid'),ask=h.q('kalshi','ASK','ask');h.time(bid.contract.windowEndMs-30000);
  h.manager.observeExpiryRisk(bid.contract,.05);await h.quoteMany(bid,ask);assert.equal(h.sent.length,2);
  h.manager.observeExpiryRisk(bid.contract,.5);assert.deepEqual(h.cancels.map(c=>c.id).sort(),['ask','bid']);h.confirm(bid);h.confirm(ask);
  const next=h.q('kalshi','BID','next');await h.quoteMany(next);assert.equal(h.sent.length,2);h.manager.observeExpiryRisk(bid.contract,.05);await h.quoteMany(next);assert.equal(h.sent.length,3);assert(!h.manager.halted);
});
