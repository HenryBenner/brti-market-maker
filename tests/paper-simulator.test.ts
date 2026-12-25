import {test} from 'node:test';
import assert from 'node:assert/strict';
import {DatabaseSync} from 'node:sqlite';
import {mkdtempSync,rmSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {price,qty} from '../src/core/fixed-point.js';
import type {BookSnapshot,Side,Venue} from '../src/core/types.js';
import {paperSettings} from '../src/config/paper.js';
import {getProfile} from '../src/config/profiles.js';
import {MicrostructureReplay} from '../src/sim/microstructure-replay.js';
import {PaperTransport} from '../src/sim/streaming-paper.js';
import {LiveManager} from '../src/oms/live-manager.js';
import {Ledger} from '../src/accounting/ledger.js';
import {startupConfig} from '../src/accounting/paper-breaker.js';
import {quoteContract} from '../src/strategy/cross-venue-mm.js';
import {marketKey} from '../src/strategy/interface.js';
import {contract,quote} from './helpers.js';

const book=(atMs:number,bid=4800,ask=5200,venue:Venue='kalshi',marketId='test-market',depth=100):BookSnapshot=>({venue,marketId,atMs,bids:[{price:price(bid),qty:qty(depth)}],asks:[{price:price(ask),qty:qty(depth)}]});
const update=(sim:MicrostructureReplay,b:BookSnapshot)=>sim.step({kind:'book',atMs:b.atMs,book:b});
const place=(sim:MicrostructureReplay,id:string,p=4900,side:Side='BID',size=1500)=>sim.place({id,venue:'kalshi',marketId:'test-market',side,price:price(p),remaining:qty(size)});
const print=(sim:MicrostructureReplay,atMs:number,p:number,size:number,side:Side='BID')=>sim.step({kind:'trade',atMs,venue:'kalshi',marketId:'test-market',restingSide:side,price:price(p),qty:qty(size)});

test('conservative trade-throughs share one print across prices and cap remaining order size',()=>{
  for(const side of ['BID','ASK'] as const){
    const sim=new MicrostructureReplay(75,0);update(sim,book(100));
    place(sim,'first',side==='BID'?4900:5100,side);place(sim,'second',side==='BID'?5000:5000,side);
    print(sim,101,side==='BID'?4700:5300,100,side);
    assert.equal(sim.fills.length,1);assert.equal(sim.fills[0].qty,100);assert.equal(sim.fills[0].id,'second');
    assert.equal(sim.open.find(o=>o.id==='second')!.remaining,1400);
    print(sim,102,side==='BID'?4700:5300,1500,side);
    assert.equal(sim.fills.filter(f=>f.atMs===102).reduce((s,f)=>s+f.qty,0),1500);
    assert.equal(sim.open.find(o=>o.id==='first')!.remaining,1400);
  }
  const legacy=new MicrostructureReplay(75,0,'legacy');update(legacy,book(100));place(legacy,'first');place(legacy,'second');print(legacy,101,4700,100);
  assert.equal(legacy.fills.reduce((s,f)=>s+f.qty,0),3000);
});

test('same-price FIFO consumes external queue and earlier simulated orders only once',()=>{
  const sim=new MicrostructureReplay(75,0);update(sim,book(100,4900,5200,'kalshi','test-market',100));
  place(sim,'a',4900,'BID',500);place(sim,'b',4900,'BID',500);
  print(sim,101,4900,700);assert.deepEqual(sim.fills.map(f=>[f.id,f.qty]),[['a',500],['b',100]]);
  print(sim,102,4900,100);assert.equal(sim.fills.at(-1)!.qty,100);assert.equal(sim.open[0].remaining,300);
  const mixed=new MicrostructureReplay(75,0);update(mixed,book(100,4900,5200));place(mixed,'better',5000,'BID',100);place(mixed,'at',4900,'BID',500);
  print(mixed,101,4900,250);assert.deepEqual(mixed.fills.map(f=>[f.id,f.qty]),[['better',100],['at',50]]);
});

test('post-only activation uses book at activation instant, never reclassifies active orders',()=>{
  const sim=new MicrostructureReplay();update(sim,book(100));place(sim,'pending',5000);
  update(sim,book(150,4700,5000));assert.equal(sim.open.length,0);assert.match(sim.terminal('pending')!.reason,/would cross/);assert.equal(sim.fills.length,0);
  update(sim,book(200));place(sim,'resting',5000);update(sim,book(251,4700,4900));assert.equal(sim.open.length,1);assert.equal(sim.fills.length,0);
  print(sim,252,4800,100);assert.equal(sim.fills[0].id,'resting');assert.equal(sim.fills[0].qty,100);
});

test('paper transport applies configurable latencies, logs rejection, and honors hard expiry only when enabled',async()=>{
  const settings=paperSettings('paper',{PAPER_REALISM:'standard',PAPER_PLACE_LATENCY_MS:'120',PAPER_CANCEL_LATENCY_MS:'250',PAPER_HARD_EXPIRY_CUTOFF:'true'})!;
  const l=new Ledger(':memory:'),p=new PaperTransport(500_000_000n,()=>0n,settings);let now=1000;
  const m=new LiveManager(p,l,500_000_000n,()=>now,()=>{});p.manager=m;m.bootstrap(await p.accounts());
  const q=quote('kalshi',{price:price(5000),contract:contract('kalshi',{windowEndMs:18000})});
  const frame=(b:BookSnapshot)=>{m.setBook(b);p.step({kind:'book',atMs:b.atMs,book:b});};
  frame(book(now));await m.quote([q],()=>true);assert.equal(p.sim.open[0].activeAt,1120);
  now=1120;frame(book(now,4700,5000));assert.equal(m.registry.get(q.clientId)!.status,'REJECTED');assert(!m.halted);
  now=1200;frame(book(now));const q2={...q,clientId:'cancel'};await m.quote([q2],()=>true);
  now=1319;p.step({kind:'clock',atMs:now});assert.equal(m.registry.get(q2.clientId)!.status,'PENDING');
  now=1320;p.step({kind:'clock',atMs:now});assert.equal(m.registry.get(q2.clientId)!.status,'RESTING');
  await m.quote([],()=>true);assert.equal(p.sim.open[0].cancelAt,1570);
  now=1569;p.step({kind:'clock',atMs:now});assert.equal(m.registry.get(q2.clientId)!.status,'CANCEL_PENDING');
  now=1570;p.step({kind:'clock',atMs:now});assert.equal(m.registry.get(q2.clientId)!.status,'CANCELED');
  const q3={...q,clientId:'expired'};await m.quote([q3],()=>true);now=3000;p.step({kind:'clock',atMs:now});assert.equal(m.registry.get(q3.clientId)!.status,'EXPIRED');assert(!m.halted);l.close();
  const soft=new PaperTransport(500_000_000n);update(soft.sim,book(1000));await soft.place(quote('kalshi',{contract:q.contract}));soft.sim.advance(3000);assert.equal(soft.sim.open.length,1);
});

test('paper bankroll compounds actual payout minus cost and fees, or remains fixed in legacy allocation mode',async()=>{
  for(const track of [true,false]){
    const cap=4_000_000n,l=new Ledger(':memory:'),p=new PaperTransport(cap,()=>10_000n,paperSettings('paper',{PAPER_REALISM:'standard',PAPER_TRACK_BANKROLL:String(track)})!);let now=1000;
    const m=new LiveManager(p,l,cap,()=>now,()=>{});p.manager=m;m.bootstrap(await p.accounts());
    for(const [i,side,yes] of [[0,'BID',false],[1,'ASK',false]] as const){
      const c=contract('kalshi',{id:'c'+i,marketId:'m'+i,eventId:'e'+i,windowEndMs:now+20_000}),q=quote('kalshi',{contract:c,clientId:'o'+i,side,qty:qty(100),price:price(5000)});m.track([c]);
      const b=book(now,4800,5200,'kalshi',c.marketId);m.setBook(b);p.step({kind:'book',atMs:now,book:b});await m.quote([q],()=>true);
      now+=50;p.step({kind:'trade',atMs:now,venue:c.venue,marketId:c.marketId,restingSide:side,price:q.price,qty:q.qty});assert.equal(m.registry.get(q.clientId)!.status,'FILLED');
      now=c.windowEndMs;p.step({kind:'clock',atMs:now});m.settle(c,yes);m.settle(c,yes);assert(!m.halted);
      assert.equal(m.capital.available('kalshi'),track?(i===0?1_490_000n:1_980_000n):2_000_000n);
      assert.equal(m.capital.available('polymarket-us'),2_000_000n);
    }l.close();
  }
});

test('depleted paper bankroll pauses only that venue and winning settlement grows above starting allocation',async()=>{
  const cap=2_000_000n,l=new Ledger(':memory:'),p=new PaperTransport(cap,()=>10_000n,paperSettings('paper',{PAPER_REALISM:'standard'})!);let now=1000;const messages:string[]=[];
  const m=new LiveManager(p,l,cap,()=>now,s=>messages.push(s));p.manager=m;m.bootstrap(await p.accounts());
  const k=contract('kalshi',{marketId:'k',id:'k',windowEndMs:30_000}),poly=contract('polymarket-us',{marketId:'p',id:'p',windowEndMs:30_000});
  const quotes=[quote('kalshi',{contract:k,clientId:'k',price:price(9900),qty:qty(100)}),quote('polymarket-us',{contract:poly,clientId:'p',price:price(5000),qty:qty(100)})];
  for(const q of quotes){const b=book(now,4800,9999,q.contract.venue,q.contract.marketId);m.setBook(b);p.step({kind:'book',atMs:now,book:b});}await m.quote(quotes,()=>true);
  now+=50;for(const q of quotes)p.step({kind:'trade',atMs:now,venue:q.contract.venue,marketId:q.contract.marketId,restingSide:'BID',price:q.price,qty:q.qty});
  now=30_000;p.step({kind:'clock',atMs:now});m.settle(k,false);m.settle(poly,true);
  assert.equal(m.capital.paperBankroll('kalshi'),0n);assert.equal(m.capital.available('kalshi'),0n);assert.equal(m.capital.available('polymarket-us'),1_490_000n);assert(messages.some(x=>x.includes('Paper bankroll depleted: kalshi')));
  const next=quotes.map(q=>({...q,clientId:q.clientId+'2',contract:{...q.contract,marketId:q.contract.marketId+'2',windowEndMs:60_000}}));
  for(const q of next){const b=book(now,4800,9999,q.contract.venue,q.contract.marketId);m.setBook(b);p.step({kind:'book',atMs:now,book:b});}await m.quote(next,()=>true);
  assert.equal(m.registry.active.length,1);assert.equal(m.registry.active[0].contract.venue,'polymarket-us');assert(!m.halted);l.close();
});

test('gamma wing and early-cancel controls are paper-only and preserve defaults',()=>{
  const c=contract(),now=c.windowEndMs-30_000;
  for(const probability of [.1,.9]){
    const b=book(now,Math.round(probability*10000)-200,Math.round(probability*10000)+200);
    const base={now,contracts:[c],books:new Map([[marketKey(c.venue,c.marketId),b]]),fair:new Map([[c.id,{probability,varianceSeconds:30}]]),netYes:new Map(),venueYes:new Map(),freeRatio:new Map([[c.venue,1]]),halted:false};
    assert(quoteContract(c,{...base,profile:getProfile('15m-canary',paperSettings('paper',{}))}).length>0);
    assert.equal(quoteContract(c,{...base,profile:getProfile('15m-canary',paperSettings('paper',{GAMMA_PROTECT_WINGS:'true'}))}).length,0);
    const late=c.windowEndMs-17_000;assert.equal(quoteContract(c,{...base,now:late,books:new Map([[marketKey(c.venue,c.marketId),{...b,atMs:late}]]),profile:getProfile('15m-canary',paperSettings('paper',{QUOTE_CANCEL_LEAD_MS:'3000'}))}).length,0);
  }
  assert.equal(paperSettings('live',{PAPER_FILL_MODEL:'invalid',GAMMA_PROTECT_WINGS:'true',PAPER_TRACK_BANKROLL:'false'}),undefined);
});

test('existing run_config rows migrate additively, and new effective simulator values persist',t=>{
  const dir=mkdtempSync(join(tmpdir(),'paper-simulator-')),path=join(dir,'old.db'),old=new DatabaseSync(path);
  old.exec("CREATE TABLE run_config(id INTEGER PRIMARY KEY,started_at_ms INTEGER NOT NULL,mode TEXT NOT NULL,profile TEXT NOT NULL,kalshi_k_vol_int REAL NOT NULL,kalshi_tox_buffer_int REAL NOT NULL,poly_k_vol_int REAL NOT NULL,poly_tox_buffer_int REAL NOT NULL,paper_breaker_mode TEXT NOT NULL); INSERT INTO run_config VALUES(1,100,'paper','15m-canary',100,0,100,0,'halt');");old.close();
  const ledger=new Ledger(path),db=new DatabaseSync(path);t.after(()=>{db.close();ledger.close();rmSync(dir,{recursive:true,force:true});});
  assert.equal(db.prepare('SELECT paper_fill_model FROM run_config').get()!.paper_fill_model,null);
  db.exec('DELETE FROM run_config');const settings=paperSettings('paper',{PAPER_REALISM:'standard',PAPER_FILL_MODEL:'legacy',PAPER_PLACE_LATENCY_MS:'90',PAPER_CANCEL_LATENCY_MS:'200',PAPER_TRACK_BANKROLL:'false',PAPER_HARD_EXPIRY_CUTOFF:'true',QUOTE_CANCEL_LEAD_MS:'40',GAMMA_PROTECT_WINGS:'true'})!;
  ledger.recordRunConfig(startupConfig('paper',getProfile('15m-canary',settings),'observe',200,settings));
  assert.deepEqual({...db.prepare('SELECT paper_fill_model,paper_place_latency_ms,paper_cancel_latency_ms,paper_track_bankroll,paper_hard_expiry_cutoff,quote_cancel_lead_ms,gamma_protect_wings FROM run_config').get()!},{paper_fill_model:'legacy',paper_place_latency_ms:90,paper_cancel_latency_ms:200,paper_track_bankroll:0,paper_hard_expiry_cutoff:1,quote_cancel_lead_ms:40,gamma_protect_wings:1});
});
