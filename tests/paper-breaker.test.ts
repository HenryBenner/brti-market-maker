import {test,type TestContext} from "node:test";
import assert from "node:assert/strict";
import {DatabaseSync} from "node:sqlite";
import {mkdtempSync,rmSync} from "node:fs";
import {tmpdir} from "node:os";
import {join} from "node:path";
import {Ledger} from "../src/accounting/ledger.js";
import {PaperBreaker,paperBreakerMode,startupConfig} from "../src/accounting/paper-breaker.js";
import {LiveManager,type LiveTransport} from "../src/oms/live-manager.js";
import {PaperTransport} from "../src/sim/streaming-paper.js";
import {paperSettings} from '../src/config/paper.js';
import {getProfile} from "../src/config/profiles.js";
import {price,qty} from "../src/core/fixed-point.js";
import {contract,quote} from "./helpers.js";

const cap=500_000_000n;
const accounts=(["kalshi","polymarket-us"] as const).map(venue=>({venue,total:cap/2n,free:cap/2n,positions:[],orders:[]}));
function database(t:TestContext){
  const dir=mkdtempSync(join(tmpdir(),"brti-breaker-")),path=join(dir,"paper.db"),ledger=new Ledger(path),db=new DatabaseSync(path);
  t.after(()=>{db.close();ledger.close();rmSync(dir,{recursive:true,force:true});});return {ledger,db,path};
}
test("paper observe keeps resting orders and places a new one after 30 mature adverse fills",async t=>{
  const {ledger:l,db}=database(t),p=new PaperTransport(cap,()=>0n,paperSettings('paper',{PAPER_REALISM:'standard'})!);
  let now=1000;
  const m=new LiveManager(p,l,cap,()=>now,()=>{});p.manager=m;m.bootstrap(await p.accounts());
  const k=contract("kalshi",{marketId:"k"}),poly=contract("polymarket-us",{marketId:"p"});m.track([k,poly]);
  const q=quote("kalshi",{contract:k,price:price(4900),qty:qty(5000),clientId:"resting"});
  const book={venue:k.venue,marketId:k.marketId,atMs:now,bids:[{price:price(4700),qty:qty(100)}],asks:[{price:price(5301),qty:qty(100)}]};
  m.setBook(book);p.step({kind:"book",atMs:now,book});m.setFair(k.venue,k.marketId,price(5000),now);
  await m.quote([q],()=>true);
  now=1100;p.step({kind:"clock",atMs:now});
  for(let i=0;i<30;i++){now=1200+i*100;p.step({kind:"trade",atMs:now,venue:k.venue,marketId:k.marketId,price:q.price,restingSide:"BID",qty:qty(100)});}
  now=35000;m.setFair(k.venue,k.marketId,price(4500),now);
  assert.equal(l.markoutSampleSize(0),30);assert(l.circuitBreaker(0).includes("negative spread plus 30s markout"));
  const observer=new PaperBreaker(l,paperBreakerMode("paper",{PAPER_BREAKER_MODE:"observe"}),()=>{});
  observer.evaluate(now,m.contracts,r=>m.halt(r));assert.equal(m.halted,false);
  assert.equal(m.registry.get(q.clientId)?.status,"PARTIAL");
  const other=quote("polymarket-us",{contract:poly,clientId:"new",price:price(4800)});
  const otherBook={venue:poly.venue,marketId:poly.marketId,atMs:now,bids:[{price:price(4700),qty:qty(100)}],asks:[{price:price(5300),qty:qty(100)}]};
  m.setBook(otherBook);p.step({kind:"book",atMs:now,book:otherBook});
  await m.quote([{...q,qty:qty(2000)},other],()=>!m.halted);
  assert.equal(m.registry.active.length,2);assert.equal(m.registry.get(q.clientId)?.status,"PARTIAL");
  const events=db.prepare("SELECT scope,venue,market_id,fill_count,mature_fill_count,would_halt,transition,edge_pnl FROM breaker_events ORDER BY id").all();
  assert.deepEqual(events.map(r=>r.scope),["combined","venue","market_window","window"]);
  assert(events.every(r=>r.fill_count===30&&r.mature_fill_count===30&&r.would_halt===1&&r.transition==="entered_negative"&&r.edge_pnl==="-1200000"));
  const first=db.prepare("SELECT * FROM fills ORDER BY at_ms LIMIT 1").get()!;
  assert.equal(first.order_id,"resting");assert.equal(first.window_end_ms,900000);assert.equal(first.seconds_to_expiry,898.8);
  assert.equal(first.fair,5000);assert.equal(first.fair_age_ms,200);assert.equal(first.book_bid,4700);assert.equal(first.book_ask,5301);assert.equal(first.book_mid,5000.5);
  assert.equal(first.book_age_ms,200);assert.equal(first.quote_age_ms,200);
  const attrs=db.prepare("SELECT venue,market,fill_id,bucket FROM pnl WHERE bucket IN ('spread_pnl','fees_pnl','markout_5s','markout_30s')").all();
  assert.equal(attrs.length,120);assert(attrs.every(r=>r.venue==="kalshi"&&r.market==="k"&&typeof r.fill_id==="string"));
  assert.equal(l.summary(0,{venue:"polymarket-us"}).spread_pnl,0n);assert.equal(l.summary(0,{venue:"kalshi"}).spread_pnl,300000n);
  // Every scope transition is persisted, with worsening throttled to 30 seconds.
  now+=5000;observer.evaluate(now,m.contracts,r=>m.halt(r));assert.equal(db.prepare("SELECT COUNT(*) AS n FROM breaker_events").get()!.n,4);
  l.addPnl("worse",now,"spread_pnl",-2_000_000n,{venue:"kalshi",market:"k"});
  now+=5000;observer.evaluate(now,m.contracts,r=>m.halt(r));assert.equal(db.prepare("SELECT COUNT(*) AS n FROM breaker_events").get()!.n,4);
  now=65000;observer.evaluate(now,m.contracts,r=>m.halt(r));assert.equal(db.prepare("SELECT COUNT(*) AS n FROM breaker_events WHERE transition='worsened'").get()!.n,4);
  l.addPnl("recovered",now,"spread_pnl",4_000_000n,{venue:"kalshi",market:"k"});
  now+=5000;observer.evaluate(now,m.contracts,r=>m.halt(r));assert.equal(db.prepare("SELECT COUNT(*) AS n FROM breaker_events WHERE transition='recovered'").get()!.n,4);
});
test("paper observe nonzero unexplained PnL causes immediate hard halt even below legacy thresholds",async t=>{
  const {ledger:l,db}=database(t),p=new PaperTransport(cap),m=new LiveManager(p,l,cap,()=>1000,()=>{});
  p.manager=m;m.bootstrap(await p.accounts());
  const breaker=new PaperBreaker(l,"observe",()=>{});breaker.evaluate(1000,[],r=>m.halt(r));assert(!m.halted);
  l.addPnl("unexplained",1001,"unexplained_pnl",1n);
  // Just one ms after the last scan, integrity must not wait for the observation interval.
  breaker.evaluate(1001,[],r=>m.halt(r));await m.waitEmergency();
  assert(m.halted);assert.match(m.reason!,/unexplained PnL/);
  await m.quote([quote()],()=>true);assert.equal(m.registry.active.length,0);
  assert.equal(db.prepare("SELECT unexplained_pnl FROM breaker_events WHERE transition='integrity_halt'").get()!.unexplained_pnl,"1");
});
function seedNegative(l:Ledger,c=contract(),count=30){
  for(let i=0;i<count;i++)l.recordFill({venue:c.venue,marketId:c.marketId,orderId:"o",fillId:String(i),side:"BID",price:price(4900),qty:qty(100),fee:0n,atMs:1000},price(5000),{contract:c});
  l.markout(c.venue,c.marketId,price(4500),31000);
}
test("default paper halt retains the mature-fill gate; live ignores observe and enters its cooldown",async t=>{
  const {ledger:l,db}=database(t),c=contract();
  assert.equal(paperBreakerMode("paper",{}),"halt");assert.throws(()=>paperBreakerMode("paper",{PAPER_BREAKER_MODE:"typo"}));
  assert.equal(paperBreakerMode("live",{PAPER_BREAKER_MODE:"observe"}),"halt");assert.equal(paperBreakerMode("live",{PAPER_BREAKER_MODE:"typo"}),"halt");
  assert.equal(paperBreakerMode("replay",{PAPER_BREAKER_MODE:"observe"}),"halt");
  let halted="",emergencies=0;
  const transport:LiveTransport={place:async()=>{throw Error("not expected");},cancel:async()=>{},inspect:async()=>{throw Error("not expected");},emergency:async()=>{emergencies++;},accounts:async()=>accounts};
  const m=new LiveManager(transport,l,cap,()=>40000,()=>{});m.bootstrap(accounts);
  seedNegative(l,c,29);
  const breaker=new PaperBreaker(l,"halt",()=>{});breaker.evaluate(35000,[c],r=>{halted=r;});assert.equal(halted,"");
  assert.equal(db.prepare("SELECT would_halt FROM breaker_events WHERE scope='combined'").get()!.would_halt,0);
  l.recordFill({venue:c.venue,marketId:c.marketId,orderId:"o",fillId:"30",side:"BID",price:price(4900),qty:qty(100),fee:0n,atMs:2000},price(5000),{contract:c});
  l.markout(c.venue,c.marketId,price(4500),32000);
  breaker.evaluate(40000,[c],r=>{halted=r;});assert.match(halted,/negative spread plus 30s markout/);
  assert.equal(db.prepare("SELECT would_halt FROM breaker_events WHERE scope='combined' AND transition='breaker_armed'").get()!.would_halt,1);
  const previous=process.env.PAPER_BREAKER_MODE;process.env.PAPER_BREAKER_MODE="observe";
  try{assert.equal(await m.reconcile(),false);assert(!m.halted);assert.equal(m.adverseSelectionCooldownUntil,900000);assert.equal(emergencies,0);}
  finally{if(previous===undefined)delete process.env.PAPER_BREAKER_MODE;else process.env.PAPER_BREAKER_MODE=previous;}
});
test("run config records effective startup settings exactly once",t=>{
  const {ledger:l,db}=database(t),profile={...getProfile("15m-canary"),kVolInt:{kalshi:123,"polymarket-us":234},toxBufferInt:{kalshi:10,"polymarket-us":20}};
  assert(l.recordRunConfig(startupConfig("paper",profile,"observe",1000)));assert(!l.recordRunConfig(startupConfig("paper",profile,"halt",2000)));
  const row=db.prepare("SELECT * FROM run_config").get()!;
  assert.deepEqual({...row},{id:1,started_at_ms:1000,mode:"paper",profile:"15m-canary",kalshi_k_vol_int:123,kalshi_tox_buffer_int:10,poly_k_vol_int:234,poly_tox_buffer_int:20,paper_breaker_mode:"observe",paper_fill_model:"conservative",paper_place_latency_ms:350,paper_cancel_latency_ms:350,paper_track_bankroll:1,paper_hard_expiry_cutoff:0,quote_cancel_lead_ms:0,poly_quote_cancel_lead_ms:0,gamma_protect_wings:0});
});
test("venue and 15m window losses are observed independently of profitable combined PnL",t=>{
  const {ledger:l,db}=database(t);
  const k=contract("kalshi",{marketId:"k-first"}),p=contract("polymarket-us",{marketId:"p-first"});
  const p2=contract("polymarket-us",{marketId:"p-next",windowStartMs:900000,windowEndMs:1800000});
  seedNegative(l,k);
  for(let i=0;i<30;i++)l.recordFill({venue:p2.venue,marketId:p2.marketId,orderId:"o",fillId:String(i),side:"BID",price:price(4900),qty:qty(100),fee:0n,atMs:901000},price(5000),{contract:p2});
  l.markout(p2.venue,p2.marketId,price(6000),931000);
  assert(l.summary().spread_pnl+l.summary().markout_30s>0n);
  let halted=false;
  new PaperBreaker(l,"observe",()=>{}).evaluate(950000,[k,p,p2],()=>{halted=true;});
  assert(!halted);const rows=db.prepare("SELECT scope,venue,market_id,window_end_ms,would_halt FROM breaker_events ORDER BY id").all();
  assert.deepEqual(rows.map(r=>({...r})),[
    {scope:"venue",venue:"kalshi",market_id:null,window_end_ms:null,would_halt:1},
    {scope:"market_window",venue:"kalshi",market_id:"k-first",window_end_ms:900000,would_halt:1},
    {scope:"window",venue:null,market_id:null,window_end_ms:900000,would_halt:1}
  ]);
});
test("legacy database migration preserves rows and only backfills exact fill-linked PnL",t=>{
  const dir=mkdtempSync(join(tmpdir(),"brti-legacy-")),path=join(dir,"old.db");
  const legacy=new DatabaseSync(path);legacy.exec(`
    CREATE TABLE fills(id TEXT PRIMARY KEY,at_ms INTEGER NOT NULL,venue TEXT NOT NULL,market TEXT NOT NULL,side TEXT NOT NULL,qty INTEGER NOT NULL,price INTEGER NOT NULL,fair INTEGER NOT NULL,volume TEXT NOT NULL);
    CREATE TABLE pnl(id TEXT PRIMARY KEY,at_ms INTEGER NOT NULL,bucket TEXT NOT NULL,amount TEXT NOT NULL);
    INSERT INTO fills VALUES('kalshi:f',1,'kalshi','k','BID',100,4900,5000,'490000');
    INSERT INTO pnl VALUES('kalshi:f:spread',1,'spread_pnl','10000'),('kalshi:f:markout_30s',30001,'markout_30s','-20000'),('unknown-inventory',30001,'inventory_pnl','0');
  `);legacy.close();
  const l=new Ledger(path),db=new DatabaseSync(path);t.after(()=>{db.close();l.close();rmSync(dir,{recursive:true,force:true});});
  assert.equal(l.markoutSampleSize(0,{venue:"kalshi",market:"k"}),1);
  assert.equal(l.summary(0,{venue:"kalshi"}).markout_30s,-20000n);
  const row=db.prepare("SELECT venue,market,fill_id FROM pnl WHERE id='kalshi:f:markout_30s'").get()!;
  assert.deepEqual({...row},{venue:"kalshi",market:"k",fill_id:"kalshi:f"});
  assert.equal(db.prepare("SELECT venue FROM pnl WHERE id='unknown-inventory'").get()!.venue,null);
});
