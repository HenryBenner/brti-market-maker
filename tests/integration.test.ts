import {test} from "node:test";
import assert from "node:assert/strict";
import {kalshiTrade,polyTrade,PaperEngine} from "../src/app/orchestrator.js";
import {price,qty} from "../src/core/fixed-point.js";
import {getProfile} from "../src/config/profiles.js";
import {Ledger} from "../src/accounting/ledger.js";
import {contract} from "./helpers.js";
import {KalshiClient} from "../src/venues/kalshi/client.js";
import {KalshiAuth} from "../src/venues/kalshi/auth.js";
import {PolyClient} from "../src/venues/polymarket-us/client.js";
import {generateKeyPairSync} from "node:crypto";
test("venue adapters reject writes by default",async()=>{
 const {privateKey}=generateKeyPairSync("ed25519");const pem=privateKey.export({format:"pem",type:"pkcs8"}).toString();const noFetch=async()=>{throw new Error("unexpected fetch");};
 const k=new KalshiClient(new KalshiAuth("id",pem),undefined,noFetch);
 await assert.rejects(k.request("POST","/trade-api/v2/portfolio/events/orders",{}),/disabled/);
 const p=new PolyClient("id",pem,noFetch);await assert.rejects(p.request("POST","/v1/orders/batched",{}),/disabled/);
});
test("public trade normalization uses the resting YES-book side",()=>{
 assert.deepEqual(kalshiTrade({type:"trade",msg:{market_ticker:"m",taker_book_side:"ask",yes_price_dollars:"0.5000",count_fp:"5.00"}},10),{kind:"trade",atMs:10,venue:"kalshi",marketId:"m",restingSide:"BID",price:5000,qty:500});
 const p=polyTrade({trade:{marketSlug:"p",maker:{intent:"ORDER_INTENT_BUY_SHORT"},price:{value:"0.51"},quantity:{value:"2.5"}}},10);assert.equal(p?.kind==="trade"&&p.restingSide,"ASK");
});
test("paper runner warms up and generates paired quotes only with fresh feeds",async()=>{
 const l=new Ledger(":memory:"),k=contract("kalshi",{marketId:"k",windowEndMs:900_000,strike:"100"}),p=contract("polymarket-us",{marketId:"p",windowEndMs:900_000,strike:"100"});
 const paper=new PaperEngine(getProfile("15m-canary"),[k,p],l);
 for(let i=1;i<=25;i++){
   const now=i*1000,spot=100+Math.sin(i)*.03;
   await paper.step({kind:"brti",atMs:now,tick:{atMs:now,receivedMs:now,value:spot,hz:1}});
   await paper.step({kind:"brti",atMs:now,tick:{atMs:now,receivedMs:now,value:spot,hz:5}});
   for(const source of ["coinbase","kraken","binance"] as const)await paper.step({kind:"spot",atMs:now,tick:{source,atMs:now,bid:99.99,ask:100.01,bidQty:1,askQty:1,signedFlow:0,depleted:false}});
   for(const c of [k,p])await paper.step({kind:"book",atMs:now,book:{venue:c.venue,marketId:c.marketId,atMs:now,bids:[{price:price(4700),qty:qty(100)}],asks:[{price:price(5300),qty:qty(100)}]}});
 }
 assert(paper.report().quotes>0);assert.equal(paper.report().fills,0);
 await paper.step({kind:"disconnect",atMs:26000,reason:"test disconnect"});assert.equal(paper.report().halted,true);l.close();
});

