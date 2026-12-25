import {test} from "node:test";
import assert from "node:assert/strict";
import {generateKeyPairSync,verify} from "node:crypto";
import {price,qty,parsePrice,parseQty,formatQty,formatPrice,snap,notional,roundHalfEven} from "../src/core/fixed-point.js";
import {KalshiAuth} from "../src/venues/kalshi/auth.js";
import {PolyAuth} from "../src/venues/polymarket-us/auth.js";
import {KalshiBooks,parseOrderbookFp,parseKalshiFill} from "../src/venues/kalshi/market-stream.js";
import {kalshiPayload,KalshiExecutor} from "../src/venues/kalshi/executor.js";
import {polyPayload,polyMaintenance} from "../src/venues/polymarket-us/executor.js";
import {parsePolyBook} from "../src/venues/polymarket-us/market-stream.js";
import {parsePolyPosition,parsePolyFill} from "../src/venues/polymarket-us/private-stream.js";
import {polyFee} from "../src/venues/polymarket-us/fees.js";
import {kalshiFee} from "../src/venues/kalshi/fees.js";
import {assertNonCrossing} from "../src/core/types.js";
import {quote} from "./helpers.js";
test("fixed point exact conversion and conservative tick range snapping",()=>{
  assert.equal(parsePrice("0.5600"),5600);assert.equal(formatPrice(price(10)),"0.0010");assert.equal(parseQty("10.00"),1000);assert.equal(formatQty(qty(105)),"1.05");assert.throws(()=>parsePrice("0.12345"));assert.equal(notional(price(5600),qty(1000)),5_600_000n);
  const grid=[{start:price(10),end:price(1000),step:price(10)},{start:price(1000),end:price(9000),step:price(100)},{start:price(9000),end:price(9990),step:price(10)}];
  assert.equal(snap(price(1051),grid,"BID"),1000);assert.equal(snap(price(1051),grid,"ASK"),1100);assert.equal(snap(price(9084),grid,"BID"),9080);assert.equal(snap(price(9084),grid,"ASK"),9090);
});
test("Ed25519 signatures omit query and body",()=>{
 const {publicKey,privateKey}=generateKeyPairSync("ed25519");const pem=privateKey.export({format:"pem",type:"pkcs8"}).toString();
 const k=new KalshiAuth("id",pem).headers("get","/trade-api/v2/x?foo=1",123);
 const p=new PolyAuth("id",pem).headers("post","/v1/orders/batched",123);
 assert(verify(null,Buffer.from("123GET/trade-api/v2/x"),publicKey,Buffer.from(k["KALSHI-ACCESS-SIGNATURE"],"base64")));
 assert(verify(null,Buffer.from("123POST/v1/orders/batched"),publicKey,Buffer.from(p["X-PM-Signature"],"base64")));
});
test("Kalshi bids-only inversion, sequenced deltas",()=>{
 const b=parseOrderbookFp("x",{orderbook_fp:{yes_dollars:[["0.41","1.00"],["0.45","2.00"]],no_dollars:[["0.50","3.25"]]}});
 assert.equal(b.bids[0].price,4500);assert.equal(b.asks[0].price,5000);assert.equal(b.asks[0].qty,325);
 const books=new KalshiBooks();
 books.handle({type:"orderbook_snapshot",sid:1,seq:1,msg:{market_ticker:"x",yes_dollars_fp:[["0.45","2.00"]]}});
 assert.equal(books.handle({type:"orderbook_delta",sid:1,seq:2,msg:{market_ticker:"x",side:"yes",price_dollars:"0.45",delta_fp:"-2.00"}})?.bids.length,0);
 assert.throws(()=>books.handle({type:"orderbook_delta",sid:1,seq:4,msg:{market_ticker:"x",side:"yes",price_dollars:"0.45",delta_fp:"1.00"}}));
});
test("post-only GTD V2 and async V1 payloads use canonical YES price",()=>{
 const k=kalshiPayload(quote(),"group",0);assert.equal(k.post_only,true);assert.equal(k.cancel_order_on_pause,true);assert.equal(k.order_group_id,"group");assert.throws(()=>kalshiPayload(quote(),"",0));assert.equal(k.expiration_time,885);assert.equal(k.count,"5.00");assert.equal(k.price,"0.5100");
 const p=polyPayload(quote("polymarket-us",{side:"ASK"}),0);assert.equal(p.intent,"ORDER_INTENT_BUY_SHORT");assert.equal(p.price.value,"0.5100");assert.equal(p.tif,"TIME_IN_FORCE_GOOD_TILL_DATE");assert.equal(p.goodTillTime,new Date(885000).toISOString());assert.equal(p.synchronousExecution,false);assert.equal(p.participateDontInitiate,true);
 assert.throws(()=>kalshiPayload(quote(),"group",890000));assert.throws(()=>assertNonCrossing([quote(),quote("kalshi",{clientId:"2",side:"ASK",price:price(5000)})]));
});
test("Kalshi cancel always auto-routes by ticker",async()=>{
 const calls:unknown[][]=[];const ex=new KalshiExecutor(async(...a)=>{calls.push(a);return {};}, "g");
 await ex.cancel("id","m");await ex.batchCancel([{orderId:"id",marketId:"m"}]);assert.match(String(calls[0][1]),/market_ticker=m&exchange_index=-1/);assert.deepEqual(calls[1][2],{orders:[{order_id:"id",market_ticker:"m",exchange_index:-1}]});
});
test("PolyUS book and signed decimal positions",()=>{
 const b=parsePolyBook({marketSlug:"x",bids:[{px:{value:"0.44"},qty:"1.25"}],offers:[{px:{value:"0.55"},qty:"2.30"}]});
 assert.equal(b.bids[0].qty,125);assert.equal(b.asks[0].price,5500);
 assert.equal(parsePolyPosition({marketSlug:"x",netPositionDecimal:"-1.25",qtyAvailableDecimal:"0.25"}).netYes,-125);
 assert(polyMaintenance(Date.parse("2026-12-24T12:30:00Z")));assert(!polyMaintenance(Date.parse("2026-12-24T15:30:00Z")));
});
test("fees use integer arithmetic",()=>{
 assert.equal(roundHalfEven(5n,2n),2n);assert.equal(roundHalfEven(7n,2n),4n);
 assert.equal(polyFee(price(5000),qty(10000),false),1_740_000n);assert.equal(polyFee(price(5000),qty(10000),true),0n);
 assert.equal(kalshiFee(price(5000),qty(10000),70_000n),1_750_000n);
});
test("private fill fees come from execution messages, not estimates",()=>{
 const k=parseKalshiFill({type:"fill",msg:{trade_id:"f",order_id:"o",market_ticker:"m",book_side:"ask",yes_price_dollars:"0.4200",count_fp:"3.25",fee_cost:"0.000100",ts_ms:1000}});
 assert.equal(k?.fee,100n);assert.equal(k?.side,"ASK");assert.equal(k?.qty,325);
 const execution={id:"f",type:"EXECUTION_TYPE_PARTIAL_FILL",order:{id:"o",marketSlug:"m",intent:"ORDER_INTENT_BUY_SHORT"},lastShares:"0.25",lastPx:{value:"0.465",currency:"USD"},commissionNotionalCollected:{value:"-0.010000",currency:"USD"},transactTime:"2026-09-01T00:00:00Z"};
 const p=parsePolyFill({orderSubscriptionUpdate:{execution}});
 assert.equal(p?.side,"ASK");assert.equal(p?.fee,-10000n);assert.equal(p?.price,4650);
 assert.equal(parsePolyFill({orderSubscriptionUpdate:{execution:{...execution,commissionNotionalCollected:undefined}}})?.fee,0n);
});


test('Kalshi exchange group accepts whole contracts only and preserves shard routing',async()=>{
 const calls:unknown[]=[];const e=new KalshiExecutor(async(_method,_path,body)=>{calls.push(body);return {order_group_id:'g'};},'');
 for(const q of [qty(0),qty(-100),qty(150)])assert.throws(()=>e.createGroup(q,3),/whole contracts/);
 await e.createGroup(qty(300),3);assert.deepEqual(calls,[{contracts_limit_fp:'3.00',exchange_index:3}]);
});
