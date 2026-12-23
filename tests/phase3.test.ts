import {test} from "node:test";
import assert from "node:assert/strict";
import {price,qty} from "../src/core/fixed-point.js";
import {binaryVariance,reservationPrice} from "../src/risk/inventory-skew.js";
import {CapitalAllocator} from "../src/risk/capital-allocator.js";
import {OrderRegistry} from "../src/oms/order-registry.js";
import {Ledger} from "../src/accounting/ledger.js";
import {quote} from "./helpers.js";
test("bounded binary variance and position skew",()=>{
 assert(binaryVariance(.5,30)<=.25);assert.equal(reservationPrice(.5,qty(0),qty(500),.5,30),.5);
 assert(reservationPrice(.5,qty(500),qty(500),.5,30)<.5);assert(reservationPrice(.5,qty(-500),qty(500),.5,30)>.5);
});
test("capital is split, reserved, and collateral restricted",()=>{
 const a=new CapitalAllocator(6_000_000n);a.updateBalance("kalshi",5_000_000n,5_000_000n);a.updateBalance("polymarket-us",5_000_000n,5_000_000n);
 const q=quote();assert(a.reserve(q));a.fill(q.clientId,1_000_000n);a.release(q.clientId);
 a.lockReturnedCollateral("kalshi","x",3_000_000n);assert.equal(a.available("kalshi"),1_000_000n);
 assert.equal(a.available("polymarket-us"),2_000_000n);
});
test("OMS blocks self match and reconciles fill during cancellation",()=>{
 const r=new OrderRegistry(),q=quote();r.submit([q],0);r.acknowledge(q.clientId,"oid",1);assert.equal(r.get(q.clientId)?.status,"PENDING");
 r.transition(q.clientId,"RESTING",2);assert.throws(()=>r.submit([quote("kalshi",{side:"ASK",price:price(5000),clientId:"two"})],3));
 r.transition(q.clientId,"CANCEL_PENDING",3);
 const fill={venue:"kalshi" as const,marketId:q.contract.marketId,orderId:"oid",fillId:"f",side:"BID" as const,price:q.price,qty:qty(100),fee:0n,atMs:4};
 assert(r.applyFill(fill));assert(!r.applyFill(fill));assert.equal(r.get(q.clientId)?.status,"CANCEL_PENDING");assert.equal(r.get(q.clientId)?.remaining,400);
});
test("ledger persists idempotent fills and markouts in exact money units",()=>{
 const l=new Ledger(":memory:");const f={venue:"kalshi" as const,marketId:"x",orderId:"oid",fillId:"f",side:"BID" as const,price:price(4900),qty:qty(1000),fee:100n,atMs:1};
 assert(l.recordFill(f,price(5000)));assert(!l.recordFill(f,price(5000)));
 l.mark("kalshi","x",price(4800),5001,"mark");l.markout("kalshi","x",price(4800),5001);l.markout("kalshi","x",price(4700),30001);
 const s=l.summary();assert.equal(s.spread_pnl,100000n);assert.equal(s.inventory_pnl,-200000n);assert.equal(s.markout_5s,-200000n);assert.equal(s.markout_30s,-300000n);assert.equal(s.fees_pnl,-100n);
 assert(!l.circuitBreaker(0).includes("negative spread plus 30s markout"));
 assert(l.circuitBreaker(0,5_000_000n,1).includes("negative spread plus 30s markout"));l.close();
});
test("markout breaker needs 30 distinct mature fills in the rolling window",()=>{
 const l=new Ledger(":memory:"),reason="negative spread plus 30s markout";
 try{
   const f={venue:"kalshi" as const,marketId:"x",orderId:"oid",side:"BID" as const,price:price(4900),qty:qty(1000),fee:0n,atMs:1000};
   for(let i=0;i<29;i++)assert(l.recordFill({...f,fillId:String(i)},price(5000)));
   const last={...f,fillId:"29",atMs:2000};
   assert(l.recordFill(last,price(5000)));assert(!l.recordFill(last,price(5000)));
   l.markout("kalshi","x",price(4700),31000); // 29 mature fills, one pending.
   l.markout("kalshi","x",price(4700),31001); // Repeated markouts cannot increase the sample.
   const s=l.summary();assert(s.spread_pnl+s.markout_30s<0n);
   assert.equal(l.markoutSampleSize(0),29);
   assert(!l.circuitBreaker(0).includes(reason));
   l.markout("kalshi","x",price(4700),32000);
   assert.equal(l.markoutSampleSize(0),30);
   assert(l.circuitBreaker(0).includes(reason));
   assert(!l.circuitBreaker(1001).includes(reason)); // Old fills do not qualify even if marked recently.
 }finally{l.close();}
});
test("unexplained PnL breaker stays active without mature fills",()=>{
 const l=new Ledger(":memory:");
 try{
   l.addPnl("unexplained",1,"unexplained_pnl",-5_000_001n);
   assert.deepEqual(l.circuitBreaker(0),["unexplained PnL"]);
 }finally{l.close();}
});

