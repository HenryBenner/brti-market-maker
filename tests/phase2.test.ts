import {test} from "node:test";
import assert from "node:assert/strict";
import {remainingVarianceSeconds,digitalFair,rangeFair,studentTCdf} from "../src/pricing/twap-digital-model.js";
import {parseBrti} from "../src/pricing/brti-oracle-feed.js";
import {ToxicityGuard} from "../src/risk/toxicity-guard.js";
import {MicrostructureReplay} from "../src/sim/microstructure-replay.js";
import {price,qty} from "../src/core/fixed-point.js";
import type {BookSnapshot} from "../src/core/types.js";
test("exact discrete variance collapse and t CDF",()=>{
 assert(Math.abs(remainingVarianceSeconds(60)-20.50277777777778)<1e-12);assert.equal(remainingVarianceSeconds(1,59),1/3600);assert.equal(remainingVarianceSeconds(0,60),0);
 assert(Math.abs(studentTCdf(2.5705818366,5)-0.975)<1e-8);assert.equal(studentTCdf(0,5),0.5);assert(Math.abs(studentTCdf(-2,5)-(1-studentTCdf(2,5)))<1e-14);
 const input={strike:100,spot:100,sigma1s:0.001,tau:30,printed:30,realizedAverage:100};
 assert.equal(digitalFair(input).fair,0.5);assert(rangeFair(input,101)>0);assert.equal(digitalFair({...input,tau:0,printed:60,realizedAverage:100}).fair,1);
 assert.throws(()=>digitalFair({...input,printed:undefined}));
});
test("aligned BRTI window parsed separately from trailing average",()=>{
 const t=parseBrti({type:"cfbenchmarks_value",msg:{index_id:"BRTI",data:JSON.stringify({time:1000,value:"101.0"}),avg_60s_data:{value:"99.5"},last_60s_windowed_average_15min:{value:"100.5",window_size:2,window_start_ts_ms:0,window_end_ts_exclusive:1000}}});
 assert.equal(t?.aligned?.average,100.5);assert.equal(t?.trailingAverage,99.5);
});
test("toxic flow cancels exposed side and deadman triggers both venues",async()=>{
 const calls:string[]=[];const target={cancelSide:async(s:string)=>{calls.push(s);},cancelAll:async()=>{calls.push("all");},triggerGroup:async()=>{calls.push("group");}};
 const guard=new ToxicityGuard([target,target],{gammaPauseSeconds:60,maxFeedAgeMs:1500,halfSpread:.01});
 guard.inspect(0,.5,120,0,false);guard.inspect(300,.52,120,0,false);await new Promise(r=>setImmediate(r));assert.deepEqual(calls,["ASK","ASK"]);
 guard.watchdog(2000,["brti"]);await new Promise(r=>setImmediate(r));assert.deepEqual(calls.slice(2),["all","group","all","group"]);
});
test("FIFO replay only fills from trades, with cancellation latency",()=>{
 const sim=new MicrostructureReplay(75,0);
 const book:BookSnapshot={venue:"kalshi",marketId:"x",atMs:0,bids:[{price:price(5000),qty:qty(1000)}],asks:[{price:price(5200),qty:qty(500)}]};
 sim.step({kind:"book",atMs:0,book});sim.place({id:"a",venue:"kalshi",marketId:"x",side:"BID",price:price(5000),remaining:qty(500)});
 sim.step({kind:"book",atMs:1,book:{...book,bids:[]}});assert.equal(sim.fills.length,0);
 sim.cancel("a");sim.step({kind:"trade",atMs:30,venue:"kalshi",marketId:"x",restingSide:"BID",price:price(5000),qty:qty(1200)});
 assert.equal(sim.fills[0].qty,200);sim.step({kind:"trade",atMs:80,venue:"kalshi",marketId:"x",restingSide:"BID",price:price(5000),qty:qty(500)});assert.equal(sim.fills.length,1);
});


