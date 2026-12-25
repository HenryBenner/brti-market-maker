import {test} from "node:test";
import assert from "node:assert/strict";
import {PolyAuth} from "../src/venues/polymarket-us/auth.js";
import {openPolyMarketStream,polyTrade} from "../src/venues/polymarket-us/market-stream.js";
import type {ReplayEvent} from "../src/sim/microstructure-replay.js";

const slug="btc-15m-test";
class FakeSocket extends EventTarget{
  sent:string[]=[];closed=0;
  send(data:string){this.sent.push(data);}
  close(){this.closed++;this.dispatchEvent(new Event("close"));}
  frame(data:unknown){this.dispatchEvent(new MessageEvent("message",{data:JSON.stringify(data)}));}
}
const book=(marketSlug=slug)=>({marketSlug,bids:[{px:{value:"0.49"},qty:"10"}],offers:[{px:{value:"0.51"},qty:"10"}]});
const trade=(marketSlug=slug)=>({marketSlug,maker:{intent:"ORDER_INTENT_BUY_LONG"},price:{value:"0.50"},quantity:{value:"2.5"}});
// Actual read-only public trade capture from the 2026-12-23 02:45 UTC BTC market.
const captured={requestId:"capture",subscriptionType:"SUBSCRIPTION_TYPE_TRADE",trade:{marketSlug:"cpc-btc-updown-15m-2026-12-23-0245z",price:{value:"0.8700",currency:"USD"},quantity:{value:"8.3800",currency:"USD"},tradeTime:"2026-12-23T02:46:30.504248969Z",maker:{side:"ORDER_SIDE_BUY",intent:"ORDER_INTENT_UNDEFINED",outcomeSide:"OUTCOME_SIDE_UNSPECIFIED",action:"ORDER_ACTION_UNSPECIFIED"},taker:{side:"ORDER_SIDE_SELL",intent:"ORDER_INTENT_BUY_SHORT",outcomeSide:"OUTCOME_SIDE_NO",action:"ORDER_ACTION_BUY"},id:"EG6GRTT0172Y",state:"TRADE_STATE_NEW"}};
test("actual PolyUS BTC print with ORDER_INTENT_UNDEFINED uses maker.side",()=>{
  assert.deepEqual(polyTrade(captured,100),{kind:"trade",atMs:100,venue:"polymarket-us",marketId:captured.trade.marketSlug,restingSide:"BID",price:8700,qty:838});
});
test("PolyUS falls back to maker side only for missing or placeholder intents",()=>{
  for(const intent of [undefined,"ORDER_INTENT_UNDEFINED","ORDER_INTENT_UNSPECIFIED","ORDER_INTENT_INVALID"]){
    for(const [side,expected] of [["ORDER_SIDE_BUY","BID"],["ORDER_SIDE_SELL","ASK"]] as const){
      const raw={trade:{...trade(),maker:{intent,side}}};
      assert.equal(polyTrade(raw,100)?.restingSide,expected);
    }
  }
  assert.equal(polyTrade({trade:{...trade(),maker:{intent:"ORDER_INTENT_BUY_SHORT",side:"ORDER_SIDE_BUY"}}},100)?.restingSide,"ASK");
  assert.throws(()=>polyTrade({trade:{...trade(),maker:{intent:"UNKNOWN",side:"ORDER_SIDE_BUY"}}},100),/maker.intent=UNKNOWN/);
  assert.throws(()=>polyTrade({trade:{...trade(),maker:{intent:"ORDER_INTENT_UNDEFINED",side:"UNKNOWN"}}},100),/maker.side=UNKNOWN/);
});
function connect(onEvent?:(event:ReplayEvent)=>void){
  const ws=new FakeSocket(),events:ReplayEvent[]=[],reasons:string[]=[],kinds:(string|undefined)[]=[];
  const auth=new PolyAuth("test-key",Buffer.alloc(32).toString("base64"));
  openPolyMarketStream(auth,[slug],(_frame,event)=>{events.push(event);onEvent?.(event);},(reason,kind)=>{reasons.push(reason);kinds.push(kind);},()=>{},()=>ws as unknown as WebSocket);
  ws.dispatchEvent(new Event("open"));
  return {ws,events,reasons,kinds};
}
test("PolyUS filters unsubscribed books and trades before parsing",()=>{
  const {ws,events,reasons}=connect();
  assert.equal(ws.sent.length,2);
  for(const message of ws.sent)assert.deepEqual(JSON.parse(message).subscribe.marketSlugs,[slug]);
  ws.frame({marketData:{marketSlug:"sports",bids:"invalid"}});
  ws.frame({trade:{marketSlug:"crossd-other",maker:null}});
  ws.frame({trade:trade("btc-5m-test")});
  ws.frame({marketData:book(),trade:{marketSlug:"sports",maker:null}});
  ws.frame({trade:trade()});
  assert.deepEqual(events.map(e=>e.kind),["book","trade"]);
  assert.equal(events[0].kind==="book"&&events[0].book.marketId,slug);
  assert.equal(events[1].kind==="trade"&&events[1].marketId,slug);
  assert.deepEqual(reasons,[]);assert.equal(ws.closed,0);
});
test("malformed subscribed prints are throttled and isolated from valid market data",t=>{
  const {ws,events,reasons}=connect();
  const logs=t.mock.method(console,"log",()=>{});
  ws.frame({trade:{...trade(),maker:null}});
  ws.frame({trade:{...trade(),quantity:{value:"-1"}}});
  ws.frame({trade:{...trade(),maker:{intent:"unknown"}}});
  ws.frame({trade:{maker:null}});
  ws.frame({marketData:book()});
  ws.frame({trade:{...trade(),quantity:2.5}});
  assert.deepEqual(events.map(e=>e.kind),["book","trade"]);
  assert.equal(events[1].kind==="trade"&&events[1].qty,250);
  assert.equal(logs.mock.calls.filter(c=>String(c.arguments[0]).includes("PolyUS malformed trade ignored")).length,1);
  assert.match(String(logs.mock.calls[0].arguments[1]),/expected object/);
  assert.deepEqual(reasons,[]);assert.equal(ws.closed,0);
});
test("subscribed book errors disconnect once with the actual parse failure",()=>{
  const {ws,events,reasons}=connect();
  ws.frame({marketData:{...book(),offers:[{px:{value:"0.48"},qty:"10"}]}});
  assert.deepEqual(reasons,["PolyUS market frame error: crossed PolyUS book"]);
  assert.equal(ws.closed,1);assert.deepEqual(events,[]);
});
test("PolyUS propagates subscription and downstream errors instead of swallowing them",()=>{
  const first=connect();
  first.ws.frame({error:{message:"invalid subscription"}});
  assert.equal(first.reasons.length,1);assert.match(first.reasons[0],/invalid subscription/);
  const second=connect(()=>{throw new Error("accounting invariant");});
  second.ws.frame({trade:trade()});
  assert.deepEqual(second.reasons,["PolyUS market frame error: accounting invariant"]);
  assert.equal(second.ws.closed,1);
});
test("PolyUS taker-side conflict is diagnostic only; absent side still parses",t=>{
  const logs=t.mock.method(console,"log",()=>{});
  const print={...captured.trade,marketSlug:"taker-conflict",taker:{...captured.trade.taker,side:"ORDER_SIDE_BUY"}};
  assert.equal(polyTrade({trade:print},100)?.restingSide,"BID");
  assert.equal(polyTrade({trade:{...print,taker:undefined}},100)?.restingSide,"BID");
  assert.equal(logs.mock.calls.filter(c=>String(c.arguments[0]).includes("PolyUS maker/taker direction conflict")).length,1);
});

test('PolyUS sequence gap closes immediately before delivering the offending book and accepts a fresh connection',()=>{
  const old=connect();old.ws.frame({epoch:'a',seq:100,marketData:book()});old.ws.frame({epoch:'a',seq:101,marketData:book()});
  old.ws.frame({epoch:'a',seq:101,marketData:book()});old.ws.frame({epoch:'a',seq:103,marketData:book()});old.ws.frame({epoch:'a',seq:104,marketData:book()});
  assert.equal(old.events.length,2);assert.deepEqual(old.kinds,['sequence_gap']);assert.match(old.reasons[0],/expected 102 got 103/);assert.equal(old.ws.closed,1);
  const fresh=connect();fresh.ws.frame({epoch:'b',seq:'1',marketData:book()});assert.equal(fresh.events.length,1);assert.deepEqual(fresh.reasons,[]);
});
test('nested book counters detect epoch changes and preserve independent trade sequences',()=>{
  const h=connect();h.ws.frame({marketData:{...book(),epoch:'a',seq:'9007199254740992'}});
  h.ws.frame({trade:trade(),epoch:'trade-publisher',seq:20});
  h.ws.frame({trade:trade('other'),epoch:'trade-publisher',seq:21});
  h.ws.frame({trade:trade(),epoch:'trade-publisher',seq:22});
  h.ws.frame({marketData:{...book(),epoch:'a',seq:'9007199254740993'}});
  h.ws.frame({marketData:{...book(),epoch:'b',seq:0}});
  assert.equal(h.events.length,4);assert.deepEqual(h.kinds,['sequence_gap']);assert.match(h.reasons[0],/epoch changed/);
});
test('partial or disappearing sequence metadata is a malformed-frame hard failure, not recoverable gap',()=>{
  const h=connect();h.ws.frame({marketData:book(),epoch:'a',seq:1});h.ws.frame({marketData:book()});
  assert.equal(h.events.length,1);assert.deepEqual(h.kinds,[undefined]);assert.match(h.reasons[0],/metadata disappeared/);
  const bad=connect();bad.ws.frame({marketData:book(),epoch:'a',seq:9007199254740992});assert.equal(bad.events.length,0);assert.match(bad.reasons[0],/invalid PolyUS epoch/);
});
