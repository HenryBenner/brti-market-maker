import {test} from "node:test";
import assert from "node:assert/strict";
import {PolyAuth} from "../src/venues/polymarket-us/auth.js";
import {openPolyMarketStream} from "../src/venues/polymarket-us/market-stream.js";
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
function connect(onEvent?:(event:ReplayEvent)=>void){
  const ws=new FakeSocket(),events:ReplayEvent[]=[],reasons:string[]=[];
  const auth=new PolyAuth("test-key",Buffer.alloc(32).toString("base64"));
  openPolyMarketStream(auth,[slug],(_frame,event)=>{events.push(event);onEvent?.(event);},reason=>reasons.push(reason),()=>{},()=>ws as unknown as WebSocket);
  ws.dispatchEvent(new Event("open"));
  return {ws,events,reasons};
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
