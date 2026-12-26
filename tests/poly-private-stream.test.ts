import {test} from "node:test";
import assert from "node:assert/strict";
import {setImmediate} from "node:timers/promises";
import {PolyPrivateStream,parsePolyPosition,parsePolyFill,parsePolyOrderUpdate} from "../src/venues/polymarket-us/private-stream.js";
import {btc15mScope,type MarketScope} from '../src/venues/market-scope.js';
import {PolyAuth} from "../src/venues/polymarket-us/auth.js";
import type {PolyClient} from "../src/venues/polymarket-us/client.js";

class FakeSocket extends EventTarget{
  readyState:number=WebSocket.CONNECTING;
  sent:string[]=[];
  open(){this.readyState=WebSocket.OPEN;this.dispatchEvent(new Event("open"));}
  send(data:string){assert.equal(this.readyState,WebSocket.OPEN);this.sent.push(data);}
  frame(data:unknown){this.dispatchEvent(new MessageEvent("message",{data:JSON.stringify(data)}));}
  close(){if(this.readyState===WebSocket.CLOSED)return;this.readyState=WebSocket.CLOSED;queueMicrotask(()=>this.dispatchEvent(new Event("close")));}
}
function deferred<T>(){
  let resolve!:(value:T)=>void,reject!:(reason:unknown)=>void;
  const promise=new Promise<T>((res,rej)=>{resolve=res;reject=rej;});
  return {promise,resolve,reject};
}
const usd={balances:[{currency:"USD"}]};
const orders=(eof=true)=>({requestId:"ORDER_SNAPSHOT",orderSubscriptionSnapshot:{eof}});
function harness(onFrame:(frame:Record<string,unknown>)=>void=()=>{},scope?:MarketScope,onIgnored=()=>{}){
  const sockets:FakeSocket[]=[],reasons:string[]=[],requests:{method:string;path:string}[]=[];
  const positions:ReturnType<typeof deferred<unknown>>[]=[],balances:ReturnType<typeof deferred<unknown>>[]=[];
  const client:Pick<PolyClient,"positions"|"auth"|"request">={
    auth:new PolyAuth("test-key",Buffer.alloc(32).toString("base64")),
    positions:()=>{const p=deferred<unknown>();positions.push(p);return p.promise;},
    request:(method,path)=>{requests.push({method,path});const p=deferred<unknown>();balances.push(p);return p.promise;}
  };
  const stream=new PolyPrivateStream(client,onFrame,r=>reasons.push(r),()=>{const ws=new FakeSocket();sockets.push(ws);return ws as unknown as WebSocket;},scope,onIgnored);
  const connect=()=>{stream.connect();const ws=sockets.at(-1)!;ws.open();return ws;};
  return {stream,connect,positions,balances,reasons,requests};
}
test("PolyUS private readiness bootstraps USD balance via REST without a WS balance snapshot",async()=>{
  const h=harness(),ws=h.connect();
  assert.deepEqual(h.requests,[{method:"GET",path:"/v1/account/balances"}]);
  assert(ws.sent.some(s=>JSON.parse(s).subscribe.subscriptionType==="SUBSCRIPTION_TYPE_ACCOUNT_BALANCE"));
  ws.frame(orders(false));h.balances[0].resolve(usd);
  await setImmediate();assert.equal(h.stream.ready,false,"positions and completed order snapshot still required");
  h.positions[0].resolve({positions:{},eof:true});await setImmediate();
  assert.equal(h.stream.ready,false,"partial order snapshot is insufficient");
  ws.frame(orders());assert.equal(h.stream.ready,true);
  assert.deepEqual(h.reasons,[]);assert.equal(h.requests.length,1);
  h.stream.close();
});
for(const failure of ["rejection","missing USD"] as const){
  test("PolyUS private readiness fails closed on REST balance "+failure,async()=>{
    const h=harness(),ws=h.connect();
    ws.frame(orders());h.positions[0].resolve({positions:{},eof:true});await setImmediate();
    assert.equal(h.stream.ready,false);
    if(failure==="rejection")h.balances[0].reject(new Error("network unavailable"));
    else h.balances[0].resolve({balances:[{currency:"EUR"}]});
    await setImmediate();
    assert.equal(h.reasons[0],"PolyUS REST balance bootstrap failed: "+(failure==='rejection'?'network unavailable':'missing USD account'));
    assert.equal(h.stream.ready,false);assert.equal(ws.readyState,WebSocket.CLOSED);
  });
}
test("PolyUS ignores a balance bootstrap resolved after close",async()=>{
  const h=harness(),ws=h.connect();ws.frame(orders());
  h.positions[0].resolve({positions:{},eof:true});await setImmediate();h.stream.close();
  h.balances[0].resolve(usd);await setImmediate();
  assert.equal(h.stream.ready,false);assert.deepEqual(h.reasons,[]);
});
test("PolyUS ignores an old generation's balance after reconnect",async()=>{
  const h=harness(),first=h.connect();first.frame(orders());
  h.positions[0].resolve({positions:{},eof:true});await setImmediate();
  const second=h.connect();second.frame(orders());h.positions[1].resolve({positions:{},eof:true});
  await setImmediate();assert.equal(h.stream.ready,false);
  h.balances[0].resolve(usd);await setImmediate();
  assert.equal(h.stream.ready,false,"old response must not unlock the new socket");
  h.balances[1].resolve(usd);await setImmediate();
  assert.equal(h.stream.ready,true);assert.equal(h.requests.length,2);assert.deepEqual(h.reasons,[]);
  h.stream.close();
});
test("PolyUS still accepts a private WS account balance snapshot",async()=>{
  const h=harness(),ws=h.connect();ws.frame(orders());h.positions[0].resolve({positions:{},eof:true});
  await setImmediate();assert.equal(h.stream.ready,false);
  ws.frame({accountBalancesSnapshot:{balances:[{currency:"USD"}]}});
  assert.equal(h.stream.ready,true);h.balances[0].resolve(usd);await setImmediate();
  assert.equal(h.stream.ready,true);h.stream.close();
});
const slug="cpc-btc-updown-15m-2026-12-24-1930z";
const livePosition={marketMetadata:{slug},netPositionDecimal:"1.00",qtyAvailableDecimal:"1.00"};
const positionFrame=(afterPosition:unknown,beforePosition:unknown=null,marketSlug?:string)=>({positionSubscription:{afterPosition,beforePosition,marketSlug}});
async function readyHarness(onFrame?:(frame:Record<string,unknown>)=>void){
  const h=harness(onFrame),ws=h.connect();ws.frame(orders());h.positions[0].resolve({positions:{},eof:true});h.balances[0].resolve(usd);
  await setImmediate();assert.equal(h.stream.ready,true);return {...h,ws};
}
test("PolyUS live position metadata slug updates snapshot with no legacy marketSlug",async()=>{
  const h=await readyHarness();h.ws.frame(positionFrame(livePosition));
  assert.deepEqual(h.stream.snapshot,[{marketId:slug,netYes:100,available:100}]);assert(h.stream.ready);assert.deepEqual(h.reasons,[]);
  h.stream.close();
});
test("PolyUS null afterPosition removes position using beforePosition metadata",async()=>{
  const h=await readyHarness();h.ws.frame(positionFrame(livePosition));
  assert.equal(h.stream.snapshot.length,1);h.ws.frame(positionFrame(null,livePosition));
  assert.deepEqual(h.stream.snapshot,[]);assert(h.stream.ready);assert.deepEqual(h.reasons,[]);h.stream.close();
});
test("PolyUS parsePolyPosition supports REST metadata and retains explicit and legacy ID precedence",()=>{
  assert.deepEqual(parsePolyPosition(livePosition),{marketId:slug,netYes:100,available:100});
  assert.equal(parsePolyPosition({...livePosition,marketSlug:"legacy"}).marketId,"legacy");
  assert.equal(parsePolyPosition({...livePosition,marketSlug:"legacy"},"explicit").marketId,"explicit");
});
test("PolyUS position updates preserve legacy and envelope slug precedence",async()=>{
  const h=await readyHarness();
  h.ws.frame(positionFrame({...livePosition,marketSlug:"legacy"},null,"envelope"));
  h.ws.frame(positionFrame(livePosition,null,"envelope"));
  assert.deepEqual(h.stream.snapshot.map(p=>p.marketId),["legacy","envelope"]);
  assert(h.stream.ready);assert.deepEqual(h.reasons,[]);h.stream.close();
});
test("PolyUS positionId suffix works with null metadata for updates and closes",async()=>{
  const h=await readyHarness(),p={...livePosition,marketMetadata:null,positionId:"example-uuid:YES:"+slug};
  h.ws.frame(positionFrame(p));assert.deepEqual(h.stream.snapshot,[{marketId:slug,netYes:100,available:100}]);
  h.ws.frame(positionFrame(null,p));assert.deepEqual(h.stream.snapshot,[]);assert(h.stream.ready);assert.deepEqual(h.reasons,[]);
  h.stream.close();
});
test("PolyUS queued live position update is applied after REST bootstrap",async()=>{
  const h=harness(),ws=h.connect();ws.frame(orders());ws.frame(positionFrame(livePosition));h.balances[0].resolve(usd);
  assert.deepEqual(h.stream.snapshot,[]);h.positions[0].resolve({positions:{},eof:true});await setImmediate();
  assert.deepEqual(h.stream.snapshot,[{marketId:slug,netYes:100,available:100}]);assert(h.stream.ready);assert.deepEqual(h.reasons,[]);
  h.stream.close();
});
const noSlug={marketMetadata:null,netPositionDecimal:"1.00",qtyAvailableDecimal:"1.00",positionId:"example-uuid:YES:"};
for(const [name,frame,reason] of [
  ["missing slug",positionFrame(noSlug),"missing PolyUS position market slug"],
  ["missing both positions",positionFrame(null,null,slug),"missing PolyUS position before and after state"],
  ["malformed metadata",positionFrame({...livePosition,marketMetadata:"invalid"}),"expected object"],
  ["subscription error",{error:{message:"bad subscription"}},"subscription error: bad subscription"]
] as const){
  test("PolyUS fails closed and reports underlying "+name,async()=>{
    const h=await readyHarness();h.ws.frame(frame);await setImmediate();
    assert.equal(h.stream.ready,false);assert.equal(h.ws.readyState,WebSocket.CLOSED);
    assert.equal(h.reasons[0],"PolyUS private frame error: "+reason);
  });
}
test("PolyUS malformed queued position frame preserves private frame error reason",async()=>{
  const h=harness(),ws=h.connect();ws.frame(orders());ws.frame(positionFrame(noSlug));h.balances[0].resolve(usd);h.positions[0].resolve({positions:{},eof:true});
  await setImmediate();assert.equal(h.stream.ready,false);assert.equal(ws.readyState,WebSocket.CLOSED);
  assert.equal(h.reasons[0],"PolyUS private frame error: missing PolyUS position market slug");
});
test('PolyUS nullable availability, legacy net and incomplete WS position updates preserve authoritative exposure',async()=>{
  const h=await readyHarness();
  h.ws.frame(positionFrame({...livePosition,qtyAvailableDecimal:null,qtyAvailable:null}));
  assert.deepEqual(h.stream.snapshot,[{marketId:slug,netYes:100,available:0}]);
  h.ws.frame(positionFrame({marketMetadata:{slug},netPositionDecimal:null,netPosition:'-1.25'}));
  assert.deepEqual(h.stream.snapshot,[{marketId:slug,netYes:-125,available:0}]);
  h.ws.frame(positionFrame({marketMetadata:{slug},netPosition:null,netPositionDecimal:null,qtyAvailable:null}));
  assert.deepEqual(h.stream.snapshot,[{marketId:slug,netYes:-125,available:0}],'omitted net is not evidence of a flat position');
  assert(h.stream.ready);assert.deepEqual(h.reasons,[]);
  assert.throws(()=>parsePolyPosition({marketMetadata:{slug},netPosition:null}),/PolyUS netPosition/,'REST net exposure remains mandatory');
  h.ws.frame(positionFrame(null,{marketMetadata:{slug}}));assert.deepEqual(h.stream.snapshot,[]);h.stream.close();
});
const execution={type:'EXECUTION_TYPE_FILL',id:'fill-1',transactTime:'2026-12-24T19:47:09Z',lastShares:1,lastPx:{value:'0.56',currency:'USD'},aggressor:false,order:{id:'order-1',marketSlug:slug,intent:'ORDER_INTENT_SELL_LONG',state:'ORDER_STATE_FILLED',cumQuantity:1,leavesQuantity:null}};
const fillFrame=(execution:unknown)=>({subscriptionType:'SUBSCRIPTION_TYPE_ORDER',orderSubscriptionUpdate:{execution}});
test('PolyUS WS fill, status and balance frames accept optional nullish decimal values',async()=>{
  const fills:unknown[]=[],observations:unknown[]=[];
  const h=await readyHarness(f=>{const fill=parsePolyFill(f),obs=parsePolyOrderUpdate(f);if(fill)fills.push(fill);if(obs)observations.push(obs);});
  h.ws.frame(fillFrame({...execution,commissionNotionalCollected:{value:null,currency:null}}));
  assert.equal((fills[0] as {fee:bigint}).fee,0n);assert.equal((observations[0] as {remaining:number}).remaining,0);
  h.ws.frame(fillFrame({...execution,type:'EXECUTION_TYPE_CANCELED',order:{...execution.order,state:'ORDER_STATE_CANCELED',cumQuantity:null,leavesQuantity:null}}));
  assert.equal((observations[1] as {filled:number}).filled,0);assert.equal((observations[1] as {remaining:number}).remaining,0);
  h.ws.frame({accountBalancesSnapshot:{balances:[{currency:'USD',buyingPower:null,currentBalance:null,assetNotional:null,displayedCash:null}]}});
  assert(h.stream.ready);assert.deepEqual(h.reasons,[]);h.stream.close();
});
for(const [label,update,reason] of [
  ['invalid price',{lastPx:{value:'invalid',currency:'USD'}},'PolyUS lastPx.value'],
  ['missing price',{lastPx:{value:null,currency:'USD'}},'PolyUS lastPx.value'],
  ['non-USD fill',{lastPx:{value:'0.56',currency:'EUR'}},'invalid execution currency'],
  ['negative quantity',{lastShares:'-1'},'negative quantity'],
  ['missing slug',{order:{...execution.order,marketSlug:''}},'PolyUS order.marketSlug'],
  ['invalid liquidity',{aggressor:'false'},'PolyUS aggressor'],
  ['missing cumulative fill',{order:{...execution.order,cumQuantity:null}},'missing cumulative execution quantity'],
] as const)test('PolyUS fails closed on '+label+' with redacted frame diagnostics',async t=>{
  const h=await readyHarness(f=>{parsePolyFill(f);parsePolyOrderUpdate(f);}),logs=t.mock.method(console,'log',()=>{});
  h.ws.frame({...fillFrame({...execution,...update}),auth:{apiKey:'DO_NOT_LOG_THIS_KEY',signature:'DO_NOT_LOG_THIS_SIGNATURE'}});
  assert.equal(h.stream.ready,false);assert.match(h.reasons[0],new RegExp(reason.replaceAll('.','\\.')));
  const lines=logs.mock.calls.map(c=>c.arguments.join(' ')).join('\n');
  assert(!lines.includes('DO_NOT_LOG_THIS'));assert(lines.includes('Private WS frame diagnostic'));assert(lines.includes('"venue":"polymarket-us"'));assert(lines.includes('"orderId":"order-1"'));assert(lines.includes('"executionType":"EXECUTION_TYPE_FILL"'));
});
test('PolyUS malformed WS balance envelope fails closed with actual reason',async()=>{
  const h=await readyHarness();h.ws.frame({accountBalancesSnapshot:null});assert(!h.stream.ready);assert.match(h.reasons[0],/expected object/);
});

test('private sequence gap fails closed before applying the missing-execution successor',async()=>{
  let applied=0;const h=harness(()=>applied++),ws=h.connect();
  h.positions[0].resolve({positions:{},eof:true});h.balances[0].resolve(usd);await setImmediate();
  ws.frame({...orders(),epoch:'private-a',seq:10});assert(h.stream.ready);const count=applied;
  ws.frame({...orders(),epoch:'private-a',seq:12});assert.equal(h.stream.ready,false);assert.equal(applied,count);assert.match(h.reasons[0],/private frame error: sequence gap/);
});

test("scoped PolyUS private bootstrap and position updates ignore unrelated markets without relaxing managed schema checks",async()=>{
  let ignored=0;const h=harness(()=>{},btc15mScope,()=>ignored++),ws=h.connect();
  const unrelated={marketMetadata:{slug:"soccer-example"},netPositionDecimal:"1.23456"};
  ws.frame({requestId:"ORDER_SNAPSHOT",orderSubscriptionSnapshot:{eof:true,orders:[{id:"manual",marketSlug:"soccer-example",state:"EXTERNAL_SCHEMA"}]}});
  h.positions[0].resolve({positions:[unrelated],eof:true});h.balances[0].resolve(usd);
  await setImmediate();assert(h.stream.ready);assert.deepEqual(h.stream.snapshot,[]);assert.equal(ignored,2);
  ws.frame(positionFrame(unrelated));assert(h.stream.ready);assert.equal(ignored,3);
  ws.frame(positionFrame(livePosition));assert.equal(h.stream.snapshot[0].marketId,slug);
  ws.frame(positionFrame({...livePosition,netPositionDecimal:"invalid"}));
  assert.equal(h.stream.ready,false);assert.match(h.reasons[0],/PolyUS private frame error/);h.stream.close();
});
