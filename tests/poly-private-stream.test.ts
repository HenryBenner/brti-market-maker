import {test} from "node:test";
import assert from "node:assert/strict";
import {setImmediate} from "node:timers/promises";
import {PolyPrivateStream} from "../src/venues/polymarket-us/private-stream.js";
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
function harness(){
  const sockets:FakeSocket[]=[],reasons:string[]=[],requests:{method:string;path:string}[]=[];
  const positions:ReturnType<typeof deferred<unknown>>[]=[],balances:ReturnType<typeof deferred<unknown>>[]=[];
  const client:Pick<PolyClient,"positions"|"auth"|"request">={
    auth:new PolyAuth("test-key",Buffer.alloc(32).toString("base64")),
    positions:()=>{const p=deferred<unknown>();positions.push(p);return p.promise;},
    request:(method,path)=>{requests.push({method,path});const p=deferred<unknown>();balances.push(p);return p.promise;}
  };
  const stream=new PolyPrivateStream(client,()=>{},r=>reasons.push(r),()=>{const ws=new FakeSocket();sockets.push(ws);return ws as unknown as WebSocket;});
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
    assert.equal(h.reasons[0],"PolyUS REST balance bootstrap failed");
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
