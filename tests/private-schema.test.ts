import {test} from 'node:test';
import assert from 'node:assert/strict';
import {kalshiAccount,kalshiOrder,polyAccount,polyOrder,orderStatus} from '../src/venues/account.js';
import {openKalshiStream,parseKalshiFill} from '../src/venues/kalshi/market-stream.js';
import type {KalshiAuth} from '../src/venues/kalshi/auth.js';
import {errorDetails,HttpError} from '../src/venues/common.js';

const kOrder={order_id:'k-order',ticker:'KXBTC-TEST',status:'resting',fill_count_fp:'0.00',remaining_count_fp:'1.25'};
const pOrder={id:'p-order',marketSlug:'btc-test',state:'ORDER_STATE_NEW',cumQuantity:null,leavesQuantity:'1.25'};
const kFill={trade_id:'k-fill',order_id:'k-order',market_ticker:'KXBTC-TEST',book_side:'bid',yes_price_dollars:0.56,count_fp:1.25,fee_cost:0,ts_ms:1000,is_taker:false};
test('private decimal fields support exact numbers, strings, null optional fields and terminal zero leaves',()=>{
  assert.equal(kalshiOrder({...kOrder,fill_count_fp:0}).filled,0);
  assert.equal(kalshiOrder({...kOrder,status:'canceled',remaining_count_fp:null}).remaining,0);
  assert.equal(polyOrder(pOrder).filled,0);assert.equal(polyOrder(pOrder).remaining,125);
  assert.equal(polyOrder({...pOrder,state:'ORDER_STATE_CANCELED',leavesQuantity:null}).remaining,0);
  assert.equal(polyOrder({...pOrder,quantity:'1.25',leavesQuantity:null}).remaining,125);
  const f=parseKalshiFill({type:'fill',msg:{...kFill,count_fp:1,ts_ms:null,ts:1,is_taker:null}})!;
  assert.equal(f.qty,100);assert.equal(f.price,5600);assert.equal(f.atMs,1000);assert.equal(f.fee,0n);assert.equal(f.maker,undefined);
});
test('required Kalshi and PolyUS quantity fields and malformed values are not silently zeroed',()=>{
  assert.throws(()=>kalshiOrder({...kOrder,fill_count_fp:null,fill_count:0}),/Kalshi fill_count_fp/,'a rounded legacy count is not a substitute for exact fixed-point exposure');
  assert.throws(()=>kalshiOrder({...kOrder,remaining_count_fp:-1}),/negative quantity/);
  assert.throws(()=>polyOrder({...pOrder,cumQuantity:-1}),/negative quantity/);
  assert.throws(()=>polyOrder({...pOrder,leavesQuantity:null}),/PolyUS leavesQuantity/);
  assert.throws(()=>polyOrder({...pOrder,leavesQuantity:'1.001'}),/excess decimal precision/);
  assert.throws(()=>parseKalshiFill({type:'fill',msg:{...kFill,fee_cost:null}}),/Kalshi fee_cost/,'Kalshi fee_cost is authoritative, unlike the optional PolyUS commission object');
});
test('REST account snapshots keep required net and collateral fields strict while accepting null optional values',async()=>{
  const k={request:async(_m:string,path:string)=>path.includes('/balance')?{balance_dollars:null,balance:25000,portfolio_value_dollars:null,portfolio_value:0}:path.includes('/positions')?{market_positions:[{ticker:'KXBTC-TEST',position_fp:'-1.25'}],cursor:''}:{orders:[kOrder],cursor:''}};
  const p={request:async(_m:string,path:string)=>path.includes('/balances')?{balances:[{currency:'USD',buyingPower:250,currentBalance:'250',assetNotional:null}]}:path.includes('/positions')?{positions:{'btc-test':{netPositionDecimal:'-1.25',qtyAvailableDecimal:null}},eof:true}:{orders:[pOrder]}};
  const ka=await kalshiAccount(k),pa=await polyAccount(p);assert.equal(ka.free,250000000n);assert.equal(pa.free,250000000n);assert.equal(ka.positions[0].netYes,-125);assert.equal(pa.positions[0].netYes,-125);assert.equal(pa.positions[0].available,0);
  await assert.rejects(polyAccount({request:async(m,path)=>path.includes('/positions')?{positions:{'btc-test':{netPosition:null,qtyAvailable:null}},eof:true}:p.request(m,path)}),/PolyUS netPosition/);
  await assert.rejects(polyAccount({request:async(m,path)=>path.includes('/balances')?{balances:[{currency:'USD',buyingPower:null,currentBalance:250}]}:p.request(m,path)}),/PolyUS buyingPower/);
  await assert.rejects(kalshiAccount({request:async(m,path)=>path.includes('/positions')?{market_positions:[{ticker:'KXBTC-TEST',position_fp:null}],cursor:''}:k.request(m,path)}),/Kalshi position_fp/);
  await assert.rejects(orderStatus({request:async()=>({order:kOrder})},p,'kalshi','wrong-id'),/order-status identity mismatch/);
});
class FakeSocket extends EventTarget{
  readyState=WebSocket.OPEN as number;
  send(){}
  close(){this.readyState=WebSocket.CLOSED;}
  frame(data:unknown){this.dispatchEvent(new MessageEvent('message',{data:JSON.stringify(data)}));}
  text(data:string){this.dispatchEvent(new MessageEvent('message',{data}));}
}
function kalshiHarness(){
  const ws=new FakeSocket(),reasons:string[]=[],auth={headers:()=>({'KALSHI-ACCESS-KEY':'NEVER_LOG_AUTH_HEADER'})} as unknown as KalshiAuth;
  openKalshiStream('wss://example.test/trade-api/ws/v2',auth,[],f=>{parseKalshiFill(f);if(f.type==='user_order')kalshiOrder(f.msg);},r=>reasons.push(r),()=>{},()=>ws as unknown as WebSocket);
  return {ws,reasons};
}
for(const [name,frame,reason] of [
  ['bad fill price',{type:'fill',msg:{...kFill,yes_price_dollars:'1.25'}},'price outside'],
  ['missing market',{type:'fill',msg:{...kFill,market_ticker:null}},'Kalshi market_ticker'],
  ['negative size',{type:'fill',msg:{...kFill,count_fp:'-1'}},'negative quantity'],
  ['invalid liquidity',{type:'fill',msg:{...kFill,is_taker:'false'}},'Kalshi is_taker'],
  ['bad order count',{type:'user_order',msg:{...kOrder,remaining_count_fp:'oops'}},'Kalshi remaining_count_fp'],
] as const)test('Kalshi private '+name+' reports redacted context before disconnect',t=>{
  const h=kalshiHarness(),logs=t.mock.method(console,'log',()=>{});
  h.ws.frame({...frame,headers:{signature:'NEVER_LOG_FRAME_SECRET'}});
  assert.equal(h.ws.readyState,WebSocket.CLOSED);assert.match(h.reasons[0],new RegExp(reason));
  const lines=logs.mock.calls.map(c=>c.arguments.join(' ')).join('\n');
  assert(lines.includes('Private WS frame diagnostic'));assert(lines.includes('"venue":"kalshi"'));assert(lines.includes('"orderId":"k-order"'));assert(!lines.includes('NEVER_LOG'));
});
test('malformed private JSON never echoes raw payload or auth values',t=>{
  const h=kalshiHarness(),logs=t.mock.method(console,'log',()=>{});h.ws.text('{"secret":"NEVER_LOG_RAW_JSON"');
  assert.match(h.reasons[0],/invalid JSON frame/);assert(!logs.mock.calls.map(c=>c.arguments.join(' ')).join('\n').includes('NEVER_LOG_RAW_JSON'));
  const d=errorDetails(new HttpError(400,'GET','/order?api_key=NEVER_LOG_QUERY',undefined,'invalid','signature="NEVER_LOG_SIGNATURE"','Bearer NEVER_LOG_BEARER'));
  assert(!JSON.stringify(d).includes('NEVER_LOG'));assert.equal(d.status,400);
});
