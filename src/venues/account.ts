import {decimalInt,parseQty,type QtyInt} from '../core/fixed-point.js';
import type {CanonicalContract,OrderStatus,Position,Venue} from '../core/types.js';
import {array,decimal,object,string,HttpError,readContext,type RequestPriority} from './common.js';
import type {KalshiClient} from './kalshi/client.js';
import type {PolyClient} from './polymarket-us/client.js';
import {parsePositionSnapshot} from './polymarket-us/private-stream.js';
export interface OrderObservation {venue:Venue;id:string;marketId:string;clientId?:string;status:OrderStatus;filled:QtyInt;remaining:QtyInt;executionType?:string}
export interface AccountSnapshot {venue:Venue;free:bigint;total:bigint;positions:Position[];orders:OrderObservation[]}
const dollars=(x:unknown)=>BigInt(decimalInt(decimal(x),6));
function kalshiStatus(s:unknown,filled:number):OrderStatus{
  if(s==='resting')return filled?'PARTIAL':'RESTING';if(s==='executed')return 'FILLED';if(s==='canceled')return 'CANCELED';if(s==='pending')return 'PENDING';throw new Error('unsupported Kalshi order status');
}
function polyStatus(s:unknown):OrderStatus{
  switch(s){case 'ORDER_STATE_NEW':return 'RESTING';case 'ORDER_STATE_PARTIALLY_FILLED':return 'PARTIAL';case 'ORDER_STATE_FILLED':return 'FILLED';case 'ORDER_STATE_CANCELED':case 'ORDER_STATE_CANCELLED':return 'CANCELED';case 'ORDER_STATE_REJECTED':return 'REJECTED';case 'ORDER_STATE_EXPIRED':return 'EXPIRED';case 'ORDER_STATE_PENDING_NEW':case 'ORDER_STATE_PENDING_RISK':case 'ORDER_STATE_PENDING_REPLACE':case 'ORDER_STATE_REPLACED':return 'PENDING';case 'ORDER_STATE_PENDING_CANCEL':return 'CANCEL_PENDING';default:throw new Error('unsupported PolyUS order status');}
}
export function kalshiOrder(raw:unknown):OrderObservation{
  const x=object(raw),filled=parseQty(decimal(x.fill_count_fp)),remaining=parseQty(decimal(x.remaining_count_fp));return {venue:'kalshi',id:string(x.order_id),marketId:string(x.ticker),clientId:typeof x.client_order_id==='string'?x.client_order_id:undefined,status:kalshiStatus(x.status,filled),filled,remaining};
}
export function polyOrder(raw:unknown):OrderObservation{
  const x=object(raw);return {venue:'polymarket-us',id:string(x.id),marketId:string(x.marketSlug),status:polyStatus(x.state),filled:parseQty(decimal(x.cumQuantity??0)),remaining:parseQty(decimal(x.leavesQuantity??0)),...(x.state==='ORDER_STATE_PENDING_REPLACE'||x.state==='ORDER_STATE_REPLACED'?{executionType:'EXECUTION_TYPE_REPLACE'}:{})};
}
async function kalshiPages(k:Pick<KalshiClient,'request'>,path:string,field:string,priority:RequestPriority=false,maxPages=100){
  const out:unknown[]=[];let cursor='';const seen=new Set<string>();
  for(let n=0;;n++){if(n>=maxPages||seen.has(cursor))throw new Error('incomplete account pagination');seen.add(cursor);const x=object(await k.request('GET',path+(cursor?'&cursor='+encodeURIComponent(cursor):''),undefined,priority));out.push(...array(x[field]));cursor=typeof x.cursor==='string'?x.cursor:'';if(!cursor)return out;}
}
export async function kalshiRecentOrders(k:Pick<KalshiClient,'request'>,ticker:string,createdMs:number){
  const path='/trade-api/v2/portfolio/orders?limit=200&ticker='+encodeURIComponent(ticker)+'&min_ts='+Math.max(0,Math.floor(createdMs/1000)-5);
  return (await kalshiPages(k,path,'orders','emergency',3)).map(kalshiOrder);
}
export async function kalshiOpenOrders(k:Pick<KalshiClient,'request'>,priority:RequestPriority=false){
  return (await kalshiPages(k,'/trade-api/v2/portfolio/orders?limit=200&status=resting','orders',priority)).map(kalshiOrder);
}
export async function polyOpenOrders(p:Pick<PolyClient,'request'>,priority:RequestPriority=false,market?:string){
  return array(object(await p.request('GET','/v1/orders/open'+(market?'?slugs='+encodeURIComponent(market):''),undefined,priority)).orders).map(polyOrder);
}
export async function polyRecentTradeCount(p:Pick<PolyClient,'request'>,market:string){
  // V1 portfolio activities expose trades, not the client-created order ID.
  return array(object(await p.request('GET','/v1/portfolio/activities?limit=100&types=ACTIVITY_TYPE_TRADE&marketSlug='+encodeURIComponent(market),undefined,'emergency')).activities).length;
}
export async function kalshiAccount(k:Pick<KalshiClient,'request'>):Promise<AccountSnapshot>{
  return readContext({venue:'kalshi',operation:'account'},async()=>{
  const [balance,positions,orders]=await Promise.all([k.request('GET','/trade-api/v2/portfolio/balance'),kalshiPages(k,'/trade-api/v2/portfolio/positions?limit=200&count_filter=position','market_positions'),kalshiPages(k,'/trade-api/v2/portfolio/orders?limit=200&status=resting','orders')]);
  const b=object(balance),free=b.balance_dollars!==undefined?dollars(b.balance_dollars):BigInt(decimalInt(decimal(b.balance),0))*10000n;
  const value=b.portfolio_value_dollars!==undefined?dollars(b.portfolio_value_dollars):BigInt(decimalInt(decimal(b.portfolio_value),0))*10000n;
  return {venue:'kalshi',free,total:free+value,positions:positions.map(raw=>{const p=object(raw),netYes=parseQty(decimal(p.position_fp));return {marketId:string(p.ticker),netYes,available:netYes};}),orders:orders.map(kalshiOrder)};});
}
export async function polyAccount(p:Pick<PolyClient,'request'>):Promise<AccountSnapshot>{
  return readContext({venue:'polymarket-us',operation:'account'},async()=>{
  const [balances,orders]=await Promise.all([p.request('GET','/v1/account/balances'),p.request('GET','/v1/orders/open')]);
  const b=array(object(balances).balances).map(object).find(x=>x.currency==='USD');if(!b)throw new Error('missing USD account');const free=dollars(b.buyingPower),cash=dollars(b.currentBalance),total=cash+dollars(b.assetNotional??0);
  const positions:Position[]=[];let cursor='';const seen=new Set<string>();
  for(let i=0;;i++){if(i>=100||seen.has(cursor))throw new Error('incomplete PolyUS position pagination');seen.add(cursor);const page=object(await p.request('GET','/v1/portfolio/positions?limit=100'+(cursor?'&cursor='+encodeURIComponent(cursor):'')));positions.push(...parsePositionSnapshot(page));if(page.eof===true||(!page.nextCursor&&page.eof!==false))break;cursor=string(page.nextCursor);}
  return {venue:'polymarket-us',free,total:total>free?total:free,positions,orders:array(object(orders).orders).map(polyOrder)};});
}
export async function orderStatus(k:Pick<KalshiClient,'request'>,p:Pick<PolyClient,'request'>,venue:Venue,id:string,priority:RequestPriority=false):Promise<OrderObservation>{
  const x=venue==='kalshi'?object(await k.request('GET','/trade-api/v2/portfolio/orders/'+encodeURIComponent(id),undefined,priority)):object(await p.request('GET','/v1/order/'+encodeURIComponent(id),undefined,priority));
  return venue==='kalshi'?kalshiOrder(x.order):polyOrder(x.order);
}
export async function settlement(k:Pick<KalshiClient,'market'>,p:Pick<PolyClient,'publicGet'>,c:CanonicalContract):Promise<boolean|undefined>{
  return readContext({venue:c.venue,market:c.marketId,operation:'settlement'},async()=>{
  try{
    if(c.venue==='kalshi'){const x=object(object(await k.market(c.marketId)).market);if(x.status!=='finalized'&&x.status!=='settled')return;return x.result==='yes'?true:x.result==='no'?false:undefined;}
    const m=object(object(await p.publicGet('/v1/market/slug/'+encodeURIComponent(c.marketId))).market);if(m.slug!==c.marketId||m.closed!==true)return;
    const x=object(await p.publicGet('/v1/markets/'+encodeURIComponent(c.marketId)+'/settlement'));if(x.slug!==c.marketId)throw new Error('settlement identity mismatch');return x.settlement===1||x.settlement==='1'?true:x.settlement===0||x.settlement==='0'?false:undefined;
  }catch(e){if(e instanceof HttpError&&e.status===404)return;throw e;}});
}
