import {qty,type QtyInt} from '../core/fixed-point.js';
import type {CanonicalContract,FillEvent,OrderStatus,Position,Venue} from '../core/types.js';
import {array,object,string,HttpError,readContext,type RequestPriority} from './common.js';
import {privateId,privateMoney,privateQty} from './private-schema.js';
import {parseKalshiFill} from './kalshi/market-stream.js';
import type {KalshiClient} from './kalshi/client.js';
import type {PolyClient} from './polymarket-us/client.js';
import {externalExposure,type MarketScope,type IgnoredExposure} from './market-scope.js';
import {parsePositionSnapshot} from './polymarket-us/private-stream.js';
export interface OrderObservation {venue:Venue;id:string;marketId:string;clientId?:string;status:OrderStatus;filled:QtyInt;remaining:QtyInt;executionType?:string;processingDelay?:boolean}
export interface AccountSnapshot {venue:Venue;free:bigint;total:bigint;positions:Position[];orders:OrderObservation[];ignored?:IgnoredExposure}
function kalshiStatus(s:unknown,filled:number):OrderStatus{
  if(s==='resting')return filled?'PARTIAL':'RESTING';if(s==='executed')return 'FILLED';if(s==='canceled')return 'CANCELED';if(s==='pending')return 'PENDING';throw new Error('unsupported Kalshi order status');
}
function polyStatus(s:unknown):OrderStatus{
  switch(s){case 'ORDER_STATE_NEW':return 'RESTING';case 'ORDER_STATE_PARTIALLY_FILLED':return 'PARTIAL';case 'ORDER_STATE_FILLED':return 'FILLED';case 'ORDER_STATE_CANCELED':case 'ORDER_STATE_CANCELLED':return 'CANCELED';case 'ORDER_STATE_REJECTED':return 'REJECTED';case 'ORDER_STATE_EXPIRED':return 'EXPIRED';case 'ORDER_STATE_PENDING_NEW':case 'ORDER_STATE_PENDING_RISK':case 'ORDER_STATE_PENDING_REPLACE':case 'ORDER_STATE_REPLACED':return 'PENDING';case 'ORDER_STATE_PENDING_CANCEL':return 'CANCEL_PENDING';default:throw new Error('unsupported PolyUS order status');}
}
export function kalshiOrder(raw:unknown):OrderObservation{
  const x=object(raw),filled=privateQty(x.fill_count_fp,'Kalshi fill_count_fp'),status=kalshiStatus(x.status,filled);
  // A terminal order has no live leaves. Filled quantity must still be authoritative.
  const remaining=privateQty(x.remaining_count_fp??(['CANCELED','FILLED'].includes(status)?0:undefined),'Kalshi remaining_count_fp');
  return {venue:'kalshi',id:privateId(x.order_id,'Kalshi order_id'),marketId:privateId(x.ticker??x.market_ticker,'Kalshi ticker'),clientId:typeof x.client_order_id==='string'&&x.client_order_id?x.client_order_id:undefined,status,filled,remaining};
}
export function polyOrder(raw:unknown):OrderObservation{
  const x=object(raw),status=polyStatus(x.state),terminal=['CANCELED','FILLED','REJECTED','EXPIRED'].includes(status);
  const filled=privateQty(x.cumQuantity??0,'PolyUS cumQuantity');
  const total=x.quantity==null?undefined:privateQty(x.quantity,'PolyUS quantity');
  if(total!==undefined&&filled>total)throw new Error('PolyUS cumulative quantity exceeds order quantity');
  // Nullish proto3 zero values are valid; never turn unknown nonterminal leaves
  // into a cancellation or derive execution quantity from the order state.
  const remaining=x.leavesQuantity==null&&!terminal&&total!==undefined?qty(total-filled):privateQty(x.leavesQuantity??(terminal||status==='PENDING'||status==='CANCEL_PENDING'?0:undefined),'PolyUS leavesQuantity');
  if(total!==undefined&&filled+remaining>total)throw new Error('PolyUS cumulative and leaves quantities exceed order quantity');
  if((status==='RESTING'||status==='PARTIAL')&&remaining<=0)throw new Error('PolyUS resting order has no leaves quantity');
  if((status==='FILLED'||status==='PARTIAL')&&filled===0)throw new Error('PolyUS filled state missing cumulative execution quantity');
  return {venue:'polymarket-us',id:privateId(x.id,'PolyUS order.id'),marketId:privateId(x.marketSlug,'PolyUS order.marketSlug'),status,filled,remaining,...(x.state==='ORDER_STATE_PENDING_REPLACE'||x.state==='ORDER_STATE_REPLACED'?{executionType:'EXECUTION_TYPE_REPLACE'}:{})};
}
async function kalshiPages(k:Pick<KalshiClient,'request'>,path:string,field:string,priority:RequestPriority=false,maxPages=100,strictCursor=false){
  const out:unknown[]=[];let cursor='';const seen=new Set<string>();
  for(let n=0;;n++){if(n>=maxPages||seen.has(cursor))throw new Error('incomplete account pagination');seen.add(cursor);const x=object(await k.request('GET',path+(cursor?'&cursor='+encodeURIComponent(cursor):''),undefined,priority));out.push(...array(x[field]));if(strictCursor&&typeof x.cursor!=='string')throw new Error('incomplete Kalshi recovery pagination');cursor=typeof x.cursor==='string'?x.cursor:'';if(!cursor)return out;}
}
export async function kalshiRecentOrders(k:Pick<KalshiClient,'request'>,ticker:string,createdMs:number,strictCursor=false){
  const path='/trade-api/v2/portfolio/orders?limit=200&ticker='+encodeURIComponent(ticker)+'&min_ts='+Math.max(0,Math.floor(createdMs/1000)-5);
  return (await kalshiPages(k,path,'orders','emergency',3,strictCursor)).map(kalshiOrder);
}
/** Full paginated executions, parsed using the same strict schema as WS fills. */
export interface KalshiCreateEvidence{
  account:AccountSnapshot;orders:OrderObservation[];
  fills:FillEvent[];
}
export async function kalshiRecentFillEvidence(k:Pick<KalshiClient,'request'>,ticker:string,createdMs:number){
  const path='/trade-api/v2/portfolio/fills?limit=200&ticker='+encodeURIComponent(ticker)+'&min_ts='+Math.max(0,Math.floor(createdMs/1000)-5);
  const fills=(await kalshiPages(k,path,'fills','emergency',100,true)).map(raw=>{
    const f=parseKalshiFill({type:'fill',msg:raw});
    if(!f||f.marketId!==ticker||f.maker===undefined)throw new Error('invalid Kalshi create fill evidence');
    return f;
  });
  if(new Set(fills.map(f=>f.fillId)).size!==fills.length)throw new Error('duplicate Kalshi recovery fill ID');
  return fills;
}
function scopedOrders(raw:unknown[],venue:Venue,scope?:MarketScope,ignored?:IgnoredExposure){
  return raw.filter(row=>{if(!scope)return true;const x=object(row),market=privateId(venue==='kalshi'?x.ticker??x.market_ticker:x.marketSlug,venue+' order market');if(scope(venue,market))return true;if(ignored)ignored.orders++;return false;}).map(venue==='kalshi'?kalshiOrder:polyOrder);
}
export async function kalshiOpenOrders(k:Pick<KalshiClient,'request'>,priority:RequestPriority=false,scope?:MarketScope){
  return scopedOrders(await kalshiPages(k,'/trade-api/v2/portfolio/orders?limit=200&status=resting','orders',priority),'kalshi',scope);
}
export async function polyOpenOrders(p:Pick<PolyClient,'request'>,priority:RequestPriority=false,market?:string,scope?:MarketScope){
  return scopedOrders(array(object(await p.request('GET','/v1/orders/open'+(market?'?slugs='+encodeURIComponent(market):''),undefined,priority)).orders),'polymarket-us',scope);
}
export async function polyRecentTradeCount(p:Pick<PolyClient,'request'>,market:string){
  // V1 portfolio activities expose trades, not the client-created order ID.
  return array(object(await p.request('GET','/v1/portfolio/activities?limit=100&types=ACTIVITY_TYPE_TRADE&marketSlug='+encodeURIComponent(market),undefined,'emergency')).activities).length;
}
export interface PositionRecoveryEvidence {venueQty:QtyInt;recentFillCount:number}
/** Scoped read-only diagnostic. The normal account reconciliation remains authoritative. */
export async function positionRecoveryEvidence(k:Pick<KalshiClient,'request'>|undefined,p:Pick<PolyClient,'request'>|undefined,venue:Venue,market:string,sinceMs:number):Promise<PositionRecoveryEvidence>{
  return readContext({venue,market,operation:'account'},async()=>{
    if(venue==='kalshi'){
      if(!k)throw new Error('Kalshi disabled');
      const ticker=encodeURIComponent(market),minTs=Math.max(0,Math.floor(sinceMs/1000));
      const [fills,positions]=await Promise.all([
        k.request('GET','/trade-api/v2/portfolio/fills?limit=100&ticker='+ticker+'&min_ts='+minTs,undefined,'emergency'),
        kalshiPages(k,'/trade-api/v2/portfolio/positions?limit=200&count_filter=position&ticker='+ticker,'market_positions','emergency',3)
      ]);
      const rows=positions.map(object);
      if(rows.length>1||rows.some(row=>privateId(row.ticker,'Kalshi position ticker')!==market))throw new Error('Kalshi recovery position scope mismatch');
      return {venueQty:rows.length?privateQty(rows[0].position_fp,'Kalshi position_fp',true):qty(0),recentFillCount:array(object(fills).fills).length};
    }
    if(!p)throw new Error('PolyUS disabled');
    const [recentFillCount,positions]=await Promise.all([polyRecentTradeCount(p,market),polyPositions(p,(v,m)=>v===venue&&m===market,undefined,'emergency')]);
    if(positions.length>1)throw new Error('duplicate PolyUS recovery position');
    return {venueQty:positions[0]?.netYes??qty(0),recentFillCount};
  });
}
async function polyPositions(p:Pick<PolyClient,'request'>,scope?:MarketScope,onIgnored?:()=>void,priority:RequestPriority=false){
  const positions:Position[]=[];let cursor='';const seen=new Set<string>();
  for(let i=0;;i++){if(i>=100||seen.has(cursor))throw new Error('incomplete PolyUS position pagination');seen.add(cursor);const page=object(await p.request('GET','/v1/portfolio/positions?limit=100'+(cursor?'&cursor='+encodeURIComponent(cursor):''),undefined,priority));positions.push(...parsePositionSnapshot(page,scope,onIgnored));if(page.eof===true||(!page.nextCursor&&page.eof!==false))break;cursor=string(page.nextCursor);}
  return positions;
}
export async function kalshiAccount(k:Pick<KalshiClient,'request'>,scope?:MarketScope,strictCursor=false):Promise<AccountSnapshot>{
  return readContext({venue:'kalshi',operation:'account'},async()=>{
  const [balance,positions,orders]=await Promise.all([k.request('GET','/trade-api/v2/portfolio/balance'),kalshiPages(k,'/trade-api/v2/portfolio/positions?limit=200&count_filter=position','market_positions',false,100,strictCursor),kalshiPages(k,'/trade-api/v2/portfolio/orders?limit=200&status=resting','orders',false,100,strictCursor)]);
  const b=object(balance),free=b.balance_dollars!=null?privateMoney(b.balance_dollars,'Kalshi balance_dollars'):privateMoney(b.balance,'Kalshi balance',0)*10000n;
  const value=b.portfolio_value_dollars!=null?privateMoney(b.portfolio_value_dollars,'Kalshi portfolio_value_dollars'):privateMoney(b.portfolio_value,'Kalshi portfolio_value',0)*10000n;
  const ignored={positions:0,orders:0};
  return {venue:'kalshi',free,total:free+value,positions:positions.flatMap(raw=>{const p=object(raw),marketId=privateId(p.ticker,'Kalshi position ticker');if(scope&&!scope('kalshi',marketId)){if(externalExposure(p.position_fp))ignored.positions++;return [];}const netYes=privateQty(p.position_fp,'Kalshi position_fp',true);return [{marketId,netYes,available:netYes}];}),orders:scopedOrders(orders,'kalshi',scope,ignored),...(scope?{ignored}:{})};});
}
export async function polyAccount(p:Pick<PolyClient,'request'>,scope?:MarketScope):Promise<AccountSnapshot>{
  return readContext({venue:'polymarket-us',operation:'account'},async()=>{
  const [balances,orders]=await Promise.all([p.request('GET','/v1/account/balances'),p.request('GET','/v1/orders/open')]);
  const b=array(object(balances).balances).map(object).find(x=>x.currency==='USD');if(!b)throw new Error('missing USD account');const free=privateMoney(b.buyingPower,'PolyUS buyingPower'),cash=privateMoney(b.currentBalance,'PolyUS currentBalance'),total=cash+privateMoney(b.assetNotional??0,'PolyUS assetNotional');
  const ignored={positions:0,orders:0},positions=await polyPositions(p,scope,()=>ignored.positions++);
  return {venue:'polymarket-us',free,total:total>free?total:free,positions,orders:scopedOrders(array(object(orders).orders),'polymarket-us',scope,ignored),...(scope?{ignored}:{})};});
}
export async function orderStatus(k:Pick<KalshiClient,'request'>|undefined,p:Pick<PolyClient,'request'>|undefined,venue:Venue,id:string,priority:RequestPriority=false):Promise<OrderObservation>{
  if(venue==='kalshi'&&!k||venue==='polymarket-us'&&!p)throw new Error('order status on disabled venue');
  const x=venue==='kalshi'?object(await k!.request('GET','/trade-api/v2/portfolio/orders/'+encodeURIComponent(id),undefined,priority)):object(await p!.request('GET','/v1/order/'+encodeURIComponent(id),undefined,priority));
  const order=venue==='kalshi'?kalshiOrder(x.order):polyOrder(x.order);if(order.id!==id)throw new Error('order-status identity mismatch');return order;
}
export async function settlement(k:Pick<KalshiClient,'market'>|undefined,p:Pick<PolyClient,'publicGet'>|undefined,c:CanonicalContract):Promise<boolean|undefined>{
  return readContext({venue:c.venue,market:c.marketId,operation:'settlement'},async()=>{
  try{
    if(c.venue==='kalshi'){if(!k)throw new Error('Kalshi disabled');const x=object(object(await k.market(c.marketId)).market);if(x.status!=='finalized'&&x.status!=='settled')return;return x.result==='yes'?true:x.result==='no'?false:undefined;}
    if(!p)throw new Error('PolyUS disabled');
    const m=object(object(await p.publicGet('/v1/market/slug/'+encodeURIComponent(c.marketId))).market);if(m.slug!==c.marketId||m.closed!==true)return;
    const x=object(await p.publicGet('/v1/markets/'+encodeURIComponent(c.marketId)+'/settlement'));if(x.slug!==c.marketId)throw new Error('settlement identity mismatch');return x.settlement===1||x.settlement==='1'?true:x.settlement===0||x.settlement==='0'?false:undefined;
  }catch(e){if(e instanceof HttpError&&e.status===404)return;throw e;}});
}
