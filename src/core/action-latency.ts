import {AsyncLocalStorage} from 'node:async_hooks';

export interface OrderActionRef{market?:string;order_id?:string;client_id?:string}
export interface ActionTrigger{source:string;t_ws_recv:number|null;localRecvTsMs?:number;orders?:OrderActionRef[]}
const context=new AsyncLocalStorage<ActionTrigger>();
/** Epoch-like timestamps with sub-millisecond precision, on a monotonic clock. */
export const actionClock=()=>performance.timeOrigin+performance.now();
export const actionTrigger=()=>context.getStore();
export function withActionTrigger<T>(trigger:ActionTrigger,fn:()=>T):T{return context.run(trigger,fn);}
export function withOrderRefs<T>(orders:OrderActionRef[],fn:()=>T):T{return withActionTrigger({...(actionTrigger()??{source:'non_ws',t_ws_recv:null}),orders},fn);}
export function wsReceipt<T>(source:string,handler:(event:T)=>void):(event:T)=>void{
  return event=>withActionTrigger({source,t_ws_recv:actionClock(),localRecvTsMs:Date.now()},()=>handler(event));
}
export interface RestActionLatency{
  venue:'kalshi'|'polymarket-us';action:string;method:string;path:string;source:string;
  t_ws_recv:number|null;t_send:number;t_ack:number|null;internal_lag_ms:number|null;network_lag_ms:number|null;
  http_status:number|null;batch_size:number;orders:OrderActionRef[];err:string;
}
export type LatencyObserver=(event:RestActionLatency)=>void;
function orderItems(body:unknown,path:string){
  const root=body&&typeof body==='object'?body as Record<string,unknown>:{};
  const items=Array.isArray(root.orders)?root.orders:[root];
  const id=path.match(/\/orders\/([^/]+)(?:\/(?:decrease|amend))?$/)?.[1];
  const str=(v:unknown)=>typeof v==='string'?v:undefined;
  return items.map(raw=>{const x=raw&&typeof raw==='object'?raw as Record<string,unknown>:{};return {market:str(x.ticker??x.market_ticker??x.marketSlug),order_id:str(x.order_id??x.orderId)??(id!=='batched'?id:undefined),client_id:str(x.client_order_id??x.clientOrderId)};});
}
export function restAction(path:string,method:string){
  if(method==='GET')return undefined;
  if(path.includes('/order_groups/'))return path.endsWith('/trigger')?'group_trigger':path.endsWith('/create')?'group_create':undefined;
  if(path.endsWith('/decrease'))return 'decrease';if(path.endsWith('/amend')||path.endsWith('/modify'))return 'modify';
  if(method==='DELETE'||path.endsWith('/cancel'))return 'cancel';
  if(method==='POST'&&(path.endsWith('/orders')||path.endsWith('/orders/batched')))return 'create';
  return undefined;
}
export function actionLatency(venue:RestActionLatency['venue'],action:string,path:string,method:string,body:unknown,trigger:ActionTrigger|undefined,send:number,ack:number|null,status:number|null,err=''):RestActionLatency{
  const orders=action.startsWith('group_')?[]:trigger?.orders??orderItems(body,path),received=trigger?.t_ws_recv??null;
  return {venue,action,method,path,source:trigger?.source??'non_ws',t_ws_recv:received,t_send:send,t_ack:ack,internal_lag_ms:received===null?null:send-received,network_lag_ms:ack===null?null:ack-send,http_status:status,batch_size:orders.length,orders,err};
}
