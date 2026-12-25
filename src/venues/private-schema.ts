import {decimalInt,parsePrice,parseQty,type QtyInt} from '../core/fixed-point.js';
import type {Venue} from '../core/types.js';
import {logThrottled} from '../core/logger.js';
import {decimal,string,redactDiagnosticText} from './common.js';

// Null defaults belong at the schema field, never in the generic decimal parser.
function field<T>(name:string,fn:()=>T):T{
  try{return fn();}catch(e){throw new Error(name+': '+(e instanceof Error?e.message:String(e)),{cause:e});}
}
export function privateQty(value:unknown,name:string,signed=false):QtyInt{
  return field(name,()=>{const n=parseQty(decimal(value));if(!signed&&n<0)throw new Error('negative quantity');return n;});
}
export const privatePrice=(value:unknown,name:string)=>field(name,()=>parsePrice(decimal(value)));
export const privateMoney=(value:unknown,name:string,places=6)=>field(name,()=>BigInt(decimalInt(decimal(value),places)));
export const privateId=(value:unknown,name:string)=>field(name,()=>{const s=string(value);if(!s.trim())throw new Error('empty identifier');return s;});
export function privateFlag(value:unknown,name:string):boolean|undefined{
  if(value==null)return undefined;if(typeof value!=='boolean')throw new Error(name+': expected boolean');return value;
}

const record=(v:unknown):Record<string,unknown>|undefined=>v!==null&&typeof v==='object'&&!Array.isArray(v)?v as Record<string,unknown>:undefined;
// Only allowlisted identifiers and field shapes. Never stringify a raw frame, headers,
// balances, credential values, or a JSON.parse error (which can echo input text).
const token=(v:unknown)=>typeof v==='string'&&/^[A-Za-z0-9_.:-]{1,128}$/.test(v)?v:undefined;
const sensitive=/auth|secret|password|token|signature|access.?key|api.?key|credential|private.?key|headers/i;
const safeKeys=(x:Record<string,unknown>|undefined)=>Object.keys(x??{}).slice(0,32).map(k=>sensitive.test(k)||!token(k)?'[redacted]':k);
const shape=(x:Record<string,unknown>|undefined,names:readonly string[])=>Object.fromEntries(names.map(k=>{const v=x?.[k];return [k,v===undefined?'missing':v===null?'null':Array.isArray(v)?'array':typeof v];}));
export function privateErrorMessage(error:unknown){
  if(error instanceof SyntaxError)return 'invalid JSON frame';
  const s=error instanceof Error?error.message:String(error);
  return redactDiagnosticText(s).slice(0,512);
}
export function privateSocketReason(event:Event){
  const e=event as Event&{error?:unknown;message?:string;code?:number;reason?:string};
  const message=e.error!=null?privateErrorMessage(e.error):typeof e.message==='string'&&e.message?privateErrorMessage(e.message):typeof e.reason==='string'&&e.reason?privateErrorMessage(e.reason):undefined;
  return (typeof e.code==='number'?' (code '+e.code+')':'')+(message?': '+message:'');
}
export function privateSubscriptionError(prefix:string,raw:unknown){
  const e=record(raw),code=typeof e?.code==='number'?e.code:token(e?.code),message=typeof e?.message==='string'?e.message:typeof e?.msg==='string'?e.msg:undefined;
  return new Error(prefix+(code!==undefined?' (code '+code+')':'')+(message?': '+privateErrorMessage(message):''));
}
export function reportPrivateFrameError(venue:Venue,frame:Record<string,unknown>|undefined,error:unknown){
  const f=frame??{},msg=record(f.msg),execution=record(record(f.orderSubscriptionUpdate)?.execution),order=record(execution?.order)??msg;
  const position=record(f.positionSubscription),after=record(position?.afterPosition),before=record(position?.beforePosition),p=after??before;
  const kind=token(f.subscriptionType)??token(f.type)??['orderSubscriptionUpdate','positionSubscription','accountBalancesSnapshot','orderSubscriptionSnapshot','accountBalancesUpdate','error'].find(k=>k in f);
  const reason=privateErrorMessage(error),executionType=token(execution?.type);
  const market=token(order?.marketSlug??order?.market_ticker??order?.ticker??position?.marketSlug??p?.marketSlug??record(p?.marketMetadata)?.slug);
  const orderId=token(order?.id??order?.order_id),code=record(f.error??(f.type==='error'?msg:undefined))?.code;
  logThrottled('Private WS frame diagnostic',venue+':'+kind+':'+executionType+':'+reason,{venue,topLevelKeys:safeKeys(frame),subscriptionType:kind,executionType,orderId,market,...(venue==='kalshi'?{ticker:market}:{marketSlug:market}),error:reason,errorCode:typeof code==='number'?code:token(code),
    ...(p?{positionFields:shape(p,['netPositionDecimal','netPosition','qtyAvailableDecimal','qtyAvailable','marketMetadata','positionId'])}:{}),
    ...(order?{orderFields:shape(order,['cumQuantity','leavesQuantity','quantity','fill_count_fp','remaining_count_fp','count_fp','yes_price_dollars','fee_cost'])}:{}),
    ...(execution?{executionFields:shape(execution,['lastShares','lastPx','commissionNotionalCollected','aggressor'])}:{})},5000);
  return reason;
}
