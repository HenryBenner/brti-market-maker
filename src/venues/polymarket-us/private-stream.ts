import {externalExposure,type MarketScope} from '../market-scope.js';
import {PolySequence} from './sequence.js';
import {polyProcessingDelayMessage} from './processing-delay.js';
import {wsReceipt,actionTrigger} from '../../core/action-latency.js';
import type { Position,FillEvent } from "../../core/types.js";
import { array,object,string,nativeSocket,socketJson,errorDetails,transientReadError,VenueReadError,type SocketFactory } from "../common.js";
import type { PolyClient } from "./client.js";
import {polyOrder,type OrderObservation} from "../account.js";
import {privateQty,privateMoney,privateFlag,privateId,privatePrice,privateErrorMessage,privateSocketReason,privateSubscriptionError,reportPrivateFrameError} from "../private-schema.js";
import {logThrottled} from "../../core/logger.js";
const nonempty=(value:unknown)=>typeof value==="string"&&value.trim().length>0?value:undefined;
function metadataSlug(p?:Record<string,unknown>){return p?.marketMetadata==null?undefined:nonempty(object(p.marketMetadata).slug);}
function positionIdSlug(id:unknown){
  if(typeof id!=="string")return undefined;
  const first=id.indexOf(":"),second=id.indexOf(":",first+1);
  return first>0&&second>first+1?nonempty(id.slice(second+1)):undefined;
}
function positionMarketId(p:Record<string,unknown>,envelope?:Record<string,unknown>,before?:Record<string,unknown>){
  const slug=nonempty(p.marketSlug)??nonempty(envelope?.marketSlug)??metadataSlug(p)??metadataSlug(before)??positionIdSlug(p.positionId)??positionIdSlug(before?.positionId);
  if(!slug)throw new Error("missing PolyUS position market slug");
  return slug;
}
export function parsePolyPosition(raw:unknown,marketId?:string):Position{
  const p=object(raw);return {marketId:privateId(marketId??positionMarketId(p),'PolyUS position market slug'),netYes:privateQty(p.netPositionDecimal??p.netPosition,'PolyUS netPosition',true),available:privateQty(p.qtyAvailableDecimal??p.qtyAvailable??0,'PolyUS qtyAvailable',true)};
}
export function parsePositionSnapshot(raw:unknown,scope?:MarketScope,onIgnored=()=>{}):Position[]{
  const positions=object(raw).positions;
  const parse=(raw:unknown,id?:string)=>{
    const p=object(raw),marketId=privateId(id??positionMarketId(p),'PolyUS position market slug');
    if(scope&&!scope('polymarket-us',marketId)){
      // Object keys are slugs in V1. Refuse conflicting explicit managed identity.
      if((nonempty(p.marketSlug)??metadataSlug(p)??positionIdSlug(p.positionId))&&scope('polymarket-us',positionMarketId(p)))throw new Error('PolyUS position snapshot identity mismatch');
      if(externalExposure(p.netPositionDecimal??p.netPosition))onIgnored();
      return [];
    }
    return [parsePolyPosition(p,marketId)];
  };
  if(Array.isArray(positions))return positions.flatMap(p=>parse(p));
  return Object.entries(object(positions)).flatMap(([id,p])=>parse(p,id));
}
export function parsePolyFill(raw:unknown,localRecvTsMs=actionTrigger()?.localRecvTsMs):FillEvent|undefined{
  const f=object(raw);if(!('orderSubscriptionUpdate' in f))return;
  const x=object(object(f.orderSubscriptionUpdate).execution);
  if(x.type!=="EXECUTION_TYPE_PARTIAL_FILL"&&x.type!=="EXECUTION_TYPE_FILL")return;
  const order=object(x.order),intent=string(order.intent);
  const side=intent==="ORDER_INTENT_BUY_LONG"||intent==="ORDER_INTENT_SELL_SHORT"?"BID":intent==="ORDER_INTENT_BUY_SHORT"||intent==="ORDER_INTENT_SELL_LONG"?"ASK":undefined;
  if(!side)throw new Error("unknown PolyUS fill intent");
  // SDK V1 Execution uses optional boolean aggressor and optional Amount commissionNotionalCollected.
  const fee=x.commissionNotionalCollected==null?undefined:object(x.commissionNotionalCollected),px=object(x.lastPx);
  const feeMicros=privateMoney(fee?.value??0,'PolyUS commissionNotionalCollected.value');
  if((fee?.currency!=null&&fee.currency!=="USD")||(feeMicros!==0n&&fee?.currency!=="USD")||px.currency!=="USD")throw new Error("invalid execution currency");
  const atMs=Date.parse(string(x.transactTime)),size=privateQty(x.lastShares,'PolyUS lastShares'),aggressor=privateFlag(x.aggressor,'PolyUS aggressor');
  if(!Number.isSafeInteger(atMs)||size<=0)throw new Error("invalid PolyUS execution");
  return {venue:"polymarket-us",marketId:privateId(order.marketSlug,'PolyUS order.marketSlug'),orderId:privateId(order.id,'PolyUS order.id'),fillId:privateId(x.id,'PolyUS execution.id'),side,price:privatePrice(px.value,'PolyUS lastPx.value'),qty:size,fee:feeMicros,atMs,...(localRecvTsMs===undefined?{}:{venueFillTsMs:atMs,localRecvTsMs}),maker:aggressor===undefined?undefined:!aggressor};
}
export function parsePolyOrderUpdate(raw:unknown):OrderObservation|undefined{
  const f=object(raw);if(!('orderSubscriptionUpdate' in f))return;
  const x=object(object(f.orderSubscriptionUpdate).execution),type=string(x.type);
  if(!x.order)throw new Error("PolyUS execution missing order state");
  const obs=polyOrder(x.order);
  // REPLACE is never enabled in the current OMS. Preserve it for fail-closed handling,
  // and never interpret a modify rejection as cancellation of the original resting order.
  // Optional diagnostic text only; never infer a terminal state from the label.
  const delay=type==="EXECUTION_TYPE_REJECTED"&&[x.text,x.message,x.rejectReason,x.rejectMessage,object(x.order).rejectReason].some(polyProcessingDelayMessage);
  return {...obs,executionType:obs.executionType??type,...(delay?{processingDelay:true}:{} )};
}
function balanceSnapshot(raw:unknown){
  const balances=array(object(raw).balances).map(object);
  if(!balances.some(b=>b.currency==='USD'))throw new Error('missing USD account');
  // These private snapshots signal subscription readiness, NOT usable collateral.
  // Actual buying power and balances are required separately by REST reconciliation.
  for(const b of balances){privateId(b.currency,'PolyUS balance currency');if(b.currency==='USD')for(const name of ['buyingPower','currentBalance','assetNotional'])if(b[name]!=null)privateMoney(b[name],'PolyUS balance '+name);}
}
export type PolyPrivateDisconnect={kind:'rotation'|'transport'|'fatal';closeCode?:number};
// Never classify authentication/policy failures as routine rotation, even with a 1001 code.
const authFailure=(reason:string)=>/\b(?:401|403|4401|4403|unauthorized|unauthenticated|forbidden|auth(?:entication|orization) (?:failed|failure|required|error)|invalid (?:(?:api|access|private|public) )?(?:key|signature|credentials)|access denied)\b/i.test(reason);
export function polyPrivateClose(event:Event):PolyPrivateDisconnect{
  const e=event as CloseEvent,code=e.code,reason=e.reason??'';
  if(authFailure(reason)||[4001,4003,4401,4403].includes(code))return {kind:'fatal',closeCode:code};
  if(code===1001||/max connection age/i.test(reason))return {kind:'rotation',closeCode:code};
  return {kind:[1000,1005,1006,1011,1012,1013].includes(code)?'transport':'fatal',closeCode:code};
}
export class PolyPrivateStream{
  private socket?:WebSocket;
  private bootstrapped=false;private ordersReady=false;private balanceReady=false;private generation=0;
  private positions=new Map<string,Position>();
  private queued:Record<string,unknown>[]=[];
  constructor(private readonly client:Pick<PolyClient,"positions"|"auth"|"request">,private readonly onFrame:(frame:Record<string,unknown>)=>void,private readonly onDisconnect:(s:string,detail:PolyPrivateDisconnect)=>void,private readonly factory:SocketFactory=nativeSocket,private readonly scope?:MarketScope,private readonly onIgnored=()=>{}){}
  get ready(){return this.bootstrapped&&this.ordersReady&&this.balanceReady&&this.socket?.readyState===WebSocket.OPEN;}
  get snapshot(){return [...this.positions.values()];}
  connect(){
    const gen=++this.generation;this.socket?.close();this.bootstrapped=this.ordersReady=this.balanceReady=false;this.queued=[];this.positions.clear();
    const path="/v1/ws/private",ws=this.factory("wss://api.polymarket.us"+path,this.client.auth.headers("GET",path));this.socket=ws;
    let failed=false;const sequence=new PolySequence();
    const current=()=>!failed&&gen===this.generation&&ws.readyState===WebSocket.OPEN;
    const fail=(reason:string,detail:PolyPrivateDisconnect={kind:'fatal'})=>{if(failed||gen!==this.generation)return;failed=true;this.bootstrapped=this.ordersReady=this.balanceReady=false;this.onDisconnect(reason,detail);ws.close();};
    const badFrame=(f:Record<string,unknown>|undefined,e:unknown)=>{const reason=reportPrivateFrameError('polymarket-us',f,e);fail('PolyUS private frame error: '+reason);};
    const bootstrapFailure=(stage:string,e:unknown)=>{if(!current())return;logThrottled('PolyUS private REST bootstrap failed',stage,{venue:'polymarket-us',stage,...errorDetails(e)},5000);const reason='PolyUS REST '+stage+' bootstrap failed: '+privateErrorMessage(e);fail(reason,{kind:!authFailure(reason)&&transientReadError(new VenueReadError({venue:'polymarket-us',operation:'account'},e))?'transport':'fatal'});};
    ws.addEventListener("open",()=>{try{if(!current())return;for(const type of ["ORDER","ORDER_SNAPSHOT","POSITION","ACCOUNT_BALANCE"])ws.send(JSON.stringify({subscribe:{requestId:type,subscriptionType:"SUBSCRIPTION_TYPE_"+type}}));
      void this.client.positions().then(raw=>{if(!current())return;for(const p of parsePositionSnapshot(raw,this.scope,this.onIgnored))this.positions.set(p.marketId,p);this.bootstrapped=true;for(const f of this.queued){try{this.apply(f);}catch(e){badFrame(f,e);break;}}this.queued=[];}).catch(e=>bootstrapFailure('position',e));
      void this.client.request("GET","/v1/account/balances").then(raw=>{if(!current())return;balanceSnapshot(raw);this.balanceReady=true;}).catch(e=>bootstrapFailure('balance',e));
    }catch(e){fail('PolyUS private subscription failed: '+privateErrorMessage(e));}});
    ws.addEventListener("message",wsReceipt<MessageEvent>("poly_private",evt=>{let f:Record<string,unknown>|undefined;try{if(!current())return;f=socketJson(evt.data);if(!Object.keys(f).length)throw new Error('empty PolyUS private frame');if(f.error!=null)throw privateSubscriptionError('subscription error',f.error);
      const channel='orderSubscriptionSnapshot' in f?'ORDER_SNAPSHOT':'orderSubscriptionUpdate' in f?'ORDER':'positionSubscription' in f?'POSITION':'accountBalancesSnapshot' in f?'ACCOUNT_BALANCE':undefined;
      if(channel&&!sequence.accept('private:'+channel,f))return;
      if('orderSubscriptionSnapshot' in f){const s=object(f.orderSubscriptionSnapshot);if(s.orders!=null)for(const o of array(s.orders)){if(this.scope&&!this.scope('polymarket-us',privateId(object(o).marketSlug,'PolyUS order.marketSlug'))){this.onIgnored();continue;}polyOrder(o);}if(f.requestId==="ORDER_SNAPSHOT")this.ordersReady=s.eof===true;}
      if('accountBalancesSnapshot' in f){balanceSnapshot(f.accountBalancesSnapshot);this.balanceReady=true;}
      if(!this.bootstrapped&&'positionSubscription' in f)this.queued.push(f);else this.apply(f);
    }catch(e){badFrame(f,e);}}));
    ws.addEventListener("close",evt=>fail("PolyUS private stream closed"+privateSocketReason(evt),polyPrivateClose(evt)));ws.addEventListener("error",evt=>{const reason="PolyUS private stream error"+privateSocketReason(evt);fail(reason,{kind:authFailure(reason)?'fatal':'transport'});});return ws;
  }
  private apply(f:Record<string,unknown>){
    if('positionSubscription' in f){
      const x=object(f.positionSubscription);
      const after=x.afterPosition==null?undefined:object(x.afterPosition),before=x.beforePosition==null?undefined:object(x.beforePosition);
      const p=after??before;
      if(!p)throw new Error("missing PolyUS position before and after state");
      const marketId=positionMarketId(p,x,before);
      if(this.scope&&!this.scope('polymarket-us',marketId)){this.onIgnored();return;}
      if(after){
        if(after.netPositionDecimal==null&&after.netPosition==null){
          // A partial WS position update is informational. Do not fabricate a flat
          // authoritative position or overwrite a known net with zero. REST remains required.
          privateQty(after.qtyAvailableDecimal??after.qtyAvailable??0,'PolyUS qtyAvailable',true);
          logThrottled('PolyUS position update missing net quantity; preserving last snapshot',marketId,{venue:'polymarket-us',market:marketId},5000);
        }else{const pos=parsePolyPosition(after,marketId);this.positions.set(pos.marketId,pos);}
      }
      else this.positions.delete(marketId);
    }
    this.onFrame(f);
  }
  close(){this.generation++;this.bootstrapped=this.ordersReady=this.balanceReady=false;this.socket?.close();}
}

