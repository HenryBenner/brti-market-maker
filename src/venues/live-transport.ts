import {qty} from '../core/fixed-point.js';
import type {CanonicalContract,Quote,Venue} from '../core/types.js';
import type {LiveTransport} from '../oms/live-manager.js';
import {array,object,string} from './common.js';
import {KalshiExecutor} from './kalshi/executor.js';
import type {KalshiClient} from './kalshi/client.js';
import {PolyExecutor} from './polymarket-us/executor.js';
import type {PolyClient} from './polymarket-us/client.js';
import {kalshiAccount,polyAccount,orderStatus} from './account.js';
export async function createLiveTransport(k:KalshiClient,p:PolyClient,polyReady:()=>boolean,groupLimitContracts:number,managed:()=>readonly CanonicalContract[]):Promise<LiveTransport>{
  if(!Number.isInteger(groupLimitContracts)||groupLimitContracts<1||groupLimitContracts>100)throw new Error('invalid order group contracts limit');
  const group=string(object(await new KalshiExecutor(k.request,'').createGroup(qty(groupLimitContracts*100))).order_group_id);
  const ke=new KalshiExecutor(k.request,group),pe=new PolyExecutor(p.request,polyReady);
  const accounts=()=>Promise.all([kalshiAccount(k),polyAccount(p)]);
  return {
    async place(q:Quote){if(q.contract.venue==='kalshi')return string(object(await ke.create(q)).order_id);const ids=array(object(await pe.create([q])).createdOrderIds);if(ids.length!==1)throw new Error('ambiguous PolyUS order response');return string(ids[0]);},
    cancel(venue:Venue,id:string,market:string){return venue==='kalshi'?ke.cancel(id,market):pe.cancel([{orderId:id,marketId:market}]);},
    inspect:(venue,id)=>orderStatus(k,p,venue,id),accounts,
    async emergency(){
      // Trigger the dedicated Kalshi group, independently of PolyUS cleanup. Never cancel unrelated markets.
      const results=await Promise.allSettled([ke.emergencyHalt(),(async()=>{const a=await polyAccount(p);const keys=new Set(managed().filter(c=>c.venue==='polymarket-us').map(c=>c.marketId));const orders=a.orders.filter(o=>keys.has(o.marketId));for(let i=0;i<orders.length;i+=20)await pe.cancel(orders.slice(i,i+20).map(o=>({orderId:o.id,marketId:o.marketId})));})()]);
      if(results.some(r=>r.status==='rejected'))throw new Error('emergency cancel was not confirmed');
    }
  };
}
