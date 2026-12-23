import {qty,type QtyInt} from '../core/fixed-point.js';
import type {CanonicalContract,Quote,Venue} from '../core/types.js';
import type {LiveTransport} from '../oms/live-manager.js';
import {array,object,string,type RequestPriority} from './common.js';
import {KalshiExecutor} from './kalshi/executor.js';
import type {KalshiClient} from './kalshi/client.js';
import {PolyExecutor} from './polymarket-us/executor.js';
import type {PolyClient} from './polymarket-us/client.js';
import {kalshiAccount,polyAccount,orderStatus,kalshiRecentOrders,kalshiOpenOrders,polyOpenOrders,polyRecentTradeCount,type OrderObservation} from './account.js';
import {logThrottled} from '../core/logger.js';

type Entry={orderId:string;marketId:string};
export async function createLiveTransport(k:KalshiClient,p:PolyClient,polyReady:()=>boolean,groupLimitContracts:number,managed:()=>readonly CanonicalContract[],clipMax?:QtyInt):Promise<LiveTransport>{
  if(!Number.isInteger(groupLimitContracts)||groupLimitContracts<1||groupLimitContracts>100)throw new Error('invalid order group contracts limit');
  const routing=new KalshiExecutor(k.request,''),pe=new PolyExecutor(p.request,polyReady);
  const groups=new Map<number,{id:string;executor:KalshiExecutor}>(),attempted=new Set<number>();
  let halted=false;
  const ensureGroups=async(contracts:readonly CanonicalContract[])=>{
    for(const c of contracts.filter(c=>c.venue==='kalshi')){
      const index=c.exchangeIndex;
      if(index===undefined||!Number.isSafeInteger(index)||index<0){logThrottled('Kalshi live market blocked: missing exchange_index',c.marketId,{market:c.marketId},15000);continue;}
      if(attempted.has(index)||halted)continue;attempted.add(index);
      try{
        const response=object(await routing.createGroup(qty(groupLimitContracts*100),index)),id=string(response.order_group_id);
        if(response.exchange_index!==undefined&&response.exchange_index!==index)throw new Error('order group shard mismatch');
        if([...groups.values()].some(g=>g.id===id))throw new Error('duplicate order group ID');
        const executor=new KalshiExecutor(k.request,id,index);groups.set(index,{id,executor});
        if(halted)await executor.emergencyHalt();
      }catch(e){logThrottled('Kalshi live shard blocked: order group creation failed',String(index),{exchangeIndex:index,reason:String(e)},15000);}
    }
  };
  const compatible=(q:Quote)=>clipMax===undefined||q.qty<=clipMax&&q.contract.minimumQty<=clipMax;
  const readyForQuote=(q:Quote)=>!halted&&compatible(q)&&(q.contract.venue!=='kalshi'||q.contract.exchangeIndex!==undefined&&groups.has(q.contract.exchangeIndex));
  const check=(q:Quote)=>{if(!readyForQuote(q))throw new Error('live quote blocked by clip cap, halt or missing shard group');};
  const executor=(q:Quote)=>{check(q);return groups.get(q.contract.exchangeIndex!)!.executor;};
  const accounts=()=>Promise.all([kalshiAccount(k),polyAccount(p)]);
  const openOrders=async()=> (await Promise.all([kalshiOpenOrders(k,'emergency'),polyOpenOrders(p,'emergency')])).flat();
  async function cancelEntries(venue:Venue,entries:readonly Entry[],priority:RequestPriority){
    const size=venue==='kalshi'?k.cancelBatchSize:20;
    const failures:unknown[]=[];
    for(let i=0;i<entries.length;i+=size){
      const chunk=entries.slice(i,i+size);
      try{
      if(venue==='kalshi'){
        const rows=array(object(await routing.batchCancel(chunk,priority)).orders).map(object);
        if(rows.some(r=>r.error)||chunk.some(e=>!rows.some(r=>r.order_id===e.orderId)))throw new Error('incomplete Kalshi cancel response');
      }else{
        const ids=array(object(await pe.cancel(chunk,priority)).canceledOrderIds);
        if(chunk.some(e=>!ids.includes(e.orderId)))throw new Error('incomplete PolyUS cancel acknowledgement');
      }
      }catch(e){failures.push(e);}
    }
    if(failures.length)throw new Error(venue+' cancel chunks unconfirmed: '+failures.length);
  }
  await ensureGroups(managed());
  return {
    deferCancelConfirmation:true,ensureGroups,readyForQuote,trackedGroup:id=>[...groups.values()].some(g=>g.id===id),openOrders,
    async placeBatch(venue,quotes){
      for(const q of quotes)check(q);
      if(venue==='kalshi'){
        const byShard=new Map<number,Quote[]>(),ids=new Map<string,string>();
        for(const q of quotes){const index=q.contract.exchangeIndex!,xs=byShard.get(index)??[];xs.push(q);byShard.set(index,xs);}
        for(const xs of byShard.values())for(let i=0;i<xs.length;i+=k.createBatchSize){
          const chunk=xs.slice(i,i+k.createBatchSize);for(const q of chunk)check(q);
          const rows=array(object(await executor(chunk[0]).batchCreate(chunk)).orders).map(object);
          for(const row of rows){if(row.error)throw new Error('Kalshi batch create rejected');const client=string(row.client_order_id);if(!chunk.some(q=>q.clientId===client)||ids.has(client))throw new Error('unmatched Kalshi batch response');ids.set(client,string(row.order_id));}
        }
        return ids;
      }
      const ids=array(object(await pe.create(quotes)).createdOrderIds);if(ids.length!==quotes.length)throw new Error('ambiguous PolyUS batch response');return new Map(quotes.map((q,i)=>[q.clientId,string(ids[i])]));
    },
    cancelBatch:(venue,orders)=>cancelEntries(venue,orders.map(o=>({orderId:o.venueOrderId!,marketId:o.contract.marketId})),halted?'emergency':true),
    decrease:(order,remaining)=>routing.decrease(order,remaining),
    async place(q:Quote){check(q);if(q.contract.venue==='kalshi')return string(object(await executor(q).create(q)).order_id);const ids=array(object(await pe.create([q])).createdOrderIds);if(ids.length!==1)throw new Error('ambiguous PolyUS order response');return string(ids[0]);},
    cancel(venue:Venue,id:string,market:string){return venue==='kalshi'?routing.cancel(id,market,halted?'emergency':true):pe.cancel([{orderId:id,marketId:market}],halted?'emergency':true);},
    inspect:(venue,id)=>orderStatus(k,p,venue,id,halted?'emergency':true),accounts,
    async reconcileCreate(orders){
      const matched=new Map<string,OrderObservation>(),byMarket=new Map<string,typeof orders[number][]>();
      for(const o of orders){const key=o.contract.venue+':'+o.contract.marketId,xs=byMarket.get(key)??[];xs.push(o);byMarket.set(key,xs);}
      await Promise.all([...byMarket.values()].map(async xs=>{
        const first=xs[0],market=first.contract.marketId;
        if(first.contract.venue==='kalshi'){
          const recent=await kalshiRecentOrders(k,market,Math.min(...xs.map(x=>x.createdMs??x.updatedMs)));
          for(const o of xs){const found=recent.filter(r=>r.clientId===o.clientId&&r.marketId===market);if(found.length===1)matched.set(o.clientId,found[0]);}
        }else{
          // No clientOrderId in V1 CreateOrderParams or Order. Do not infer identity or absence from a lookalike.
          const [open,tradeCount]=await Promise.all([polyOpenOrders(p,'emergency',market),polyRecentTradeCount(p,market)]);
          logThrottled('PolyUS ambiguous create REST reconciliation',market,{market,openOrders:open.length,recentTrades:tradeCount},1000);
          for(const o of xs)if(o.venueOrderId){
            const found=open.find(r=>r.id===o.venueOrderId)??await orderStatus(k,p,'polymarket-us',o.venueOrderId,'emergency');
            if(found.marketId===market&&found.id===o.venueOrderId)matched.set(o.clientId,{...found,clientId:o.clientId});
          }
        }
      }));
      return matched;
    },
    async emergency(){
      halted=true;k.blockPlacements();p.blockPlacements();
      // Trigger all shards before other cleanup. Even a failed trigger must not prevent REST cancellation.
      const triggers=[...groups.values()].map(g=>g.executor.emergencyHalt());
      const keys=new Set(managed().map(c=>c.venue+':'+c.marketId));
      const cleanup=async(venue:Venue)=>{
        const snapshot=()=>venue==='kalshi'?kalshiOpenOrders(k,'emergency'):polyOpenOrders(p,'emergency');
        const orders=(await snapshot()).filter(o=>keys.has(venue+':'+o.marketId));
        await cancelEntries(venue,orders.map(o=>({orderId:o.id,marketId:o.marketId})),'emergency').catch(()=>{});
        if((await snapshot()).some(o=>keys.has(venue+':'+o.marketId)))throw new Error(venue+' emergency cleanup still has open orders');
      };
      const results=await Promise.allSettled([...triggers,cleanup('kalshi'),cleanup('polymarket-us')]);
      if(results.some(r=>r.status==='rejected'))throw new Error('emergency cancel was not confirmed');
    }
  };
}
