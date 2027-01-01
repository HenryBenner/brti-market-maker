import {actionClock,withCreateQueueWait} from '../core/action-latency.js';
import {ALL_VENUES} from '../config/live-venues.js';
import {strategySettings} from '../config/strategy.js';
import {qty,parseQty,type QtyInt} from '../core/fixed-point.js';
import type {CanonicalContract,Quote,Venue} from '../core/types.js';
import type {LiveTransport,BatchPlacementResult} from '../oms/live-manager.js';
import {array,object,string,decimal,HttpError,errorDetails,readContext,sleepMs,type RequestPriority} from './common.js';
import {KalshiExecutor,isKalshiPostOnlyCross} from './kalshi/executor.js';
import {KalshiCreateSkipped,type CreateSkipReason} from './kalshi/create-guard.js';
import type {KalshiClient} from './kalshi/client.js';
import {PolyExecutor} from './polymarket-us/executor.js';
import {PolyCreateSkipped} from './polymarket-us/create-guard.js';
import type {PolyClient} from './polymarket-us/client.js';
import {kalshiAccount,polyAccount,orderStatus,kalshiRecentOrders,kalshiRecentFillEvidence,kalshiOpenOrders,polyOpenOrders,polyRecentTradeCount,positionRecoveryEvidence,type OrderObservation} from './account.js';
import type {MarketScope} from './market-scope.js';
import {log,logThrottled} from '../core/logger.js';

type Entry={orderId:string;marketId:string};
export async function readEnabledAccounts(k:KalshiClient|undefined,p:PolyClient|undefined,venues:readonly Venue[],scope?:MarketScope){
  return Promise.all(venues.map(venue=>{if(venue==='kalshi'&&k)return kalshiAccount(k,scope);if(venue==='polymarket-us'&&p)return polyAccount(p,scope);throw new Error('missing enabled account client: '+venue);}));
}
export async function createLiveTransport(k:KalshiClient|undefined,p:PolyClient|undefined,polyReady:()=>boolean,groupLimitContracts:number,managed:()=>readonly CanonicalContract[],clipMax?:QtyInt,initialWindowEndMs?:number,marketScope?:MarketScope,maxNetPosition=strategySettings().maxNetPosition,enabledVenues:readonly Venue[]=ALL_VENUES):Promise<LiveTransport>{
  if(!enabledVenues.length||enabledVenues.includes('kalshi')&&!k||enabledVenues.includes('polymarket-us')&&!p)throw new Error('missing enabled live client');
  if(!Number.isInteger(groupLimitContracts)||groupLimitContracts<1||groupLimitContracts>100)throw new Error('invalid order group contracts limit');
  const routing=enabledVenues.includes('kalshi')?new KalshiExecutor(k!.request,''):undefined,pe=enabledVenues.includes('polymarket-us')?new PolyExecutor(p!.request,polyReady):undefined;
  const groups=new Map<number,{id:string;executor:KalshiExecutor}>(),attempted=new Set<number>();
  let halted=false,groupWindowEnd=initialWindowEndMs,rotating=false;
  const allGroupIds=new Set<string>();
  const inScope=(venue:Venue,market:string)=>enabledVenues.includes(venue)&&(!marketScope||marketScope(venue,market));
  const requireVenue=(venue:Venue)=>{if(!enabledVenues.includes(venue))throw new Error('live action on disabled venue: '+venue);};
  const requireScope=(venue:Venue,market:string)=>{if(!inScope(venue,market))throw new Error('live action outside managed market scope');};
  const ensureGroups=async(contracts:readonly CanonicalContract[])=>{
    for(const c of contracts.filter(c=>c.venue==='kalshi'&&inScope(c.venue,c.marketId))){
      const index=c.exchangeIndex;
      if(index===undefined||!Number.isSafeInteger(index)||index<0){logThrottled('Kalshi live market blocked: missing exchange_index',c.marketId,{market:c.marketId},15000);continue;}
      if(attempted.has(index)||halted)continue;attempted.add(index);
      try{
        const response=object(await routing!.createGroup(qty(groupLimitContracts*100),index)),id=string(response.order_group_id);
        if(response.exchange_index!==undefined&&response.exchange_index!==index)throw new Error('order group shard mismatch');
        if(allGroupIds.has(id))throw new Error('duplicate order group ID');
        allGroupIds.add(id);
        const executor=new KalshiExecutor(k!.request,id,index);groups.set(index,{id,executor});
        if(halted)await executor.emergencyHalt();
      }catch(e){logThrottled('Kalshi live shard blocked: order group creation failed',String(index),{venue:'kalshi',exchangeIndex:index,...errorDetails(e)},15000);}
    }
  };
  const compatible=(q:Quote)=>clipMax===undefined||q.qty<=clipMax&&q.contract.minimumQty<=clipMax;
  const readyForQuote=(q:Quote)=>!halted&&!rotating&&inScope(q.contract.venue,q.contract.marketId)&&compatible(q)&&(q.contract.venue!=='kalshi'||q.contract.exchangeIndex!==undefined&&groups.has(q.contract.exchangeIndex)&&(groupWindowEnd===undefined||q.contract.windowEndMs===groupWindowEnd&&Date.now()<groupWindowEnd));
  const check=(q:Quote)=>{if(!readyForQuote(q))throw new Error('live quote blocked by clip cap, halt or missing shard group');};
  const executor=(q:Quote)=>{check(q);return groups.get(q.contract.exchangeIndex!)!.executor;};
  const accounts=()=>readEnabledAccounts(k,p,enabledVenues,marketScope);
  const openOrders=async()=> (await Promise.all(enabledVenues.map(venue=>venue==='kalshi'?kalshiOpenOrders(k!,'emergency',marketScope):polyOpenOrders(p!,'emergency',undefined,marketScope)))).flat();
  async function cancelEntries(venue:Venue,entries:readonly Entry[],priority:RequestPriority){
    requireVenue(venue);for(const e of entries)requireScope(venue,e.marketId);
    const size=venue==='kalshi'?k!.cancelBatchSize:20;
    const failures:unknown[]=[];
    for(let i=0;i<entries.length;i+=size){
      const chunk=entries.slice(i,i+size);
      try{
      if(venue==='kalshi'){
        const rows=array(object(await routing!.batchCancel(chunk,priority)).orders).map(object);
        if(rows.some(r=>r.error)||chunk.some(e=>rows.filter(r=>r.order_id===e.orderId).length!==1)){
          for(const row of rows.filter(r=>r.error!=null)){const e=object(row.error);log('Kalshi cancel entry failed',{venue,orderId:row.order_id,market:chunk.find(x=>x.orderId===row.order_id)?.marketId,...errorDetails(new HttpError(200,'DELETE','/trade-api/v2/portfolio/events/orders/batched',undefined,typeof e.code==='string'?e.code:undefined,typeof e.details==='string'?e.details:undefined,typeof e.message==='string'?e.message:undefined))});}
          throw new Error('incomplete Kalshi cancel response');
        }
      }else{
        const ids=array(object(await pe!.cancel(chunk,priority)).canceledOrderIds);
        if(chunk.some(e=>ids.filter(id=>id===e.orderId).length!==1))throw new Error('incomplete PolyUS cancel acknowledgement');
      }
      }catch(e){failures.push(e);log('Cancel chunk failed',{venue,orders:chunk.map(o=>({orderId:o.orderId,market:o.marketId})),...errorDetails(e)});}
    }
    if(failures.length)throw new Error(venue+' cancel chunks unconfirmed: '+failures.map(e=>errorDetails(e).message).join('; '),{cause:failures[0]});
  }
  await ensureGroups(managed());
  return {
    marketScope,enabledVenues,maxNetPosition,deferCancelConfirmation:true,ensureGroups:async cs=>{if(!rotating&&(groupWindowEnd===undefined||Date.now()<groupWindowEnd))await ensureGroups(cs);},readyForQuote,trackedGroup:id=>[...groups.values()].some(g=>g.id===id),openOrders,
    async rotateGroups(contracts,windowEndMs){
      requireVenue('kalshi');
      if(halted||rotating||groupWindowEnd!==undefined&&windowEndMs<=groupWindowEnd)throw new Error('invalid Kalshi group rollover');
      rotating=true;
      try{
        // Call only after OMS reconciliation and no local orders. Verify authoritative orders again before retiring IDs.
        const orders=(await Promise.all(enabledVenues.map(venue=>readContext({venue,operation:'account'},()=>venue==='kalshi'?kalshiOpenOrders(k!,'emergency',marketScope):polyOpenOrders(p!,'emergency',undefined,marketScope))))).flat();
        if(orders.length)throw new Error('group rollover has open exchange orders');
        groups.clear();attempted.clear();groupWindowEnd=windowEndMs;
        await ensureGroups(contracts.filter(c=>c.windowEndMs===windowEndMs));
        if(halted||contracts.some(c=>c.venue==='kalshi'&&c.windowEndMs===windowEndMs&&(c.exchangeIndex===undefined||!groups.has(c.exchangeIndex))))throw new Error('Kalshi group rollover creation unconfirmed');
      }finally{rotating=false;}
    },
    async placeBatch(venue,quotes){
      requireVenue(venue);for(const q of quotes){if(q.contract.venue!==venue)throw new Error('batch venue mismatch');check(q);}
      if(venue==='kalshi'){
        const byShard=new Map<number,Quote[]>(),accepted=new Map<string,string>(),rejected=new Map<string,HttpError>(),unsent=new Map<string,CreateSkipReason>();
        const result:BatchPlacementResult={accepted,rejected,unsent};
        for(const q of quotes){const index=q.contract.exchangeIndex!,xs=byShard.get(index)??[];xs.push(q);byShard.set(index,xs);}
        let serialWaitMs=0;
        for(const xs of byShard.values())for(let i=0;i<xs.length;i+=k!.createBatchSize){
          let chunk=xs.slice(i,i+k!.createBatchSize);
          while(chunk.length){const started=actionClock();try{
            for(const q of chunk)check(q);
            const rows=array(object(await withCreateQueueWait(serialWaitMs,()=>executor(chunk[0]).batchCreate(chunk))).orders).map(object);
            const seen=new Set<string>(),chunkIds=new Map<string,string>(),chunkRejected=new Map<string,HttpError>();
            let failure:{error:unknown}|undefined;
            for(const row of rows){
              const client=string(row.client_order_id),q=chunk.find(q=>q.clientId===client);
              if(!q||seen.has(client)||accepted.has(client)||rejected.has(client)||unsent.has(client))throw new Error('unmatched or duplicate Kalshi batch response');
              seen.add(client);
              if(row.error!=null){
                const e=object(row.error),error=new HttpError(201,'POST','/trade-api/v2/portfolio/events/orders/batched',undefined,typeof e.code==='string'?e.code:undefined,typeof e.details==='string'?e.details:undefined,typeof e.message==='string'?e.message:undefined);
                // A failed V2 row has an error in place of order_id. Any contradictory ID or fill count is ambiguous.
                if(isKalshiPostOnlyCross(error,true)&&(row.order_id==null||row.order_id==="")&&(row.fill_count==null||parseQty(decimal(row.fill_count))===0)&&(row.fill_count_fp==null||parseQty(decimal(row.fill_count_fp))===0))chunkRejected.set(client,error);
                else{log('Kalshi batch create entry failed',{venue,market:q.contract.marketId,clientId:client,...errorDetails(error)});failure??={error};}
              }else{
                const id=string(row.order_id);
                if([...accepted.values(),...chunkIds.values()].includes(id))throw new Error('duplicate Kalshi batch order ID');
                chunkIds.set(client,id);
              }
            }
            if(seen.size!==chunk.length)throw new Error('incomplete Kalshi batch create response');
            // Only publish structurally validated rows; no further creates after an ambiguous entry.
            for(const [client,id] of chunkIds)accepted.set(client,id);
            for(const [client,error] of chunkRejected){rejected.set(client,error);k!.noteCreateRejected?.(chunk.find(q=>q.clientId===client)!);}
            if(failure)return {...result,failure};
            break;
          }catch(error){
            // No fetch occurred for ANY member of this chunk. Remove only the
            // blocked rows, then recheck the remaining rows at dispatch. Each
            // iteration removes at least one row, so this is bounded by batch size.
            if(error instanceof KalshiCreateSkipped&&error.unsent.size&&[...error.unsent.keys()].every(id=>chunk.some(q=>q.clientId===id))){
              for(const [id,reason] of error.unsent)unsent.set(id,reason);
              chunk=chunk.filter(q=>!error.unsent.has(q.clientId));continue;
            }
            log('Kalshi batch create failed',{venue,markets:chunk.map(q=>q.contract.marketId),...errorDetails(error)});return {...result,failure:{error}};
          }finally{serialWaitMs+=actionClock()-started;}}
        }
        return result;
      }
      try{
        const ids=array(object(await pe!.create(quotes)).createdOrderIds);if(ids.length!==quotes.length)throw new Error('ambiguous PolyUS batch response');return {accepted:new Map(quotes.map((q,i)=>[q.clientId,string(ids[i])])),rejected:new Map()};
      }catch(error){
        if(error instanceof PolyCreateSkipped&&error.orderCount===quotes.length)return {accepted:new Map(),rejected:new Map(),unsent:new Map(quotes.map(q=>[q.clientId,'skipped_stale_dispatch' as const]))};
        throw error;
      }
    },
    cancelBatch:(venue,orders)=>cancelEntries(venue,orders.map(o=>({orderId:o.venueOrderId!,marketId:o.contract.marketId})),halted?'emergency':true),
    decrease:(order,remaining)=>{requireScope(order.contract.venue,order.contract.marketId);requireVenue('kalshi');if(order.contract.venue!=='kalshi')throw new Error('decrease not supported on this venue');return routing!.decrease(order,remaining);},
    async place(q:Quote){check(q);if(q.contract.venue==='kalshi')return string(object(await executor(q).create(q)).order_id);const ids=array(object(await pe!.create([q])).createdOrderIds);if(ids.length!==1)throw new Error('ambiguous PolyUS order response');return string(ids[0]);},
    cancel(venue:Venue,id:string,market:string){requireScope(venue,market);return venue==='kalshi'?routing!.cancel(id,market,halted?'emergency':true):cancelEntries(venue,[{orderId:id,marketId:market}],halted?'emergency':true);},
    inspect:(venue,id)=>{requireVenue(venue);return orderStatus(k,p,venue,id,halted?'emergency':true);},accounts,
    positionRecoveryEvidence:(venue,market,sinceMs)=>{requireScope(venue,market);return positionRecoveryEvidence(k,p,venue,market,sinceMs);},
    async kalshiCreateEvidence(orders){
      requireVenue('kalshi');
      const byMarket=new Map<string,number>();
      for(const o of orders){
        requireScope('kalshi',o.contract.marketId);
        if(o.contract.venue!=='kalshi'||o.createdMs===undefined)throw new Error('invalid Kalshi create recovery scope');
        byMarket.set(o.contract.marketId,Math.min(o.createdMs,byMarket.get(o.contract.marketId)??Infinity));
      }
      // No partial success may be interpreted as absence.
      const [account,markets]=await Promise.all([kalshiAccount(k!,marketScope,true),Promise.all([...byMarket].map(([market,since])=>readContext({venue:'kalshi',market,operation:'account'},async()=>{
        const [orders,fills]=await Promise.all([kalshiRecentOrders(k!,market,since,true),kalshiRecentFillEvidence(k!,market,since)]);
        if(orders.some(o=>o.marketId!==market))throw new Error('Kalshi create order scope mismatch');
        return {orders,fills};
      })))]);
      return {account,orders:markets.flatMap(x=>x.orders),fills:markets.flatMap(x=>x.fills)};
    },
    async reconcileCreate(orders){
      const matched=new Map<string,OrderObservation>(),byMarket=new Map<string,typeof orders[number][]>();
      for(const o of orders){requireScope(o.contract.venue,o.contract.marketId);const key=o.contract.venue+':'+o.contract.marketId,xs=byMarket.get(key)??[];xs.push(o);byMarket.set(key,xs);}
      const batches=[...byMarket.values()];
      const results=await Promise.allSettled(batches.map(async xs=>{
        const first=xs[0],market=first.contract.marketId;
        if(first.contract.venue==='kalshi'){
          const recent=await kalshiRecentOrders(k!,market,Math.min(...xs.map(x=>x.createdMs??x.updatedMs)));
          for(const o of xs){const found=recent.filter(r=>r.clientId===o.clientId&&r.marketId===market);if(found.length===1)matched.set(o.clientId,found[0]);else if(found.length>1)log('Ambiguous create duplicate identity',{venue:first.contract.venue,market,clientId:o.clientId,orderIds:found.map(x=>x.id)});}
        }else{
          // No clientOrderId in V1 CreateOrderParams or Order. Do not infer identity or absence from a lookalike.
          const [open,tradeCount]=await Promise.all([polyOpenOrders(p!,'emergency',market),polyRecentTradeCount(p!,market)]);
          logThrottled('PolyUS ambiguous create REST reconciliation',market,{venue:first.contract.venue,market,openOrders:open.length,recentTrades:tradeCount},1000);
          for(const o of xs)if(o.venueOrderId){
            try{const found=open.find(r=>r.id===o.venueOrderId)??await orderStatus(k,p,'polymarket-us',o.venueOrderId,'emergency');
              if(found.marketId!==market||found.id!==o.venueOrderId)throw new Error('create reconciliation identity mismatch');
              matched.set(o.clientId,{...found,clientId:o.clientId});
            }catch(e){log('Ambiguous create order read failed',{venue:first.contract.venue,market,orderId:o.venueOrderId,clientId:o.clientId,...errorDetails(e)});}
          }
        }
      }));
      // One market's failed read must not discard independently verified IDs from another.
      results.forEach((r,i)=>{if(r.status==='rejected'){const xs=batches[i];log('Ambiguous create market read failed',{venue:xs[0].contract.venue,market:xs[0].contract.marketId,clientIds:xs.map(o=>o.clientId),...errorDetails(r.reason)});}});
      return matched;
    },
    async emergency(){
      halted=true;if(enabledVenues.includes('kalshi'))k!.blockPlacements();if(enabledVenues.includes('polymarket-us'))p!.blockPlacements();
      // Trigger all shards before other cleanup. Even a failed trigger must not prevent REST cancellation.
      const tasks:{name:string;run:()=>Promise<unknown>}[]=[...groups].map(([index,g])=>({name:'Kalshi shard '+index+' group '+g.id,run:()=>g.executor.emergencyHalt()}));
      const keys=new Set(managed().map(c=>c.venue+':'+c.marketId));
      const cleanup=async(venue:Venue)=>{
        const snapshot=async()=> (await (venue==='kalshi'?kalshiOpenOrders(k!,'emergency',marketScope):polyOpenOrders(p!,'emergency',undefined,marketScope))).filter(o=>marketScope?marketScope(venue,o.marketId):keys.has(venue+':'+o.marketId));
        const attempted=new Set<string>();
        const cancelNew=async(orders:OrderObservation[])=>{
          const entries=orders.filter(o=>!attempted.has(o.id)).map(o=>({orderId:o.id,marketId:o.marketId}));
          for(const e of entries)attempted.add(e.orderId);
          if(!entries.length)return;
          try{await cancelEntries(venue,entries,'emergency');}
          catch(e){log('Emergency cancel request unconfirmed; verifying open orders',{venue,orders:entries,...errorDetails(e)});}
        };
        let initial:OrderObservation[]|undefined,lastError:unknown;
        for(let i=0;i<4;i++){if(i)await sleepMs(300);try{initial=await snapshot();break;}catch(e){lastError=e;log('Emergency initial open-order read failed',{venue,attempt:i+1,...errorDetails(e)});}}
        if(!initial)throw lastError;
        await cancelNew(initial);
        // Cancel acknowledgements are not final. Wait for the authoritative open-order view.
        for(let i=0;i<4;i++){
          if(i)await sleepMs(300);
          try{
            const remaining=await snapshot();if(!remaining.length)return;
            lastError=new Error(venue+' emergency cleanup still has open orders: '+remaining.map(o=>o.id+'@'+o.marketId).join(', '));
            // An order can appear after the first list read. Pull newly visible IDs once.
            await cancelNew(remaining);
          }catch(e){lastError=e;log('Emergency open-order confirmation read failed',{venue,attempt:i+1,...errorDetails(e)});}
        }
        throw lastError;
      };
      for(const venue of enabledVenues)tasks.push({name:venue+' emergency cleanup',run:()=>cleanup(venue)});
      const results=await Promise.allSettled(tasks.map(task=>Promise.resolve().then(task.run)));
      results.forEach((r,i)=>{if(r.status==='rejected')log('Emergency cancellation task failed',{task:tasks[i].name,...errorDetails(r.reason)});});
      if(results.some(r=>r.status==='rejected'))throw new Error('emergency cancel was not confirmed');
    }
  };
}
