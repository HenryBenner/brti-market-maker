import {wsReceipt} from '../core/action-latency.js';
import {array,object,socketJson,type SocketFactory,nativeSocket} from '../venues/common.js';
export type AggressorSource='coinbase'|'kraken'|'binance';
export type SpotAsset='BTC'|'ETH'|'SOL';
export const US_SPOT_SOURCES=['coinbase','kraken'] as const;
export function aggressorSources(value=process.env.AGGRESSOR_SOURCES):AggressorSource[]{
  if(value===undefined)return [...US_SPOT_SOURCES];
  const sources=[...new Set(value.split(',').map(s=>s.trim()))];
  if(!sources.length||sources.some(s=>!['coinbase','kraken','binance'].includes(s)))throw new Error('invalid AGGRESSOR_SOURCES');
  return sources as AggressorSource[];
}
export interface SpotTrade {source:AggressorSource;atMs:number;id:string;signedFlow:number;signedUsd?:number}
function signedNotional(raw:unknown,flow:number){
  // Older captures did not carry price. Never substitute size or a guessed spot price.
  if(raw===undefined||raw===null)return undefined;
  const p=typeof raw==='number'||typeof raw==='string'&&raw.trim()?Number(raw):NaN;
  const usd=p*flow;if(!Number.isFinite(usd)||p<=0)throw new Error('invalid aggressive trade price');return usd;
}
export function parseAggressors(source:SpotTrade['source'],raw:unknown,atMs:number):SpotTrade[]{
  const f=object(raw);
  if(source==='coinbase'&&f.channel==='market_trades')return array(f.events).flatMap(x=>{
    const event=object(x);if(event.type!=='update')return [];return array(event.trades).map(t=>{const trade=object(t),size=Number(trade.size);if(!Number.isFinite(size)||size<=0||!['BUY','SELL'].includes(String(trade.side))||!trade.trade_id)throw new Error('invalid Coinbase trade');const signedFlow=trade.side==='SELL'?size:-size;return {source,atMs,id:String(trade.trade_id),signedFlow,signedUsd:signedNotional(trade.price,signedFlow)};});
  });
  if(source==='kraken'&&f.channel==='trade'&&f.type==='update')return array(f.data).map(t=>{
    const trade=object(t),size=Number(trade.qty);if(!Number.isFinite(size)||size<=0||!['buy','sell'].includes(String(trade.side))||trade.trade_id===undefined)throw new Error('invalid Kraken trade');
    const signedFlow=trade.side==='buy'?size:-size;return {source,atMs,id:String(trade.trade_id),signedFlow,signedUsd:signedNotional(trade.price,signedFlow)};
  });
  if(source==='binance'&&f.e==='aggTrade'){const size=Number(f.q);if(!Number.isFinite(size)||size<=0||typeof f.m!=='boolean'||f.a===undefined)throw new Error('invalid Binance trade');return [{source,atMs,id:String(f.a),signedFlow:f.m?-size:size}];}
  return [];
}
export function openAggressorStreams(onTrade:(t:SpotTrade,raw:unknown)=>void,onDisconnect:(reason:string,source:AggressorSource)=>void,asset:SpotAsset='BTC',sources:readonly AggressorSource[]=aggressorSources(),factory:SocketFactory=nativeSocket){
  return sources.map(source=>{
    const url=source==='coinbase'?'wss://advanced-trade-ws.coinbase.com':source==='kraken'?'wss://ws.kraken.com/v2':'wss://stream.binance.com:9443/ws/'+asset.toLowerCase()+'usdt@aggTrade';
    const ws=factory(url,{}),seen=new Set<string>();let failed=false;
    const fail=(reason:string)=>{if(!failed){failed=true;onDisconnect(source+' aggressor '+reason,source);}};
    ws.addEventListener('open',()=>{if(source==='coinbase')ws.send(JSON.stringify({type:'subscribe',channel:'market_trades',product_ids:[asset+'-USD']}));if(source==='kraken')ws.send(JSON.stringify({method:'subscribe',params:{channel:'trade',symbol:[asset+'/USD'],snapshot:false}}));});
    ws.addEventListener('message',wsReceipt<MessageEvent>(source+'_trade',e=>{try{const f=socketJson(e.data);if(f.success===false||f.type==='error')throw new Error('subscription rejected');for(const t of parseAggressors(source,f,Date.now())){if(seen.has(t.id))continue;seen.add(t.id);if(seen.size>5000)seen.delete(seen.keys().next().value!);onTrade(t,f);}}catch{fail('parse error');ws.close();}}));
    ws.addEventListener('error',()=>fail('error'));ws.addEventListener('close',()=>fail('disconnected'));return ws;
  });
}
