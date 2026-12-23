import {array,object,socketJson} from '../venues/common.js';
export interface SpotTrade {source:'coinbase'|'binance';atMs:number;id:string;signedFlow:number}
export function parseAggressors(source:SpotTrade['source'],raw:unknown,atMs:number):SpotTrade[]{
  const f=object(raw);
  if(source==='coinbase'&&f.channel==='market_trades')return array(f.events).flatMap(x=>{
    const event=object(x);if(event.type!=='update')return [];return array(event.trades).map(t=>{const trade=object(t),size=Number(trade.size);if(!Number.isFinite(size)||size<=0||!['BUY','SELL'].includes(String(trade.side))||!trade.trade_id)throw new Error('invalid Coinbase trade');return {source,atMs,id:String(trade.trade_id),signedFlow:trade.side==='SELL'?size:-size};});
  });
  if(source==='binance'&&f.e==='aggTrade'){const size=Number(f.q);if(!Number.isFinite(size)||size<=0||typeof f.m!=='boolean'||f.a===undefined)throw new Error('invalid Binance trade');return [{source,atMs,id:String(f.a),signedFlow:f.m?-size:size}];}
  return [];
}
export function openAggressorStreams(onTrade:(t:SpotTrade,raw:unknown)=>void,onDisconnect:(reason:string)=>void){
  return (['coinbase','binance'] as const).map(source=>{
    const ws=new WebSocket(source==='coinbase'?'wss://advanced-trade-ws.coinbase.com':'wss://stream.binance.com:9443/ws/btcusdt@aggTrade');const seen=new Set<string>();
    ws.addEventListener('open',()=>{if(source==='coinbase')ws.send(JSON.stringify({type:'subscribe',channel:'market_trades',product_ids:['BTC-USD']}));});
    ws.addEventListener('message',e=>{try{const f=socketJson(e.data);for(const t of parseAggressors(source,f,Date.now())){if(seen.has(t.id))continue;seen.add(t.id);if(seen.size>5000)seen.delete(seen.keys().next().value!);onTrade(t,f);}}catch{onDisconnect(source+' aggressor parse error');ws.close();}});
    ws.addEventListener('error',()=>onDisconnect(source+' aggressor error'));ws.addEventListener('close',()=>onDisconnect(source+' aggressor disconnected'));return ws;
  });
}
