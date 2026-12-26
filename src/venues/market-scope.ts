import type {Venue} from '../core/types.js';
import type {AccountSnapshot} from './account.js';

export type MarketScope=(venue:Venue,marketId:string)=>boolean;
export const btc15mScope:MarketScope=(venue,marketId)=>venue==='kalshi'?marketId.startsWith('KXBTC15M-'):venue==='polymarket-us'&&marketId.startsWith('cpc-btc-updown-15m-');
export interface IgnoredExposure{positions:number;orders:number}
/** Unknown external quantity is conservatively treated as exposure, not parsed as a managed position. */
export function externalExposure(value:unknown){return !(value===0||typeof value==='string'&&/^[+-]?0+(?:\.0+)?$/.test(value));}
export function scopedAccounts(accounts:AccountSnapshot[],scope?:MarketScope):AccountSnapshot[]{
  if(!scope)return accounts;
  return accounts.map(a=>({...a,positions:a.positions.filter(p=>scope(a.venue,p.marketId)),orders:a.orders.filter(o=>scope(a.venue,o.marketId)),ignored:{
    positions:(a.ignored?.positions??0)+a.positions.filter(p=>!scope(a.venue,p.marketId)&&p.netYes!==0).length,
    orders:(a.ignored?.orders??0)+a.orders.filter(o=>!scope(a.venue,o.marketId)).length
  }}));
}
export function checkLiveStartup(accounts:AccountSnapshot[],scope:MarketScope|undefined,report:(venue:Venue,ignored:IgnoredExposure)=>void){
  const scoped=scopedAccounts(accounts,scope);
  if(scope)for(const a of scoped)report(a.venue,a.ignored!);
  if(scoped.some(a=>a.orders.length||a.positions.some(p=>p.netYes!==0)))throw new Error('live requires flat dedicated accounts, with no open orders'+(scope?' in managed BTC 15m markets':''));
  return scoped;
}
