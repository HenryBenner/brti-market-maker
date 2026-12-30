import {readFileSync} from "node:fs";
import type {CanonicalContract,Venue} from "../core/types.js";
import type {MarketProfile} from "../config/profiles.js";
import {ALL_VENUES} from '../config/live-venues.js';
import {array,object,readContext} from "../venues/common.js";
import type {KalshiClient} from "../venues/kalshi/client.js";
import type {PolyClient} from "../venues/polymarket-us/client.js";
import {kalshiContract,polyContract,matchContracts,type SettlementAttestation} from "./contract-matcher.js";

/** Nothing is eligible until the operator reviews the settlement rules for a series/slug family. */
export interface DiscoveryRule {venue:Venue;prefix:string;windowSeconds:number;attestation:SettlementAttestation;ruleContains:string}
export function loadRules(path:string):DiscoveryRule[]{
  const rules=JSON.parse(readFileSync(path,"utf8")) as DiscoveryRule[];
  if(!Array.isArray(rules)||!rules.length||rules.some(r=>!r.prefix||!r.ruleContains?.trim()||!r.attestation?.source||[r.prefix,r.ruleContains,r.attestation.source].some(s=>s.includes('REPLACE_WITH_'))||!Number.isInteger(r.windowSeconds)||r.windowSeconds<=0||!['kalshi','polymarket-us'].includes(r.venue)))throw new Error("reviewed discovery rules required; example placeholders are not valid");
  return rules;
}
export function selectMarkets(raw:readonly {venue:Venue;market:unknown}[],rules:readonly DiscoveryRule[],profile:MarketProfile,now:number):CanonicalContract[]{
  const found=new Map<string,CanonicalContract>();
  const venues=profile.enabledVenues??ALL_VENUES;
  for(const entry of raw){
    if(!venues.includes(entry.venue))continue;
    const m=object(entry.market),id=String(entry.venue==='kalshi'?m.ticker:m.slug);
    const ruleText=[m.rules_primary,m.rules_secondary,m.description,m.rules,m.rulesDisclaimer].filter(x=>typeof x==='string').join('\n');
    const eligible=rules.filter(r=>r.venue===entry.venue&&r.windowSeconds===profile.timeframeSeconds&&id.startsWith(r.prefix)&&(profile.kinds.includes(r.attestation.kind)||profile.referenceKinds?.includes(r.attestation.kind))&&ruleText.includes(r.ruleContains));
    if(!eligible.length)continue;
    for(const r of eligible){
      try{const c=entry.venue==='kalshi'?kalshiContract(m,r.attestation,r.windowSeconds):polyContract(m,r.attestation);
        if(c.active&&c.windowEndMs-c.windowStartMs===profile.timeframeSeconds*1000&&c.windowEndMs>now&&c.windowStartMs<=now+profile.timeframeSeconds*1000){
          const key=c.venue+':'+c.marketId,old=found.get(key);if(old&&old.id!==c.id)throw new Error('conflicting market rules');found.set(key,c);
        }
      }catch(error){if(error instanceof Error&&error.message==='conflicting market rules')throw error;/* metadata incomplete, no quoting */}
    }
  }
  const all=[...found.values()];
  if(!profile.kinds.includes('UP_DOWN'))return all;
  // An explicitly single-venue run retains all reviewed, unambiguous contracts
  // without waiting for a counterpart on an exchange it cannot trade.
  return venues.length===1?all.filter(c=>all.filter(x=>x.id===c.id).length===1):matchContracts(all).flatMap(p=>[p.kalshi,p.poly]);
}
export async function fetchMarketCandidates(k:Pick<KalshiClient,'request'>|undefined,p:Pick<PolyClient,'publicGet'>|undefined,profile:MarketProfile,now=Date.now()){
  const raw:{venue:Venue;market:unknown}[]=[];
  const venues=profile.enabledVenues??ALL_VENUES;
  if(venues.includes('kalshi')&&!k||venues.includes('polymarket-us')&&!p)throw new Error('missing enabled discovery client');
  for(const series of venues.includes('kalshi')?profile.kalshiSeries:[]){
    let cursor='';const seen=new Set<string>();
    for(let page=0;;page++){
      if(page>=100||seen.has(cursor))throw new Error('Kalshi discovery pagination incomplete');seen.add(cursor);
      const x=object(await readContext({venue:'kalshi',market:series,operation:'discovery'},()=>k!.request('GET','/trade-api/v2/markets?limit=200&status=open&series_ticker='+encodeURIComponent(series)+(cursor?'&cursor='+encodeURIComponent(cursor):''))));
      for(const market of array(x.markets))raw.push({venue:'kalshi',market});cursor=typeof x.cursor==='string'?x.cursor:'';if(!cursor)break;
    }
  }
  const limit=100;
  if(venues.includes('polymarket-us'))for(let page=0;;page++){
    if(page>=100)throw new Error('PolyUS discovery pagination incomplete');
    const category=process.env.POLY_DISCOVERY_CATEGORY;
    const x=object(await readContext({venue:'polymarket-us',operation:'discovery'},()=>p!.publicGet('/v1/markets?active=true&closed=false&limit='+limit+'&offset='+page*limit+'&endDateMin='+encodeURIComponent(new Date(now).toISOString())+'&endDateMax='+encodeURIComponent(new Date(now+86400000).toISOString())+(category?'&categories='+encodeURIComponent(category):''))));
    const markets=array(x.markets);for(const market of markets)raw.push({venue:'polymarket-us',market});if(markets.length<limit)break;
  }
  return raw;
}
export async function discoverMarkets(k:Pick<KalshiClient,'request'>|undefined,p:Pick<PolyClient,'publicGet'>|undefined,rules:readonly DiscoveryRule[],profile:MarketProfile,now=Date.now()):Promise<CanonicalContract[]>{return selectMarkets(await fetchMarketCandidates(k,p,profile,now),rules,profile,now);}
export const subscriptionKey=(contracts:readonly CanonicalContract[])=>contracts.map(c=>c.venue+':'+c.marketId).sort().join('|');
