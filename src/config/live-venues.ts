import type {Venue} from '../core/types.js';
export const ALL_VENUES=['kalshi','polymarket-us'] as const;
export function liveVenues(env:NodeJS.ProcessEnv=process.env):readonly Venue[]{
  const read=(key:string)=>{const raw=env[key];if(raw===undefined||raw==='')return true;if(raw==='true')return true;if(raw==='false')return false;throw new Error('invalid '+key+': expected true or false');};
  const venues:Venue[]=[];if(read('ENABLE_KALSHI'))venues.push('kalshi');if(read('ENABLE_POLY'))venues.push('polymarket-us');
  if(!venues.length)throw new Error('live requires at least one enabled venue');
  return venues;
}
export function enabledPrivateSubscribed(venues:readonly Venue[],ready:(venue:Venue)=>boolean){return venues.every(ready);}
export function exactVenueSnapshot(venues:readonly Venue[],accounts:readonly {venue:Venue}[]){
  return accounts.length===venues.length&&new Set(accounts.map(a=>a.venue)).size===venues.length&&accounts.every(a=>venues.includes(a.venue));
}
