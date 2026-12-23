import {complement,notional,type MoneyInt} from "../core/fixed-point.js";
import type {Quote,Venue} from "../core/types.js";
interface Balance{total:MoneyInt;free:MoneyInt}
interface Reservation{venue:Venue;eventId:string;amount:MoneyInt}
export class CapitalAllocator{
  private balances=new Map<Venue,Balance>();private pending=new Map<string,Reservation>();private locked=new Map<string,Reservation>();private deployed=new Map<Venue,MoneyInt>();
  constructor(private readonly cap:MoneyInt,private readonly collateralReturnLocked=true,private readonly perVenueCap?:MoneyInt){if(cap<=0n||(perVenueCap!==undefined&&perVenueCap<=0n))throw new Error("invalid capital cap");}
  updateBalance(venue:Venue,total:MoneyInt,free:MoneyInt){if(total<0n||free<0n||free>total)throw new Error("invalid balance");this.balances.set(venue,{total,free});}
  private sum(venue?:Venue){return [...this.pending.values(),...this.locked.values()].filter(r=>!venue||r.venue===venue).reduce((a,r)=>a+r.amount,0n)+[...this.deployed].filter(([v])=>!venue||venue===v).reduce((a,[,x])=>a+x,0n);}
  available(venue:Venue):MoneyInt{const b=this.balances.get(venue);if(!b)return 0n;const venueLimit=this.perVenueCap!==undefined&&this.perVenueCap<b.free?this.perVenueCap:b.free,byVenue=venueLimit-this.sum(venue),byCap=this.cap-this.sum();return byVenue<0n||byCap<0n?0n:byVenue<byCap?byVenue:byCap;}
  freeRatio(venue:Venue):number{const b=this.balances.get(venue);if(!b||!b.total)return 0;return Number(this.available(venue)*10_000n/b.total)/10_000;}
  cost(q:Quote):MoneyInt{return notional(q.side==="BID"?q.price:complement(q.price),q.qty);}
  reserve(q:Quote):boolean{if(this.pending.has(q.clientId))throw new Error("duplicate capital reservation");const amount=this.cost(q);if(amount>this.available(q.contract.venue))return false;this.pending.set(q.clientId,{venue:q.contract.venue,eventId:q.contract.eventId,amount});return true;}
  reduce(id:string,amount:MoneyInt){const r=this.pending.get(id);if(!r||amount<0n||amount>r.amount)throw new Error("unreserved reduction");r.amount-=amount;if(!r.amount)this.pending.delete(id);}
  release(id:string){this.pending.delete(id);}
  fill(id:string,amount:MoneyInt){const r=this.pending.get(id);if(!r||amount<0n||amount>r.amount)throw new Error("unreserved fill capital");r.amount-=amount;this.deployed.set(r.venue,(this.deployed.get(r.venue)??0n)+amount);if(!r.amount)this.pending.delete(id);}
  lockReturnedCollateral(venue:Venue,eventId:string,amount:MoneyInt){if(amount<0n)throw new Error("negative collateral");if(!this.collateralReturnLocked)return;const key=venue+":"+eventId;const prior=this.locked.get(key);this.locked.set(key,{venue,eventId,amount:(prior?.amount??0n)+amount});}
  settle(venue:Venue,eventId:string,releasedCost:MoneyInt){const old=this.deployed.get(venue)??0n;if(releasedCost<0n||releasedCost>old)throw new Error("invalid release");this.deployed.set(venue,old-releasedCost);this.locked.delete(venue+":"+eventId);}
}
