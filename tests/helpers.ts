import {price,qty} from "../src/core/fixed-point.js";
import type {CanonicalContract,Quote,Venue} from "../src/core/types.js";
export function contract(venue:Venue="kalshi",overrides:Partial<CanonicalContract>={}):CanonicalContract{
  return {id:"BTC-TEST",venue,marketId:"test-market",eventId:"test-event",asset:"BTC",kind:"UP_DOWN",windowStartMs:0,windowEndMs:900_000,strike:"100000",oracle:"CF_BRTI_60S",tieToYes:true,ticks:[{start:price(100),end:price(9900),step:price(100)}],minimumQty:qty(100),active:true,...overrides};
}
export function quote(venue:Venue="kalshi",overrides:Partial<Quote>={}):Quote{
  return {contract:contract(venue),side:"BID",price:price(5100),qty:qty(500),clientId:"test-1",...overrides};
}

