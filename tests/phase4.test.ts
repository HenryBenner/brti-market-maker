import {test} from "node:test";
import assert from "node:assert/strict";
import {kalshiContract,polyContract,matchContracts,type SettlementAttestation} from "../src/markets/contract-matcher.js";
import {structuralSurface} from "../src/strategy/structural-ladder-quoter.js";
import {contract} from "./helpers.js";
const a:SettlementAttestation={oracle:"CF_BRTI_60S",tieToYes:true,kind:"UP_DOWN",source:"fixture verified rule"};
test("exact matching on settlement window and strike, not endDate",()=>{
 const close="2026-12-22T15:15:00Z",start="2026-12-22T15:00:00Z";
 const k=kalshiContract({ticker:"KXBTC15M-T",event_ticker:"E",close_time:close,latest_expiration_time:"2027-01-01T00:00:00Z",floor_strike:100000,status:"active",price_ranges:[{start:"0.01",end:"0.99",step:"0.01"}]},a,900);
 const payload={slug:"x",eventSlug:"y",active:true,endDate:"2027-01-02T00:00:00Z",minimumTradeQty:1,orderPriceMinTickSize:.01,assetPriceTerms:{marketType:"ASSET_PRICE_MARKET_TYPE_UP_DOWN",asset:{symbol:"btc"},indexSymbol:"BRTI",windowStart:start,windowEnd:close,priceToBeat:{value:100000}}};
 const p=polyContract(payload,a);assert.equal(k.id,p.id);assert.equal(matchContracts([k,p]).length,1);
 assert.equal(matchContracts([k,polyContract({...payload,assetPriceTerms:{...payload.assetPriceTerms,priceToBeat:{value:100001}}},a)]).length,0);
 assert.throws(()=>polyContract(payload,{...a,source:""}));
});
test("ladders monotone and ranges mutually exclusive",()=>{
 const i={spot:100,sigma1s:.002,tau:120,df:5};
 const l=[contract("kalshi",{id:"lo",kind:"ABOVE_BELOW",strike:"99"}),contract("kalshi",{id:"hi",kind:"ABOVE_BELOW",strike:"101"})];
 const fair=structuralSurface(l,i);assert(fair.get("lo")!.probability>fair.get("hi")!.probability);
 const ranges=[contract("kalshi",{id:"a",kind:"RANGE",strike:"90",upperStrike:"100"}),contract("kalshi",{id:"b",kind:"RANGE",strike:"100",upperStrike:"110"})];
 const r=structuralSurface(ranges,i);assert(r.get("a")!.probability+r.get("b")!.probability<=1);
 assert.throws(()=>structuralSurface([ranges[0],{...ranges[1],strike:"99"}],i));
});

