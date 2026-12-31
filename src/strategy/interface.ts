import type {MarketProfile} from "../config/profiles.js";
import type {BinaryQuoteTelemetry,BookSnapshot,CanonicalContract,Quote,Venue} from "../core/types.js";
import type {QtyInt} from "../core/fixed-point.js";
export interface QuoteContext{
  now:number;profile:MarketProfile;contracts:readonly CanonicalContract[];books:ReadonlyMap<string,BookSnapshot>;
  fair:ReadonlyMap<string,{probability:number;varianceSeconds:number;sigmaBinCents?:number}>;
  rollingCreateErrRate?:number;
  binaryDiagnostics?:Map<string,BinaryQuoteTelemetry>;
  usdOfiSigned?:number;
  netYes:ReadonlyMap<string,QtyInt>;venueYes:ReadonlyMap<string,QtyInt>;
  freeRatio:ReadonlyMap<Venue,number>;halted:boolean;
}
export interface IQuotingStrategy{ readonly name:string; quote(ctx:QuoteContext):Quote[] }
export const marketKey=(venue:Venue,marketId:string)=>venue+":"+marketId;

