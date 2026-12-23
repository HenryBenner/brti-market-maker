import { ceilDiv,decimalInt,type PriceInt,type QtyInt } from "../../core/fixed-point.js";
import { object,decimal,type Sender } from "../common.js";
export interface KalshiFeeSchedule { takerRatePpm: bigint; makerRatePpm: bigint; feeType: string }
export async function loadKalshiFees(send:Sender,series:string):Promise<KalshiFeeSchedule>{
  const s=object(object(await send("GET","/trade-api/v2/series/"+encodeURIComponent(series))).series);
  const multiplier=BigInt(decimalInt(decimal(s.fee_multiplier),6)),type=s.fee_type;
  if(multiplier<0n||!(type==="quadratic"||type==="quadratic_with_maker_fees"))throw new Error("unsupported fee schedule");
  return {takerRatePpm:70_000n*multiplier/1_000_000n,makerRatePpm:(type==="quadratic_with_maker_fees"?17_500n:0n)*multiplier/1_000_000n,feeType:type};
}
/** Estimate in microdollars, ceiling to centicents. Actual ledger fees come from fills. */
export function kalshiFee(p:PriceInt,q:QtyInt,ratePpm:bigint):bigint {
  if(q<0||ratePpm<0n)throw new Error("invalid fee input");
  return ceilDiv(BigInt(q)*BigInt(p)*BigInt(10_000-p)*ratePpm,1_000_000_000_000n)*100n;
}


