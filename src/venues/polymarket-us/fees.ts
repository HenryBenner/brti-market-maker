import { roundHalfEven,type PriceInt,type QtyInt } from "../../core/fixed-point.js";
/** Conservative full taker fee rounded to cents; maker is zero before rebates. */
export function polyFee(p:PriceInt,q:QtyInt,maker:boolean):bigint{
  if(q<0)throw new Error("negative fill quantity");if(maker)return 0n;
  return roundHalfEven(69_500n*BigInt(q)*BigInt(p)*BigInt(10_000-p),100_000_000_000_000n)*10_000n;
}


