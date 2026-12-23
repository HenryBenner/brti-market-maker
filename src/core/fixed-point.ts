/** Prices in $0.0001, quantities in 0.01 contracts, money in $0.000001. */
export type PriceInt = number & { readonly __price: unique symbol };
export type QtyInt = number & { readonly __qty: unique symbol };
export type MoneyInt = bigint;
export const ONE = 10_000;
function integer(n: number): number {
  if (!Number.isSafeInteger(n)) throw new RangeError("unsafe integer");
  return n;
}
export function decimalInt(value: string, places: number): number {
  if (typeof value !== "string" || !/^-?\d+(\.\d+)?$/.test(value)) throw new Error("invalid decimal");
  const negative = value.startsWith("-");
  const [whole, fraction = ""] = value.replace(/^-/, "").split(".");
  if (fraction.slice(places).match(/[1-9]/)) throw new Error("excess decimal precision");
  const magnitude = BigInt(whole) * 10n ** BigInt(places) + BigInt(fraction.slice(0, places).padEnd(places, "0") || "0");
  return integer(Number(negative ? -magnitude : magnitude));
}
export function formatDecimal(value: number, places: number): string {
  integer(value);
  const s = Math.abs(value).toString().padStart(places + 1, "0");
  return (value < 0 ? "-" : "") + (places ? s.slice(0, -places) + "." + s.slice(-places) : s);
}
export function price(n: number): PriceInt {
  integer(n);
  if (n < 0 || n > ONE) throw new RangeError("price outside [0,1]");
  return n as PriceInt;
}
export function qty(n: number): QtyInt { return integer(n) as QtyInt; }
export const parsePrice = (s: string): PriceInt => price(decimalInt(s, 4));
export const parseQty = (s: string): QtyInt => qty(decimalInt(s, 2));
export const formatPrice = (p: PriceInt) => formatDecimal(p, 4);
export const formatQty = (q: QtyInt) => formatDecimal(q, 2);
export const complement = (p: PriceInt) => price(ONE - p);
export const notional = (p: PriceInt, q: QtyInt): MoneyInt => BigInt(p) * BigInt(q);
export type TickRange = { start: PriceInt; end: PriceInt; step: PriceInt };
export function snap(p: PriceInt, grid: readonly TickRange[], side: "BID" | "ASK"): PriceInt {
  if (!grid.length) throw new Error("missing venue tick grid");
  let best: number | undefined;
  for (const {start,end,step} of grid) {
    if (step <= 0 || start > end || (end-start)%step) throw new Error("invalid tick grid");
    const raw = side === "BID" ? Math.min(p,end) : Math.max(p,start);
    if (raw < start || raw > end) continue;
    const candidate = start + (side === "BID" ? Math.floor((raw-start)/step) : Math.ceil((raw-start)/step))*step;
    if (candidate < start || candidate > end) continue;
    best = best === undefined ? candidate : side === "BID" ? Math.max(best,candidate) : Math.min(best,candidate);
  }
  if (best === undefined || best <= 0 || best >= ONE) throw new Error("no valid resting tick");
  return price(best);
}
export function roundHalfEven(n: bigint,d: bigint): bigint {
  if(n<0n || d<=0n) throw new RangeError("invalid rounding");
  const q=n/d,r=n%d;
  return r*2n>d || (r*2n===d && q%2n===1n) ? q+1n : q;
}
export function ceilDiv(n: bigint,d: bigint): bigint { if(n<0n||d<=0n) throw new Error("invalid division"); return (n+d-1n)/d; }

