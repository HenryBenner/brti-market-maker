import type { PriceInt, QtyInt, MoneyInt, TickRange } from "./fixed-point.js";
export type Venue = "kalshi" | "polymarket-us";
export type Side = "BID" | "ASK";
export type ContractKind = "UP_DOWN" | "ABOVE_BELOW" | "RANGE";
export interface CanonicalContract {
  id: string; venue: Venue; marketId: string; eventId: string; asset: "BTC";
  kind: ContractKind; windowStartMs: number; windowEndMs: number;
  strike: string; upperStrike?: string; oracle: "CF_BRTI_60S"; tieToYes: boolean;
  ticks: readonly TickRange[]; minimumQty: QtyInt; active: boolean;
  exchangeIndex?:number;
}
export interface Level { price: PriceInt; qty: QtyInt }
export interface BookSnapshot { venue: Venue; marketId: string; atMs: number; sequence?: number; bids: Level[]; asks: Level[] }
export interface BinaryQuoteTelemetry {
  sigmaBinCents:number;skewCents:number;volAddCents:number;errAddCents:number;rollingCreateErrRate:number;
  fairMidCents:number;reservationMidCents:number;staticHalfSpreadCents:number;effectiveHalfSpreadCents:number;
  baselineReservationMidCents:number;effectiveReservationMidCents:number;appliedSkewCents:number;
}
export interface Quote { contract: CanonicalContract; side: Side; price: PriceInt; qty: QtyInt; clientId: string; binaryDefense?:BinaryQuoteTelemetry }
export type OrderStatus = "PENDING" | "RESTING" | "PARTIAL" | "CANCEL_PENDING" | "FILLED" | "CANCELED" | "REJECTED" | "EXPIRED";
export interface OrderState extends Quote { venueOrderId?: string; status: OrderStatus; filled: QtyInt; remaining: QtyInt; createdMs?:number; updatedMs: number }
export interface FillEvent { venue: Venue; marketId: string; orderId: string; fillId: string; side: Side; price: PriceInt; qty: QtyInt; fee: MoneyInt; atMs: number; maker?:boolean; venueFillTsMs?:number; localRecvTsMs?:number }
export interface Position { marketId: string; netYes: QtyInt; available: QtyInt }
export interface StreamEvent { venue: Venue; channel: string; data: unknown; atMs: number }
export interface Events { book: BookSnapshot; fill: FillEvent; order: OrderState; position: Position; raw: StreamEvent; halt: { reason: string }; connection: { venue: Venue; channel: string; connected: boolean } }
export function assertNonCrossing(quotes: readonly Quote[]): void {
  const byMarket = new Map<string, {bid: number; ask: number}>();
  const ids = new Set<string>();
  for (const q of quotes) {
    if (q.side !== "BID" && q.side !== "ASK") throw new Error("invalid side");
    if (!q.contract.active || !Number.isSafeInteger(q.price) || q.price<=0 || q.price>=10_000 || !Number.isSafeInteger(q.qty) || q.qty<=0 || q.qty<q.contract.minimumQty || q.qty%q.contract.minimumQty!==0 || q.contract.minimumQty<=0) throw new Error("invalid quote");
    if (ids.has(q.clientId)) throw new Error("duplicate client order ID");
    ids.add(q.clientId);
    const k=q.contract.venue+":"+q.contract.marketId;
    const x=byMarket.get(k)??{bid:0,ask:10_000};
    if(q.side==="BID") x.bid=Math.max(x.bid,q.price); else x.ask=Math.min(x.ask,q.price);
    if(x.bid>=x.ask) throw new Error("self-crossing quotes");
    byMarket.set(k,x);
  }
}

