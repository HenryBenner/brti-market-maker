import {complement,notional,price,qty,type PriceInt,type QtyInt} from '../core/fixed-point.js';
import {assertNonCrossing,type BookSnapshot,type CanonicalContract,type FillEvent,type OrderState,type Quote,type Side,type Venue} from '../core/types.js';
import {DEFAULT_MIN_MARKOUT_FILLS,type Ledger,type PricingTelemetry,type ScopeSnapshot} from '../accounting/ledger.js';
import {ALL_VENUES,exactVenueSnapshot} from '../config/live-venues.js';
import {liveRiskConfig,type LiveRiskConfig} from '../config/live-risk.js';
import {CapitalAllocator} from '../risk/capital-allocator.js';
import {marketKey} from '../strategy/interface.js';
import {OrderRegistry} from './order-registry.js';
import {scopedAccounts,type MarketScope} from '../venues/market-scope.js';
import type {AccountSnapshot,OrderObservation,PositionRecoveryEvidence,KalshiCreateEvidence} from '../venues/account.js';
import {errorDetails,readContext,transientReadError,transientPollError,VenueReadError,freshOrderStatusNotFound,isNotFound,sleepMs,type HttpError} from '../venues/common.js';
import {isPolyDefiniteDelayCreate} from '../venues/polymarket-us/processing-delay.js';
import {isKalshiPostOnlyCross} from '../venues/kalshi/executor.js';
import {KalshiCreateSkipped,type CreateSkipReason} from '../venues/kalshi/create-guard.js';
import {PolyCreateSkipped} from '../venues/polymarket-us/create-guard.js';
import {expiryPauseEnabled,gammaPaused,type GammaPolicy,type StrategySettings} from '../config/strategy.js';
import {QuoteMotion,inventoryRoom,capQuote} from '../risk/quote-controls.js';
import {actionClock,actionTrigger,withActionTrigger,withCreateQueueWait,type ActionTrigger} from '../core/action-latency.js';

export interface BatchPlacementResult {
  accepted:ReadonlyMap<string,string>;
  rejected:ReadonlyMap<string,HttpError>;
  unsent?:ReadonlyMap<string,CreateSkipReason>;
  failure?:{error:unknown};
}
export interface LiveTransport {
  marketScope?:MarketScope;
  enabledVenues?:readonly Venue[];
  /** Live execution cap is independent of the optional quote-motion controller. */
  maxNetPosition?:QtyInt;
  /** Set only by the exchange-free paper transport. */
  paperTrackBankroll?:boolean;
  paperQuoteCancelLeadMs?:number;
  ensureGroups?(contracts:readonly CanonicalContract[]):Promise<void>;
  rotateGroups?(contracts:readonly CanonicalContract[],windowEndMs:number):Promise<void>;
  readyForQuote?(q:Quote):boolean;
  trackedGroup?(id:string):boolean;
  kalshiCreateEvidence?(orders:readonly OrderState[]):Promise<KalshiCreateEvidence>;
  reconcileCreate?(orders:readonly OrderState[]):Promise<ReadonlyMap<string,OrderObservation>>;
  openOrders?():Promise<OrderObservation[]>;
  place(q:Quote):Promise<string>;
  placeBatch?(venue:Venue,quotes:readonly Quote[]):Promise<BatchPlacementResult>;
  cancelBatch?(venue:Venue,orders:readonly OrderState[]):Promise<unknown>;
  deferCancelConfirmation?:boolean;
  decrease?(order:OrderState,remaining:QtyInt):Promise<unknown>;
  cancel(venue:Venue,id:string,market:string):Promise<unknown>;
  inspect(venue:Venue,id:string):Promise<OrderObservation>;
  emergency():Promise<unknown>;
  accounts():Promise<AccountSnapshot[]>;
  /** Read-only evidence. Never manufacture an execution or install balances from this pull. */
  positionRecoveryEvidence?(venue:Venue,market:string,sinceMs:number):Promise<PositionRecoveryEvidence>;
}
const isTerminal=(o:OrderState)=>['FILLED','CANCELED','REJECTED','EXPIRED'].includes(o.status);
const slot=(q:Quote)=>marketKey(q.contract.venue,q.contract.marketId)+':'+q.side;
// Repeated complete account/order/fill reads are required to infer absence.
const CREATE_ABSENCE_AGE_MS=10_000,CREATE_ABSENCE_READ_GAP_MS=5000;
const ambiguousCreateWrite=(e:unknown)=>transientPollError(e)||errorDetails(e).status===undefined&&/^(?:network (?:error|timeout)|timeout|socket timeout)$/i.test(errorDetails(e).message);
const POSITION_READ_LAG_MS=5000; // Same bounded grace as fresh order-status 404s.
const POSITION_RETRY_ATTEMPTS=2,POSITION_RETRY_WAIT_MS=1500;
const EXPIRED_POSITION_GRACE_MS=600_000; // Bounded from the actual market close, never extended by a fill.
interface MarketQuarantine {
  venue:Venue;market:string;startedAt:number;windowEndMs:number;reason:string;
  needsReconciliation:boolean;ledgerQty:number;venueQty:number|null;requiresEquityProof:boolean;equityGapMicros?:string;
}
class PositionDiscrepancyError extends Error{
  readonly diagnosticKey:string;
  constructor(reason:string,readonly venue:Venue,readonly market:string,readonly ledgerNetYes:number,readonly venueNetYes:number,readonly lastFillAgeMs:number|null,readonly expiredAgeMs?:number){
    const diagnosticKey=reason+' (ledger='+ledgerNetYes+', venue='+venueNetYes;
    super(diagnosticKey+', lastFillAgeMs='+lastFillAgeMs+(expiredAgeMs===undefined?'':', expiredAgeMs='+expiredAgeMs)+')');this.diagnosticKey=diagnosticKey;
  }
}
/** Dedicated-account OMS. Private executions normally source fills; ambiguous Kalshi creates can recover exact REST executions. */
export class LiveManager{
  readonly registry:OrderRegistry;readonly capital:CapitalAllocator;
  readonly net=new Map<string,QtyInt>();readonly venueNet=new Map<string,QtyInt>();
  private readonly known=new Map<string,CanonicalContract>();
  private readonly committed=new Map<string,bigint>();
  private readonly lastFillAt=new Map<string,number>();
  private readonly expiredPositionDeferrals=new Set<string>();
  private readonly positionRecovery=new Map<string,{venue:Venue;market:string;startedAt:number;attempts:number}>();
  private readonly quarantines=new Map<string,MarketQuarantine>();
  private readonly quarantineEquityLoss=new Map<Venue,bigint>();
  private motion?:QuoteMotion;private motionMaxBookAge=1500;private minStrategyClip?:QtyInt;private inventoryLimit?:QtyInt;
  private gammaPolicy?:GammaPolicy;
  private readonly expiryFair=new Map<string,number>();
  private readonly fillCooldowns=new Map<string,number>();
  private readonly pulledFills=new Set<string>();
  private readonly fastInvalidated=new Set<string>();
  private readonly fastTriggers=new Map<string,ActionTrigger>();
  private readonly fair=new Map<string,{value:PriceInt;atMs:number;pricing?:PricingTelemetry}>();private readonly books=new Map<string,BookSnapshot>();
  paperPolyQuoteCancelLeadMs?:number;
  maintenancePending:()=>boolean=()=>false;
  /** Only tagged transient reads may retry while WS recovery blocks placement. */
  wsRecoveryPending:()=>boolean=()=>false;
  private readonly bufferedFills=new Map<string,FillEvent[]>();private readonly ahead=new Map<string,{obs:OrderObservation;since:number}>();
  private readonly unknownObs=new Map<string,OrderObservation>();private readonly placing=new Set<Venue>();private readonly cancelling=new Map<string,Promise<unknown>>();
  private readonly cancelSent=new Map<string,number>();private readonly reducing=new Map<string,{target:QtyInt;since:number}>();
  private readonly sideEpoch:Record<Side,number>={BID:0,ASK:0};
  private readonly definiteRejected=new Set<string>();private readonly locallyUnsent=new Set<string>();private readonly seen=new Set<string>();private readonly initial=new Map<Venue,bigint>();private readonly settled=new Set<string>();
  private readonly sharedVenues=new Set<Venue>();
  private readonly scopedDiscrepancies=new Map<Venue,bigint>();
  private failure?:string;private busy=false;private armed=false;private lastDiscrepancy=0n;private cancellation?:Promise<unknown>;
  private ambiguousCreate?:{startedAt:number;ids:Set<string>;markets:Set<string>;absentSince:Map<string,number>};
  private readonly confirmedAbsentCreates=new Set<string>();
  get ambiguousCreatePending(){return this.ambiguousCreate!==undefined;}
  get ambiguousCreateRecovery(){const x=this.ambiguousCreate;return x?{venue:'kalshi',startedAt:x.startedAt,markets:[...x.markets],clientIds:[...x.ids]}:undefined;}
  private awaitingCreateIdentity(venue:Venue,market:string){return venue==='kalshi'&&!!this.ambiguousCreate?.markets.has(market);}
  private readonly haltedReconcileErrors=new Set<string>();
  private reconcileReadError?:unknown;
  get lastReconcileReadError(){return this.reconcileReadError;}
  private cooldownUntil?:number;private edgeResetAt?:number;private sessionPnlBaseline=0n;
  constructor(readonly transport:LiveTransport,readonly ledger:Ledger,cap:bigint,private readonly clock=Date.now,private readonly report:(s:string)=>void=console.error,private readonly risk:LiveRiskConfig|false=transport.paperTrackBankroll!==undefined||transport.paperQuoteCancelLeadMs!==undefined?false:liveRiskConfig(900,{})){this.inventoryLimit=transport.maxNetPosition;this.registry=new OrderRegistry(o=>ledger.order(o));this.capital=new CapitalAllocator(cap,true,cap/2n,transport.paperTrackBankroll===true);}
  get halted(){return !!this.failure;}
  get reason(){return this.failure;}
  get adverseSelectionCooldownUntil(){return this.cooldownUntil;}
  get sessionPnlMicros(){return this.ledger.netPnl()-this.sessionPnlBaseline-[...this.quarantineEquityLoss.values()].reduce((a,b)=>a+b,0n);}
  private get quoteBlocked(){return this.halted||this.cooldownUntil!==undefined||this.ambiguousCreatePending;}
  get submitting(){return this.busy||this.placing.size>0;}
  get contracts(){return [...this.known.values()];}
  private inScope(venue:Venue,market:string){return (this.transport.enabledVenues??ALL_VENUES).includes(venue)&&(!this.transport.marketScope||this.transport.marketScope(venue,market));}
  noteUnrelatedActivity(venue:Venue){
    if(!this.transport.marketScope||this.sharedVenues.has(venue))return;
    this.sharedVenues.add(venue);
    this.report('Account-wide equity check unavailable for shared venue: '+venue+'; managed ledger and position reconciliation remain active');
  }
  acceptsPrivateMarket(venue:Venue,market:string,id?:string,clientId?:string){
    if(this.inScope(venue,market))return true;
    // A known identity must never be hidden by a conflicting external market label.
    if(id&&this.registry.byExchange(venue,id)||clientId&&this.registry.get(clientId))throw new Error('private order market scope identity mismatch');
    this.noteUnrelatedActivity(venue);return false;
  }
  private scopeSnapshot(accounts:AccountSnapshot[]){
    const scoped=scopedAccounts(accounts,this.transport.marketScope);
    for(const a of scoped)if(a.ignored&&(a.ignored.positions||a.ignored.orders))this.noteUnrelatedActivity(a.venue);
    return scoped;
  }
  track(contracts:readonly CanonicalContract[]){for(const c of contracts){if(!this.inScope(c.venue,c.marketId)){this.halt('discovered contract outside managed market scope');return;}const k=marketKey(c.venue,c.marketId),prior=this.known.get(k);if(prior&&(prior.id!==c.id||this.transport.readyForQuote&&prior.exchangeIndex!==c.exchangeIndex&&this.registry.active.some(o=>o.contract.venue===c.venue&&o.contract.marketId===c.marketId))){this.halt('contract identity or active exchange shard changed');return;}this.known.set(k,c);}}
  configureQuoteControls(settings:StrategySettings,maxBookAgeMs:number,minClip?:QtyInt,gamma:Omit<GammaPolicy,'strategy'>={gammaPauseSeconds:60}){if(this.armed)throw new Error('quote controls must be configured before bootstrap');this.inventoryLimit=qty(Math.min(settings.maxNetPosition,this.inventoryLimit??settings.maxNetPosition));this.motion=new QuoteMotion(settings);this.motionMaxBookAge=maxBookAgeMs;this.minStrategyClip=minClip;this.gammaPolicy={gammaPauseSeconds:gamma.gammaPauseSeconds,gammaProtectWings:gamma.gammaProtectWings,strategy:settings};}
  setBook(book:BookSnapshot){this.books.set(marketKey(book.venue,book.marketId),book);this.motion?.book(book);}
  resetBooks(){this.books.clear();this.motion?.resetBooks();}
  observeUnderlying(source:string,value:number){const now=this.now(),move=this.motion?.spot(source,value,now);if(move){this.ledger.recordAudit('post-move:'+source+':'+now,'post_move_cooldown',now,move);this.report('Post-move quote cooldown '+JSON.stringify(move));}}
  resetUnderlying(){this.motion?.resetSpots();}
  private fillCooling(q:Pick<Quote,'contract'|'side'>,now=this.now()){return (this.fillCooldowns.get(q.contract.venue+':'+q.side)??0)>now;}
  private expiryBlocked(q:Pick<Quote,'contract'>,now=this.now()){
    const fair=this.expiryFair.get(q.contract.id);return !!this.gammaPolicy&&expiryPauseEnabled(this.gammaPolicy.strategy)&&fair!==undefined&&gammaPaused(this.gammaPolicy,(q.contract.windowEndMs-now)/1000,fair);
  }
  /** Keep fair risk separate from the accounting marks: use unrounded model probability. */
  observeExpiryRisk(c:CanonicalContract,fair:number){
    if(!expiryPauseEnabled(this.gammaPolicy?.strategy))return;
    this.expiryFair.set(c.id,fair);
    if(this.expiryBlocked({contract:c}))this.fastPull(this.registry.active.filter(o=>o.contract.id===c.id),'expiry gamma pause');
  }
  isMarketQuotePaused(q:Pick<Quote,'contract'>){
    const key=marketKey(q.contract.venue,q.contract.marketId);
    // Never repost the quarantined contract in its current window. Unknown
    // exposure/collateral also prevents creating a NEW contract on that venue
    // until verified; the healthy venue continues independently.
    return this.positionRecovery.has(key)||this.quarantines.has(key)||[...this.quarantines.values()].some(x=>x.venue===q.contract.venue&&x.needsReconciliation);
  }
  private positionPaused(q:Pick<Quote,'contract'>){return this.isMarketQuotePaused(q);}
  private marketQuarantine(venue:Venue,market:string,reason:string,ledgerQty:number,venueQty:number|null){
    const key=marketKey(venue,market),c=this.known.get(key);
    if(this.halted||!this.risk||!this.transport.positionRecoveryEvidence||!c||!this.inScope(venue,market)||c.windowEndMs-c.windowStartMs!==this.risk.windowMs)return false;
    // An existing quarantine outlives its window until exchange truth is known.
    // Only start a new quarantine on an active market or one already in retry.
    const prior=this.quarantines.get(key);
    if(!prior&&(this.now()<c.windowStartMs||this.now()>=c.windowEndMs&&!this.positionRecovery.has(key)))return false;
    if(prior){prior.needsReconciliation=true;prior.ledgerQty=ledgerQty;prior.venueQty=venueQty;prior.requiresEquityProof||=venueQty===null||venueQty!==0&&venueQty!==ledgerQty;return true;}
    const state:MarketQuarantine={venue,market,startedAt:this.now(),windowEndMs:c.windowEndMs,reason,needsReconciliation:true,ledgerQty,venueQty,requiresEquityProof:venueQty===null||venueQty!==0&&venueQty!==ledgerQty};
    this.quarantines.set(key,state);this.positionRecovery.delete(key);
    this.fastPull(this.registry.active.filter(o=>marketKey(o.contract.venue,o.contract.marketId)===key),'market_quarantine');
    this.ledger.recordAudit('quarantine:'+key+':'+state.startedAt,'market_quarantined',this.now(),{...state});
    this.report('market_quarantined '+JSON.stringify(state));
    return true;
  }
  private quarantined(venue:Venue,market:string){return this.quarantines.has(marketKey(venue,market));}
  private freshQuoteCooling(q:Quote){return this.positionPaused(q)||this.fillCooling(q)||this.expiryBlocked(q)||this.motion?.postMoveBlocked(this.now())===true;}
  get defenseCooldowns(){const now=this.now();return {postMoveUntilMs:this.motion?.postMoveCooldownUntil(now),crossVenueFillUntilMs:Object.fromEntries([...this.fillCooldowns].filter(([,until])=>until>now)),positionRecovery:[...this.positionRecovery.values()],marketQuarantines:[...this.quarantines.values()]};}
  /** Dispatch through the same confirmed, priority cancel path as midpoint/spot motion. */
  private fastPull(orders:readonly OrderState[],source:string){
    if(this.halted||!orders.length)return;
    for(const o of orders){this.fastInvalidated.add(o.clientId);if(!this.fastTriggers.has(o.clientId))this.fastTriggers.set(o.clientId,actionTrigger()??{source,t_ws_recv:null});}
    void this.cancelMany(orders).catch(e=>this.halt(source+': '+errorDetails(e).message));
  }
  private crossVenueFillPull(f:FillEvent){
    const duration=this.motion?.settings.crossVenueFillPullMs??0,key=this.key(f.venue,f.fillId);
    // Simulated fills must not trigger a live-only defense. Deduplicate buffered
    // executions too, so delayed create acknowledgement cannot extend a cooldown.
    if(!this.risk||!duration||this.halted||this.pulledFills.has(key))return;
    this.pulledFills.add(key);
    const targetVenue:Venue=f.venue==='kalshi'?'polymarket-us':'kalshi',now=this.now(),cooldownUntilMs=now+duration;
    this.fillCooldowns.set(targetVenue+':'+f.side,cooldownUntilMs);
    const orders=this.registry.active.filter(o=>o.contract.venue===targetVenue&&o.side===f.side&&this.inScope(o.contract.venue,o.contract.marketId));
    this.fastPull(orders,'cross_venue_fill');
    const event={triggerVenue:f.venue,triggerMarket:f.marketId,fillId:f.fillId,orderId:f.orderId,targetVenue,side:f.side,cooldownUntilMs,affectedOrders:orders.map(o=>o.clientId)};
    this.ledger.recordAudit('cross-venue-fill:'+key,'cross_venue_fill_pull',now,event);this.report('Cross-venue fill pull '+JSON.stringify(event));
  }
  private freshQuoteBooks(q:Quote){
    const now=this.now(),peers=this.contracts.filter(c=>c.id===q.contract.id&&c.venue!==q.contract.venue);
    return [q.contract,...peers].every(c=>{const b=this.books.get(marketKey(c.venue,c.marketId));return !!b&&now>=b.atMs&&now-b.atMs<=this.motionMaxBookAge&&(!b.bids[0]||!b.asks[0]||b.bids[0].price<b.asks[0].price);});
  }
  private motionReason(o:OrderState,now=this.now()){
    const reason=this.motion?.reason(o,now);
    if(reason&&!this.fastTriggers.has(o.clientId))this.fastTriggers.set(o.clientId,reason==='quote TTL'?{source:'quote_ttl',t_ws_recv:null}:actionTrigger()??{source:'quote_watchdog',t_ws_recv:null});
    return reason;
  }
  /** Event-driven and timer callers share the normal reserved, confirmed cancel path. */
  async cancelStaleQuotes(now=this.now()){
    if(!this.motion||this.halted)return;
    const active=this.registry.active,ids=new Set(active.map(o=>o.clientId));
    this.motion.prune(ids);
    for(const id of this.fastInvalidated)if(!ids.has(id)){this.fastInvalidated.delete(id);this.motion.forget(id);}
    for(const id of this.fastTriggers.keys())if(!ids.has(id))this.fastTriggers.delete(id);
    const cancel:OrderState[]=[],audits:{id:string;data:Record<string,unknown>}[]=[];
    for(const o of active){
      if(o.status==='CANCEL_PENDING')continue;
      // A WS acknowledgement may supply an ID before the create HTTP response.
      // Pull that previously invalidated pending order without waiting for the HTTP ack.
      if(this.fastInvalidated.has(o.clientId)){if(o.venueOrderId)cancel.push(o);continue;}
      const reason=this.motionReason(o,now);
      if(!reason)continue;
      this.fastInvalidated.add(o.clientId);cancel.push(o);
      audits.push({id:o.clientId,data:{venue:o.contract.venue,market:o.contract.marketId,side:o.side,reason,ageMs:o.createdMs===undefined?undefined:now-o.createdMs}});
    }
    if(cancel.length){const request=this.cancelMany(cancel);for(const a of audits)this.ledger.recordAudit('fast-cancel:'+a.id,'fast_cancel',now,a.data);await request;}
  }
  setFair(venue:Venue,market:string,v:PriceInt,now:number,pricing?:PricingTelemetry){const k=marketKey(venue,market);this.fair.set(k,{value:v,atMs:now,pricing});this.ledger.mark(venue,market,v,now,'live-mark:'+k+':'+now);this.ledger.markout(venue,market,v,now);}
  bootstrap(accounts:AccountSnapshot[]){
    accounts=this.scopeSnapshot(accounts);
    if(this.armed||!exactVenueSnapshot(this.transport.enabledVenues??ALL_VENUES,accounts)||accounts.some(a=>a.orders.length||a.positions.some(p=>p.netYes!==0))||this.ledger.positions().some(p=>p.net!==0))throw new Error('live startup requires flat dedicated venue accounts and no open orders');
    for(const a of accounts){this.capital.updateBalance(a.venue,a.total,a.free);this.initial.set(a.venue,a.total);}this.sessionPnlBaseline=this.ledger.netPnl();this.armed=true;
  }
  private now(){return this.clock();}
  checkSessionLoss(){
    if(this.risk&&this.armed&&!this.halted&&this.sessionPnlMicros<=-this.risk.sessionMaxLossMicros)this.halt('session max loss cap exceeded: pnl_micros='+this.sessionPnlMicros+' cap_micros='+this.risk.sessionMaxLossMicros);
  }
  private async enterAdverseCooldown(snapshot:ScopeSnapshot){
    if(!this.risk||this.halted||this.cooldownUntil!==undefined)return;
    const now=this.now(),ends=this.contracts.filter(c=>c.active&&c.windowStartMs<=now&&now<c.windowEndMs).map(c=>c.windowEndMs);
    const until=ends.length?Math.max(...ends):(Math.floor(now/this.risk.windowMs)+1)*this.risk.windowMs;
    // Block submissions before requesting cancellation, including creates already in flight.
    this.cooldownUntil=until;
    const event={reason:'negative spread plus 30s markout',...snapshot.pnl,fillCount:snapshot.fillCount,matureFillCount:snapshot.matureFillCount,windowEndMs:until,nextWindowStartMs:until,nextWindowEndMs:until+this.risk.windowMs,cooldownUntil:new Date(until).toISOString()};
    this.ledger.record('adverse-cooldown:'+until,'adverse_selection_cooldown',now,event);
    this.report('Adverse selection cooldown entered '+JSON.stringify(event,(_,v)=>typeof v==='bigint'?String(v):v));
    await this.cancelAll('adverse selection cooldown',false);
  }
  private beforeCutoff(q:Quote){const lead=(q.contract.venue==='polymarket-us'?this.paperPolyQuoteCancelLeadMs:undefined)??this.transport.paperQuoteCancelLeadMs??0;return this.now()<q.contract.windowEndMs-15000-lead;}
  private key(venue:Venue,id:string){return venue+':'+id;}
  private inspectOrder(o:OrderState){return readContext({venue:o.contract.venue,market:o.contract.marketId,operation:'order-status'},async()=>{const obs=await this.transport.inspect(o.contract.venue,o.venueOrderId!);if(this.transport.marketScope&&(obs.venue!==o.contract.venue||obs.id!==o.venueOrderId||obs.marketId!==o.contract.marketId))throw new Error('order-status identity mismatch');return obs;});}
  private deferOrderRead(o:OrderState,e:unknown){
    const ageMs=typeof o.createdMs==='number'&&Number.isFinite(o.createdMs)?this.now()-o.createdMs:NaN;
    if(!freshOrderStatusNotFound(o.contract.venue,ageMs,e))return false;
    this.report('Deferring order-status 404 during async read lag '+JSON.stringify({...errorDetails(e),venue:o.contract.venue,orderId:o.venueOrderId,market:o.contract.marketId,ageMs}));return true;
  }
  private lastFillAge(key:string){
    const at=this.lastFillAt.get(key),age=at===undefined?NaN:this.now()-at;
    return Number.isFinite(age)?age:null;
  }
  private freshPositionRead(age:number|null){return age!==null&&age>=0&&age<POSITION_READ_LAG_MS;}
  private hasMarketOpenOrders(venue:Venue,market:string,orders:readonly OrderObservation[]){
    return orders.some(o=>o.marketId===market)||this.registry.active.some(o=>o.contract.venue===venue&&o.contract.marketId===market);
  }
  private deferPositionRead(venue:Venue,market:string,ledgerNetYes:number,venueNetYes:number,orders:readonly OrderObservation[],missing=false){
    const key=marketKey(venue,market),lastFillAgeMs=this.lastFillAge(key);
    const c=this.known.get(key),expiredAgeMs=c===undefined?undefined:this.now()-c.windowEndMs;
    if(this.quarantined(venue,market)){
      const q=this.quarantines.get(key)!;q.needsReconciliation=true;q.ledgerQty=ledgerNetYes;q.venueQty=venueNetYes;q.requiresEquityProof||=venueNetYes!==0&&venueNetYes!==ledgerNetYes;
      return true; // Isolate this discrepancy, but never adopt the unexplained position.
    }
    if(ledgerNetYes!==0&&venueNetYes===0&&expiredAgeMs!==undefined&&expiredAgeMs>=0){
      // A position can vanish from the active REST list before the result is available.
      // Only defer if both the venue snapshot and local registry have no open orders.
      if(Number.isFinite(expiredAgeMs)&&expiredAgeMs<EXPIRED_POSITION_GRACE_MS&&!this.hasMarketOpenOrders(venue,market,orders)){
        if(!this.expiredPositionDeferrals.has(key)){
          this.expiredPositionDeferrals.add(key);
          this.report('Deferring expired position pending settlement '+JSON.stringify({venue,market,ledgerNetYes,expiredAgeMs}));
        }
        return;
      }
      throw new PositionDiscrepancyError((missing?'account position missing ':'position discrepancy ')+key,venue,market,ledgerNetYes,venueNetYes,lastFillAgeMs,expiredAgeMs);
    }
    if(!this.positionRecovery.has(key)&&this.freshPositionRead(lastFillAgeMs)){
      this.report('Deferring position discrepancy during async read lag '+JSON.stringify({venue,market,ledgerNetYes,venueNetYes,lastFillAgeMs,missing,quantityUnit:'0.01 contract'}));
      return;
    }
    throw new PositionDiscrepancyError((missing?'account position missing ':'position discrepancy ')+key,venue,market,ledgerNetYes,venueNetYes,lastFillAgeMs);
  }
  private deferMaintenanceRead(e:unknown){return (this.maintenancePending()||this.wsRecoveryPending())&&transientReadError(e);}
  onFill(f:FillEvent){
    if(f.localRecvTsMs===undefined&&this.risk)f={...f,venueFillTsMs:f.venueFillTsMs??f.atMs,localRecvTsMs:this.now()};
    const seen=this.key(f.venue,f.fillId);if(this.seen.has(seen))return;
    try{
      if(!this.acceptsPrivateMarket(f.venue,f.marketId,f.orderId))return;
      const o=this.registry.byExchange(f.venue,f.orderId);
      if(!o){if(!this.placing.has(f.venue)&&!this.awaitingCreateIdentity(f.venue,f.marketId))throw new Error('unknown private execution');const k=this.key(f.venue,f.orderId),xs=this.bufferedFills.get(k)??[];if(xs.length>=100)throw new Error('private execution buffer overflow');xs.push(f);this.bufferedFills.set(k,xs);this.crossVenueFillPull(f);return;}
      if(isTerminal(o)&&o.status!=='FILLED')throw new Error('execution arrived after terminal confirmation');
      if(!this.registry.applyFill(f))return;
      this.crossVenueFillPull(f);
      const market=marketKey(f.venue,f.marketId),fair=this.fair.get(market);
      if(!this.ledger.recordFill(f,fair?.value??o.price,{contract:o.contract,fairAtMs:fair?.atMs,pricing:fair?.pricing,book:this.books.get(market),quoteCreatedAtMs:o.createdMs}))throw new Error('ledger/OMS duplicate mismatch');
      const amount=notional(o.side==='BID'?o.price:complement(o.price),f.qty);this.capital.fill(o.clientId,amount);
      this.committed.set(market,(this.committed.get(market)??0n)+amount);
      const d=f.side==='BID'?f.qty:-f.qty;this.net.set(o.contract.id,qty((this.net.get(o.contract.id)??0)+d));this.venueNet.set(market,qty((this.venueNet.get(market)??0)+d));this.seen.add(seen);
      if(this.inventoryLimit!==undefined&&(Math.abs(this.net.get(o.contract.id)!)>this.inventoryLimit||Math.abs(this.venueNet.get(market)!)>this.inventoryLimit))this.halt('inventory position cap exceeded after execution');
      // Use the local acceptance clock, not an exchange timestamp or a duplicate WS replay.
      this.lastFillAt.set(market,this.now());
      if(f.venue==='polymarket-us'&&f.fee>0n&&f.maker!==true){this.report('PolyUS positive execution fee: liquidity='+String(f.maker)+' fee_micros='+f.fee);this.ledger.record('poly-fee:'+f.fillId,'unexpected_execution_fee',this.now(),{orderId:f.orderId,fee:f.fee,maker:f.maker});}
      if((o.side==='BID'&&f.price>o.price)||(o.side==='ASK'&&f.price<o.price)||f.maker===false)this.halt('unexpected non-maker or adverse execution');
      this.checkSessionLoss();
      const k=this.key(f.venue,f.orderId),pending=this.ahead.get(k);if(pending)this.onOrder(pending.obs);
    }catch(e){const detail=errorDetails(e);this.report('Private fill reconciliation failed '+JSON.stringify({venue:f.venue,market:f.marketId,orderId:f.orderId,fillId:f.fillId,...detail}));this.halt(detail.message);}
  }
  onOrder(obs:OrderObservation){
    try{
      if(!this.acceptsPrivateMarket(obs.venue,obs.marketId,obs.id,obs.clientId))return;
      if(obs.clientId&&(this.locallyUnsent.has(obs.clientId)||this.confirmedAbsentCreates.has(obs.clientId)))throw new Error('unexpected exchange observation for locally unsent create');
      if(obs.venue==='polymarket-us'&&obs.executionType==='EXECUTION_TYPE_REPLACE')throw new Error('unexpected PolyUS replacement: modify disabled; retaining reservation');
      let o=this.registry.byExchange(obs.venue,obs.id);
      if(!o&&obs.clientId){const local=this.registry.get(obs.clientId);if(local&&local.contract.venue===obs.venue&&local.contract.marketId===obs.marketId){this.registry.acknowledge(local.clientId,obs.id,this.now());o=this.registry.get(local.clientId);}}
      const k=this.key(obs.venue,obs.id);
      if(!o){if(this.placing.has(obs.venue)||this.awaitingCreateIdentity(obs.venue,obs.marketId)){if(this.unknownObs.size>100)throw new Error('private order buffer overflow');this.unknownObs.set(k,obs);return;}throw new Error('unexpected private order');}
      if(obs.venue==='polymarket-us'&&obs.executionType==='EXECUTION_TYPE_REJECTED'&&obs.status!=='REJECTED'){
        this.report('PolyUS action rejected; original order state retained');
        // A rejected cancel/modify is not a terminal order rejection.
      }
      if(obs.marketId!==o.contract.marketId||obs.clientId!==undefined&&obs.clientId!==o.clientId||obs.filled<0||obs.remaining<0||obs.filled>o.qty||obs.filled+obs.remaining>o.qty)throw new Error('order observation mismatch');
      if(obs.processingDelay){
        if(obs.status==='REJECTED'&&(obs.filled!==0||obs.remaining!==0||o.filled!==0||this.ahead.has(k)))throw new Error('PolyUS processing rejection contradicts execution state');
        this.report('PolyUS processing-delay execution rejection '+JSON.stringify({venue:obs.venue,orderId:obs.id,market:obs.marketId,status:obs.status}));
      }
      // An exchange can publish the canceled ID after a definitive create rejection.
      // Contradictory activity must halt immediately, not be hidden by the terminal-state shortcut.
      if(this.definiteRejected.has(o.clientId)||o.status==='REJECTED'){
        if(obs.filled!==0||!['CANCELED','REJECTED'].includes(obs.status))throw new Error('unexpected order state after rejection: '+obs.status);
        return;
      }
      if(obs.filled<o.filled)return; // earlier snapshot received after execution
      if(obs.filled>o.filled){const earlier=this.ahead.get(k);if(!earlier||obs.filled>=earlier.obs.filled)this.ahead.set(k,{obs,since:earlier?.since??this.now()});return;}
      this.ahead.delete(k);
      if(isTerminal(o)){this.cancelSent.delete(o.clientId);this.reducing.delete(o.clientId);return;}
      if(obs.status==='FILLED'&&o.filled!==o.qty){if(!this.reducing.has(o.clientId)||obs.remaining!==0||o.filled<=0||o.remaining<=0)throw new Error('filled order lacks executions');this.registry.reduce(o.clientId,qty(0),this.now());this.capital.reduce(o.clientId,notional(o.side==='BID'?o.price:complement(o.price),o.remaining));}
      const terminal=['FILLED','CANCELED','REJECTED','EXPIRED'].includes(obs.status);
      if(!terminal&&obs.status!=='PENDING'&&obs.remaining!==o.remaining){
        const reduction=this.reducing.get(o.clientId);if(!reduction||obs.remaining<=0||obs.remaining>reduction.target||obs.remaining>=o.remaining)throw new Error('unexpected venue size change');
        this.registry.reduce(o.clientId,obs.remaining,this.now());this.capital.reduce(o.clientId,notional(o.side==='BID'?o.price:complement(o.price),qty(o.remaining-obs.remaining)));this.reducing.delete(o.clientId);
      }
      if(terminal){this.registry.transition(o.clientId,obs.status,this.now());this.capital.release(o.clientId);this.cancelSent.delete(o.clientId);this.reducing.delete(o.clientId);return;}
      if(o.status==='CANCEL_PENDING')return;
      if(obs.status!=='PENDING'&&!(o.status==='PARTIAL'&&obs.status==='RESTING'))this.registry.transition(o.clientId,obs.status,this.now());
      if(this.fastInvalidated.has(o.clientId))this.fastPull([this.registry.get(o.clientId)!],'fast_invalidated_ack');
    }catch(e){const detail=errorDetails(e);this.report('Order reconciliation failed '+JSON.stringify({venue:obs.venue,market:obs.marketId,orderId:obs.id,orderStatus:obs.status,...detail}));this.halt(detail.message);}
  }
  private rejectCreate(q:Quote,e:HttpError){
    const o=this.registry.get(q.clientId)!;
    const key=o.venueOrderId?this.key(q.contract.venue,o.venueOrderId):undefined;
    if(o.filled!==0||!['PENDING','CANCEL_PENDING','CANCELED','REJECTED'].includes(o.status)||key&&(this.ahead.has(key)||this.bufferedFills.has(key)))throw new Error('definite create rejection contradicts private order activity');
    this.definiteRejected.add(q.clientId);
    if(!isTerminal(o))this.registry.transition(q.clientId,'REJECTED',this.now());
    this.capital.release(q.clientId);
    this.report((q.contract.venue==='kalshi'?'Post-only quote rejected; skipping ':'PolyUS processing delay rejected quote; skipping until fresh quote tick ')+JSON.stringify({venue:q.contract.venue,market:q.contract.marketId,price:q.price,clientId:q.clientId,...errorDetails(e)}));
  }
  private rejectUnsent(q:Quote,reason:CreateSkipReason){
    const o=this.registry.get(q.clientId)!;
    // No HTTP request was dispatched. Any exchange acknowledgement whatsoever
    // contradicts that proof and must not be treated as a normal rejection.
    if(o.venueOrderId||o.filled!==0||!['PENDING','CANCEL_PENDING'].includes(o.status))throw new Error('locally unsent create contradicts private order activity');
    this.locallyUnsent.add(q.clientId);this.registry.transition(q.clientId,'REJECTED',this.now());this.capital.release(q.clientId);
    this.ledger.recordAudit('create-skip:'+q.clientId,'create_skipped',this.now(),{venue:q.contract.venue,market:q.contract.marketId,side:q.side,price:q.price,clientId:q.clientId,reason});
  }
  private inventoryRoom(q:Pick<Quote,'contract'|'side'>,excludeClientId?:string){
    return this.inventoryLimit===undefined?Infinity:inventoryRoom(q,this.net,this.venueNet,this.registry.active.filter(o=>o.clientId!==excludeClientId),this.inventoryLimit);
  }
  private async placeMany(candidates:readonly Quote[],ready:(q?:Quote)=>boolean){
    const quotes:Quote[]=[],epochs=new Map<string,number>();
    if(this.quoteBlocked||!this.armed)return;
    for(const candidate of candidates){
      // The registry submission below is the reservation. It is synchronous and
      // happens before any REST await, so parallel venues and in-flight cancels
      // both count their full remaining size until authoritative fill/terminal state.
      const q=this.inventoryLimit===undefined?candidate:capQuote(candidate,this.inventoryRoom(candidate),this.minStrategyClip??candidate.contract.minimumQty);
      if(!q||!ready(candidate)||this.freshQuoteCooling(q)||this.motion&&!this.freshQuoteBooks(q)||this.transport.readyForQuote?.(q)===false||(this.transport.paperQuoteCancelLeadMs!==undefined&&!this.beforeCutoff(q))||this.quoteBlocked||!this.capital.reserve(q))continue;
      try{this.registry.submit([q],this.now());}catch(e){this.capital.release(q.clientId);throw e;}
      this.motion?.capture(q,this.contracts,this.now(),this.motionMaxBookAge);
      quotes.push(q);epochs.set(q.clientId,this.sideEpoch[q.side]);
    }
    if(!quotes.length)return;const venue=quotes[0].contract.venue;this.placing.add(venue);
    let ambiguousWrite=false;
    try{
      let result:BatchPlacementResult;
      if(this.transport.placeBatch&&quotes.length>1){try{result=await this.transport.placeBatch(venue,quotes);}catch(e){ambiguousWrite=ambiguousCreateWrite(e);throw e;}}
      else{
        const q=quotes[0];
        try{result={accepted:new Map([[q.clientId,await this.transport.place(q)]]),rejected:new Map()};}
        catch(e){if(venue==='kalshi'&&e instanceof KalshiCreateSkipped)result={accepted:new Map(),rejected:new Map(),unsent:e.unsent};else if(venue==='polymarket-us'&&e instanceof PolyCreateSkipped&&e.orderCount===1)result={accepted:new Map(),rejected:new Map(),unsent:new Map([[q.clientId,'skipped_stale_dispatch']])};else if(venue==='kalshi'&&isKalshiPostOnlyCross(e)||venue==='polymarket-us'&&isPolyDefiniteDelayCreate(e))result={accepted:new Map(),rejected:new Map([[q.clientId,e]])};else{ambiguousWrite=ambiguousCreateWrite(e);throw e;}}
      }
      const {accepted:ids,rejected,unsent=new Map<string,CreateSkipReason>(),failure}=result;
      const clients=new Set(quotes.map(q=>q.clientId));
      if(new Set(ids.values()).size!==ids.size||[...ids].some(([id,exchange])=>!clients.has(id)||!exchange||rejected.has(id))||[...rejected].some(([id,e])=>!clients.has(id)||!(venue==='kalshi'?isKalshiPostOnlyCross(e,quotes.length>1):isPolyDefiniteDelayCreate(e,quotes.length>1))))throw new Error('ambiguous batch placement');
      if([...unsent].some(([id,reason])=>venue==='polymarket-us'&&reason!=='skipped_stale_dispatch'||!clients.has(id)||ids.has(id)||rejected.has(id)||!['skipped_cross_prevented','skipped_stale_book','skipped_400_cooldown','skipped_stale_dispatch'].includes(reason)))throw new Error('invalid locally unsent create result');
      if(!failure&&ids.size+rejected.size+unsent.size!==quotes.length)throw new Error('missing accepted order ID or definite rejection');
      for(const q of quotes){const id=ids.get(q.clientId);if(id)this.registry.acknowledge(q.clientId,id,this.now());}
      for(const q of quotes){const id=ids.get(q.clientId);if(!id)continue;const k=this.key(venue,id),fills=this.bufferedFills.get(k)??[];this.bufferedFills.delete(k);for(const f of fills)this.onFill(f);
        const obs=this.unknownObs.get(k);this.unknownObs.delete(k);if(obs)this.onOrder(obs);}
      for(const q of quotes){const reason=unsent.get(q.clientId);if(reason)this.rejectUnsent(q,reason);}
      // Preserve accepted IDs before halting a partially ambiguous batch.
      if(failure){if(ambiguousCreateWrite(failure.error)){for(const q of quotes){const e=rejected.get(q.clientId);if(e)this.rejectCreate(q,e);}ambiguousWrite=true;}throw failure.error;}
      if([...this.bufferedFills.keys(),...this.unknownObs.keys()].some(x=>x.startsWith(venue+':')))throw new Error('unmatched exchange events during submission');
      for(const q of quotes){const e=rejected.get(q.clientId);if(e)this.rejectCreate(q,e);}
      await this.cancelMany(quotes.filter(q=>this.quoteBlocked||this.positionPaused(q)||this.fillCooling(q)||this.expiryBlocked(q)||this.fastInvalidated.has(q.clientId)||this.motionReason(this.registry.get(q.clientId)!)||epochs.get(q.clientId)!==this.sideEpoch[q.side]||!ready(candidates.find(c=>c.clientId===q.clientId)??q)).map(q=>this.registry.get(q.clientId)!));
    }catch(e){
      this.report('Order create failed '+JSON.stringify({venue,markets:quotes.map(q=>q.contract.marketId),...errorDetails(e)}));
      // Only ambiguous transport writes take this recovery path. Invalid IDs,
      // contradictory responses and non-transient errors retain their original
      // fail-closed treatment. Never submit the same create again.
      if(venue==='kalshi'&&ambiguousWrite&&this.transport.kalshiCreateEvidence&&!this.halted){
        const recovery=this.ambiguousCreate??={startedAt:this.now(),ids:new Set<string>(),markets:new Set<string>(),absentSince:new Map<string,number>()};
        for(const q of quotes){if(this.locallyUnsent.has(q.clientId)||this.definiteRejected.has(q.clientId))continue;recovery.ids.add(q.clientId);recovery.markets.add(q.contract.marketId);}
        this.ledger.recordAudit('ambiguous-create:'+recovery.startedAt,'ambiguous_create_pending',this.now(),{...this.ambiguousCreateRecovery,...errorDetails(e)});
        this.report('Kalshi ambiguous create paused; reconciling without retry '+JSON.stringify(this.ambiguousCreateRecovery));
        await this.cancelAll('ambiguous create reconciliation pause');
        return;
      }
      // Block new orders immediately, even on the other venue, while identifying any accepted IDs.
      this.halt('ambiguous order placement: no automatic retry');
      try{
        const pending=quotes.map(q=>this.registry.get(q.clientId)!).filter(o=>!isTerminal(o));
        const recovered=pending.length?await this.transport.reconcileCreate?.(pending):undefined;
        for(const q of quotes){
          const obs=recovered?.get(q.clientId);if(!obs)continue;
          if(obs.venue!==venue||obs.marketId!==q.contract.marketId||obs.clientId!==q.clientId)throw new Error('create reconciliation identity mismatch');
          this.registry.acknowledge(q.clientId,obs.id,this.now());
          const k=this.key(venue,obs.id),fills=this.bufferedFills.get(k)??[];this.bufferedFills.delete(k);for(const f of fills)this.onFill(f);
          const earlier=this.unknownObs.get(k);this.unknownObs.delete(k);if(earlier)this.onOrder(earlier);this.onOrder(obs);
        }
      }catch(e){this.report('Ambiguous create reconciliation unconfirmed '+JSON.stringify({venue,markets:quotes.map(q=>q.contract.marketId),...errorDetails(e)}));}
      finally{
        await this.cancelMany(quotes.map(q=>this.registry.get(q.clientId)!));
        const matched=quotes.filter(q=>{const o=this.registry.get(q.clientId)!;return isTerminal(o)||!!o.venueOrderId;}).length;
        this.report('Ambiguous create reconciliation matched '+matched+'/'+quotes.length+'; '+(quotes.length-matched)+' unmatched slots remain locked '+JSON.stringify({venue,terminal:quotes.filter(q=>isTerminal(this.registry.get(q.clientId)!)).length}));
      }
    }finally{this.placing.delete(venue);}
  }
  private async cancelMany(orders:readonly OrderState[]){
    const groups=new Map<Venue,OrderState[]>(),waiting:Promise<unknown>[]=[];
    for(const o of orders){
      const existing=this.cancelling.get(o.clientId);if(existing){waiting.push(existing);continue;}
      const c=this.registry.get(o.clientId);if(!c||isTerminal(c)||!c.venueOrderId||this.cancelSent.has(c.clientId))continue;
      if(c.status!=='CANCEL_PENDING')this.registry.transition(c.clientId,'CANCEL_PENDING',this.now());
      const xs=groups.get(c.contract.venue)??[];xs.push(c);groups.set(c.contract.venue,xs);
    }
    for(const [venue,xs] of groups)for(let i=0;i<xs.length;i+=this.transport.cancelBatch?20:1){
      const chunk=xs.slice(i,i+(this.transport.cancelBatch?20:1));
      const trigger=chunk.map(o=>this.fastTriggers.get(o.clientId)).filter((x):x is ActionTrigger=>!!x).sort((a,b)=>(a.t_ws_recv??Infinity)-(b.t_ws_recv??Infinity))[0]??actionTrigger()??{source:'non_ws',t_ws_recv:null};
      const task=withActionTrigger(trigger,async()=>{
        let acknowledged=false,cancelError:unknown;
        try{if(this.transport.cancelBatch&&chunk.length>1)await this.transport.cancelBatch(venue,chunk);else await this.transport.cancel(venue,chunk[0].venueOrderId!,chunk[0].contract.marketId);acknowledged=true;}catch(e){cancelError=e;const detail=errorDetails(e);this.report('Cancel acknowledgement failed; checking authoritative state '+JSON.stringify({venue,orders:chunk.map(o=>({orderId:o.venueOrderId,market:o.contract.marketId})),...detail}));if([401,403].includes(Number(detail.status)))this.halt('cancel authentication failed: '+detail.message);}
        for(const o of chunk)if(this.registry.get(o.clientId)?.status==='CANCEL_PENDING')this.cancelSent.set(o.clientId,this.now());
        if(!acknowledged||!this.transport.deferCancelConfirmation)await Promise.all(chunk.map(async o=>{try{if(!isTerminal(this.registry.get(o.clientId)!))this.onOrder(await this.inspectOrder(o));}catch(e){
          const detail=errorDetails(e);this.report('Cancel verification failed '+JSON.stringify({...detail,venue,orderId:o.venueOrderId,market:o.contract.marketId}));
          // A private terminal confirmation that raced the REST read is authoritative.
          if(isNotFound(e)&&isTerminal(this.registry.get(o.clientId)!))return;
          // Only definitive single-order not_found + a fresh not_found read can wait for
          // the normal reconciliation tick. No release; the 7s cancellation deadline remains.
          if(chunk.length===1&&this.transport.deferCancelConfirmation&&isNotFound(cancelError)&&this.deferOrderRead(o,e))return;
          if(this.awaitingCreateIdentity(o.contract.venue,o.contract.marketId)&&(isNotFound(e)||transientReadError(e)))return;
          const key=marketKey(o.contract.venue,o.contract.marketId);
          if((isNotFound(e)||transientReadError(e))&&(this.quarantined(o.contract.venue,o.contract.marketId)||this.marketQuarantine(o.contract.venue,o.contract.marketId,'cancel verification unconfirmed: '+detail.message,this.venueNet.get(key)??0,null)))return;
          if(!this.deferMaintenanceRead(e))this.halt('unable to verify cancellation: '+detail.message);
        }}));
      }).finally(()=>{for(const o of chunk)this.cancelling.delete(o.clientId);});
      for(const o of chunk)this.cancelling.set(o.clientId,task);waiting.push(task);
    }
    const results=await Promise.allSettled(waiting);for(const r of results)if(r.status==='rejected'){const detail=errorDetails(r.reason);this.report('Cancellation task failed '+JSON.stringify(detail));this.halt('cancellation task failed: '+detail.message);}
  }
  async cancelAll(reason='quote pause',report=true){this.sideEpoch.BID++;this.sideEpoch.ASK++;const request=this.cancelMany(this.registry.active);if(report)this.report(reason);await request;}
  async cancelSide(side:Side,reason='toxic flow'){this.sideEpoch[side]++;await this.cancelMany(this.registry.active.filter(o=>o.side===side));this.report(reason);}
  private async decrease(o:OrderState,target:QtyInt){
    if(!this.transport.decrease||this.reducing.has(o.clientId))return;
    this.reducing.set(o.clientId,{target,since:this.now()});
    try{await this.transport.decrease(o,target);}catch(e){this.report('Order reduction failed '+JSON.stringify({venue:o.contract.venue,market:o.contract.marketId,orderId:o.venueOrderId,target,...errorDetails(e)}));this.halt('ambiguous order reduction: no automatic retry');}
  }
  halt(reason:string){
    if(this.failure)return;this.failure=reason;this.ledger.recordAudit('halt:'+this.now(),'halt',this.now(),{reason});this.report('HALTED: '+reason);
    const cancel={name:'local registry cancels',run:()=>this.cancelAll('emergency cancellation')},emergency={name:'venue emergency cleanup',run:()=>this.transport.emergency()};
    const tasks=this.transport.readyForQuote?[emergency,cancel]:[cancel,emergency];
    const promises=tasks.map(t=>{try{return t.run();}catch(e){return Promise.reject(e);}});
    this.cancellation=Promise.allSettled(promises).then(results=>{results.forEach((r,i)=>{if(r.status==='rejected')this.report('Emergency cancellation unconfirmed; check exchange manually '+JSON.stringify({task:tasks[i].name,...errorDetails(r.reason)}));});});
  }
  async waitEmergency(){await this.cancellation;}
  async quote(wanted:readonly Quote[],ready:(q?:Quote)=>boolean){
    if(this.busy)return;this.busy=true;
    try{
      this.checkSessionLoss();
      if(wanted.some(q=>!this.inScope(q.contract.venue,q.contract.marketId)))throw new Error('quote outside managed market scope');
      // Depletion is venue-local, not an OMS integrity failure. Cancel that
      // venue's outstanding orders while preserving the other venue's quotes.
      wanted=wanted.filter(q=>!this.positionPaused(q)&&this.transport.readyForQuote?.(q)!==false&&this.capital.paperBankroll(q.contract.venue)!==0n&&(this.transport.paperQuoteCancelLeadMs===undefined||this.beforeCutoff(q)));
      assertNonCrossing(wanted);const bySlot=new Map(wanted.map(q=>[slot(q),q]));if(bySlot.size!==wanted.length)throw new Error('duplicate quote slot');
      const cancel:OrderState[]=[],reductions:{order:OrderState;target:QtyInt}[]=[];
      for(const o of this.registry.active){const w=bySlot.get(slot(o));
        if(!w||w.price!==o.price||o.remaining>this.inventoryRoom(o,o.clientId)||this.quoteBlocked||this.positionPaused(o)||this.fillCooling(o)||this.expiryBlocked(o)||this.fastInvalidated.has(o.clientId)||this.motionReason(o)||!ready()||!ready(w))cancel.push(o);
        else if(w.qty<o.remaining){
          if(this.transport.decrease&&o.contract.venue==='kalshi'&&o.venueOrderId&&['RESTING','PARTIAL'].includes(o.status))reductions.push({order:o,target:w.qty});
          else if(!this.reducing.has(o.clientId))cancel.push(o);
        } // Keep a smaller same-price resting order rather than losing queue priority to a top-up.
      }
      let cancelBarrierMs=0;
      if(cancel.length||reductions.length){const started=actionClock(),cancelling=this.cancelMany(cancel);await Promise.all([cancelling,...reductions.map(x=>this.decrease(x.order,x.target))]);cancelBarrierMs=actionClock()-started;}
      // A pending cancellation occupies its slot and may still fill. Never cross it.
      await Promise.all((['kalshi','polymarket-us'] as const).map(async venue=>{
        const eligible=wanted.filter(q=>q.contract.venue===venue);
        const size=this.transport.placeBatch?4:1;
        // Earlier acknowledged cancels/reductions and serial creates occupy
        // this tick before the later chunk can enter its own REST limiter.
        let serialWaitMs=cancelBarrierMs;
        for(let i=0;i<eligible.length;i+=size){
          if(this.quoteBlocked||!ready())break;
          const active=this.registry.active;
          const chunk=eligible.slice(i,i+size).filter(q=>this.beforeCutoff(q)&&ready(q)&&!active.some(o=>slot(o)===slot(q)||(o.contract.venue===q.contract.venue&&o.contract.marketId===q.contract.marketId&&o.side!==q.side&&(q.side==='BID'?q.price>=o.price:q.price<=o.price))));
          const started=actionClock();await withCreateQueueWait(serialWaitMs,()=>this.placeMany(chunk,ready));serialWaitMs+=actionClock()-started;
        }
      }));
    }catch(e){const detail=errorDetails(e);this.report('Quote invariant failed '+JSON.stringify(detail));this.halt(detail.message);}finally{this.busy=false;}
  }
  private async retryPosition(e:PositionDiscrepancyError){
    const key=marketKey(e.venue,e.market),c=this.known.get(key);
    // Only retry a managed, active market. Expired settlement grace and
    // unknown-market discrepancies retain their original fail-closed policy.
    if(this.halted||!this.transport.positionRecoveryEvidence||!c||this.now()>=c.windowEndMs||e.expiredAgeMs!==undefined||e.lastFillAgeMs!==null&&e.lastFillAgeMs<0)return false;
    let recovery=this.positionRecovery.get(key);
    if(!recovery){recovery={venue:e.venue,market:e.market,startedAt:this.now(),attempts:0};this.positionRecovery.set(key,recovery);}
    if(recovery.attempts>=POSITION_RETRY_ATTEMPTS)return false;
    recovery.attempts++;
    // Block reposts synchronously before dispatching cancels. In-flight creates
    // are invalidated and pulled on acknowledgement, with reservations intact.
    this.fastPull(this.registry.active.filter(o=>marketKey(o.contract.venue,o.contract.marketId)===key),'position_discrepancy_retry');
    const data={venue:e.venue,market:e.market,ledger:e.ledgerNetYes,venue_qty:e.venueNetYes,lastFillAgeMs:e.lastFillAgeMs,attempt:recovery.attempts,maxAttempts:POSITION_RETRY_ATTEMPTS,quantityUnit:'0.01 contract'};
    this.ledger.recordAudit('position-retry:'+key+':'+recovery.startedAt+':'+recovery.attempts,'position_discrepancy_retry',this.now(),data);
    this.report('position_discrepancy_retry '+JSON.stringify(data));
    // Pull diagnostic fills/positions immediately while giving the private feed
    // a brief chance to catch up. Only the normal verified reconciliation can
    // subsequently clear the pause; REST trade counts never change the ledger.
    try{
      const [evidence]=await Promise.all([this.transport.positionRecoveryEvidence(e.venue,e.market,c.windowStartMs),sleepMs(POSITION_RETRY_WAIT_MS)]);
      this.report('Position discrepancy REST evidence '+JSON.stringify({...data,restVenueQty:evidence.venueQty,recentFillCount:evidence.recentFillCount}));
    }catch(readError){
      if(!transientReadError(readError)&&!isNotFound(readError))throw readError;
      this.report('Position discrepancy evidence read deferred '+JSON.stringify({...data,...errorDetails(readError)}));
      await sleepMs(POSITION_RETRY_WAIT_MS);
    }
    return !this.halted;
  }
  /** Preserve the recovery gate until the ordinary OMS reconciliation is clean. */
  private async reconcileAmbiguousCreate(){
    const recovery=this.ambiguousCreate;
    this.checkSessionLoss();
    if(!recovery||this.halted||this.submitting)return false;
    if(this.maintenancePending()){recovery.absentSince.clear();return false;}
    const orders=[...recovery.ids].map(id=>this.registry.get(id)!);
    const evidence=await this.transport.kalshiCreateEvidence!(orders);
    if(this.halted)return false;
    const {account,orders:recent,fills}=evidence;
    if(account.venue!=='kalshi'||account.free<0n||account.total<account.free)throw new Error('invalid Kalshi create account evidence');
    const scoped=this.scopeSnapshot([account])[0],open=scoped.orders;
    const observations=[...recent,...open.filter(o=>recovery.markets.has(o.marketId))];
    // Bind exact IDs, never price/size lookalikes. Apply exact REST trade IDs
    // only for matched orders, using the same fill deduplication as private WS.
    for(const original of orders){
      if(this.confirmedAbsentCreates.has(original.clientId)){
        if(observations.some(o=>o.clientId===original.clientId))throw new Error('exchange order contradicts reconciled absence');
        continue;
      }
      const matches=observations.filter(o=>o.clientId===original.clientId||original.venueOrderId!==undefined&&o.id===original.venueOrderId);
      if(new Set(matches.map(o=>o.id)).size>1||matches.some(o=>o.venue!=='kalshi'||o.marketId!==original.contract.marketId||o.clientId!==undefined&&o.clientId!==original.clientId))throw new Error('Kalshi create reconciliation identity mismatch');
      if(!matches.length)continue;
      const id=matches[0].id,k=this.key('kalshi',id);
      this.registry.acknowledge(original.clientId,id,this.now());
      recovery.absentSince.delete(original.clientId);
      const buffered=this.bufferedFills.get(k)??[];this.bufferedFills.delete(k);
      for(const f of buffered)this.onFill(f);
      const restFills=fills.filter(f=>f.orderId===id);
      if(restFills.some(f=>f.venue!=='kalshi'||f.marketId!==original.contract.marketId||f.side!==original.side||f.qty<=0||f.maker===undefined)||new Set(restFills.map(f=>f.fillId)).size!==restFills.length)throw new Error('Kalshi create fill identity mismatch');
      const unseen=restFills.filter(f=>!this.seen.has(this.key(f.venue,f.fillId)));
      const expected=Math.max(...matches.map(o=>o.filled));
      // Use actual executions only when the order's cumulative count agrees.
      // A lagged fill page or cumulative state is not a license to invent fills.
      if(this.registry.get(original.clientId)!.filled+unseen.reduce((n,f)=>n+f.qty,0)===expected){
        for(const f of unseen.sort((a,b)=>a.atMs-b.atMs)){
          this.ledger.recordAudit('create-recovered-fill:'+f.fillId,'ambiguous_create_rest_fill',this.now(),{orderId:id,fillId:f.fillId,market:f.marketId,venue:'kalshi'});
          this.onFill({...f,venueFillTsMs:f.atMs,localRecvTsMs:this.now()});
        }
      }
      const earlier=this.unknownObs.get(k);this.unknownObs.delete(k);if(earlier)this.onOrder(earlier);
      // Prefer the highest execution count and terminal state over a stale open snapshot.
      const terminal=(o:OrderObservation)=>Number(['FILLED','CANCELED','REJECTED','EXPIRED'].includes(o.status));
      this.onOrder(matches.sort((a,b)=>b.filled-a.filled||terminal(b)-terminal(a))[0]);
    }
    if(this.halted)return false;
    // Cancel confirmed resting orders only. Retry an old cancellation only
    // after an authoritative open-order snapshot shows it is still resting.
    for(const obs of open){
      const o=this.registry.byExchange('kalshi',obs.id);
      if(o&&!isTerminal(o)&&this.cancelSent.has(o.clientId)&&this.now()-this.cancelSent.get(o.clientId)!>=7000)this.cancelSent.delete(o.clientId);
    }
    await this.cancelMany(this.registry.active);
    if(this.halted)return false;
    const fillTotals=new Map<string,number>();
    for(const f of fills){
      if(!recovery.markets.has(f.marketId)||f.qty<=0)throw new Error('invalid Kalshi create fill evidence');
      const o=this.registry.byExchange('kalshi',f.orderId);
      if(!o||o.contract.marketId!==f.marketId){recovery.absentSince.clear();return false;}
      fillTotals.set(f.orderId,(fillTotals.get(f.orderId)??0)+f.qty);
    }
    const balanced=[...recovery.markets].every(m=>(this.venueNet.get(marketKey('kalshi',m))??0)===(scoped.positions.find(p=>p.marketId===m)?.netYes??0));
    const unexplainedOrder=observations.some(o=>!this.registry.byExchange('kalshi',o.id));
    const fillsVerified=[...fillTotals].every(([id,size])=>size<=this.registry.byExchange('kalshi',id)!.filled);
    // Any unexplained order, fill, position or private observation resets
    // absence evidence. Read-replica lag is not proof of non-execution.
    if(!balanced||unexplainedOrder||!fillsVerified||this.ahead.size||this.unknownObs.size||this.bufferedFills.size||open.length||this.cancelling.size){recovery.absentSince.clear();return false;}
    let resolved=true;
    for(const id of recovery.ids){
      const o=this.registry.get(id)!;
      if(o.venueOrderId){
        // Require matching terminal historical REST state even after private confirmation.
        if(!isTerminal(o)||!recent.some(r=>r.id===o.venueOrderId&&r.filled===o.filled&&['FILLED','CANCELED','REJECTED','EXPIRED'].includes(r.status)))resolved=false;
        continue;
      }
      if(this.confirmedAbsentCreates.has(id))continue;
      if(o.status!=='PENDING'||o.filled!==0||o.createdMs===undefined||this.now()-recovery.startedAt<CREATE_ABSENCE_AGE_MS||this.now()-o.createdMs<CREATE_ABSENCE_AGE_MS){resolved=false;continue;}
      const first=recovery.absentSince.get(id);
      if(first===undefined){recovery.absentSince.set(id,this.now());resolved=false;}
      else if(this.now()-first<CREATE_ABSENCE_READ_GAP_MS)resolved=false;
    }
    if(!resolved)return false;
    for(const id of recovery.ids){
      const o=this.registry.get(id)!;
      if(!o.venueOrderId&&!this.confirmedAbsentCreates.has(id)){
        this.confirmedAbsentCreates.add(id);this.registry.transition(id,'REJECTED',this.now());this.capital.release(id);
      }
    }
    return true;
  }
  async reconcile(resolveSettlement?:(c:CanonicalContract)=>Promise<boolean|undefined>,cleanRolloverFromMs?:number){
    this.reconcileReadError=undefined;
    if(!this.armed)return false;
    try{
      const recovering=this.ambiguousCreate&&!this.halted?this.ambiguousCreate:undefined;
      if(recovering){
        try{if(!await this.reconcileAmbiguousCreate())return false;}
        catch(e){
          const detail=errorDetails(e);recovering.absentSince.clear();
          this.report('Kalshi ambiguous create evidence unavailable '+JSON.stringify({...this.ambiguousCreateRecovery,...detail}));
          if([401,403].includes(Number(detail.status)))this.halt('create reconciliation authentication failed: '+detail.message);
          else this.reconcileReadError=e;
          return false;
        }
      }
      for(;;){
        try{
          const ok=await this.reconcileOnce(resolveSettlement,cleanRolloverFromMs);
          if(ok&&recovering&&this.ambiguousCreate===recovering&&!this.halted){
            this.ledger.recordAudit('ambiguous-create-reconciled:'+recovering.startedAt,'ambiguous_create_reconciled',this.now(),{...this.ambiguousCreateRecovery,orders:[...recovering.ids].map(id=>{const o=this.registry.get(id)!;return {clientId:id,orderId:o.venueOrderId,status:this.confirmedAbsentCreates.has(id)?'ABSENT':o.status,filled:o.filled};})});
            this.report('Kalshi ambiguous create reconciled; quoting may resume '+JSON.stringify(this.ambiguousCreateRecovery));this.ambiguousCreate=undefined;
          }
          return ok&&!this.ambiguousCreatePending;
        }
        catch(e){
          if(!(e instanceof PositionDiscrepancyError))throw e;
          if(await this.retryPosition(e))continue;
          if(e.lastFillAgeMs!==null&&e.lastFillAgeMs<0||!this.marketQuarantine(e.venue,e.market,e.message,e.ledgerNetYes,e.venueNetYes))throw e;
          // Re-run the full snapshot now, processing the healthy markets rather
          // than letting a single quarantined position abort the whole pass.
        }
      }
    }catch(e){
      const detail=errorDetails(e);
      if(!this.halted&&e instanceof VenueReadError&&transientPollError(e)){this.reconcileReadError=e;this.report('Account reconciliation read deferred '+JSON.stringify(detail));return false;}
      const diagnosticKey=e instanceof PositionDiscrepancyError?e.diagnosticKey:detail.message;
      if(!this.halted){this.report('Account reconciliation failed '+JSON.stringify(detail));if(!this.deferMaintenanceRead(e)){this.haltedReconcileErrors.add(diagnosticKey);this.halt(detail.message);}}
      else if(detail.message!==this.reason&&!this.haltedReconcileErrors.has(diagnosticKey)){
        // Preserve new shutdown/cleanup diagnostics without repeating the original halt every tick.
        this.haltedReconcileErrors.add(diagnosticKey);this.report('Post-halt reconciliation issue '+JSON.stringify(detail));
      }
      return false;
    }
  }
  private async reconcileOnce(resolveSettlement?:(c:CanonicalContract)=>Promise<boolean|undefined>,cleanRolloverFromMs?:number){
      const startedAt=this.now();
      const deferred=new Set<string>(),isolated=new Set<string>();
      const isolate=(key:string)=>{isolated.add(key);const q=this.quarantines.get(key);if(q)q.needsReconciliation=true;};
      const inspect=async(o:OrderState)=>{
        const key=this.key(o.contract.venue,o.venueOrderId!);
        if(deferred.has(key))return;
        let observation:OrderObservation;
        try{observation=await this.inspectOrder(o);}
        catch(e){
          // Fresh Kalshi and PolyUS order-status reads can lag. Never infer cancellation or absence,
          // and never let a not_found code override a different explicit HTTP status.
          if(this.deferOrderRead(o,e)){deferred.add(key);return;}
          const market=marketKey(o.contract.venue,o.contract.marketId);
          if((isNotFound(e)||transientReadError(e))&&(this.quarantined(o.contract.venue,o.contract.marketId)||this.marketQuarantine(o.contract.venue,o.contract.marketId,'order status unverified: '+errorDetails(e).message,this.venueNet.get(market)??0,null))){
            isolate(market);
            this.report('Quarantined order read still unverified '+JSON.stringify({venue:o.contract.venue,market:o.contract.marketId,orderId:o.venueOrderId,...errorDetails(e)}));return;
          }
          throw e;
        }
        this.onOrder(observation);
      };
      await Promise.all(this.registry.active.filter(o=>o.venueOrderId&&(o.status==='PENDING'||o.status==='CANCEL_PENDING'||this.reducing.has(o.clientId)||this.ahead.has(this.key(o.contract.venue,o.venueOrderId)))).map(inspect));
      const overdue=this.registry.active.filter(o=>o.status==='CANCEL_PENDING'&&this.cancelSent.has(o.clientId)&&this.now()-this.cancelSent.get(o.clientId)!>7000);
      for(const o of overdue){
        const key=marketKey(o.contract.venue,o.contract.marketId);
        if(this.quarantined(o.contract.venue,o.contract.marketId)||(!this.maintenancePending()&&this.marketQuarantine(o.contract.venue,o.contract.marketId,'cancellation still unconfirmed',this.venueNet.get(key)??0,null))){
          isolate(key);this.cancelSent.delete(o.clientId);
          this.fastPull([o],'quarantined cancellation retry');continue;
        }
        if(!this.maintenancePending())throw new Error('cancellation still unconfirmed');
        this.cancelSent.delete(o.clientId);
      }
      for(const [id,x] of this.reducing)if(this.now()-x.since>7000){
        const o=this.registry.get(id);
        if(!o)throw new Error('reduction still unconfirmed');
        const key=marketKey(o.contract.venue,o.contract.marketId);
        if(!this.quarantined(o.contract.venue,o.contract.marketId)&&!this.marketQuarantine(o.contract.venue,o.contract.marketId,'reduction still unconfirmed',this.venueNet.get(key)??0,null))throw new Error('reduction still unconfirmed');
        isolate(key);
      }
      for(const {obs,since} of this.ahead.values())if(this.now()-since>3000){
        const key=marketKey(obs.venue,obs.marketId);
        // A known missing private fill is itself a market-local reason to
        // quarantine. Keep the ahead observation and its capital reservation.
        if(!this.quarantined(obs.venue,obs.marketId)&&!this.marketQuarantine(obs.venue,obs.marketId,'missing private fills',this.venueNet.get(key)??0,null))throw new Error('missing private fills');
        isolate(key);
      }
      const before=this.registry.all.reduce((n,o)=>n+o.filled,0);
      let raw:Awaited<ReturnType<LiveTransport['accounts']>>;
      try{raw=await this.transport.accounts();}catch(e){
        // This boundary is strictly a snapshot read, even for adapters which
        // return a raw AbortError. Do not install partial balances or freshness.
        if(!this.halted&&transientPollError(e)){this.reconcileReadError=e;this.report('Account reconciliation read deferred '+JSON.stringify(errorDetails(e)));return false;}
        throw e;
      }
      const accounts=this.scopeSnapshot(raw),after=this.registry.all.reduce((n,o)=>n+o.filled,0);
      if(!exactVenueSnapshot(this.transport.enabledVenues??ALL_VENUES,accounts))throw new Error('incomplete account reconciliation snapshot');
      let positionsVerified=true,positionDeferred=false;
      const settlements=new Map<string,{contract:CanonicalContract;yes:boolean}>();
      for(const a of accounts){
        // Validate immediately, but do not install balances from a position-lagged snapshot.
        if(a.total<0n||a.free<0n||a.free>a.total)throw new Error('invalid balance');
        for(const obs of a.orders){if(!this.registry.byExchange(a.venue,obs.id)&&!this.placing.has(a.venue)){if(this.halted&&this.known.has(marketKey(a.venue,obs.marketId)))await this.transport.cancel(a.venue,obs.id,obs.marketId);else throw new Error('external or ambiguous resting order '+a.venue+':'+obs.marketId);}else this.onOrder(obs);}
        for(const o of this.registry.active.filter(o=>o.contract.venue===a.venue&&o.venueOrderId&&o.status!=='PENDING'&&!a.orders.some(x=>x.id===o.venueOrderId)))await inspect(o);
        if(before!==after||this.placing.has(a.venue)){positionsVerified=false;continue;}
        if(resolveSettlement)for(const c of this.contracts.filter(c=>c.venue===a.venue&&c.windowEndMs<=this.now()&&(this.hasExposure(c)||this.quarantined(c.venue,c.marketId)&&!this.settled.has(marketKey(c.venue,c.marketId))))){
          if(!a.positions.some(p=>p.marketId===c.marketId&&p.netYes!==0)){
            const key=marketKey(c.venue,c.marketId);
            // A recent fill missing from REST is not evidence that its collateral has settled.
            if((this.venueNet.get(key)??0)!==0&&this.freshPositionRead(this.lastFillAge(key)))continue;
            if(this.hasMarketOpenOrders(c.venue,c.marketId,a.orders))continue;
            let outcome:boolean|undefined;
            try{outcome=await resolveSettlement(c);}catch(e){
              if(!this.quarantined(c.venue,c.marketId)||!transientReadError(e))throw e;
              isolate(key);this.report('Quarantined settlement read deferred '+JSON.stringify({venue:c.venue,market:c.marketId,...errorDetails(e)}));continue;
            }
            // Stage confirmed settlements until the entire position snapshot is verified.
            if(outcome!==undefined&&!this.hasMarketOpenOrders(c.venue,c.marketId,a.orders))settlements.set(key,{contract:c,yes:outcome});
          }
        }
        for(const p of a.positions){
          const key=marketKey(a.venue,p.marketId),expected=settlements.has(key)?0:this.venueNet.get(key)??0;
          if(p.netYes!==expected){if(this.deferPositionRead(a.venue,p.marketId,expected,p.netYes,a.orders))isolate(key);else{positionDeferred=true;positionsVerified=false;}}
        }
        for(const [key,net] of this.venueNet)if(key.startsWith(a.venue+':')&&net!==0&&!settlements.has(key)&&!a.positions.some(p=>marketKey(a.venue,p.marketId)===key)){
          if(this.deferPositionRead(a.venue,key.slice(a.venue.length+1),net,0,a.orders,true))isolate(key);else{positionDeferred=true;positionsVerified=false;}
        }
      }
      if(before!==this.registry.all.reduce((n,o)=>n+o.filled,0))return false;
      const installSnapshot=!positionDeferred&&(!this.positionRecovery.size&&!this.quarantines.size||positionsVerified);
      const initiallyHeld=new Set([...this.quarantines.values()].filter(q=>q.needsReconciliation).map(q=>q.venue));
      if(installSnapshot){
        for(const a of accounts)if(!initiallyHeld.has(a.venue))this.capital.updateBalance(a.venue,a.total,a.free);
        for(const {contract,yes} of settlements.values())if(!isolated.has(marketKey(contract.venue,contract.marketId)))this.settle(contract,yes);
      }
      // A quarantine is a local failure, not permission to free uncertain
      // collateral. Recheck the entire venue snapshot and keep its balance and
      // order reservations locked until the quarantined market is verified.
      if(installSnapshot&&positionsVerified&&!this.maintenancePending()&&!this.halted){
        for(const [key,q] of this.quarantines){
          const a=accounts.find(a=>a.venue===q.venue)!;
          if(isolated.has(key)||this.placing.has(q.venue)||this.hasMarketOpenOrders(q.venue,q.market,a.orders)||[...this.ahead.values()].some(x=>x.obs.venue===q.venue&&x.obs.marketId===q.market)){
            q.needsReconciliation=true;continue;
          }
          const ledgerQty=this.venueNet.get(key)??0,venueQty=a.positions.find(p=>p.marketId===q.market)?.netYes??0;
          if(ledgerQty!==venueQty){q.needsReconciliation=true;continue;}
          // An expired position disappearing from REST is not proof of
          // settlement. Require the result when a previously unverified zero
          // position is first observed after the boundary.
          if(q.needsReconciliation&&this.now()>=q.windowEndMs&&(startedAt<q.windowEndMs||venueQty===0&&ledgerQty===0&&!this.settled.has(key)))continue;
          if((q.needsReconciliation||startedAt>=q.windowEndMs)&&venueQty===0&&ledgerQty===0){
            // At flat dedicated accounts, reconcile equity for both active
            // position recovery and settlement.
            // If there is an unexplained loss, include it in the session risk
            // backstop and keep the venue locked instead of inventing fills.
            if(this.sharedVenues.has(q.venue)&&q.requiresEquityProof)continue;
            if(!this.sharedVenues.has(q.venue)){
              if(a.positions.some(p=>p.netYes!==0)||a.orders.length||this.registry.active.some(o=>o.contract.venue===q.venue)||this.ledger.positions().some(p=>p.venue===q.venue&&p.net!==0))continue;
              const pnl=this.ledger.summary(0,{venue:q.venue}),gap=a.total-(this.initial.get(q.venue)??a.total)-pnl.spread_pnl-pnl.inventory_pnl-pnl.fees_pnl;
              if(gap!==0n){
                q.needsReconciliation=true;
                if(q.equityGapMicros!==String(gap)){q.equityGapMicros=String(gap);this.ledger.recordAudit('quarantine-equity:'+key+':'+this.now(),'market_quarantine_equity_gap',this.now(),{...q});this.report('market_quarantine_equity_gap '+JSON.stringify(q));}
                this.quarantineEquityLoss.set(q.venue,gap<0n?-gap:0n);continue;
              }
            }
          }
          if(q.needsReconciliation){
            q.needsReconciliation=false;q.ledgerQty=ledgerQty;q.venueQty=venueQty;q.requiresEquityProof=false;delete q.equityGapMicros;
            this.ledger.recordAudit('quarantine-verified:'+key+':'+this.now(),'market_quarantine_verified',this.now(),{...q});this.report('market_quarantine_verified '+JSON.stringify(q));
          }
          if(startedAt>=q.windowEndMs&&ledgerQty===0&&venueQty===0&&(this.settled.has(key)||!this.hasExposure(this.known.get(key)!))){
            this.quarantines.delete(key);
            this.ledger.recordAudit('quarantine-released:'+key+':'+q.startedAt,'market_quarantine_released',this.now(),{...q});this.report('market_quarantine_released '+JSON.stringify(q));
          }
        }
      }
      const heldVenues=new Set([...this.quarantines.values()].filter(q=>q.needsReconciliation).map(q=>q.venue));
      for(const venue of this.quarantineEquityLoss.keys())if(!heldVenues.has(venue))this.quarantineEquityLoss.delete(venue);
      if(installSnapshot)for(const a of accounts)if(initiallyHeld.has(a.venue)&&!heldVenues.has(a.venue))this.capital.updateBalance(a.venue,a.total,a.free);
      const globallyFlat=!heldVenues.size&&this.registry.active.length===0&&this.ledger.positions().every(p=>p.net===0);
      if(installSnapshot&&(globallyFlat||heldVenues.size&&this.transport.marketScope)){
        if(this.transport.marketScope){
          // Cash and asset value are account-wide, not market-attributed. Once external
          // exposure/activity is seen, its settlement can change equity even after it disappears.
          // Keep the venue's buying power, managed ledger and all position/order checks active.
          for(const a of accounts)if(!this.sharedVenues.has(a.venue)&&!heldVenues.has(a.venue)&&(globallyFlat||!a.orders.length&&!a.positions.some(p=>p.netYes!==0)&&!this.registry.active.some(o=>o.contract.venue===a.venue)&&!this.ledger.positions().some(p=>p.venue===a.venue&&p.net!==0))){
            const s=this.ledger.summary(0,{venue:a.venue}),delta=a.total-(this.initial.get(a.venue)??a.total)-s.spread_pnl-s.inventory_pnl-s.fees_pnl;
            this.ledger.addPnl('equity:'+a.venue+':'+this.now(),this.now(),'unexplained_pnl',delta-(this.scopedDiscrepancies.get(a.venue)??0n),{venue:a.venue});this.scopedDiscrepancies.set(a.venue,delta);
          }
        }else{
          const actual=accounts.reduce((v,a)=>v+a.total-(this.initial.get(a.venue)??a.total),0n),s=this.ledger.summary(),delta=actual-s.spread_pnl-s.inventory_pnl-s.fees_pnl;
          this.ledger.addPnl('equity:'+this.now(),this.now(),'unexplained_pnl',delta-this.lastDiscrepancy);this.lastDiscrepancy=delta;
        }
      }
      const since=Math.max(0,this.now()-3600000);
      const breaker=this.risk?this.ledger.integrityBreaker(since):this.ledger.circuitBreaker(since);
      if(breaker.length)throw new Error('accounting circuit breaker: '+breaker.join(', '));
      this.checkSessionLoss();
      if(this.halted)return false;
      const clean=!this.submitting&&before===after&&this.registry.active.length===0&&accounts.every(a=>a.orders.length===0);
      const complete=!positionDeferred&&deferred.size===0&&(!this.maintenancePending()||clean);
      if(this.risk){
        if(this.cooldownUntil!==undefined){
          const until=this.cooldownUntil,now=this.now();
          const next=this.contracts.filter(c=>c.active&&c.windowStartMs>=until&&c.windowStartMs<=now&&now<c.windowEndMs).sort((a,b)=>a.windowStartMs-b.windowStartMs)[0];
          // Only a fresh, stable snapshot in the new window may unlock quoting.
          if(startedAt>=until&&next&&startedAt>=next.windowStartMs&&positionsVerified&&complete&&clean&&!this.ahead.size&&!this.reducing.size&&!this.cancelling.size&&!this.unknownObs.size&&!this.bufferedFills.size){
            this.edgeResetAt=next.windowStartMs;this.cooldownUntil=undefined;
            this.ledger.record('adverse-recovery:'+until,'adverse_selection_recovered',now,{windowStartMs:next.windowStartMs,windowEndMs:next.windowEndMs});
            this.report('Adverse selection cooldown cleared after clean rollover reconciliation '+JSON.stringify({windowStartMs:next.windowStartMs,windowEndMs:next.windowEndMs}));
          }
        }else{
          const snapshot=this.ledger.adverseSelectionSnapshot(since,this.edgeResetAt);
          if(snapshot.matureFillCount>=DEFAULT_MIN_MARKOUT_FILLS&&snapshot.pnl.spread_pnl+snapshot.pnl.markout_30s<0n){await this.enterAdverseCooldown(snapshot);return false;}
        }
      }
      // Group rollover cannot reuse a snapshot taken before the boundary or one
      // that skipped position verification during in-flight exchange activity.
      if(!this.halted&&positionsVerified&&complete&&!this.maintenancePending()&&!this.ahead.size&&!this.unknownObs.size&&!this.bufferedFills.size){
        for(const [key,recovery] of this.positionRecovery){
          const a=accounts.find(a=>a.venue===recovery.venue)!;
          const venueQty=a.positions.find(p=>p.marketId===recovery.market)?.netYes??0,ledgerQty=this.venueNet.get(key)??0;
          if(ledgerQty!==venueQty||this.hasMarketOpenOrders(recovery.venue,recovery.market,a.orders)||this.placing.has(recovery.venue))continue;
          const data={venue:recovery.venue,market:recovery.market,ledger:ledgerQty,venue_qty:venueQty,attempts:recovery.attempts,elapsedMs:this.now()-recovery.startedAt,quantityUnit:'0.01 contract'};
          this.ledger.recordAudit('position-reconciled:'+key+':'+recovery.startedAt,'position_discrepancy_reconciled',this.now(),data);
          this.report('position_discrepancy_reconciled '+JSON.stringify(data));this.positionRecovery.delete(key);
        }
      }
      return complete&&!this.positionRecovery.size&&(!this.ambiguousCreatePending||positionsVerified&&clean&&!this.ahead.size&&!this.reducing.size&&!this.cancelling.size&&!this.unknownObs.size&&!this.bufferedFills.size)&&(cleanRolloverFromMs===undefined||startedAt>=cleanRolloverFromMs&&positionsVerified&&clean&&!this.ahead.size&&!this.reducing.size&&!this.cancelling.size&&!this.unknownObs.size&&!this.bufferedFills.size);
  }
  settle(c:CanonicalContract,yes:boolean){
    const key=marketKey(c.venue,c.marketId);if(this.settled.has(key)||this.registry.active.some(o=>marketKey(o.contract.venue,o.contract.marketId)===key))return;
    const before=this.capital.paperBankroll(c.venue),realized=before===undefined?0n:this.ledger.settlementPnl(c.venue,c.marketId,yes);
    const now=this.now(),net=this.venueNet.get(key)??0;this.ledger.settle(c.venue,c.marketId,yes,now);this.venueNet.set(key,qty(0));this.net.set(c.id,qty((this.net.get(c.id)??0)-net));
    this.capital.settle(c.venue,c.eventId,this.committed.get(key)??0n,realized);this.committed.delete(key);this.settled.add(key);this.expiredPositionDeferrals.delete(key);
    if(before!==undefined){const after=this.capital.paperBankroll(c.venue)!;this.ledger.record(key+':paper-bankroll','paper_bankroll_settlement',now,{venue:c.venue,market:c.marketId,before,realizedPnl:realized,after,netEquity:this.capital.paperNetEquity(c.venue),available:this.capital.available(c.venue)});
      this.report('Paper bankroll settlement '+c.venue+' bankroll_micros='+after+' realized_pnl_micros='+realized);
      if(after===0n&&before>0n){this.report('Paper bankroll depleted: '+c.venue+'; venue quoting paused');void this.cancelMany(this.registry.active.filter(o=>o.contract.venue===c.venue));}
      else if(before===0n&&after>0n)this.report('Paper bankroll restored: '+c.venue+'; venue quoting resumed');
    }
  }
  hasExposure(c:CanonicalContract){return !this.settled.has(marketKey(c.venue,c.marketId))&&this.committed.has(marketKey(c.venue,c.marketId));}
}
