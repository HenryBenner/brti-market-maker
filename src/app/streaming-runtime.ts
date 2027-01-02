import {readFileSync,mkdirSync} from 'node:fs';
import {join} from 'node:path';
import {getProfile} from '../config/profiles.js';
import {ALL_VENUES,liveVenues,enabledPrivateSubscribed} from '../config/live-venues.js';
import {expiryPauseEnabled,postMoveEnabled,quoteTtlMs} from '../config/strategy.js';
import {spotMicroprice} from '../risk/quote-controls.js';
import {paperSettings} from '../config/paper.js';
import {decimalInt,price,qty} from '../core/fixed-point.js';
import type {CanonicalContract,Quote,Venue} from '../core/types.js';
import {log,logThrottled} from '../core/logger.js';
import {Ledger} from '../accounting/ledger.js';
import {PaperBreaker,paperBreakerMode,startupConfig} from '../accounting/paper-breaker.js';
import {LiveManager,type LiveTransport} from '../oms/live-manager.js';
import {liveRiskConfig} from '../config/live-risk.js';
import {discoverMarkets,fetchMarketCandidates,loadRules,subscriptionKey} from '../markets/discovery.js';
import {KalshiAuth} from '../venues/kalshi/auth.js';
import {KalshiClient,KALSHI_DEMO,KALSHI_PROD} from '../venues/kalshi/client.js';
import {KalshiBooks,KalshiPrivateSubscriptions,openKalshiStream,parseKalshiFill} from '../venues/kalshi/market-stream.js';
import {PolyClient} from '../venues/polymarket-us/client.js';
import {openPolyMarketStream} from '../venues/polymarket-us/market-stream.js';
import {PolyPrivateStream,parsePolyFill,parsePolyOrderUpdate,parsePositionSnapshot} from '../venues/polymarket-us/private-stream.js';
import {kalshiAccount,polyAccount,kalshiOrder,settlement} from '../venues/account.js';
import {btc15mScope,checkLiveStartup,scopedAccounts} from '../venues/market-scope.js';
import {privateId} from '../venues/private-schema.js';
import {createLiveTransport,readEnabledAccounts} from '../venues/live-transport.js';
import {loadKalshiFees,kalshiFee} from '../venues/kalshi/fees.js';
import {nativeSocket,object,errorDetails,transientReadError,transientPollError,VenueReadError,readContext,sleepMs} from '../venues/common.js';
import {KalshiMaintenance} from '../venues/kalshi/maintenance.js';
import {openBrti,openSpotStreams} from '../pricing/brti-oracle-feed.js';
import {aggressorSources,openAggressorStreams} from '../pricing/aggressor-flow.js';
import {ToxicityGuard,FlowZScore} from '../risk/toxicity-guard.js';
import {KalshiGroupWindow,kalshiGroupLimit} from '../risk/kalshi-group-window.js';
import {QuotePlanner} from './quote-planner.js';
import {runtimeQuoteBlocks,type RuntimeQuoteState} from './quote-readiness.js';
import {PaperTransport} from '../sim/streaming-paper.js';
import {kalshiTrade} from './orchestrator.js';
import {polyMaintenance} from '../venues/polymarket-us/executor.js';
import {MarketSequenceRecovery} from './market-sequence-recovery.js';
import {RestRefreshWatchdog} from './rest-refresh-watchdog.js';
import {backoffSettings,PollRetry,PricingFeedRecovery,retryStartupRead} from './runtime-retry.js';
import {VenueWsRecovery,wsReconnectSettings,dispatchVenueDisconnect} from './poly-private-recovery.js';
import type {WsDisconnect} from '../venues/ws-disconnect.js';
import {scheduleSocketWarmup} from './socket-warmup.js';
import {actionClock,actionTrigger,withActionTrigger,type ActionTrigger,type RestActionLatency} from '../core/action-latency.js';
const stringify=(v:unknown)=>JSON.stringify(v,(_,x)=>typeof x==='bigint'?String(x):x);
/** Retry only tagged transient read-only settlement failures, never accounting exceptions. */
export class PaperSettlementRetry{
  private failures=new Map<string,{count:number;next:number}>();
  constructor(private readonly report:(message:string,data:Record<string,unknown>)=>void=log,private readonly clock=Date.now){}
  async run(c:CanonicalContract,read:()=>Promise<boolean|undefined>,apply:(yes:boolean)=>void){
    const key=c.venue+':'+c.marketId,prior=this.failures.get(key);
    if(prior&&this.clock()<prior.next)return false;
    let yes:boolean|undefined;
    try{yes=await read();}catch(e){
      const detail=errorDetails(e);this.report('Paper settlement reconciliation failed',{venue:c.venue,market:c.marketId,...detail});
      if(!(e instanceof VenueReadError)||e.context.operation!=='settlement'||!transientPollError(e))throw e;
      const count=Math.min(5,(prior?.count??0)+1),delayMs=Math.min(60000,5000*2**(count-1));
      this.failures.set(key,{count,next:this.clock()+delayMs});this.report('Paper settlement retry deferred',{venue:c.venue,market:c.marketId,delayMs,...detail});return false;
    }
    this.failures.delete(key);if(yes!==undefined)apply(yes);return true;
  }
}
function clients(live=false,venues:readonly Venue[]=ALL_VENUES){
  const kAuth=venues.includes('kalshi')?KalshiAuth.fromEnv():undefined,env=process.env.KALSHI_ENV==='production'?KALSHI_PROD:KALSHI_DEMO;
  const brtiAuth=process.env.BRTI_KEY_ID?new KalshiAuth(process.env.BRTI_KEY_ID,process.env.BRTI_PRIVATE_KEY_FILE?readFileSync(process.env.BRTI_PRIVATE_KEY_FILE,'utf8'):process.env.BRTI_PRIVATE_KEY_PEM||process.env.BRTI_ED25519_SEED||''):kAuth??KalshiAuth.fromEnv();
  return {k:kAuth?new KalshiClient(kAuth,env,fetch,live):undefined,p:venues.includes('polymarket-us')?new PolyClient(process.env.POLYMARKET_KEY_ID??'',process.env.POLYMARKET_SECRET_KEY??'',fetch,live):undefined,brtiAuth,env};
}
export function executionCap(env:NodeJS.ProcessEnv=process.env):bigint{
  if(env.LIVE_TRADING_ENABLED!=='I_ACCEPT_REAL_ORDER_RISK'||env.LIVE_DEDICATED_ACCOUNT!=='1')throw new Error('live requires explicit LIVE_TRADING_ENABLED and LIVE_DEDICATED_ACCOUNT opt-in');
  if(!env.LIVE_MAX_CAPITAL_USD)throw new Error('explicit LIVE_MAX_CAPITAL_USD required');const cap=BigInt(decimalInt(env.LIVE_MAX_CAPITAL_USD,6));if(cap<=0n||cap>500_000_000n)throw new Error('live cap must be positive and at most $500');return cap;
}
export function handleKalshiGroupUpdate(frame:Record<string,unknown>,tracked:(id:string)=>boolean,halt:(reason:string)=>void,trigger?:(id:string)=>void){
  if(frame.type!=='order_group_updates')return;
  const msg=object(frame.msg),id=msg.order_group_id;if(typeof id!=='string')throw new Error('order group update missing ID');
  if(!tracked(id))return;
  const event=String(msg.event_type??'missing').toLowerCase();
  // Limit changes and resets can invalidate the configured safety bound too.
  if(event==='triggered'&&trigger)trigger(id);
  else if(event!=='created')halt('Kalshi order group '+event+': '+id);
}
export async function authoritativeShutdownOrders(transport:LiveTransport){
  const orders=(transport.openOrders?await transport.openOrders():scopedAccounts(await transport.accounts(),transport.marketScope).flatMap(a=>a.orders)).filter(o=>!transport.marketScope||transport.marketScope(o.venue,o.marketId));
  return {openOrders:orders.length,kalshiOpenOrders:orders.filter(o=>o.venue==='kalshi').length,polyOpenOrders:orders.filter(o=>o.venue==='polymarket-us').length,orders:orders.map(o=>({venue:o.venue,id:o.id,market:o.marketId}))};
}
export async function doctor(){
  const {k,p}=clients(),profile=getProfile(process.env.PROFILE??'15m-canary');
  const [ka,pa,sdk]=await Promise.all([kalshiAccount(k!),polyAccount(p!),p!.positions()]);parsePositionSnapshot(sdk);
  let eligible:number|undefined;if(process.env.DISCOVERY_RULES)eligible=(await discoverMarkets(k,p,loadRules(process.env.DISCOVERY_RULES),profile)).length;
  console.log(stringify({mode:'read-only',kalshiAuthenticated:true,polyAuthenticated:true,polySdkBootstrap:true,orderWritesVerified:false,kalshiOpenOrders:ka.orders.length,polyOpenOrders:pa.orders.length,kalshiNonzeroPositions:ka.positions.filter(x=>x.netYes!==0).length,polyNonzeroPositions:pa.positions.filter(x=>x.netYes!==0).length,eligibleMarkets:eligible,ordersSubmitted:0}));
}
export async function scan(){
  const {k,p}=clients(),profile=getProfile(process.env.PROFILE??'15m-canary');const raw=await fetchMarketCandidates(k,p,profile),candidates=[];
  for(const item of raw){const x=object(item.market);if(item.venue==='kalshi'){
    const end=Date.parse(String(x.close_time));if(end>Date.now()+profile.timeframeSeconds*2000)continue;candidates.push({venue:item.venue,ticker:x.ticker,event:x.event_ticker,close:x.close_time,strike:x.floor_strike,cap:x.cap_strike,strikeType:x.strike_type,rules:x.rules_primary,secondary:x.rules_secondary});
  }else if(x.assetPriceTerms){const terms=object(x.assetPriceTerms);if(terms.asset&&String(object(terms.asset).symbol).toUpperCase()==='BTC')candidates.push({venue:item.venue,slug:x.slug,terms,rules:x.description,disclaimer:x.rulesDisclaimer});}}
  console.log(stringify({profile:profile.id,candidates}));
}
export async function runStreaming(live:boolean){
  const venues=live?liveVenues():ALL_VENUES;
  const mode=live?'live':'paper',settings=paperSettings(mode),profile={...getProfile(process.env.PROFILE??'15m-canary',settings,live),...(live?{enabledVenues:venues}:{})},cap=live?executionCap():profile.capitalCapMicros,breakerMode=paperBreakerMode(mode);
  const risk=live?liveRiskConfig(profile.timeframeSeconds):false;
  if(live&&process.env.LIVE_VENUE_SCHEMA_VERIFIED!=='1')throw new Error('live requires LIVE_VENUE_SCHEMA_VERIFIED=1 after authenticated test-environment order and cancel verification');
  const rules=loadRules(process.env.DISCOVERY_RULES??'config/discovery.local.json'),{k,p,brtiAuth,env}=clients(live,venues);
  const httpRetry=backoffSettings('HTTP_RETRY'),feedBackoff=backoffSettings('WS_RECONNECT');
  const startupRead=<T>(label:string,read:()=>Promise<T>)=>retryStartupRead(read,log,label,httpRetry);
  const maintenance=k?new KalshiMaintenance(k.request,(message,data)=>logThrottled(message,message,data,15000)):undefined;
  // Never start account/group bootstrap during a pause or before a valid status.
  const readStatus=async()=>{if(maintenance&&!await maintenance.poll())throw maintenance.lastPollError??new Error('Kalshi exchange status not verified');};
  if(maintenance){await startupRead('Kalshi exchange status',readStatus);while(maintenance.paused){await sleepMs(5000);await startupRead('Kalshi exchange status',readStatus);}}
  const initial=await startupRead('Market discovery',()=>discoverMarkets(k,p,rules,profile)),sources=aggressorSources(),planner=new QuotePlanner(profile,sources),asset=profile.assets?.[0]??'BTC';
  const initialDiscoveryMs=Date.now();
  if(!initial.length)log('No reviewed eligible contracts yet; discovery will retry');
  let manager:LiveManager|undefined;
  const path=join(process.env.DATA_DIR??'data',(live?'live-':'stream-paper-')+Date.now()+'.db');mkdirSync(process.env.DATA_DIR??'data',{recursive:true});const ledger=new Ledger(path,{onError:e=>{manager?.halt('ledger persistence failed: '+errorDetails(e).message);logThrottled('Ledger persistence failed','writer',errorDetails(e),5000);}});
  ledger.recordRunConfig(startupConfig(mode,profile,breakerMode,Date.now(),settings));
  ledger.record('strategy-config','strategy_config',Date.now(),{strategy:profile.strategy,paper:settings,...(live?{enabledVenues:venues}:{})});
  if(live){k?.configureCreateGuard(profile.maxFeedAgeMs);let seq=0;const observe=(event:RestActionLatency)=>{planner.observeRestAction(event);ledger.recordAudit('rest-action:'+ ++seq,'rest_action_latency',Math.floor(event.t_ack??event.t_send),event);};k?.observeLatency(observe);p?.observeLatency(observe);}
  if(risk)ledger.record('live-risk-config','live_risk_config',Date.now(),risk);
  const paperBreaker=live?undefined:new PaperBreaker(ledger,breakerMode);
  let contracts=initial,privateStream:PolyPrivateStream|undefined,kalshiPrivateReady=false;
  const recoveries=new Map<Venue,VenueWsRecovery>();
  const reconnectSettings=live?new Map(venues.map(v=>[v,wsReconnectSettings(v)])):undefined;
  const recoveryPending=()=>[...recoveries.values()].some(r=>r.pending);
  let stopping=false,privateClosed=false,marketGen=0,feedGen=0,marketSockets:WebSocket[]=[],feedSockets:WebSocket[]=[],privateSockets:WebSocket[]=[];
  let marketRetry:ReturnType<typeof setTimeout>|undefined;
  let marketFailure=false,inTick=false,inDiscovery=false,inReconcile=false,everReady=false,latestReady=false,desired:Quote[]=[];
  let marketFailureReason:string|undefined,discoveryError:string|undefined;
  let latestPlan:ReturnType<QuotePlanner['calculate']>|undefined,lastPauseKey:string|undefined,lastPauseLoggedAt=0;
  const feeSchedules=live?new Map():new Map(await Promise.all(profile.kalshiSeries.map(async s=>[s,await startupRead('Kalshi fee schedule',()=>readContext({venue:'kalshi',market:s,operation:'discovery'},()=>loadKalshiFees(k!.request,s)))] as const)));
  const paper=live?undefined:new PaperTransport(cap,(q,size)=>{
    if(q.contract.venue!=='kalshi')return 0n;const series=q.contract.marketId.split('-')[0],f=feeSchedules.get(series);return f?kalshiFee(q.price,size,f.makerRatePpm):0n;
  },settings!,profile.cutoffSeconds);
  const onFatal=(reason:string)=>{manager?.halt(reason);log('Feed or account safety halt',{reason});};
  const marketScope=live&&profile.id==='15m-canary'?btc15mScope:undefined;
  const snapshot=live?checkLiveStartup(await startupRead('Account bootstrap',()=>readEnabledAccounts(k,p,venues,marketScope)),marketScope,(venue,ignored)=>log('Ignoring unrelated account exposure at live startup',{venue,ignoredPositions:ignored.positions,ignoredOpenOrders:ignored.orders})):await paper!.accounts();
  const initialAccountSyncMs=Date.now();
  const groupWindow=live&&venues.includes('kalshi')?new KalshiGroupWindow(profile.timeframeSeconds*1000,Date.now()):undefined,groupLimit=live?kalshiGroupLimit():undefined;
  const transport:LiveTransport=paper??await createLiveTransport(k,p,()=>privateStream?.ready===true&&!recoveryPending(),groupLimit!,()=>manager?.contracts??initial,profile.clipMax,groupWindow?.windowEndMs,marketScope,profile.strategy!.maxNetPosition,venues);
  manager=new LiveManager(transport,ledger,cap,Date.now,message=>{setImmediate(()=>logThrottled(message,message,undefined,2000));},risk);
  manager.configureQuoteControls(profile.strategy!,profile.maxFeedAgeMs,profile.liveMinClipExplicit?profile.clipMin:undefined,profile);
  manager.bootstrap(snapshot);manager.track(contracts);if(paper)paper.manager=manager;
  // Verify the audit sink before any exchange order can be placed.
  try{await ledger.flush();}catch(e){await ledger.closeBuffered().catch(err=>log('Ledger startup cleanup failed',errorDetails(err)));throw e;}
  const m=manager;
  const refresh=new RestRefreshWatchdog(initialDiscoveryMs,initialAccountSyncMs,log);
  const discoveryRetry=new PollRetry(15000,initialDiscoveryMs,httpRetry),accountRetry=new PollRetry(5000,initialAccountSyncMs,httpRetry),statusRetry=new PollRetry(5000,Date.now(),httpRetry);
  const retryPoll=(label:string,schedule:PollRetry,e:unknown)=>{const next=schedule.failed(Date.now());log(label+' retry scheduled',{...errorDetails(e),...next});};
  m.paperPolyQuoteCancelLeadMs=settings?.polyQuoteCancelLeadMs;
  const inMaintenance=()=>!!maintenance?.paused||venues.includes('polymarket-us')&&polyMaintenance(Date.now());
  const maintenancePending=()=>inMaintenance()||!!maintenance?.recovering;
  m.maintenancePending=maintenancePending;
  m.wsRecoveryPending=recoveryPending;
  const settlementRetry=new PaperSettlementRetry();
  const guard=new ToxicityGuard([{cancelSide:(side,reason)=>m.cancelSide(side,reason),cancelAll:async reason=>{m.halt(reason);await m.waitEmergency();}}],{gammaPauseSeconds:profile.gammaPauseSeconds,gammaProtectWings:profile.gammaProtectWings,strategy:profile.strategy,externalGamma:expiryPauseEnabled(profile.strategy),maxFeedAgeMs:profile.maxFeedAgeMs,halfSpread:profile.minHalfSpreadInt/10000},e=>onFatal(String(e)));
  const l2Flow=new Map([['coinbase',new FlowZScore()],['kraken',new FlowZScore()]]);
  let latestInput:ActionTrigger|undefined;
  const rememberInput=()=>{const trigger=actionTrigger();if(trigger)latestInput=trigger;};
  const fastCancel=(now=Date.now())=>{void m.cancelStaleQuotes(now).catch(e=>onFatal(String(e)));};
  const fastUsdOfi=(now:number)=>{
    const threshold=profile.strategy!.aggressorOfiPullUsd;if(threshold<=0||m.halted)return;
    const snapshot=planner.usdOfi.snapshot(now),sides=guard.blockUsdOfi(snapshot,threshold,now,contracts.some(c=>c.kind==='RANGE'));
    if(sides.length){const event={...snapshot,thresholdUsd:threshold,sides};ledger.recordAudit('usd-ofi-pull:'+now+':'+sides.join(','),'usd_ofi_pull',now,event);setImmediate(()=>log('USD aggressor imbalance pull',event));}
  };
  const underlying=(source:string,value:number,microprice?:number)=>{rememberInput();const now=Date.now();paper?.step({kind:'clock',atMs:now});m.observeUnderlying(source,value);if(microprice!==undefined&&(profile.strategy!.softQuoteTtlMs>0||postMoveEnabled(profile.strategy!)))m.observeUnderlying(source+'-microprice',microprice);fastCancel(now);};
  function fastRisk(now:number,z=0,depleted=false){
    if(m.halted)return; // The emergency halt already cancels and prevents new orders.
    // L2 OFI triggers immediately even when fair marks are still warming up.
    if(depleted&&Math.abs(z)>3){const side=z>0?'ASK':'BID';guard.block(side,now);if(contracts.some(c=>c.kind==='RANGE'))guard.block(side==='ASK'?'BID':'ASK',now);}
    const plan=planner.calculate(now,contracts,false);
    for(const c of contracts){const f=plan.fair.get(c.id);if(f){m.observeExpiryRisk(c,f.probability);guard.inspect(now,f.probability,(c.windowEndMs-now)/1000,0,false,c.id);}}
  }
  let liveReconciled=false;const marketRecovery=new MarketSequenceRecovery();
  const resyncBooksFresh=()=>{const now=Date.now(),active=contracts.filter(c=>c.windowStartMs<=now&&now<c.windowEndMs);return !marketFailure&&active.every(c=>{const b=planner.books.get(c.venue+":"+c.marketId);return !!b&&now>=b.atMs&&now-b.atMs<=profile.maxFeedAgeMs;});};
  const privateSubscribed=()=>enabledPrivateSubscribed(venues,venue=>venue==='kalshi'?kalshiPrivateReady:privateStream?.ready===true);
  const privateReady=()=>!live||(privateSubscribed()&&liveReconciled&&!recoveryPending());
  // Live sockets have independent generations. Public and private failures on the
  // same venue join one recovery attempt; healthy sockets keep receiving fills.
  const liveMarketSockets=new Map<Venue,WebSocket>(),marketEpochs=new Map<Venue,number>(),marketConfirmed=new Set<Venue>();
  const marketNeedsReconnect=new Set<Venue>(),privateNeedsReconnect=new Set<Venue>(),marketFailures=new Map<Venue,string>();
  let privateEpoch=0,kalshiPrivateEpoch=0;
  const marketStatus=()=>{marketFailure=marketFailures.size>0;marketFailureReason=marketFailure?[...marketFailures.values()].join('; '):undefined;};
  const marketSubscribed=(venue:Venue)=>!contracts.some(c=>c.venue===venue)||marketConfirmed.has(venue);
  function closeLiveMarket(venue:Venue){
    marketGen++;marketEpochs.set(venue,(marketEpochs.get(venue)??0)+1);marketConfirmed.delete(venue);
    const ws=liveMarketSockets.get(venue);liveMarketSockets.delete(venue);ws?.close();
  }
  function openLiveMarket(venue:Venue){
    closeLiveMarket(venue);marketNeedsReconnect.delete(venue);
    const gen=marketEpochs.get(venue),ids=contracts.filter(c=>c.venue===venue).map(c=>c.marketId);
    if(!ids.length){marketFailures.delete(venue);marketStatus();return;}
    const valid=()=>!stopping&&!m.halted&&gen===marketEpochs.get(venue);
    const fail=(reason:string,detail:WsDisconnect)=>{if(!valid())return;
      dispatchVenueDisconnect(recoveries,venue,reason,detail,()=>{closeLiveMarket(venue);marketNeedsReconnect.add(venue);marketFailures.set(venue,reason);marketStatus();
        planner.resetBooks();m.resetBooks();k?.resetBooks();});
    };
    const book=(b:Parameters<typeof m.setBook>[0])=>{
      rememberInput();m.setBook(b);k?.observeBook(b);fastCancel(b.atMs);planner.book(b);marketConfirmed.add(venue);marketFailures.delete(venue);marketStatus();
    };
    if(venue==='kalshi'){
      const books=new KalshiBooks();liveMarketSockets.set(venue,openKalshiStream(env.ws,k!.auth,ids,f=>{if(!valid())return;const atMs=Date.now(),b=books.handle(f,atMs);if(b)book(b);kalshiTrade(f,atMs);},fail,()=>{},nativeSocket,false));
    }else liveMarketSockets.set(venue,openPolyMarketStream(p!.auth,ids,(_f,event)=>{if(valid()&&event.kind==='book')book(event.book);},(reason,kind,detail)=>fail(reason,detail??{kind:kind==='sequence_gap'?'transport':'fatal'})));
  }
  function marketConnect(){
    if(live){planner.resetBooks();m.resetBooks();k?.resetBooks();for(const venue of venues){const recovery=recoveries.get(venue);recovery?.invalidateDiscovery();if(!marketNeedsReconnect.has(venue))try{openLiveMarket(venue);}catch(e){onFatal('Market connection failed: '+errorDetails(e).message);}}return;}

    clearTimeout(marketRetry);marketRetry=undefined;const gen=++marketGen;for(const ws of marketSockets)ws.close();marketSockets=[];planner.resetBooks();m.resetBooks();k?.resetBooks();marketFailure=false;marketFailureReason=undefined;
    const books=new KalshiBooks(),valid=()=>!stopping&&!marketFailure&&gen===marketGen;
    const fail=(reason:string,kind?:"sequence_gap")=>{if(!valid())return;marketFailure=true;marketFailureReason=reason;
      if(kind==='sequence_gap'){marketRecovery.invalidate(Date.now());liveReconciled=false;latestReady=false;planner.resetBooks();m.resetBooks();k?.resetBooks();}
      void m.cancelAll(reason);
      if(kind!=='sequence_gap'&&live&&everReady&&(!inMaintenance()||/frame error|parse|subscription/i.test(reason)))onFatal(reason);
      marketRetry=setTimeout(marketConnect,2000);
    };
    const tickers=contracts.filter(c=>c.venue==='kalshi').map(c=>c.marketId),slugs=contracts.filter(c=>c.venue==='polymarket-us').map(c=>c.marketId);
    if(tickers.length)marketSockets.push(openKalshiStream(env.ws,k!.auth,tickers,f=>{if(!valid())return;const atMs=Date.now(),b=books.handle(f,atMs);if(b){rememberInput();m.setBook(b);paper?.step({kind:'book',atMs,book:b});fastCancel(atMs);planner.book(b);}const trade=kalshiTrade(f,atMs);if(trade)paper?.step(trade);},reason=>fail(reason),()=>{},nativeSocket,false));
    if(slugs.length)marketSockets.push(openPolyMarketStream(p!.auth,slugs,(_f,event)=>{if(!valid())return;if(event.kind==='book'){rememberInput();m.setBook(event.book);}paper?.step(event);if(event.kind==='book'){fastCancel(event.atMs);planner.book(event.book);}},fail));
  }
  function closePriceFeeds(){
    ++feedGen;const sockets=feedSockets;feedSockets=[];planner.resetFeeds();m.resetUnderlying();for(const source of l2Flow.keys())l2Flow.set(source,new FlowZScore());
    for(const ws of sockets)ws.close();
  }
  const feedRecovery=new PricingFeedRecovery({
    connect:priceConnect,close:closePriceFeeds,fresh:now=>planner.oracle.feedsFresh(now),stopped:()=>stopping||m.halted,
    pause:reason=>{latestReady=false;desired=[];void m.cancelAll(reason).catch(e=>onFatal(errorDetails(e).message));},
    halt:onFatal,report:log
  },feedBackoff);
  function priceConnect(){
    const gen=++feedGen;
    const valid=()=>!stopping&&gen===feedGen,fail=(reason:string,detail:WsDisconnect)=>{
      if(valid()||!stopping&&detail.kind==='fatal'&&gen===feedGen-1&&feedRecovery.pending)feedRecovery.disconnected(reason,detail.kind==='fatal');
    };
    feedSockets.push(openBrti(brtiAuth,t=>{if(valid()){underlying('brti-'+t.hz,t.value);planner.brti(t);if(t.hz===5)fastRisk(t.receivedMs);}},fail));
    feedSockets.push(...openSpotStreams(t=>{if(valid()){underlying(t.source,(t.bid+t.ask)/2,spotMicroprice(t));planner.spot(t);fastRisk(t.atMs,l2Flow.get(t.source)?.update(t.atMs,t.signedFlow)??0,t.depleted);}},fail,asset));
    function connectAggressor(source:typeof sources[number]){
      if(!valid())return;
      const ws=openAggressorStreams(t=>{if(valid()){rememberInput();planner.trade(t);fastUsdOfi(t.atMs);}},(reason,s)=>{
        if(!valid())return;planner.forgetTrades(s);logThrottled('Aggressor reconnect',s,{source:s,reason},5000);ws.close();feedSockets=feedSockets.filter(x=>x!==ws);setTimeout(()=>{if(valid())connectAggressor(s);},2000);
      },asset,[source])[0];feedSockets.push(ws);
    }
    for(const source of sources)connectAggressor(source);
  }
  function closeLivePrivate(venue:Venue){
    privateEpoch++;privateNeedsReconnect.add(venue);
    if(venue==='kalshi'){kalshiPrivateEpoch++;kalshiPrivateReady=false;const sockets=privateSockets;privateSockets=[];for(const ws of sockets)ws.close();}
    else privateStream?.close();
  }
  function privateFail(venue:Venue,reason:string,detail:WsDisconnect){
    if(privateClosed||stopping||m.halted)return;
    dispatchVenueDisconnect(recoveries,venue,reason,detail,()=>{closeLivePrivate(venue);liveReconciled=false;latestReady=false;desired=[];});
  }
  function openKalshiPrivate(){
    closeLivePrivate('kalshi');privateNeedsReconnect.delete('kalshi');const gen=kalshiPrivateEpoch,subscribed=new KalshiPrivateSubscriptions();
    const valid=()=>!privateClosed&&gen===kalshiPrivateEpoch;
    const fail=(reason:string,detail:WsDisconnect)=>{if(valid())privateFail('kalshi',reason,detail);};
    privateSockets.push(openKalshiStream(env.ws,k!.auth,[],f=>{
      if(!valid())return;
      subscribed.observe(f);kalshiPrivateReady=subscribed.ready;
      if(marketScope&&(f.type==='fill'||f.type==='user_order')){const x=object(f.msg);if(!m.acceptsPrivateMarket('kalshi',privateId(f.type==='fill'?x.market_ticker??x.ticker:x.ticker??x.market_ticker,'Kalshi private ticker'),privateId(x.order_id,'Kalshi order_id'),typeof x.client_order_id==='string'?x.client_order_id:undefined))return;}
      const fill=parseKalshiFill(f);if(fill)m.onFill(fill);
      if(f.type==='user_order')m.onOrder(kalshiOrder(f.msg));
      handleKalshiGroupUpdate(f,id=>transport.trackedGroup?.(id)===true,onFatal,id=>{
        const action=groupWindow!.trigger(id);if(action==='duplicate')return;
        const event={groupId:id,action,windowEndMs:groupWindow!.windowEndMs};
        if(action==='halt')onFatal('consecutive Kalshi order group triggers: '+id);
        else{liveReconciled=false;void m.cancelAll('Kalshi group cooldown').catch(e=>onFatal(errorDetails(e).message));}
        ledger.recordAudit('group-trigger:'+id,'kalshi_group_trigger',Date.now(),event);setImmediate(()=>log('Kalshi order group triggered',event));
      });
    },fail));
  }
  function privateConnect(){
    if(!live)return;
    if(p)privateStream=new PolyPrivateStream(p,f=>{if(privateClosed)return;if(marketScope&&'orderSubscriptionUpdate' in f){const o=object(object(object(f.orderSubscriptionUpdate).execution).order);if(!m.acceptsPrivateMarket('polymarket-us',privateId(o.marketSlug,'PolyUS order.marketSlug'),privateId(o.id,'PolyUS order.id')))return;}const fill=parsePolyFill(f);if(fill)m.onFill(fill);const obs=parsePolyOrderUpdate(f);if(obs)m.onOrder(obs);},(reason,detail)=>privateFail('polymarket-us',reason,detail),nativeSocket,marketScope,()=>m.noteUnrelatedActivity('polymarket-us'));
    try{if(k)openKalshiPrivate();privateStream?.connect();}catch(e){onFatal('Private connection failed: '+errorDetails(e).message);}
  }
  if(live)for(const venue of venues)recoveries.set(venue,new VenueWsRecovery(venue,{
    connect:()=>{
      if(privateNeedsReconnect.has(venue)){if(venue==='kalshi')openKalshiPrivate();else{privateNeedsReconnect.delete(venue);privateStream!.connect();}}
      if(marketNeedsReconnect.has(venue))openLiveMarket(venue);
    },
    close:()=>{closeLivePrivate(venue);closeLiveMarket(venue);marketNeedsReconnect.add(venue);marketFailures.set(venue,'WS reconnect bootstrap timed out');marketStatus();planner.resetBooks();m.resetBooks();k?.resetBooks();},
    subscribed:()=>!privateNeedsReconnect.has(venue)&&!marketNeedsReconnect.has(venue)&&marketSubscribed(venue)&&(venue==='kalshi'?kalshiPrivateReady:privateStream?.ready===true),
    stopped:()=>stopping||privateClosed||m.halted,
    pause:reason=>{liveReconciled=false;latestReady=false;desired=[];log('Venue WS recovery; pausing managed quotes',{venue,reason});void m.cancelAll('venue WS recovery: '+venue).catch(e=>onFatal(errorDetails(e).message));},
    halt:onFatal,report:log
  },reconnectSettings!.get(venue)!));
  const runtimeState=(now:number):RuntimeQuoteState=>({stopping,managerHalted:m.halted,haltReason:m.reason,ambiguousCreatePending:m.ambiguousCreatePending,adverseSelectionCooldownUntil:m.adverseSelectionCooldownUntil,kalshiGroupBlockedUntil:groupWindow?.blocked(now)?groupWindow.windowEndMs:undefined,guardHalted:guard.isHalted,marketFailure,marketFailureReason,marketSequenceRecovery:marketRecovery.pending,feedFailure:feedRecovery.pending||!planner.oracle.feedsFresh(now),feedFailureReason:feedRecovery.pending?feedRecovery.reason:'stale constituent feeds',
    privateReady:privateReady(),polyPrivateRecovery:recoveries.get('polymarket-us')?.pending,kalshiPrivateRecovery:recoveries.get('kalshi')?.pending,live,discoveryAgeMs:now-refresh.lastSuccessfulDiscoveryMs,accountAgeMs:now-refresh.lastSuccessfulAccountSyncMs,maintenance:!!maintenance?.paused||venues.includes('polymarket-us')&&polyMaintenance(now),kalshiMaintenance:maintenance?.paused,maintenanceRecovery:maintenance?.recovering,kalshiStatusUnknown:!!maintenance&&!maintenance.known});
  const canQuote=()=>runtimeQuoteBlocks(runtimeState(Date.now())).length===0;
  function readiness(now:number,state=runtimeState(now)){
    const pricing=planner.diagnostics(now,contracts,latestPlan);
    const paperBankroll=settings?.trackBankroll?Object.fromEntries((['kalshi','polymarket-us'] as const).map(venue=>[venue,{bankrollMicros:String(m.capital.paperBankroll(venue)),availableMicros:String(m.capital.available(venue)),quotePaused:m.capital.paperBankroll(venue)===0n,reason:m.capital.paperBankroll(venue)===0n?'paper bankroll depleted':undefined}])):undefined;
    return {blockedBy:[...runtimeQuoteBlocks(state),...pricing.reasons],runtime:{...state,lastSuccessfulDiscoveryMs:refresh.lastSuccessfulDiscoveryMs,lastSuccessfulAccountSyncMs:refresh.lastSuccessfulAccountSyncMs,discoveryError,enabledVenues:venues,httpRetries:{discovery:discoveryRetry.diagnostics,account:accountRetry.diagnostics,exchangeStatus:maintenance?statusRetry.diagnostics:undefined},pricingFeedRecovery:feedRecovery.diagnostics,kalshiExchangeStatus:maintenance?.diagnostics,polyPrivateRecovery:recoveries.get('polymarket-us')?.diagnostics,kalshiPrivateRecovery:recoveries.get('kalshi')?.diagnostics},pricing,paperBankroll};
  }
  marketConnect();feedRecovery.start();privateConnect();
  const stopWarmup=live?scheduleSocketWarmup(profile.timeframeSeconds*1000,async()=>{const results=await Promise.allSettled(venues.map(v=>v==='kalshi'?k!.warmup():p!.warmup()));results.forEach((r,i)=>{if(r.status==='rejected')logThrottled('REST socket warmup failed',String(i),{venue:venues[i],...errorDetails(r.reason)},15000);});},e=>log('REST warmup scheduling failed',errorDetails(e))):()=>{};
  let lastDiscoveryAttemptMs=0;
  const quoteWatchdog=setInterval(()=>{if(stopping)return;try{
    const now=Date.now();for(const recovery of recoveries.values())recovery.poll();feedRecovery.poll();
    const urgentDiscovery=[...recoveries.values()].some(r=>r.discoveryTicket()!==undefined)&&now-lastDiscoveryAttemptMs>=1000;
    if(discoveryRetry.due(now,urgentDiscovery))runDiscovery();
    if(accountRetry.due(now,m.ambiguousCreatePending))runReconciliation();
    if(statusRetry.due(now))runMaintenance();
    refresh.poll(now,{stopping,halted:m.halted,live,maintenance:inMaintenance(),privateRecovery:recoveryPending(),inDiscovery,inReconcile});paper?.step({kind:'clock',atMs:now});fastCancel(now);
  }catch(e){onFatal(String(e));}},Math.min(50,quoteTtlMs(profile.strategy!)));
  function runMaintenance(){
    if(stopping||m.halted||!maintenance||maintenance.busy)return;
    void maintenance.poll().then(ok=>{
      if(stopping||m.halted)return;
      if(ok)statusRetry.succeeded(Date.now());
      else{const e=maintenance.lastPollError??new Error('Kalshi exchange status not verified');if(transientPollError(e))retryPoll('Kalshi exchange status',statusRetry,e);else onFatal('Kalshi exchange status failed: '+errorDetails(e).message);}
      if(maintenance.paused){liveReconciled=false;void m.cancelAll('Kalshi maintenance',false).catch(e=>onFatal(errorDetails(e).message));}
    }).catch(e=>onFatal('Kalshi exchange status invariant: '+errorDetails(e).message));
  }
  const tick=setInterval(()=>{
    if(stopping||inTick)return;inTick=true;
    const tickStarted=actionClock();
    try{
      const now=Date.now();paper?.step({kind:'clock',atMs:now});fastUsdOfi(now);ledger.markoutSettled(now);
      if(!live&&marketRecovery.pending&&!m.halted&&!m.submitting&&!m.registry.active.length)marketRecovery.confirm(marketRecovery.generation,resyncBooksFresh(),true);
      const ratios=new Map<Venue,number>([['kalshi',m.capital.freeRatio('kalshi')],['polymarket-us',m.capital.freeRatio('polymarket-us')]]);
      const plan=planner.quotes(now,contracts,m.net,m.venueNet,ratios,!canQuote());latestPlan=plan;
      for(const c of contracts){const f=plan.fair.get(c.id);if(f){m.observeExpiryRisk(c,f.probability);m.setFair(c.venue,c.marketId,price(Math.round(f.probability*10000)),now,f.pricing);}}
      m.checkSessionLoss();
      // Paper-only: strict integrity is checked every quote tick; edge observations use the previous 5s cadence.
      paperBreaker?.evaluate(now,m.contracts,reason=>m.halt(reason));
      const state=runtimeState(now),ready=plan.ready&&plan.eligible.length>0&&runtimeQuoteBlocks(state).length===0;latestReady=ready;desired=ready?plan.wanted.filter(q=>!m.isMarketQuotePaused(q)&&transport.readyForQuote?.(q)!==false&&!guard.blockedSide(q.side,now)&&m.capital.paperBankroll(q.contract.venue)!==0n):[];if(ready)everReady=true;
      // Separate watchdog cancellation runs even when a REST submission is still outstanding.
      if(!ready){
        // Preserve the watchdog cancellation on every unsafe tick without repeating a misleading message.
        void m.cancelAll('quote safety pause',false);
        const diagnostic=readiness(now,state),key=m.halted?'halted:'+m.reason:diagnostic.blockedBy.join('|');
        if(lastPauseKey===undefined||(key!==lastPauseKey&&now-lastPauseLoggedAt>=2000)){setImmediate(()=>log('Quote paused',diagnostic));lastPauseKey=key;lastPauseLoggedAt=now;}
      }else{
        if(lastPauseKey!==undefined){log('Quote readiness restored',{eligibleContracts:plan.eligible.length});lastPauseKey=undefined;}
        if(plan.throttled.size){for(const side of ['BID','ASK'] as const)if([...plan.throttled].some(x=>x.endsWith(':'+side)))void m.cancelSide(side,'toxic flow');}
      }
      const trigger:ActionTrigger={...(latestInput?{source:'quote_tick:'+latestInput.source,t_ws_recv:latestInput.t_ws_recv}:{source:'quote_tick',t_ws_recv:null}),...(live?{t_quote_tick_start:tickStarted,t_enqueue:actionClock()}: {})};
      void withActionTrigger(trigger,()=>m.quote(desired,q=>canQuote()&&Date.now()-now<1000&&latestReady&&(!q||!guard.blockedSide(q.side,Date.now())&&desired.some(x=>x.contract.venue===q.contract.venue&&x.contract.marketId===q.contract.marketId&&x.side===q.side&&x.price===q.price&&x.qty===q.qty)))).finally(()=>{inTick=false;});
      // Let the timer keep monitoring while quote operations are pending. The OMS serializes submissions.
      inTick=false;
    }catch(e){inTick=false;onFatal(e instanceof Error?e.message:'runtime invariant');}
  },200);
  function runDiscovery(){
    if(stopping||m.halted||inDiscovery)return;inDiscovery=true;lastDiscoveryAttemptMs=Date.now();
    const tickets=[...recoveries.values()].map(r=>[r,r.discoveryTicket()] as const);
    void (async()=>{
      let next:CanonicalContract[];
      try{next=await discoverMarkets(k,p,rules,profile);}catch(e){
        discoveryError=errorDetails(e).message;if(transientPollError(e)){retryPoll('Market discovery',discoveryRetry,e);return;}throw e;
      }
      if(stopping||m.halted)return;
      // These operations can write to the exchange. Never treat their failures as
      // transient discovery reads or automatically replay writes via this loop.
      if(!inMaintenance())await transport.ensureGroups?.(next);if(stopping||m.halted)return;
      discoveryError=undefined;const changed=subscriptionKey(contracts)!==subscriptionKey(next);if(changed){await m.cancelAll('market rollover');contracts=next;m.track(next);marketConnect();log('Market subscriptions rolled',{markets:next.length});}else{contracts=next;m.track(next);}
      if(!stopping&&!m.halted){const now=Date.now();discoveryRetry.succeeded(now);refresh.discoverySucceeded(now);for(const [r,ticket] of tickets)r.discoverySucceeded(ticket);}
    })().catch(e=>{const detail=errorDetails(e);discoveryError=detail.message;log('Market discovery failed',detail);onFatal('market discovery failed: '+detail.message);}).finally(()=>{inDiscovery=false;});
  }
  function runReconciliation(){if(stopping||inReconcile)return;inReconcile=true;accountRetry.deferred(Date.now());void (async()=>{
    const epoch=maintenance?.generation??0,startedPaused=inMaintenance(),recoveryGen=marketRecovery.generation,marketGenAtStart=marketGen,recoveryFrom=marketRecovery.fromMs;
    if(live){
      const subscribed=privateSubscribed(),privateGen=privateEpoch,privateFrom=[...recoveries.values()].flatMap(r=>r.fromMs===undefined?[]:[r.fromMs]),tickets=[...recoveries.values()].map(r=>[r,r.reconciliationTicket()] as const);
      // Continue strict REST checks (including cancel deadlines) while disconnected.
      // Only a check started with a fully bootstrapped replacement can unlock quoting.
      const rolloverFrom=groupWindow&&Date.now()>=groupWindow.windowEndMs?groupWindow.windowEndMs:undefined;
      const boundaries=[rolloverFrom,recoveryFrom,...privateFrom].filter((x):x is number=>x!==undefined),cleanFrom=boundaries.length?Math.max(...boundaries):undefined;
      const ok=await m.reconcile(c=>settlement(k,p,c),cleanFrom);
      if(m.lastReconcileReadError!==undefined&&!m.halted){retryPoll('Account reconciliation',accountRetry,m.lastReconcileReadError);return;}
      if(!ok&&m.ambiguousCreatePending&&!m.halted){retryPoll('Kalshi ambiguous create reconciliation',accountRetry,new Error('awaiting authoritative create evidence'));return;}
      if(!ok)accountRetry.deferred(Date.now());
      if(ok&&!m.halted&&!startedPaused&&!inMaintenance()&&epoch===(maintenance?.generation??0)){refresh.accountSucceeded(Date.now());if(subscribed&&privateSubscribed()&&privateGen===privateEpoch&&marketGenAtStart===marketGen){
      if(groupWindow&&rolloverFrom!==undefined&&!m.submitting&&!m.registry.active.length&&!inDiscovery){
        const rolled=await groupWindow.rollover(Date.now(),true,end=>transport.rotateGroups!(contracts,end));
        if(rolled){ledger.record('group-rollover:'+groupWindow.windowEndMs,'kalshi_group_rollover',Date.now(),{windowEndMs:groupWindow.windowEndMs,groupLimit});log('Kalshi order groups rotated',{windowEndMs:groupWindow.windowEndMs,groupLimit});}
      }
      if(marketRecovery.pending&&recoveryFrom!==undefined&&marketGenAtStart===marketGen&&marketRecovery.confirm(recoveryGen,resyncBooksFresh(),!m.halted&&!m.submitting&&!m.registry.active.length))log('PolyUS market sequence resynced after clean reconciliation');
      if(stopping||m.halted||!privateSubscribed()||privateGen!==privateEpoch||marketGenAtStart!==marketGen||epoch!==(maintenance?.generation??0)||inMaintenance()){accountRetry.succeeded(Date.now());return;}
      // A re-subscription ACK alone cannot restore Kalshi readiness. A market
      // overflow clears cached books; require fresh snapshots and clean accounts.
      for(const [r,ticket] of tickets)r.confirm(ticket,!m.submitting&&!m.registry.active.length&&(r.venue!=='kalshi'||resyncBooksFresh()));
      if(!marketRecovery.pending&&!recoveryPending()&&!m.halted)liveReconciled=true;maintenance?.confirmReconciled(epoch);
    }}if(ok)accountRetry.succeeded(Date.now());}
    else{let ok=true;for(const c of m.contracts){if(c.windowEndMs<=Date.now()&&m.hasExposure(c)){if(!await settlementRetry.run(c,()=>settlement(k,p,c),yes=>m.settle(c,yes)))ok=false;}}
      // Paper uses its simulated account and order state, not authenticated live positions.
      if(maintenance?.recovering&&!startedPaused&&ok&&!m.halted&&!m.submitting&&!m.registry.active.length){await paper!.accounts();if(!m.submitting&&!m.registry.active.length&&!inMaintenance())maintenance?.confirmReconciled(epoch);}if(ok)accountRetry.succeeded(Date.now());else accountRetry.deferred(Date.now());}
  })().catch(e=>{if(m.halted)return;const detail=errorDetails(e);log('Settlement/account reconciliation failed',detail);
    if(e instanceof VenueReadError&&transientPollError(e))retryPoll('Account reconciliation',accountRetry,e);
    else if(!(maintenancePending()||recoveryPending())||!transientReadError(e))onFatal('settlement/account reconciliation failed: '+detail.message);
  }).finally(()=>{refresh.accountAttemptFinished(Date.now());inReconcile=false;});}
  const status=setInterval(()=>log('Streaming status',{mode:live?'live':'paper',ready:latestReady&&canQuote(),halted:m.halted,reason:m.reason,markets:contracts.length,orders:m.registry.active.length,pnl:JSON.parse(stringify(ledger.summary())),defenseCooldowns:m.defenseCooldowns,ambiguousCreateRecovery:m.ambiguousCreateRecovery,enabledVenues:venues,kalshiCreateGuard:k?.createGuardDiagnostics,polyCreateGuard:p?.createGuardDiagnostics,dynamicBinaryQuoting:planner.binaryQuoteDiagnostics,...(risk?{sessionPnlMicros:String(m.sessionPnlMicros),sessionMaxLossMicros:String(risk.sessionMaxLossMicros)}:{}),...readiness(Date.now())}),15000);
  log('Streaming runtime started',{mode,database:path,markets:contracts.length,enabledVenues:venues,capitalUsd:Number(cap)/1000000,paperBreakerMode:breakerMode,...(risk?{sessionMaxLossUsd:Number(risk.sessionMaxLossMicros)/1000000,liveMinClipContracts:profile.clipMin/100,liveMaxClipContracts:profile.clipMax/100,kalshiOrderGroupContractLimit:groupLimit}:{})});
  await new Promise<void>(resolve=>{let shutdown=false;const stop=()=>{if(shutdown)return;shutdown=true;stopping=true;stopWarmup();clearInterval(quoteWatchdog);clearInterval(tick);clearInterval(status);clearTimeout(marketRetry);void (async()=>{
    let authoritative:number|null=null;
    if(live){m.halt('operator shutdown');await m.waitEmergency();while(m.submitting||inReconcile||inDiscovery)await new Promise(r=>setTimeout(r,100));await m.cancelAll('operator shutdown');await transport.emergency().catch(()=>log('Emergency cancellation unconfirmed; check exchange manually'));await m.reconcile(c=>settlement(k,p,c));
      try{const snapshot=await authoritativeShutdownOrders(transport);authoritative=snapshot.openOrders;log('Authoritative shutdown open orders',snapshot);}catch(e){log('Authoritative shutdown open-order snapshot failed',{reason:String(e)});}
      if(authoritative!==0||m.registry.active.length){process.exitCode=1;log('Unconfirmed order state: check exchange manually');}
    }else{paper!.step({kind:'clock',atMs:Date.now()});await m.cancelAll('operator shutdown');paper!.step({kind:'clock',atMs:Date.now()+settings!.cancelLatencyMs});}
    privateClosed=true;for(const ws of [...marketSockets,...liveMarketSockets.values(),...feedSockets,...privateSockets])ws.close();privateStream?.close();log('Runtime stopped',{openOrders:live?authoritative:m.registry.active.length,...(live?{localOpenOrders:m.registry.active.length}:{}),mode:live?'live':'paper'});await ledger.closeBuffered();resolve();
  })().catch(async e=>{process.exitCode=1;log('Runtime shutdown failed',errorDetails(e));privateClosed=true;for(const ws of [...marketSockets,...liveMarketSockets.values(),...feedSockets,...privateSockets])ws.close();privateStream?.close();try{await ledger.closeBuffered();}catch(err){log('Ledger shutdown flush failed',errorDetails(err));}resolve();});};process.once('SIGINT',stop);process.once('SIGTERM',stop);});
}
