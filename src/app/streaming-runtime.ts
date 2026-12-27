import {readFileSync,mkdirSync} from 'node:fs';
import {join} from 'node:path';
import {getProfile} from '../config/profiles.js';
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
import {KalshiBooks,openKalshiStream,parseKalshiFill} from '../venues/kalshi/market-stream.js';
import {PolyClient} from '../venues/polymarket-us/client.js';
import {openPolyMarketStream} from '../venues/polymarket-us/market-stream.js';
import {PolyPrivateStream,parsePolyFill,parsePolyOrderUpdate,parsePositionSnapshot} from '../venues/polymarket-us/private-stream.js';
import {kalshiAccount,polyAccount,kalshiOrder,settlement} from '../venues/account.js';
import {btc15mScope,checkLiveStartup,scopedAccounts} from '../venues/market-scope.js';
import {privateId} from '../venues/private-schema.js';
import {createLiveTransport} from '../venues/live-transport.js';
import {loadKalshiFees,kalshiFee} from '../venues/kalshi/fees.js';
import {nativeSocket,object,errorDetails,transientReadError,VenueReadError,sleepMs} from '../venues/common.js';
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
import {PolyPrivateRecovery} from './poly-private-recovery.js';
import {scheduleSocketWarmup} from './socket-warmup.js';
import {actionTrigger,withActionTrigger,type ActionTrigger,type RestActionLatency} from '../core/action-latency.js';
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
      if(!(e instanceof VenueReadError)||e.context.operation!=='settlement'||!transientReadError(e))throw e;
      const count=Math.min(5,(prior?.count??0)+1),delayMs=Math.min(60000,5000*2**(count-1));
      this.failures.set(key,{count,next:this.clock()+delayMs});this.report('Paper settlement retry deferred',{venue:c.venue,market:c.marketId,delayMs,...detail});return false;
    }
    this.failures.delete(key);if(yes!==undefined)apply(yes);return true;
  }
}
function clients(live=false){
  const kAuth=KalshiAuth.fromEnv(),env=process.env.KALSHI_ENV==='production'?KALSHI_PROD:KALSHI_DEMO;
  const brtiAuth=process.env.BRTI_KEY_ID?new KalshiAuth(process.env.BRTI_KEY_ID,process.env.BRTI_PRIVATE_KEY_FILE?readFileSync(process.env.BRTI_PRIVATE_KEY_FILE,'utf8'):process.env.BRTI_PRIVATE_KEY_PEM||process.env.BRTI_ED25519_SEED||''):kAuth;
  return {k:new KalshiClient(kAuth,env,fetch,live),p:new PolyClient(process.env.POLYMARKET_KEY_ID??'',process.env.POLYMARKET_SECRET_KEY??'',fetch,live),brtiAuth,env};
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
  const [ka,pa,sdk]=await Promise.all([kalshiAccount(k),polyAccount(p),p.positions()]);parsePositionSnapshot(sdk);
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
  const mode=live?'live':'paper',settings=paperSettings(mode),profile=getProfile(process.env.PROFILE??'15m-canary',settings,live),cap=live?executionCap():profile.capitalCapMicros,breakerMode=paperBreakerMode(mode);
  const risk=live?liveRiskConfig(profile.timeframeSeconds):false;
  if(live&&process.env.LIVE_VENUE_SCHEMA_VERIFIED!=='1')throw new Error('live requires LIVE_VENUE_SCHEMA_VERIFIED=1 after authenticated test-environment order and cancel verification');
  const rules=loadRules(process.env.DISCOVERY_RULES??'config/discovery.local.json'),{k,p,brtiAuth,env}=clients(live);
  const maintenance=new KalshiMaintenance(k.request,(message,data)=>logThrottled(message,message,data,15000));
  await maintenance.poll();
  // Starting inside a confirmed exchange pause must not attempt account/group bootstrap.
  while(maintenance.paused){await sleepMs(5000);await maintenance.poll();}
  const initial=await discoverMarkets(k,p,rules,profile),sources=aggressorSources(),planner=new QuotePlanner(profile,sources),asset=profile.assets?.[0]??'BTC';
  const initialDiscoveryMs=Date.now();
  if(!initial.length)log('No reviewed eligible contracts yet; discovery will retry');
  let manager:LiveManager|undefined;
  const path=join(process.env.DATA_DIR??'data',(live?'live-':'stream-paper-')+Date.now()+'.db');mkdirSync(process.env.DATA_DIR??'data',{recursive:true});const ledger=new Ledger(path,{onError:e=>{manager?.halt('ledger persistence failed: '+errorDetails(e).message);logThrottled('Ledger persistence failed','writer',errorDetails(e),5000);}});
  ledger.recordRunConfig(startupConfig(mode,profile,breakerMode,Date.now(),settings));
  ledger.record('strategy-config','strategy_config',Date.now(),{strategy:profile.strategy,paper:settings});
  if(live){let seq=0;const observe=(event:RestActionLatency)=>ledger.recordAudit('rest-action:'+ ++seq,'rest_action_latency',Math.floor(event.t_ack??event.t_send),event);k.observeLatency(observe);p.observeLatency(observe);}
  if(risk)ledger.record('live-risk-config','live_risk_config',Date.now(),risk);
  const paperBreaker=live?undefined:new PaperBreaker(ledger,breakerMode);
  let contracts=initial,privateStream:PolyPrivateStream|undefined,privateRecovery:PolyPrivateRecovery|undefined,kalshiPrivateReady=false;
  let stopping=false,privateClosed=false,marketGen=0,feedGen=0,marketSockets:WebSocket[]=[],feedSockets:WebSocket[]=[],privateSockets:WebSocket[]=[];
  let marketRetry:ReturnType<typeof setTimeout>|undefined,feedRetry:ReturnType<typeof setTimeout>|undefined;
  let feedFailure=false,marketFailure=false,inTick=false,inDiscovery=false,inReconcile=false,everReady=false,latestReady=false,desired:Quote[]=[];
  let marketFailureReason:string|undefined,feedFailureReason:string|undefined,discoveryError:string|undefined;
  let latestPlan:ReturnType<QuotePlanner['calculate']>|undefined,lastPauseKey:string|undefined,lastPauseLoggedAt=0;
  const feeSchedules=live?new Map():new Map(await Promise.all(profile.kalshiSeries.map(async s=>[s,await loadKalshiFees(k.request,s)] as const)));
  const paper=live?undefined:new PaperTransport(cap,(q,size)=>{
    if(q.contract.venue!=='kalshi')return 0n;const series=q.contract.marketId.split('-')[0],f=feeSchedules.get(series);return f?kalshiFee(q.price,size,f.makerRatePpm):0n;
  },settings!,profile.cutoffSeconds);
  const onFatal=(reason:string)=>{manager?.halt(reason);log('Feed or account safety halt',{reason});};
  const marketScope=live&&profile.id==='15m-canary'?btc15mScope:undefined;
  const snapshot=live?checkLiveStartup(await Promise.all([kalshiAccount(k,marketScope),polyAccount(p,marketScope)]),marketScope,(venue,ignored)=>log('Ignoring unrelated account exposure at live startup',{venue,ignoredPositions:ignored.positions,ignoredOpenOrders:ignored.orders})):await paper!.accounts();
  const initialAccountSyncMs=Date.now();
  const groupWindow=live?new KalshiGroupWindow(profile.timeframeSeconds*1000,Date.now()):undefined,groupLimit=live?kalshiGroupLimit():undefined;
  const transport:LiveTransport=paper??await createLiveTransport(k,p,()=>privateStream?.ready===true&&!privateRecovery?.pending,groupLimit!,()=>manager?.contracts??initial,profile.clipMax,groupWindow?.windowEndMs,marketScope,profile.strategy!.maxNetPosition);
  manager=new LiveManager(transport,ledger,cap,Date.now,message=>{setImmediate(()=>logThrottled(message,message,undefined,2000));},risk);
  manager.configureQuoteControls(profile.strategy!,profile.maxFeedAgeMs,profile.liveMinClipExplicit?profile.clipMin:undefined,profile);
  manager.bootstrap(snapshot);manager.track(contracts);if(paper)paper.manager=manager;
  // Verify the audit sink before any exchange order can be placed.
  try{await ledger.flush();}catch(e){await ledger.closeBuffered().catch(err=>log('Ledger startup cleanup failed',errorDetails(err)));throw e;}
  const m=manager;
  const refresh=new RestRefreshWatchdog(initialDiscoveryMs,initialAccountSyncMs,log,onFatal);
  m.paperPolyQuoteCancelLeadMs=settings?.polyQuoteCancelLeadMs;
  const inMaintenance=()=>maintenance.paused||polyMaintenance(Date.now());
  const maintenancePending=()=>inMaintenance()||maintenance.recovering;
  m.maintenancePending=maintenancePending;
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
  const privateSubscribed=()=>kalshiPrivateReady&&privateStream?.ready===true;
  const privateReady=()=>!live||(privateSubscribed()&&liveReconciled&&!privateRecovery?.pending);
  function marketConnect(){
    clearTimeout(marketRetry);marketRetry=undefined;const gen=++marketGen;for(const ws of marketSockets)ws.close();marketSockets=[];planner.resetBooks();m.resetBooks();marketFailure=false;marketFailureReason=undefined;
    const books=new KalshiBooks(),valid=()=>!stopping&&!marketFailure&&gen===marketGen;
    const fail=(reason:string,kind?:"sequence_gap")=>{if(!valid())return;marketFailure=true;marketFailureReason=reason;
      if(kind==='sequence_gap'){marketRecovery.invalidate(Date.now());liveReconciled=false;latestReady=false;planner.resetBooks();m.resetBooks();}
      void m.cancelAll(reason);
      if(kind!=='sequence_gap'&&live&&everReady&&(!inMaintenance()||/frame error|parse|subscription/i.test(reason)))onFatal(reason);
      marketRetry=setTimeout(marketConnect,2000);
    };
    const tickers=contracts.filter(c=>c.venue==='kalshi').map(c=>c.marketId),slugs=contracts.filter(c=>c.venue==='polymarket-us').map(c=>c.marketId);
    if(tickers.length)marketSockets.push(openKalshiStream(env.ws,k.auth,tickers,f=>{if(!valid())return;const atMs=Date.now(),b=books.handle(f,atMs);if(b){rememberInput();m.setBook(b);paper?.step({kind:'book',atMs,book:b});fastCancel(atMs);planner.book(b);}const trade=kalshiTrade(f,atMs);if(trade)paper?.step(trade);},fail,()=>{},nativeSocket,false));
    if(slugs.length)marketSockets.push(openPolyMarketStream(p.auth,slugs,(_f,event)=>{if(!valid())return;if(event.kind==='book'){rememberInput();m.setBook(event.book);}paper?.step(event);if(event.kind==='book'){fastCancel(event.atMs);planner.book(event.book);}},fail));
  }
  function priceConnect(){
    clearTimeout(feedRetry);feedRetry=undefined;const gen=++feedGen;for(const ws of feedSockets)ws.close();feedSockets=[];feedFailure=false;feedFailureReason=undefined;planner.resetFeeds();m.resetUnderlying();for(const source of l2Flow.keys())l2Flow.set(source,new FlowZScore());
    const valid=()=>!stopping&&gen===feedGen,fail=(reason:string)=>{if(!valid()||feedFailure)return;feedFailure=true;feedFailureReason=reason;void m.cancelAll(reason);if(live&&everReady)onFatal(reason);feedRetry=setTimeout(priceConnect,2000);};
    feedSockets.push(openBrti(brtiAuth,t=>{if(valid()){underlying('brti-'+t.hz,t.value);planner.brti(t);if(t.hz===5)fastRisk(t.receivedMs);}},fail),...openSpotStreams(t=>{if(valid()){underlying(t.source,(t.bid+t.ask)/2,spotMicroprice(t));planner.spot(t);fastRisk(t.atMs,l2Flow.get(t.source)?.update(t.atMs,t.signedFlow)??0,t.depleted);}},fail,asset));
    function connectAggressor(source:typeof sources[number]){
      if(!valid())return;
      const ws=openAggressorStreams(t=>{if(valid()){rememberInput();planner.trade(t);fastUsdOfi(t.atMs);}},(reason,s)=>{
        if(!valid())return;planner.forgetTrades(s);logThrottled('Aggressor reconnect',s,{source:s,reason},5000);ws.close();feedSockets=feedSockets.filter(x=>x!==ws);setTimeout(()=>{if(valid())connectAggressor(s);},2000);
      },asset,[source])[0];feedSockets.push(ws);
    }
    for(const source of sources)connectAggressor(source);
  }
  function privateConnect(){
    if(!live)return;const subscribed=new Set<string>();
    const fail=(reason:string)=>{if(privateClosed)return;kalshiPrivateReady=false;liveReconciled=false;onFatal(reason);};
    privateSockets.push(openKalshiStream(env.ws,k.auth,[],f=>{
      if(privateClosed)return;
      if(f.type==='subscribed'){const channel=object(f.msg).channel;if(typeof channel==='string')subscribed.add(channel);kalshiPrivateReady=subscribed.has('fill')&&subscribed.has('user_orders')&&subscribed.has('order_group_updates');}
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
    privateStream=new PolyPrivateStream(p,f=>{if(privateClosed)return;if(marketScope&&'orderSubscriptionUpdate' in f){const o=object(object(object(f.orderSubscriptionUpdate).execution).order);if(!m.acceptsPrivateMarket('polymarket-us',privateId(o.marketSlug,'PolyUS order.marketSlug'),privateId(o.id,'PolyUS order.id')))return;}const fill=parsePolyFill(f);if(fill)m.onFill(fill);const obs=parsePolyOrderUpdate(f);if(obs)m.onOrder(obs);},(reason,detail)=>{if(privateClosed||stopping||m.halted)return;liveReconciled=false;latestReady=false;desired=[];privateRecovery!.disconnected(reason,detail);},nativeSocket,marketScope,()=>m.noteUnrelatedActivity('polymarket-us'));
    privateRecovery=new PolyPrivateRecovery({connect:()=>{privateStream!.connect();},close:()=>privateStream!.close(),subscribed:()=>privateStream?.ready===true,stopped:()=>stopping||privateClosed||m.halted,pause:reason=>{liveReconciled=false;latestReady=false;desired=[];log('PolyUS private rotation; pausing managed quotes',{reason});void m.cancelAll('PolyUS private rotation').catch(e=>onFatal(errorDetails(e).message));},halt:onFatal,report:log});
    try{privateStream.connect();}catch(e){onFatal('PolyUS private connection failed: '+errorDetails(e).message);}
  }
  const runtimeState=(now:number):RuntimeQuoteState=>({stopping,managerHalted:m.halted,haltReason:m.reason,adverseSelectionCooldownUntil:m.adverseSelectionCooldownUntil,kalshiGroupBlockedUntil:groupWindow?.blocked(now)?groupWindow.windowEndMs:undefined,guardHalted:guard.isHalted,marketFailure,marketFailureReason,marketSequenceRecovery:marketRecovery.pending,feedFailure,feedFailureReason,
    privateReady:privateReady(),polyPrivateRecovery:privateRecovery?.pending,live,discoveryAgeMs:now-refresh.lastSuccessfulDiscoveryMs,accountAgeMs:now-refresh.lastSuccessfulAccountSyncMs,maintenance:maintenance.paused||polyMaintenance(now),kalshiMaintenance:maintenance.paused,maintenanceRecovery:maintenance.recovering,kalshiStatusUnknown:!maintenance.known});
  const canQuote=()=>runtimeQuoteBlocks(runtimeState(Date.now())).length===0;
  function readiness(now:number,state=runtimeState(now)){
    const pricing=planner.diagnostics(now,contracts,latestPlan);
    const paperBankroll=settings?.trackBankroll?Object.fromEntries((['kalshi','polymarket-us'] as const).map(venue=>[venue,{bankrollMicros:String(m.capital.paperBankroll(venue)),availableMicros:String(m.capital.available(venue)),quotePaused:m.capital.paperBankroll(venue)===0n,reason:m.capital.paperBankroll(venue)===0n?'paper bankroll depleted':undefined}])):undefined;
    return {blockedBy:[...runtimeQuoteBlocks(state),...pricing.reasons],runtime:{...state,lastSuccessfulDiscoveryMs:refresh.lastSuccessfulDiscoveryMs,lastSuccessfulAccountSyncMs:refresh.lastSuccessfulAccountSyncMs,discoveryError,kalshiExchangeStatus:maintenance.diagnostics,polyPrivateRecovery:privateRecovery?.diagnostics},pricing,paperBankroll};
  }
  marketConnect();priceConnect();privateConnect();
  const stopWarmup=live?scheduleSocketWarmup(profile.timeframeSeconds*1000,async()=>{const results=await Promise.allSettled([k.warmup(),p.warmup()]);results.forEach((r,i)=>{if(r.status==='rejected')logThrottled('REST socket warmup failed',String(i),{venue:i===0?'kalshi':'polymarket-us',...errorDetails(r.reason)},15000);});},e=>log('REST warmup scheduling failed',errorDetails(e))):()=>{};
  const quoteWatchdog=setInterval(()=>{if(stopping)return;try{const now=Date.now();privateRecovery?.poll();refresh.poll(now,{stopping,halted:m.halted,live,maintenance:inMaintenance(),privateRecovery:privateRecovery?.pending===true,inDiscovery,inReconcile});paper?.step({kind:'clock',atMs:now});fastCancel(now);}catch(e){onFatal(String(e));}},Math.min(50,quoteTtlMs(profile.strategy!)));
  const maintenancePoll=setInterval(()=>{if(stopping||maintenance.busy)return;void maintenance.poll().then(()=>{if(maintenance.paused){liveReconciled=false;void m.cancelAll('Kalshi maintenance',false);}});},5000);
  const tick=setInterval(()=>{
    if(stopping||inTick)return;inTick=true;
    try{
      const now=Date.now();paper?.step({kind:'clock',atMs:now});fastUsdOfi(now);ledger.markoutSettled(now);
      if(!live&&marketRecovery.pending&&!m.halted&&!m.submitting&&!m.registry.active.length)marketRecovery.confirm(marketRecovery.generation,resyncBooksFresh(),true);
      const ratios=new Map<Venue,number>([['kalshi',m.capital.freeRatio('kalshi')],['polymarket-us',m.capital.freeRatio('polymarket-us')]]);
      const plan=planner.quotes(now,contracts,m.net,m.venueNet,ratios,!canQuote());latestPlan=plan;
      for(const c of contracts){const f=plan.fair.get(c.id);if(f){m.observeExpiryRisk(c,f.probability);m.setFair(c.venue,c.marketId,price(Math.round(f.probability*10000)),now,f.pricing);}}
      m.checkSessionLoss();
      // Paper-only: strict integrity is checked every quote tick; edge observations use the previous 5s cadence.
      paperBreaker?.evaluate(now,m.contracts,reason=>m.halt(reason));
      const state=runtimeState(now),ready=plan.ready&&plan.eligible.length>0&&runtimeQuoteBlocks(state).length===0;latestReady=ready;desired=ready?plan.wanted.filter(q=>transport.readyForQuote?.(q)!==false&&!guard.blockedSide(q.side,now)&&m.capital.paperBankroll(q.contract.venue)!==0n):[];if(ready)everReady=true;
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
      const trigger:ActionTrigger=latestInput?{source:'quote_tick:'+latestInput.source,t_ws_recv:latestInput.t_ws_recv}:{source:'quote_tick',t_ws_recv:null};
      void withActionTrigger(trigger,()=>m.quote(desired,q=>canQuote()&&Date.now()-now<1000&&latestReady&&(!q||!guard.blockedSide(q.side,Date.now())&&desired.some(x=>x.contract.venue===q.contract.venue&&x.contract.marketId===q.contract.marketId&&x.side===q.side&&x.price===q.price&&x.qty===q.qty)))).finally(()=>{inTick=false;});
      // Let the timer keep monitoring while quote operations are pending. The OMS serializes submissions.
      inTick=false;
    }catch(e){inTick=false;onFatal(e instanceof Error?e.message:'runtime invariant');}
  },200);
  const discovery=setInterval(()=>{if(stopping||inDiscovery)return;inDiscovery=true;void discoverMarkets(k,p,rules,profile).then(async next=>{
    if(stopping)return;if(!inMaintenance())await transport.ensureGroups?.(next);if(stopping)return;discoveryError=undefined;const changed=subscriptionKey(contracts)!==subscriptionKey(next);if(changed){await m.cancelAll('market rollover');contracts=next;m.track(next);marketConnect();log('Market subscriptions rolled',{markets:next.length});}else{contracts=next;m.track(next);}
    if(!stopping&&!m.halted)refresh.discoverySucceeded(Date.now());
  }).catch(e=>{discoveryError=errorDetails(e).message;logThrottled('Market discovery failed','discovery',errorDetails(e),15000);/* The independent watchdog handles stale discovery even if this promise never settles. */}).finally(()=>{inDiscovery=false;});},15000);
  const reconciliation=setInterval(()=>{if(stopping||inReconcile)return;inReconcile=true;void (async()=>{
    const epoch=maintenance.generation,startedPaused=inMaintenance(),recoveryGen=marketRecovery.generation,marketGenAtStart=marketGen,recoveryFrom=marketRecovery.fromMs;
    if(live){
      const subscribed=privateSubscribed(),privateGen=privateRecovery?.generation,privateFrom=privateRecovery?.fromMs;
      // Continue strict REST checks (including cancel deadlines) while disconnected.
      // Only a check started with a fully bootstrapped replacement can unlock quoting.
      const rolloverFrom=groupWindow&&Date.now()>=groupWindow.windowEndMs?groupWindow.windowEndMs:undefined;
      const boundaries=[rolloverFrom,recoveryFrom,privateFrom].filter((x):x is number=>x!==undefined),cleanFrom=boundaries.length?Math.max(...boundaries):undefined;
      const ok=await m.reconcile(c=>settlement(k,p,c),cleanFrom);
      if(ok&&!m.halted&&!startedPaused&&!inMaintenance()&&epoch===maintenance.generation){refresh.accountSucceeded(Date.now());if(subscribed&&privateSubscribed()&&privateGen===privateRecovery?.generation){
      if(groupWindow&&rolloverFrom!==undefined&&!m.submitting&&!m.registry.active.length&&!inDiscovery){
        const rolled=await groupWindow.rollover(Date.now(),true,end=>transport.rotateGroups!(contracts,end));
        if(rolled){ledger.record('group-rollover:'+groupWindow.windowEndMs,'kalshi_group_rollover',Date.now(),{windowEndMs:groupWindow.windowEndMs,groupLimit});log('Kalshi order groups rotated',{windowEndMs:groupWindow.windowEndMs,groupLimit});}
      }
      if(marketRecovery.pending&&recoveryFrom!==undefined&&marketGenAtStart===marketGen&&marketRecovery.confirm(recoveryGen,resyncBooksFresh(),!m.halted&&!m.submitting&&!m.registry.active.length))log('PolyUS market sequence resynced after clean reconciliation');
      if(stopping||m.halted||!privateSubscribed()||privateGen!==privateRecovery?.generation||epoch!==maintenance.generation||inMaintenance())return;
      if(privateFrom!==undefined)privateRecovery?.confirm(privateGen!,!m.submitting&&!m.registry.active.length);
      if(!marketRecovery.pending&&!privateRecovery?.pending&&!m.halted)liveReconciled=true;maintenance.confirmReconciled(epoch);
    }}}
    else{let ok=true;for(const c of m.contracts){if(c.windowEndMs<=Date.now()&&m.hasExposure(c)){if(!await settlementRetry.run(c,()=>settlement(k,p,c),yes=>m.settle(c,yes)))ok=false;}}
      // Paper uses its simulated account and order state, not authenticated live positions.
      if(maintenance.recovering&&!startedPaused&&ok&&!m.halted&&!m.submitting&&!m.registry.active.length){await paper!.accounts();if(!m.submitting&&!m.registry.active.length&&!inMaintenance())maintenance.confirmReconciled(epoch);}}
  })().catch(e=>{if(m.halted)return;const detail=errorDetails(e);log('Settlement/account reconciliation failed',detail);if(!maintenancePending()||!transientReadError(e))onFatal('settlement/account reconciliation failed: '+detail.message);}).finally(()=>{refresh.accountAttemptFinished(Date.now());inReconcile=false;});},5000);
  const status=setInterval(()=>log('Streaming status',{mode:live?'live':'paper',ready:latestReady&&canQuote(),halted:m.halted,reason:m.reason,markets:contracts.length,orders:m.registry.active.length,pnl:JSON.parse(stringify(ledger.summary())),defenseCooldowns:m.defenseCooldowns,...(risk?{sessionPnlMicros:String(m.sessionPnlMicros),sessionMaxLossMicros:String(risk.sessionMaxLossMicros)}:{}),...readiness(Date.now())}),15000);
  log('Streaming runtime started',{mode,database:path,markets:contracts.length,capitalUsd:Number(cap)/1000000,paperBreakerMode:breakerMode,...(risk?{sessionMaxLossUsd:Number(risk.sessionMaxLossMicros)/1000000,liveMinClipContracts:profile.clipMin/100,liveMaxClipContracts:profile.clipMax/100,kalshiOrderGroupContractLimit:groupLimit}:{})});
  await new Promise<void>(resolve=>{let shutdown=false;const stop=()=>{if(shutdown)return;shutdown=true;stopping=true;stopWarmup();clearInterval(quoteWatchdog);clearInterval(tick);clearInterval(discovery);clearInterval(reconciliation);clearInterval(status);clearInterval(maintenancePoll);clearTimeout(marketRetry);clearTimeout(feedRetry);void (async()=>{
    let authoritative:number|null=null;
    if(live){m.halt('operator shutdown');await m.waitEmergency();while(m.submitting||inReconcile||inDiscovery)await new Promise(r=>setTimeout(r,100));await m.cancelAll('operator shutdown');await transport.emergency().catch(()=>log('Emergency cancellation unconfirmed; check exchange manually'));await m.reconcile(c=>settlement(k,p,c));
      try{const snapshot=await authoritativeShutdownOrders(transport);authoritative=snapshot.openOrders;log('Authoritative shutdown open orders',snapshot);}catch(e){log('Authoritative shutdown open-order snapshot failed',{reason:String(e)});}
      if(authoritative!==0||m.registry.active.length){process.exitCode=1;log('Unconfirmed order state: check exchange manually');}
    }else{paper!.step({kind:'clock',atMs:Date.now()});await m.cancelAll('operator shutdown');paper!.step({kind:'clock',atMs:Date.now()+settings!.cancelLatencyMs});}
    privateClosed=true;for(const ws of [...marketSockets,...feedSockets,...privateSockets])ws.close();privateStream?.close();log('Runtime stopped',{openOrders:live?authoritative:m.registry.active.length,...(live?{localOpenOrders:m.registry.active.length}:{}),mode:live?'live':'paper'});await ledger.closeBuffered();resolve();
  })().catch(async e=>{process.exitCode=1;log('Runtime shutdown failed',errorDetails(e));privateClosed=true;for(const ws of [...marketSockets,...feedSockets,...privateSockets])ws.close();privateStream?.close();try{await ledger.closeBuffered();}catch(err){log('Ledger shutdown flush failed',errorDetails(err));}resolve();});};process.once('SIGINT',stop);process.once('SIGTERM',stop);});
}
