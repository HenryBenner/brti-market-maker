import {readFileSync,createReadStream,mkdirSync,writeFileSync} from "node:fs";
import {createInterface} from "node:readline";
import {join} from "node:path";
import {pathToFileURL} from "node:url";
import {getProfile,type MarketProfile} from "../config/profiles.js";
import {expiryPauseEnabled,postMoveEnabled,quoteTtlMs} from '../config/strategy.js';
import {paperSettings,type PaperSettings} from '../config/paper.js';
import {EventBus} from "../core/event-bus.js";
import {log} from "../core/logger.js";
import {parsePrice,parseQty,price,qty,notional,complement,type QtyInt} from "../core/fixed-point.js";
import type {BookSnapshot,CanonicalContract,Events,Quote,Side,Venue} from "../core/types.js";
import {KalshiAuth} from "../venues/kalshi/auth.js";
import {KALSHI_DEMO,KALSHI_PROD} from "../venues/kalshi/client.js";
import {KalshiBooks,openKalshiStream} from "../venues/kalshi/market-stream.js";
import {PolyClient} from "../venues/polymarket-us/client.js";
import {openPolyMarketStream} from "../venues/polymarket-us/market-stream.js";
export {polyTrade} from "../venues/polymarket-us/market-stream.js";
import {PolyPrivateStream} from "../venues/polymarket-us/private-stream.js";
import {polyMaintenance} from "../venues/polymarket-us/executor.js";
import {object,string} from "../venues/common.js";
import {openBrti,openSpotStreams,OracleState,type BrtiTick,type SpotTick} from "../pricing/brti-oracle-feed.js";
import {aggressorSources,openAggressorStreams,type SpotTrade} from "../pricing/aggressor-flow.js";
import {digitalQuoteMark} from '../pricing/binary-volatility.js';
import {ToxicityGuard,FlowZScore} from "../risk/toxicity-guard.js";
import {RollingUsdOfi} from '../risk/usd-ofi.js';
import {CapitalAllocator} from "../risk/capital-allocator.js";
import {OrderRegistry} from "../oms/order-registry.js";
import {Ledger,type PricingTelemetry} from "../accounting/ledger.js";
import {startupConfig} from "../accounting/paper-breaker.js";
import {MicrostructureReplay,type ReplayEvent} from "../sim/microstructure-replay.js";
import {CrossVenueMM} from "../strategy/cross-venue-mm.js";
import {StructuralLadderQuoter,structuralSurface} from "../strategy/structural-ladder-quoter.js";
import {marketKey,type IQuotingStrategy} from "../strategy/interface.js";
import {kalshiContract,polyContract,matchContracts,type SettlementAttestation} from "../markets/contract-matcher.js";
import {appendRotatingJsonLine} from "../utils/rotating-jsonl.js";
import {QuoteMotion,inventoryRoom,capQuote,tickSize,spotMicroprice} from "../risk/quote-controls.js";

export type CaptureEvent=ReplayEvent|{kind:"brti";atMs:number;tick:BrtiTick}|{kind:"spot";atMs:number;tick:SpotTick}|{kind:"spotTrade";atMs:number;trade:SpotTrade}|{kind:"disconnect";atMs:number;reason:string};
const DATA=process.env.DATA_DIR??"data";
const stringify=(v:unknown)=>JSON.stringify(v,(_,x)=>typeof x==="bigint"?x.toString():x);
function list(name:string){const xs=(process.env[name]??"").split(",").map(s=>s.trim()).filter(Boolean);if(!xs.length)throw new Error(name+" is required");return xs;}
export function kalshiTrade(raw:unknown,atMs:number):ReplayEvent|undefined{
  const f=object(raw);if(f.type!=="trade")return;const t=object(f.msg);
  if(t.is_block_trade===true)return;
  const side=t.taker_book_side??(t.taker_side==="yes"?"bid":t.taker_side==="no"?"ask":null);
  if(side!=="bid"&&side!=="ask")throw new Error("unknown Kalshi trade direction");
  return {kind:"trade",atMs,venue:"kalshi",marketId:string(t.market_ticker),restingSide:side==="bid"?"ASK":"BID",price:parsePrice(string(t.yes_price_dollars)),qty:parseQty(string(t.count_fp))};
}
interface ManifestEntry {venue:Venue;market:unknown;attestation:SettlementAttestation;windowSeconds?:number}
export function loadManifest(path:string):CanonicalContract[]{
  const entries=JSON.parse(readFileSync(path,"utf8")) as ManifestEntry[];
  if(!Array.isArray(entries)||!entries.length)throw new Error("empty contract manifest");
  return entries.map(e=>e.venue==="kalshi"?kalshiContract(e.market,e.attestation,e.windowSeconds??900):e.venue==="polymarket-us"?polyContract(e.market,e.attestation):(()=>{throw new Error("unknown manifest venue");})());
}
/** Recorder has no execution transport. Public market and index data only are written. */
async function record(soak:boolean){
  const tickers=list("KALSHI_MARKET_TICKERS"),slugs=list("POLYMARKET_MARKET_SLUGS"),profile=getProfile(process.env.PROFILE??"15m-canary"),asset=profile.assets?.[0]??"BTC",sources=aggressorSources();
  const kAuth=KalshiAuth.fromEnv(),poly=new PolyClient(process.env.POLYMARKET_KEY_ID??"",process.env.POLYMARKET_SECRET_KEY??"");
  const brtiAuth=process.env.BRTI_KEY_ID?new KalshiAuth(process.env.BRTI_KEY_ID,process.env.BRTI_PRIVATE_KEY_PEM||process.env.BRTI_ED25519_SEED||""):kAuth;
  const env=process.env.KALSHI_ENV==="production"?KALSHI_PROD:KALSHI_DEMO;
  const session=new Date().toISOString().replace(/[:.]/g,"-");
  const path=join(DATA,"capture-"+session+".jsonl"),started=Date.now();
  let sockets:WebSocket[]=[],privateStream:PolyPrivateStream|undefined,stopping=false,failures=0,backoff=1000,pending=0;
  const counts=new Map<string,number>(),last=new Map<string,number>(),books=new KalshiBooks();
  const bus=new EventBus<Events>();
  let generation=0,writeQueue=Promise.resolve();
  function write(event:CaptureEvent,raw?:unknown){
    if(stopping)return;if(pending>20000){stop("recorder backpressure");return;}
    pending++;writeQueue=writeQueue.then(()=>appendRotatingJsonLine(path,{...event,raw},{maxBytes:128*1024*1024,archives:32})).catch(()=>{stop("recorder write failure");}).finally(()=>{pending--;});
  }
  function bump(name:string,atMs:number){counts.set(name,(counts.get(name)??0)+1);last.set(name,atMs);}
  let reconnectTimer:ReturnType<typeof setTimeout>|undefined;
  let heartbeat:ReturnType<typeof setInterval>|undefined,deadline:ReturnType<typeof setTimeout>|undefined;
  function reconnect(reason:string,gen:number){
    if(stopping||gen!==generation||reconnectTimer)return;
    failures++;write({kind:"disconnect",atMs:Date.now(),reason});log("Recorder reconnect",{reason,failures});
    generation++;privateStream?.close();for(const ws of sockets)ws.close();sockets=[];books.reset();
    reconnectTimer=setTimeout(()=>{reconnectTimer=undefined;connect();},backoff);backoff=Math.min(30_000,backoff*2);
  }
  bus.on("book",b=>bump(b.venue,b.atMs));
  function connect(){
    const gen=++generation;const check=()=>!stopping&&gen===generation;const disconnect=(reason:string)=>reconnect(reason,gen);
    sockets.push(openKalshiStream(env.ws,kAuth,tickers,f=>{
      if(!check())return;const atMs=Date.now(),b=books.handle(f,atMs);
      if(b){void bus.emit("book",b);write({kind:"book",atMs,book:b},f);}
      const trade=kalshiTrade(f,atMs);if(trade)write(trade,f);
      if(f.type==="market_lifecycle_v2")log("Kalshi lifecycle",{type:f.type});
    },disconnect));
    sockets.push(openPolyMarketStream(poly.auth,slugs,(f,event)=>{
      if(!check())return;
      if(event.kind==="book")void bus.emit("book",event.book);
      write(event,f);
    },disconnect));
    privateStream=new PolyPrivateStream(poly,()=>{if(check())bump("poly-private",Date.now());},disconnect);sockets.push(privateStream.connect());
    sockets.push(openBrti(brtiAuth,(tick,raw)=>{if(!check())return;bump("brti-"+tick.hz,tick.receivedMs);write({kind:"brti",atMs:tick.receivedMs,tick},raw);},disconnect));
    sockets.push(...openSpotStreams((tick,raw)=>{if(!check())return;bump(tick.source,tick.atMs);write({kind:"spot",atMs:tick.atMs,tick},raw);},disconnect,asset));
    sockets.push(...openAggressorStreams((trade,raw)=>{if(!check())return;bump(trade.source+"-aggressor",trade.atMs);write({kind:"spotTrade",atMs:trade.atMs,trade},raw);},disconnect,asset,sources));
  }
  let resolve!:()=>void;const done=new Promise<void>(r=>{resolve=r;});
  function stop(reason:string){
    if(stopping)return;const privateReady=privateStream?.ready??false;stopping=true;generation++;clearTimeout(reconnectTimer);clearTimeout(deadline);clearInterval(heartbeat);privateStream?.close();for(const ws of sockets)ws.close();
    void writeQueue.then(()=>{
      const required=["kalshi","polymarket-us","brti-1","brti-5","coinbase","kraken",...sources.map(s=>s+"-aggressor")];
      const duration=Date.now()-started;
      const fresh=required.every(k=>Date.now()-(last.get(k)??0)<60_000);
      const report={reason,started,durationMs:duration,failures,counts:Object.fromEntries(counts),privateReady,passed:soak&&reason==="soak duration ended"&&duration>=48*3600_000&&failures===0&&fresh&&privateReady&&required.every(k=>(counts.get(k)??0)>0)};
      mkdirSync(DATA,{recursive:true});writeFileSync(join(DATA,"soak-"+session+".json"),stringify(report));log("Recorder stopped",report);resolve();
    }).catch(()=>{process.exitCode=1;resolve();});
  }
  process.on("SIGINT",()=>stop("SIGINT"));process.on("SIGTERM",()=>stop("SIGTERM"));
  connect();log("Read-only recorder started",{path,kalshiEnvironment:process.env.KALSHI_ENV??"demo",tickers:tickers.length,slugs:slugs.length});
  heartbeat=setInterval(()=>{
    log("Recorder health",{counts:Object.fromEntries(counts),pending,failures,privateReady:privateStream?.ready??false});
    if(!reconnectTimer&&Date.now()-started>30_000&&["brti-5","coinbase","kraken"].some(k=>Date.now()-(last.get(k)??0)>15_000))reconnect("stale price stream",generation);
  },15_000);
  if(soak){const hours=Number(process.env.SOAK_HOURS??48);if(!Number.isFinite(hours)||hours<=0||hours>168){stop("invalid SOAK_HOURS");}else deadline=setTimeout(()=>stop("soak duration ended"),hours*3600_000);}
  await done;
}
export class PaperEngine{
  readonly sim:MicrostructureReplay;
  private readonly oracle=new OracleState();private readonly flow=new FlowZScore();private readonly tradeFlow=new Map([['coinbase',new FlowZScore()],['kraken',new FlowZScore()],['binance',new FlowZScore()]]);private actualFlow=false;
  private readonly books=new Map<string,BookSnapshot>();private readonly quotes=new Map<string,Quote>();
  private readonly net=new Map<string,QtyInt>();private readonly venueNet=new Map<string,QtyInt>();
  private readonly registry:OrderRegistry;
  private readonly capital:CapitalAllocator;
  private readonly guard:ToxicityGuard;
  private readonly strategy:IQuotingStrategy;private fillCount=0;private quoteCount=0;
  private readonly motion?:QuoteMotion;
  private readonly usdOfi:RollingUsdOfi;
  private fair=new Map<string,{probability:number;varianceSeconds:number;sigmaBinCents?:number;pricing?:PricingTelemetry}>();private fairAtMs?:number;
  private started=false;
  constructor(private readonly profile:MarketProfile,private readonly contracts:CanonicalContract[],private readonly ledger:Ledger,private readonly settings:PaperSettings=paperSettings('replay',{})!){
    this.sim=new MicrostructureReplay(settings.cancelLatencyMs,settings.placeLatencyMs,settings.fillModel,settings);
    this.motion=profile.strategy?new QuoteMotion(profile.strategy):undefined;
    this.usdOfi=new RollingUsdOfi(profile.strategy?.aggressorOfiWindowMs??1000);
    this.registry=new OrderRegistry(o=>ledger.order(o));this.capital=new CapitalAllocator(profile.capitalCapMicros);
    for(const v of ["kalshi","polymarket-us"] as const)this.capital.updateBalance(v,profile.capitalCapMicros/2n,profile.capitalCapMicros/2n);
    this.strategy=profile.kinds.includes("UP_DOWN")?new CrossVenueMM():new StructuralLadderQuoter();
    const target={cancelSide:async(side:Side)=>{for(const o of this.sim.open)if(o.side===side)this.sim.cancel(o.id);},cancelAll:async()=>{for(const o of this.sim.open)this.sim.cancel(o.id);}};
    this.guard=new ToxicityGuard([target],{gammaPauseSeconds:profile.gammaPauseSeconds,gammaProtectWings:profile.gammaProtectWings,strategy:profile.strategy,externalGamma:expiryPauseEnabled(profile.strategy),maxFeedAgeMs:profile.maxFeedAgeMs,halfSpread:profile.minHalfSpreadInt/10_000});
  }
  async step(e:CaptureEvent){
    const now=e.atMs;
    // Replay timer expirations on the simulated clock even if the capture has
    // no intervening feed frames; cancellation latency still applies.
    if(this.motion){
      const due=this.sim.open.filter(o=>o.cancelAt===undefined).map(o=>({id:o.id,at:(this.registry.get(o.id)?.createdMs??now)+quoteTtlMs(this.motion!.settings)})).filter(o=>o.at<now).sort((a,b)=>a.at-b.at);
      for(const o of due){this.sim.advance(Math.max(this.sim.nowMs,o.at));this.sim.cancel(o.id);const local=this.registry.get(o.id);if(local&&local.status!=='CANCEL_PENDING')this.registry.transition(o.id,'CANCEL_PENDING',this.sim.nowMs);}
    }
    // A book at the exact activation instant must win over the prior snapshot.
    if(e.kind==='book')this.sim.step(e);else this.sim.advance(now);
    if(e.kind==="disconnect"){this.guard.halt(e.reason);await Promise.resolve();return;}
    if(e.kind==="brti"){this.oracle.ingestBrti(e.tick);this.motion?.spot('brti-'+e.tick.hz,e.tick.value,now);if(e.tick.hz===5)this.guard.touch("brti",now);}
    if(e.kind==="spot"){this.oracle.ingestSpot(e.tick);this.motion?.spot(e.tick.source,(e.tick.bid+e.tick.ask)/2,now);if(this.motion&&(this.motion.settings.softQuoteTtlMs>0||postMoveEnabled(this.motion.settings)))this.motion.spot(e.tick.source+'-microprice',spotMicroprice(e.tick),now);this.guard.touch(e.tick.source,now);}
    let latestZ=0;
    if(e.kind==='spotTrade'){this.actualFlow=true;latestZ=this.tradeFlow.get(e.trade.source)!.update(now,e.trade.signedFlow);this.usdOfi.add({...e.trade,atMs:now});}
    const usdOfi=this.usdOfi.snapshot(now);this.guard.blockUsdOfi(usdOfi,this.profile.strategy?.aggressorOfiPullUsd??0,now,this.contracts.some(c=>c.kind==='RANGE'));
    if(e.kind==="spot"){if(!this.actualFlow)latestZ=this.flow.update(now,e.tick.signedFlow);else latestZ=this.tradeFlow.get(e.tick.source)!.update(now,0);}
    if(e.kind==="book"){this.books.set(marketKey(e.book.venue,e.book.marketId),e.book);this.motion?.book(e.book);this.guard.touch(e.book.venue,now);}
    const required=["brti","coinbase","kraken","kalshi","polymarket-us"];
    if(this.started)this.guard.watchdog(now,required);
    const byClose=new Map<number,CanonicalContract[]>();
    for(const c of this.contracts){if(c.windowEndMs<=now||c.windowStartMs>now)continue;const g=byClose.get(c.windowEndMs)??[];g.push(c);byClose.set(c.windowEndMs,g);}
    const fair=new Map<string,{probability:number;varianceSeconds:number;sigmaBinCents?:number;pricing?:PricingTelemetry}>();
    for(const [end,cs] of byClose){try{
      const s=this.oracle.snapshot(now,end),tau=(end-now)/1000;
      const input={...s,tau,df:this.profile.quantileDf};
      const dynamic=this.profile.strategy?.dynamicBinaryQuoting?.enabled===true;
      if(cs[0].kind==="UP_DOWN"){for(const c of cs)fair.set(c.id,digitalQuoteMark({...input,strike:Number(c.strike),tieToYes:c.tieToYes},dynamic));}
      else for(const [id,f] of structuralSurface(cs,input,this.books,now,this.profile.maxFeedAgeMs,dynamic))fair.set(id,f);
      for(const c of cs){const f=fair.get(c.id);if(f)f.pricing={sigma1s:input.sigma1s,brtiPrice:input.spot,strike:Number(c.strike),tauEff:f.varianceSeconds,modelDf:input.df};}
    }catch{if(this.started)this.guard.halt("pricing feed or window invalid");}}
    if(fair.size){this.started=true;this.fair=fair;this.fairAtMs=now;}
    for(const c of this.contracts){const f=fair.get(c.id);if(!f)continue;this.guard.inspect(now,f.probability,(c.windowEndMs-now)/1000,latestZ,e.kind==="spot"&&e.tick.depleted,c.id);}
    if(polyMaintenance(now))this.guard.halt("PolyUS maintenance");
    await Promise.resolve();
    // Market events advance the historical matching engine. Oracle updates do not manufacture trades.
    if(e.kind==="trade")this.sim.step(e);
    for(;this.fillCount<this.sim.fills.length;this.fillCount++){
      const f=this.sim.fills[this.fillCount],q=this.quotes.get(f.id);if(!q)throw new Error("unknown simulated order");
      const mark=this.fair.get(q.contract.id),fairInt=price(Math.round((mark?.probability??q.price/10000)*10000));
      const ev={venue:q.contract.venue,marketId:q.contract.marketId,orderId:f.id,fillId:f.id+":"+this.fillCount,side:q.side,price:f.price,qty:f.qty,fee:0n,atMs:f.atMs};
      this.ledger.recordFill(ev,fairInt,{contract:q.contract,fairAtMs:mark?this.fairAtMs:undefined,pricing:mark?.pricing,book:this.books.get(marketKey(q.contract.venue,q.contract.marketId)),quoteCreatedAtMs:this.registry.get(f.id)?.createdMs});this.registry.applyFill(ev);
      this.capital.fill(f.id,notional(q.side==="BID"?q.price:complement(q.price),f.qty));
      const direction=q.side==="BID"?1:-1,market=marketKey(q.contract.venue,q.contract.marketId);
      this.net.set(q.contract.id,qty((this.net.get(q.contract.id)??0)+direction*f.qty));
      this.venueNet.set(market,qty((this.venueNet.get(market)??0)+direction*f.qty));
    }
    const active=new Set(this.sim.open.map(o=>o.id));
    for(const q of this.quotes.values())if(!active.has(q.clientId)){
      const o=this.registry.get(q.clientId),terminal=this.sim.terminal(q.clientId);if(o&&o.status!=="FILLED")this.registry.transition(q.clientId,terminal?.status??'CANCELED',now);
      if(terminal){const detail={venue:q.contract.venue,market:q.contract.marketId,orderId:q.clientId,...terminal};this.ledger.record(q.contract.venue+':'+q.clientId+':paper-terminal',terminal.status==='REJECTED'?'paper_order_rejected':'paper_order_expired',terminal.atMs,detail);console.log('Paper order '+terminal.status.toLowerCase(),detail);}
      this.capital.release(q.clientId);this.quotes.delete(q.clientId);this.motion?.forget(q.clientId);
    }
    for(const c of this.contracts){const f=fair.get(c.id);if(!f)continue;const p=price(Math.round(f.probability*10000));this.ledger.mark(c.venue,c.marketId,p,now,"mark:"+marketKey(c.venue,c.marketId)+":"+now);this.ledger.markout(c.venue,c.marketId,p,now);}
    if(this.ledger.circuitBreaker(Math.max(0,now-3600_000)).length)this.guard.halt("accounting circuit breaker");
    const wanted=this.strategy.quote({now,profile:this.profile,contracts:this.contracts,books:this.books,fair,usdOfiSigned:usdOfi.signedUsd,netYes:this.net,venueYes:this.venueNet,freeRatio:new Map([["kalshi",this.capital.freeRatio("kalshi")],["polymarket-us",this.capital.freeRatio("polymarket-us")]]),halted:this.guard.isHalted}).filter(q=>!this.guard.blockedSide(q.side,now));
    const slot=(q:Quote)=>marketKey(q.contract.venue,q.contract.marketId)+":"+q.side;
    for(const q of this.quotes.values()){
      const w=wanted.find(x=>slot(x)===slot(q));
      const o=this.registry.get(q.clientId);
      if(!w||w.price!==q.price||w.qty!==this.sim.open.find(o=>o.id===q.clientId)?.remaining||o&&this.motion?.reason(o,now)){this.sim.cancel(q.clientId);if(o&&o.status!=="CANCEL_PENDING")this.registry.transition(q.clientId,"CANCEL_PENDING",now);}
    }
    for(const candidate of wanted){
      if(this.motion?.postMoveBlocked(now))continue;
      const q=this.motion?capQuote(candidate,inventoryRoom(candidate,this.net,this.venueNet,this.registry.active,this.motion.settings.maxNetPosition)):candidate;if(!q)continue;
      if([...this.quotes.values()].some(x=>slot(x)===slot(q)))continue;
      if(!this.capital.reserve(q))continue;
      try{this.registry.submit([q],now);this.registry.acknowledge(q.clientId,q.clientId,now);this.quotes.set(q.clientId,q);this.motion?.capture(q,this.contracts,now,this.profile.maxFeedAgeMs);this.sim.place({id:q.clientId,venue:q.contract.venue,marketId:q.contract.marketId,side:q.side,price:q.price,remaining:q.qty,tickSize:tickSize(q.contract,q.price),expireAt:this.settings.hardExpiryCutoff?q.contract.windowEndMs-this.profile.cutoffSeconds*1000:undefined});this.quoteCount++;}
      catch{this.capital.release(q.clientId);this.guard.halt("OMS invariant");}
    }
  }
  report(){return {mode:"paper",quotes:this.quoteCount,fills:this.fillCount,openOrders:this.sim.open.length,halted:this.guard.isHalted,pnlMicros:this.ledger.summary(),netPositions:Object.fromEntries(this.net)};}
}
async function replay(path:string,manifest:string){
  const settings=paperSettings('replay')!,profile=getProfile(process.env.PROFILE??"15m-canary",settings),contracts=loadManifest(manifest).filter(c=>profile.kinds.includes(c.kind)||profile.referenceKinds?.includes(c.kind));
  if(profile.kinds.includes("UP_DOWN")&&!matchContracts(contracts).length)throw new Error("no exact cross-venue match");
  const ledger=new Ledger(join(DATA,"paper-"+Date.now()+".db"));
  ledger.recordRunConfig(startupConfig("replay",profile,"halt",Date.now(),settings));
  ledger.record('strategy-config','strategy_config',Date.now(),{strategy:profile.strategy,paper:settings});
  try{const paper=new PaperEngine(profile,contracts,ledger,settings);let count=0,previous=0;
    const lines=createInterface({input:createReadStream(path),crlfDelay:Infinity});
    for await(const line of lines){if(!line.trim())continue;const e=JSON.parse(line) as CaptureEvent;if(!Number.isSafeInteger(e.atMs)||e.atMs<previous)throw new Error("invalid replay timestamp");previous=e.atMs;await paper.step(e);count++;}
    console.log(stringify({events:count,...paper.report()}));
  }finally{ledger.close();}
}
async function main(){
  const [command="help",first,second]=process.argv.slice(2);
  if(command==="record"||command==="soak"){await record(command==="soak");return;}
  if(command==="replay"&&first&&second){await replay(first,second);return;}
  if(command==="match"&&first){console.log(stringify(matchContracts(loadManifest(first))));return;}
  if(command==="doctor"||command==="scan"||command==="paper"||command==="live"){const {doctor,scan,runStreaming}=await import("./streaming-runtime.js");if(command==="doctor")await doctor();else if(command==='scan')await scan();else await runStreaming(command==="live");return;}
  console.log("BRTI market maker\nCommands: doctor, scan (read-only), paper (streaming), record, soak, replay <capture.jsonl> <manifest.json>, match <manifest.json>, live (explicit opt-in)\nLive execution is disabled by default.");
}
if(process.argv[1]&&import.meta.url===pathToFileURL(process.argv[1]).href)void main().catch(e=>{console.error(e instanceof Error?e.message:"runtime error");process.exitCode=1;});
