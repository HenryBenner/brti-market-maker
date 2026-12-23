import {complement,notional,price,qty,type PriceInt,type QtyInt} from '../core/fixed-point.js';
import {assertNonCrossing,type CanonicalContract,type FillEvent,type OrderState,type Quote,type Side,type Venue} from '../core/types.js';
import type {Ledger} from '../accounting/ledger.js';
import {CapitalAllocator} from '../risk/capital-allocator.js';
import {marketKey} from '../strategy/interface.js';
import {OrderRegistry} from './order-registry.js';
import type {AccountSnapshot,OrderObservation} from '../venues/account.js';

export interface LiveTransport {
  place(q:Quote):Promise<string>;
  cancel(venue:Venue,id:string,market:string):Promise<unknown>;
  inspect(venue:Venue,id:string):Promise<OrderObservation>;
  emergency():Promise<unknown>;
  accounts():Promise<AccountSnapshot[]>;
}
const isTerminal=(o:OrderState)=>['FILLED','CANCELED','REJECTED','EXPIRED'].includes(o.status);
const slot=(q:Quote)=>marketKey(q.contract.venue,q.contract.marketId)+':'+q.side;
/** Dedicated-account OMS. Private executions are the only source of fill quantity/fee; REST confirms order state. */
export class LiveManager{
  readonly registry:OrderRegistry;readonly capital:CapitalAllocator;
  readonly net=new Map<string,QtyInt>();readonly venueNet=new Map<string,QtyInt>();
  private readonly known=new Map<string,CanonicalContract>();
  private readonly committed=new Map<string,bigint>();
  private readonly fair=new Map<string,PriceInt>();
  private readonly bufferedFills=new Map<string,FillEvent[]>();private readonly ahead=new Map<string,{obs:OrderObservation;since:number}>();
  private readonly unknownObs=new Map<string,OrderObservation>();private readonly placing=new Set<Venue>();private readonly cancelling=new Map<string,Promise<unknown>>();
  private readonly seen=new Set<string>();private readonly initial=new Map<Venue,bigint>();private readonly settled=new Set<string>();
  private failure?:string;private busy=false;private armed=false;private lastDiscrepancy=0n;private cancellation?:Promise<unknown>;
  constructor(readonly transport:LiveTransport,readonly ledger:Ledger,cap:bigint,private readonly clock=Date.now,private readonly report:(s:string)=>void=console.error){this.registry=new OrderRegistry(o=>ledger.order(o));this.capital=new CapitalAllocator(cap,true,cap/2n);}
  get halted(){return !!this.failure;}
  get reason(){return this.failure;}
  get submitting(){return this.busy||this.placing.size>0;}
  get contracts(){return [...this.known.values()];}
  track(contracts:readonly CanonicalContract[]){for(const c of contracts){const k=marketKey(c.venue,c.marketId),prior=this.known.get(k);if(prior&&prior.id!==c.id){this.halt('contract identity changed');return;}this.known.set(k,c);}}
  setFair(venue:Venue,market:string,v:PriceInt,now:number){const k=marketKey(venue,market);this.fair.set(k,v);this.ledger.mark(venue,market,v,now,'live-mark:'+k+':'+now);this.ledger.markout(venue,market,v,now);}
  bootstrap(accounts:AccountSnapshot[]){
    if(this.armed||accounts.length!==2||new Set(accounts.map(x=>x.venue)).size!==2||accounts.some(a=>a.orders.length||a.positions.some(p=>p.netYes!==0))||this.ledger.positions().some(p=>p.net!==0))throw new Error('live startup requires flat dedicated venue accounts and no open orders');
    for(const a of accounts){this.capital.updateBalance(a.venue,a.total,a.free);this.initial.set(a.venue,a.total);}this.armed=true;
  }
  private now(){return this.clock();}
  private key(venue:Venue,id:string){return venue+':'+id;}
  onFill(f:FillEvent){
    const seen=this.key(f.venue,f.fillId);if(this.seen.has(seen))return;
    try{
      const o=this.registry.byExchange(f.venue,f.orderId);
      if(!o){if(!this.placing.has(f.venue))throw new Error('unknown private execution');const k=this.key(f.venue,f.orderId),xs=this.bufferedFills.get(k)??[];if(xs.length>=100)throw new Error('private execution buffer overflow');xs.push(f);this.bufferedFills.set(k,xs);return;}
      if(isTerminal(o)&&o.status!=='FILLED')throw new Error('execution arrived after terminal confirmation');
      if(!this.registry.applyFill(f))return;
      const market=marketKey(f.venue,f.marketId),fair=this.fair.get(market)??o.price;
      if(!this.ledger.recordFill(f,fair))throw new Error('ledger/OMS duplicate mismatch');
      const amount=notional(o.side==='BID'?o.price:complement(o.price),f.qty);this.capital.fill(o.clientId,amount);
      this.committed.set(market,(this.committed.get(market)??0n)+amount);
      const d=f.side==='BID'?f.qty:-f.qty;this.net.set(o.contract.id,qty((this.net.get(o.contract.id)??0)+d));this.venueNet.set(market,qty((this.venueNet.get(market)??0)+d));this.seen.add(seen);
      if((o.side==='BID'&&f.price>o.price)||(o.side==='ASK'&&f.price<o.price)||f.maker===false)this.halt('unexpected non-maker or adverse execution');
      const k=this.key(f.venue,f.orderId),pending=this.ahead.get(k);if(pending)this.onOrder(pending.obs);
    }catch(e){this.halt(e instanceof Error?e.message:'fill reconciliation failed');}
  }
  onOrder(obs:OrderObservation){
    try{
      let o=this.registry.byExchange(obs.venue,obs.id);
      if(!o&&obs.clientId){const local=this.registry.get(obs.clientId);if(local&&local.contract.venue===obs.venue&&local.contract.marketId===obs.marketId){this.registry.acknowledge(local.clientId,obs.id,this.now());o=this.registry.get(local.clientId);}}
      const k=this.key(obs.venue,obs.id);
      if(!o){if(this.placing.has(obs.venue)){if(this.unknownObs.size>100)throw new Error('private order buffer overflow');this.unknownObs.set(k,obs);return;}throw new Error('unexpected private order');}
      if(obs.marketId!==o.contract.marketId||obs.filled<0||obs.remaining<0||obs.filled>o.qty||obs.filled+obs.remaining>o.qty)throw new Error('order observation mismatch');
      if(obs.filled<o.filled)return; // earlier snapshot received after execution
      if(obs.filled>o.filled){const earlier=this.ahead.get(k);if(!earlier||obs.filled>=earlier.obs.filled)this.ahead.set(k,{obs,since:earlier?.since??this.now()});return;}
      this.ahead.delete(k);
      if(isTerminal(o))return;
      if(obs.status==='FILLED'&&o.filled!==o.qty)throw new Error('filled order lacks executions');
      const terminal=['FILLED','CANCELED','REJECTED','EXPIRED'].includes(obs.status);
      if(!terminal&&obs.status!=='PENDING'&&obs.remaining!==o.remaining)throw new Error('unexpected venue size change');
      if(terminal){this.registry.transition(o.clientId,obs.status,this.now());this.capital.release(o.clientId);return;}
      if(o.status==='CANCEL_PENDING'||obs.status==='PENDING'||(o.status==='PARTIAL'&&obs.status==='RESTING'))return;
      this.registry.transition(o.clientId,obs.status,this.now());
    }catch(e){this.halt(e instanceof Error?e.message:'order reconciliation failed');}
  }
  private async place(q:Quote){
    if(this.halted||!this.armed||!this.capital.reserve(q))return;
    try{this.registry.submit([q],this.now());}catch(e){this.capital.release(q.clientId);throw e;}
    const venue=q.contract.venue;this.placing.add(venue);
    try{
      const id=await this.transport.place(q);if(!id)throw new Error('missing accepted order ID');this.registry.acknowledge(q.clientId,id,this.now());
      const k=this.key(venue,id),fills=this.bufferedFills.get(k)??[];this.bufferedFills.delete(k);for(const f of fills)this.onFill(f);
      const obs=this.unknownObs.get(k);this.unknownObs.delete(k);if(obs)this.onOrder(obs);
      if([...this.bufferedFills.keys(),...this.unknownObs.keys()].some(x=>x.startsWith(venue+':')))this.halt('unmatched exchange events during submission');
      if(this.halted){const o=this.registry.get(q.clientId)!;if(!isTerminal(o))await this.cancel(o);}
    }catch{this.halt('ambiguous order placement: no automatic retry');}finally{this.placing.delete(venue);}
  }
  private cancel(o:OrderState):Promise<unknown>{
    const existing=this.cancelling.get(o.clientId);if(existing)return existing;
    const current=this.registry.get(o.clientId);if(!current||isTerminal(current)||!current.venueOrderId)return Promise.resolve();
    if(current.status!=='CANCEL_PENDING')this.registry.transition(current.clientId,'CANCEL_PENDING',this.now());
    const task=(async()=>{try{await this.transport.cancel(current.contract.venue,current.venueOrderId!,current.contract.marketId);}catch{this.report('Cancel acknowledgement failed; checking authoritative state');}
      try{this.onOrder(await this.transport.inspect(current.contract.venue,current.venueOrderId!));}catch{this.halt('unable to verify cancellation');}
    })().finally(()=>this.cancelling.delete(o.clientId));this.cancelling.set(o.clientId,task);return task;
  }
  async cancelAll(reason='quote pause'){this.report(reason);await Promise.allSettled(this.registry.active.map(o=>this.cancel(o)));}
  async cancelSide(side:Side,reason='toxic flow'){await Promise.allSettled(this.registry.active.filter(o=>o.side===side).map(o=>this.cancel(o)));this.report(reason);}
  halt(reason:string){
    if(this.failure)return;this.failure=reason;this.ledger.record('halt:'+this.now(),'halt',this.now(),{reason});this.report('HALTED: '+reason);
    this.cancellation=Promise.allSettled([this.cancelAll('emergency cancellation'),this.transport.emergency()]).then(results=>{if(results.some(r=>r.status==='rejected'))this.report('Emergency cancellation unconfirmed; check exchange manually');});
  }
  async waitEmergency(){await this.cancellation;}
  async quote(wanted:readonly Quote[],ready:(q?:Quote)=>boolean){
    if(this.busy)return;this.busy=true;
    try{
      assertNonCrossing(wanted);const bySlot=new Map(wanted.map(q=>[slot(q),q]));if(bySlot.size!==wanted.length)throw new Error('duplicate quote slot');
      for(const o of this.registry.active){const w=bySlot.get(slot(o));if(!w||w.price!==o.price||w.qty!==o.remaining||this.halted||!ready())await this.cancel(o);}
      for(const q of wanted){if(this.halted||!ready()||this.now()>=q.contract.windowEndMs-15000)break;if(!ready(q)||this.registry.active.some(o=>slot(o)===slot(q)))continue;await this.place(q);}
    }catch(e){this.halt(e instanceof Error?e.message:'quote invariant failed');}finally{this.busy=false;}
  }
  async reconcile(resolveSettlement?:(c:CanonicalContract)=>Promise<boolean|undefined>){
    if(!this.armed)return;
    try{
      for(const o of this.registry.active){if(o.venueOrderId&&(o.status==='PENDING'||o.status==='CANCEL_PENDING'||this.ahead.has(this.key(o.contract.venue,o.venueOrderId))))this.onOrder(await this.transport.inspect(o.contract.venue,o.venueOrderId));}
      if([...this.ahead.values()].some(a=>this.now()-a.since>3000))throw new Error('missing private fills');
      const before=this.registry.all.reduce((n,o)=>n+o.filled,0),accounts=await this.transport.accounts(),after=this.registry.all.reduce((n,o)=>n+o.filled,0);
      for(const a of accounts){
        this.capital.updateBalance(a.venue,a.total,a.free);
        for(const obs of a.orders){if(!this.registry.byExchange(a.venue,obs.id)&&!this.placing.has(a.venue)){if(this.halted&&this.known.has(marketKey(a.venue,obs.marketId)))await this.transport.cancel(a.venue,obs.id,obs.marketId);else throw new Error('external or ambiguous resting order');}else this.onOrder(obs);}
        for(const o of this.registry.active.filter(o=>o.contract.venue===a.venue&&o.venueOrderId&&o.status!=='PENDING'&&!a.orders.some(x=>x.id===o.venueOrderId)))this.onOrder(await this.transport.inspect(a.venue,o.venueOrderId!));
        if(before!==after||this.placing.has(a.venue))continue;
        if(resolveSettlement)for(const c of this.contracts.filter(c=>c.venue===a.venue&&c.windowEndMs<=this.now()&&this.hasExposure(c))){
          if(!a.positions.some(p=>p.marketId===c.marketId&&p.netYes!==0)){const outcome=await resolveSettlement(c);if(outcome!==undefined)this.settle(c,outcome);}
        }
        for(const p of a.positions){const key=marketKey(a.venue,p.marketId),expected=this.venueNet.get(key)??0;if(p.netYes!==expected)throw new Error('position discrepancy');}
        for(const [key,net] of this.venueNet)if(key.startsWith(a.venue+':')&&net!==0&&!a.positions.some(p=>marketKey(a.venue,p.marketId)===key))throw new Error('account position missing');
      }
      if(this.registry.active.length===0&&this.ledger.positions().every(p=>p.net===0)){
        const actual=accounts.reduce((v,a)=>v+a.total-(this.initial.get(a.venue)??a.total),0n),s=this.ledger.summary(),delta=actual-s.spread_pnl-s.inventory_pnl-s.fees_pnl;
        this.ledger.addPnl('equity:'+this.now(),this.now(),'unexplained_pnl',delta-this.lastDiscrepancy);this.lastDiscrepancy=delta;
      }
      if(this.ledger.circuitBreaker(Math.max(0,this.now()-3600000)).length)throw new Error('accounting circuit breaker');
    }catch(e){this.halt(e instanceof Error?e.message:'account reconciliation failed');}
  }
  settle(c:CanonicalContract,yes:boolean){
    const key=marketKey(c.venue,c.marketId);if(this.settled.has(key)||this.registry.active.some(o=>marketKey(o.contract.venue,o.contract.marketId)===key))return;
    const net=this.venueNet.get(key)??0;this.ledger.settle(c.venue,c.marketId,yes,this.now());this.venueNet.set(key,qty(0));this.net.set(c.id,qty((this.net.get(c.id)??0)-net));
    this.capital.settle(c.venue,c.eventId,this.committed.get(key)??0n);this.committed.delete(key);this.settled.add(key);
  }
  hasExposure(c:CanonicalContract){return !this.settled.has(marketKey(c.venue,c.marketId))&&this.committed.has(marketKey(c.venue,c.marketId));}
}
