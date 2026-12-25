import {qty} from '../core/fixed-point.js';
import type {FillEvent,Quote,Venue} from '../core/types.js';
import type {LiveManager,LiveTransport} from '../oms/live-manager.js';
import type {AccountSnapshot,OrderObservation} from '../venues/account.js';
import {MicrostructureReplay,type ReplayEvent} from './microstructure-replay.js';
import {paperSettings,type PaperSettings} from '../config/paper.js';
import {log} from '../core/logger.js';
import {tickSize} from '../risk/quote-controls.js';
interface SimOrder {quote:Quote;filled:number;cancelled:boolean}
/** No exchange client or write endpoints are available to this transport. */
export class PaperTransport implements LiveTransport{
  readonly sim:MicrostructureReplay;readonly paperTrackBankroll:boolean;readonly paperQuoteCancelLeadMs:number;private readonly orders=new Map<string,SimOrder>();private index=0;
  manager?:LiveManager;
  constructor(private readonly cap:bigint,private readonly makerFee:(q:Quote,size:FillEvent['qty'])=>bigint=()=>0n,private readonly settings:PaperSettings=paperSettings('paper',{})!,private readonly cutoffSeconds=15){this.sim=new MicrostructureReplay(settings.cancelLatencyMs,settings.placeLatencyMs,settings.fillModel,settings);this.paperTrackBankroll=settings.trackBankroll;this.paperQuoteCancelLeadMs=settings.quoteCancelLeadMs;}
  async place(q:Quote){if(this.orders.has(q.clientId))throw new Error('duplicate paper order');this.orders.set(q.clientId,{quote:q,filled:0,cancelled:false});this.sim.place({id:q.clientId,venue:q.contract.venue,marketId:q.contract.marketId,side:q.side,price:q.price,remaining:q.qty,tickSize:tickSize(q.contract,q.price),expireAt:this.settings.hardExpiryCutoff?q.contract.windowEndMs-this.cutoffSeconds*1000:undefined});return q.clientId;}
  async cancel(_venue:Venue,id:string,_market:string){this.sim.cancel(id);}
  async inspect(venue:Venue,id:string){return this.observe(venue,id);}
  private observe(venue:Venue,id:string):OrderObservation{
    const o=this.orders.get(id);if(!o||o.quote.contract.venue!==venue)throw new Error('unknown paper order');const active=this.sim.open.find(x=>x.id===id);
    return {venue,id,marketId:o.quote.contract.marketId,clientId:o.quote.clientId,filled:qty(o.filled),remaining:active?.remaining??qty(0),status:active?(active.queueAhead<0?'PENDING':o.filled?'PARTIAL':'RESTING'):o.filled===o.quote.qty?'FILLED':this.sim.terminal(id)?.status??'CANCELED'};
  }
  async emergency(){for(const o of this.sim.open)this.sim.cancel(o.id);}
  async accounts():Promise<AccountSnapshot[]>{return (['kalshi','polymarket-us'] as const).map(venue=>{const bankroll=this.manager?.capital.paperBankroll(venue)??this.cap/2n;return {venue,free:bankroll,total:bankroll,positions:[],orders:[]};});}
  step(event:ReplayEvent|{kind:'clock';atMs:number}){
    if(event.kind==='clock')this.sim.advance(event.atMs);else this.sim.step(event);
    for(;this.index<this.sim.fills.length;this.index++){
      const f=this.sim.fills[this.index],o=this.orders.get(f.id)!;o.filled+=f.qty;this.manager?.onFill({venue:o.quote.contract.venue,marketId:o.quote.contract.marketId,orderId:f.id,fillId:f.id+':'+this.index,side:o.quote.side,price:f.price,qty:f.qty,fee:this.makerFee(o.quote,f.qty),atMs:f.atMs,maker:true});
    }
    for(const o of this.orders.values()){if(o.cancelled)continue;const obs=this.observe(o.quote.contract.venue,o.quote.clientId);if(['CANCELED','FILLED','REJECTED','EXPIRED'].includes(obs.status)){
      o.cancelled=true;const terminal=this.sim.terminal(o.quote.clientId);if(terminal){const detail={venue:obs.venue,market:obs.marketId,orderId:obs.id,...terminal};this.manager?.ledger.record(obs.venue+':'+obs.id+':paper-terminal',terminal.status==='REJECTED'?'paper_order_rejected':'paper_order_expired',terminal.atMs,detail);log('Paper order '+terminal.status.toLowerCase(),detail);}}
      this.manager?.onOrder(obs);}
  }
}
