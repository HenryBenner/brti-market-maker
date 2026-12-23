import {qty} from '../core/fixed-point.js';
import type {FillEvent,Quote,Venue} from '../core/types.js';
import type {LiveManager,LiveTransport} from '../oms/live-manager.js';
import type {AccountSnapshot,OrderObservation} from '../venues/account.js';
import {MicrostructureReplay,type ReplayEvent} from './microstructure-replay.js';
interface SimOrder {quote:Quote;filled:number;cancelled:boolean}
/** No exchange client or write endpoints are available to this transport. */
export class PaperTransport implements LiveTransport{
  readonly sim=new MicrostructureReplay();private readonly orders=new Map<string,SimOrder>();private index=0;
  manager?:LiveManager;
  constructor(private readonly cap:bigint,private readonly makerFee:(q:Quote,size:FillEvent['qty'])=>bigint=()=>0n){}
  async place(q:Quote){if(this.orders.has(q.clientId))throw new Error('duplicate paper order');this.orders.set(q.clientId,{quote:q,filled:0,cancelled:false});this.sim.place({id:q.clientId,venue:q.contract.venue,marketId:q.contract.marketId,side:q.side,price:q.price,remaining:q.qty});return q.clientId;}
  async cancel(_venue:Venue,id:string,_market:string){this.sim.cancel(id);}
  async inspect(venue:Venue,id:string){return this.observe(venue,id);}
  private observe(venue:Venue,id:string):OrderObservation{
    const o=this.orders.get(id);if(!o||o.quote.contract.venue!==venue)throw new Error('unknown paper order');const active=this.sim.open.find(x=>x.id===id);
    return {venue,id,marketId:o.quote.contract.marketId,clientId:o.quote.clientId,filled:qty(o.filled),remaining:active?.remaining??qty(0),status:active?(active.queueAhead<0?'PENDING':o.filled?'PARTIAL':'RESTING'):o.filled===o.quote.qty?'FILLED':'CANCELED'};
  }
  async emergency(){for(const o of this.sim.open)this.sim.cancel(o.id);}
  async accounts():Promise<AccountSnapshot[]>{return (['kalshi','polymarket-us'] as const).map(venue=>({venue,free:this.cap/2n,total:this.cap/2n,positions:[],orders:[]}));}
  step(event:ReplayEvent|{kind:'clock';atMs:number}){
    if(event.kind==='clock')this.sim.advance(event.atMs);else this.sim.step(event);
    for(;this.index<this.sim.fills.length;this.index++){
      const f=this.sim.fills[this.index],o=this.orders.get(f.id)!;o.filled+=f.qty;this.manager?.onFill({venue:o.quote.contract.venue,marketId:o.quote.contract.marketId,orderId:f.id,fillId:f.id+':'+this.index,side:o.quote.side,price:f.price,qty:f.qty,fee:this.makerFee(o.quote,f.qty),atMs:f.atMs});
    }
    for(const o of this.orders.values()){if(o.cancelled)continue;const obs=this.observe(o.quote.contract.venue,o.quote.clientId);if(['CANCELED','FILLED'].includes(obs.status))o.cancelled=true;this.manager?.onOrder(obs);}
  }
}
