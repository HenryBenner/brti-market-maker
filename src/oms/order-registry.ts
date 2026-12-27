import {qty} from "../core/fixed-point.js";
import {assertNonCrossing,type Quote,type OrderState,type OrderStatus,type FillEvent,type Venue} from "../core/types.js";
const terminal=new Set<OrderStatus>(["FILLED","CANCELED","REJECTED","EXPIRED"]);
const valid:Record<OrderStatus,readonly OrderStatus[]>={PENDING:["RESTING","PARTIAL","FILLED","CANCEL_PENDING","CANCELED","REJECTED","EXPIRED"],RESTING:["PARTIAL","FILLED","CANCEL_PENDING","CANCELED","EXPIRED"],PARTIAL:["PARTIAL","FILLED","CANCEL_PENDING","CANCELED","EXPIRED"],CANCEL_PENDING:["RESTING","PARTIAL","FILLED","CANCELED","EXPIRED","REJECTED"],FILLED:[],CANCELED:[],REJECTED:[],EXPIRED:[]};
export class OrderRegistry{
  private orders=new Map<string,OrderState>();private byVenue=new Map<string,string>();private seenFills=new Set<string>();
  constructor(private readonly persist:(state:OrderState)=>void=()=>{}){}
  private save(o:OrderState){this.persist({...o});this.orders.set(o.clientId,o);}
  get active(){return [...this.orders.values()].filter(o=>!terminal.has(o.status)).map(o=>({...o}));}
  get all(){return [...this.orders.values()].map(o=>({...o}));}
  byExchange(venue:Venue,id:string){const client=this.byVenue.get(venue+":"+id);return client?this.get(client):undefined;}
  get(id:string){const x=this.orders.get(id);return x?{...x}:undefined;}
  submit(quotes:readonly Quote[],now:number){
    assertNonCrossing([...this.active,...quotes]);for(const q of quotes)if(this.orders.has(q.clientId))throw new Error("duplicate order");
    for(const q of quotes)this.save({...q,status:"PENDING",filled:qty(0),remaining:q.qty,createdMs:now,updatedMs:now});
  }
  /** An HTTP accepted ID maps the order, but never marks it resting. */
  acknowledge(id:string,venueOrderId:string,now:number){
    const o=this.orders.get(id);if(!o)throw new Error("unknown client order");const key=o.contract.venue+":"+venueOrderId;
    if(o.venueOrderId&&o.venueOrderId!==venueOrderId||this.byVenue.has(key)&&this.byVenue.get(key)!==id)throw new Error("order ID conflict");
    const next={...o,venueOrderId,updatedMs:Math.max(o.updatedMs,now)};this.save(next);this.byVenue.set(key,id);
  }
  transition(id:string,status:OrderStatus,now:number){
    const o=this.orders.get(id);if(!o)throw new Error("unknown order");if(o.status===status)return;
    if(now<o.updatedMs||!valid[o.status].includes(status))throw new Error("invalid order transition "+o.status+" -> "+status);
    this.save({...o,status,updatedMs:now,remaining:status==="FILLED"?qty(0):o.remaining});
  }
  reduce(id:string,remaining:OrderState["remaining"],now:number){const o=this.orders.get(id);if(!o||terminal.has(o.status)||remaining<0||remaining===0&&o.filled===0||remaining>=o.remaining)throw new Error("invalid authoritative reduction");this.save({...o,qty:qty(o.filled+remaining),remaining,updatedMs:Math.max(now,o.updatedMs)});}
  applyFill(f:FillEvent):boolean{
    const key=f.venue+":"+f.fillId;if(this.seenFills.has(key))return false;
    const id=this.byVenue.get(f.venue+":"+f.orderId);const o=id?this.orders.get(id):undefined;
    if(!o||f.side!==o.side||f.marketId!==o.contract.marketId||f.qty<=0||f.qty>o.remaining||o.status==="REJECTED"||o.status==="FILLED")throw new Error("unreconciled fill");
    const remaining=qty(o.remaining-f.qty),filled=qty(o.filled+f.qty);
    const status=remaining===0?"FILLED":terminal.has(o.status)?o.status:o.status==="CANCEL_PENDING"?"CANCEL_PENDING":"PARTIAL";
    this.save({...o,filled,remaining,status,updatedMs:Math.max(o.updatedMs,f.localRecvTsMs??f.atMs)});this.seenFills.add(key);return true;
  }
  netOpen(venue:Venue,marketId:string){return qty(this.active.filter(o=>o.contract.venue===venue&&o.contract.marketId===marketId).reduce((sum,o)=>sum+(o.side==="BID"?o.remaining:-o.remaining),0));}
}
