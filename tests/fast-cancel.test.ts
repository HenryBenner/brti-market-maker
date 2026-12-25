import {test} from 'node:test';
import assert from 'node:assert/strict';
import {Ledger} from '../src/accounting/ledger.js';
import {LiveManager,type LiveTransport} from '../src/oms/live-manager.js';
import {TokenBucket,rateLimited} from '../src/venues/common.js';
import {strategySettings} from '../src/config/strategy.js';
import {qty,price} from '../src/core/fixed-point.js';
import type {BookSnapshot,Venue} from '../src/core/types.js';
import {contract,quote} from './helpers.js';
import {actionTrigger,withActionTrigger} from '../src/core/action-latency.js';

const cap=500_000_000n,flat=(['kalshi','polymarket-us'] as const).map(venue=>({venue,total:cap/2n,free:cap/2n,positions:[],orders:[]}));
test('urgent REST dispatch uses reserve synchronously ahead of queued normal writes',async()=>{
  const bucket=new TokenBucket(500,10,2);await bucket.take(8);let normalSent=false,cancelSent=false;
  const normal=rateLimited(bucket,8,false,false,async()=>{normalSent=true;});
  const cancel=rateLimited(bucket,2,true,false,async()=>{cancelSent=true;});
  assert(cancelSent);assert(!normalSent);await Promise.all([normal,cancel]);assert(normalSent);
});
for(const venue of ['kalshi','polymarket-us'] as const)test(venue+' book motion sends cancel synchronously and locks its slot until private confirmation',async()=>{
  const l=new Ledger(':memory:'),c=contract(venue),q=quote(venue,{contract:c,qty:qty(100),price:price(4900)});let now=1000,places=0,sends=0,release!:()=>void;
  const bucket=new TokenBucket(100,10,2),t:LiveTransport={place:async()=>{places++;return 'oid'+places;},cancel:()=>rateLimited(bucket,2,true,false,()=>{sends++;return new Promise<void>(r=>{release=r;});}),deferCancelConfirmation:true,inspect:async()=>{throw Error('unexpected inspect');},emergency:async()=>{},accounts:async()=>flat};
  const m=new LiveManager(t,l,cap,()=>now,()=>{});m.configureQuoteControls(strategySettings({}),1500);m.bootstrap(flat);m.track([c]);
  const book=(mid:number):BookSnapshot=>({venue,marketId:c.marketId,atMs:now,bids:[{price:price(mid-200),qty:qty(100)}],asks:[{price:price(mid+200),qty:qty(100)}]});
  m.setBook(book(5000));await m.quote([q],()=>true);m.onOrder({venue,id:'oid1',marketId:c.marketId,status:'RESTING',filled:qty(0),remaining:q.qty});
  await m.quote([{...q,clientId:'same',qty:qty(200)}],()=>true);assert.equal(sends,0);assert.equal(places,1);
  now=1050;m.setBook(book(4900));const cancellation=m.cancelStaleQuotes(now);assert.equal(sends,1);assert.equal(m.registry.get(q.clientId)!.status,'CANCEL_PENDING');
  const pending=m.quote([{...q,clientId:'replacement',price:price(4800)}],()=>true);assert.equal(places,1);release();await Promise.all([pending,cancellation]);assert.equal(places,1);
  m.onOrder({venue,id:'oid1',marketId:c.marketId,status:'CANCELED',filled:qty(0),remaining:qty(0)});await m.quote([{...q,clientId:'next',price:price(4800)}],()=>true);assert.equal(places,2);assert(!m.halted);l.close();
});

test('late create acknowledgment cancels using the original adverse WS receipt timestamp',async()=>{
  const l=new Ledger(':memory:'),c=contract('kalshi'),q=quote('kalshi',{contract:c,qty:qty(100),price:price(4900)});let now=1000,sent=0,ack!:(id:string)=>void,captured:ReturnType<typeof actionTrigger>;
  const transport:LiveTransport={place:()=>new Promise<string>(r=>{ack=r;}),cancel:async()=>{sent++;captured=actionTrigger();},deferCancelConfirmation:true,inspect:async()=>{throw Error('unexpected inspect');},emergency:async()=>{},accounts:async()=>flat};
  const m=new LiveManager(transport,l,cap,()=>now,()=>{});m.configureQuoteControls(strategySettings({}),1500);m.bootstrap(flat);m.track([c]);
  const book=(mid:number):BookSnapshot=>({venue:c.venue,marketId:c.marketId,atMs:now,bids:[{price:price(mid-200),qty:qty(100)}],asks:[{price:price(mid+200),qty:qty(100)}]});
  m.setBook(book(5000));const placement=withActionTrigger({source:'quote_tick:brti',t_ws_recv:1000},()=>m.quote([q],()=>true));
  assert(ack);now=1050;m.setBook(book(4900));await withActionTrigger({source:'kalshi_market',t_ws_recv:1049.8},()=>m.cancelStaleQuotes(now));assert.equal(sent,0);
  ack('oid');await placement;assert.equal(sent,1);assert.equal(captured?.source,'kalshi_market');assert.equal(captured?.t_ws_recv,1049.8);assert.equal(m.registry.get(q.clientId)!.status,'CANCEL_PENDING');assert(!m.halted);l.close();
});
