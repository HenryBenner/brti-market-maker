import {PolyAuth} from "../venues/polymarket-us/auth.js";
import {openPolyMarketStream} from "../venues/polymarket-us/market-stream.js";

// Read-only diagnostic. Uses the same parser and subscription as paper/live,
// without constructing any order transport or accessing account data.
const slugs=[...new Set((process.argv.slice(2).join(",")||process.env.POLYMARKET_MARKET_SLUGS||"").split(",").map(s=>s.trim()).filter(Boolean))];
if(!slugs.length)throw new Error("Provide active market slugs as arguments or set POLYMARKET_MARKET_SLUGS");
const auth=new PolyAuth(process.env.POLYMARKET_KEY_ID??"",process.env.POLYMARKET_SECRET_KEY??"");
const counts=new Map(slugs.map(slug=>[slug,{books:0,trades:0}]));
let ws:WebSocket,finished=false,opened=false;
let timer:ReturnType<typeof setTimeout>;
function finish(reason:string){
  if(finished)return;finished=true;clearTimeout(timer);
  console.log(JSON.stringify({mode:"read-only",reason,opened,markets:Object.fromEntries(counts),ordersSubmitted:0}));
  if(reason!=="15s sample complete"||[...counts.values()].some(c=>c.books===0))process.exitCode=1;
  ws?.close();
}
timer=setTimeout(()=>finish("connection timeout"),10_000);
ws=openPolyMarketStream(auth,slugs,(_frame,event)=>{
  const c=counts.get(event.kind==="book"?event.book.marketId:event.marketId)!;
  if(event.kind==="book")c.books++;else c.trades++;
},finish,()=>{
  opened=true;clearTimeout(timer);
  timer=setTimeout(()=>finish("15s sample complete"),15_000);
});
