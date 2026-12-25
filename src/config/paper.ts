export type PaperFillModel = 'conservative' | 'legacy';
export interface PaperRealism {realism:'brutal'|'standard';requireTradeThrough:boolean;queueFillRatio:number}
export interface PaperSettings {
  fillModel:PaperFillModel; placeLatencyMs:number; cancelLatencyMs:number;
  trackBankroll:boolean; hardExpiryCutoff:boolean; quoteCancelLeadMs:number; polyQuoteCancelLeadMs?:number; gammaProtectWings:boolean;
  realism:PaperRealism['realism'];requireTradeThrough:boolean;queueFillRatio:number;
}
export function paperSettings(mode:'paper'|'replay'|'live',env:NodeJS.ProcessEnv=process.env):PaperSettings|undefined {
  // Simulation flags must never weaken or change live execution.
  if(mode==='live')return undefined;
  const bool=(key:string,fallback:boolean)=>{const v=env[key]??String(fallback);if(v!=='true'&&v!=='false')throw new Error(key+' must be true or false');return v==='true';};
  const ms=(key:string,fallback:number)=>{const v=env[key]??String(fallback),n=Number(v);if(!/^\d+$/.test(v)||!Number.isSafeInteger(n)||n>86_400_000)throw new Error(key+' must be a nonnegative integer in milliseconds (max 86400000)');return n;};
  const fillModel=env.PAPER_FILL_MODEL??'conservative';if(fillModel!=='conservative'&&fillModel!=='legacy')throw new Error('PAPER_FILL_MODEL must be conservative or legacy');
  const realism=env.PAPER_REALISM??(mode==='paper'?'brutal':'standard');if(realism!=='brutal'&&realism!=='standard')throw new Error('PAPER_REALISM must be brutal or standard');
  const brutal=realism==='brutal',rawRatio=env.PAPER_QUEUE_FILL_RATIO??'0.5',ratio=Number(rawRatio);
  if(brutal&&(!rawRatio.trim()||!Number.isFinite(ratio)||ratio<0||ratio>1))throw new Error('PAPER_QUEUE_FILL_RATIO must be in [0,1]');
  return {realism,requireTradeThrough:brutal&&bool('PAPER_REQUIRE_TRADE_THROUGH',true),queueFillRatio:brutal?ratio:1,
    fillModel:brutal?'conservative':fillModel,placeLatencyMs:brutal?ms('PAPER_LATENCY_MS',350):ms('PAPER_PLACE_LATENCY_MS',50),cancelLatencyMs:brutal?ms('PAPER_LATENCY_MS',350):ms('PAPER_CANCEL_LATENCY_MS',75),
    // Historical captures do not contain authoritative settlements.
    trackBankroll:mode==='paper'&&bool('PAPER_TRACK_BANKROLL',true),hardExpiryCutoff:bool('PAPER_HARD_EXPIRY_CUTOFF',false),
    quoteCancelLeadMs:ms('QUOTE_CANCEL_LEAD_MS',0),polyQuoteCancelLeadMs:ms('POLY_QUOTE_CANCEL_LEAD_MS',ms('QUOTE_CANCEL_LEAD_MS',0)),gammaProtectWings:bool('GAMMA_PROTECT_WINGS',false)};
}
