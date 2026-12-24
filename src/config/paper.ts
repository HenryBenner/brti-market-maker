export type PaperFillModel = 'conservative' | 'legacy';
export interface PaperSettings {
  fillModel:PaperFillModel; placeLatencyMs:number; cancelLatencyMs:number;
  trackBankroll:boolean; hardExpiryCutoff:boolean; quoteCancelLeadMs:number; polyQuoteCancelLeadMs?:number; gammaProtectWings:boolean;
}
export function paperSettings(mode:'paper'|'replay'|'live',env:NodeJS.ProcessEnv=process.env):PaperSettings|undefined {
  // Simulation flags must never weaken or change live execution.
  if(mode==='live')return undefined;
  const bool=(key:string,fallback:boolean)=>{const v=env[key]??String(fallback);if(v!=='true'&&v!=='false')throw new Error(key+' must be true or false');return v==='true';};
  const ms=(key:string,fallback:number)=>{const v=env[key]??String(fallback),n=Number(v);if(!/^\d+$/.test(v)||!Number.isSafeInteger(n)||n>86_400_000)throw new Error(key+' must be a nonnegative integer in milliseconds (max 86400000)');return n;};
  const fillModel=env.PAPER_FILL_MODEL??'conservative';if(fillModel!=='conservative'&&fillModel!=='legacy')throw new Error('PAPER_FILL_MODEL must be conservative or legacy');
  return {fillModel,placeLatencyMs:ms('PAPER_PLACE_LATENCY_MS',50),cancelLatencyMs:ms('PAPER_CANCEL_LATENCY_MS',75),
    // Historical captures do not contain authoritative settlements.
    trackBankroll:mode==='paper'&&bool('PAPER_TRACK_BANKROLL',true),hardExpiryCutoff:bool('PAPER_HARD_EXPIRY_CUTOFF',false),
    quoteCancelLeadMs:ms('QUOTE_CANCEL_LEAD_MS',0),polyQuoteCancelLeadMs:ms('POLY_QUOTE_CANCEL_LEAD_MS',ms('QUOTE_CANCEL_LEAD_MS',0)),gammaProtectWings:bool('GAMMA_PROTECT_WINGS',false)};
}
