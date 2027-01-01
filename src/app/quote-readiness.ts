import {DISCOVERY_STALE_MS,ACCOUNT_SYNC_STALE_MS} from './rest-refresh-watchdog.js';
/** Runtime-only readiness gates. Pricing and market book freshness are checked by QuotePlanner. */
export interface RuntimeQuoteState{
  stopping:boolean;managerHalted:boolean;haltReason?:string;guardHalted:boolean;
  adverseSelectionCooldownUntil?:number;
  kalshiGroupBlockedUntil?:number;
  ambiguousCreatePending?:boolean;
  marketFailure:boolean;marketFailureReason?:string;marketSequenceRecovery?:boolean;feedFailure:boolean;feedFailureReason?:string;
  privateReady:boolean;polyPrivateRecovery?:boolean;kalshiPrivateRecovery?:boolean;live:boolean;discoveryAgeMs:number;accountAgeMs:number;maintenance:boolean;kalshiMaintenance?:boolean;maintenanceRecovery?:boolean;kalshiStatusUnknown?:boolean;
}
export function runtimeQuoteBlocks(s:RuntimeQuoteState):string[]{
  const reasons:string[]=[];
  if(s.stopping)reasons.push('operator shutdown');
  if(s.managerHalted)reasons.push('manager halted: '+(s.haltReason??'unknown reason'));
  if(s.adverseSelectionCooldownUntil!==undefined)reasons.push('adverse selection cooldown until '+new Date(s.adverseSelectionCooldownUntil).toISOString()+' (awaiting clean rollover reconciliation)');
  if(s.kalshiGroupBlockedUntil!==undefined)reasons.push('Kalshi group rollover/cooldown until '+new Date(s.kalshiGroupBlockedUntil).toISOString()+' (awaiting clean reconciliation)');
  if(s.ambiguousCreatePending)reasons.push('Kalshi ambiguous create awaiting clean account reconciliation');
  if(s.guardHalted)reasons.push('toxicity guard halted');
  if(s.marketSequenceRecovery)reasons.push('awaiting fresh market snapshots and post-sequence-gap reconciliation');
  if(s.marketFailure)reasons.push('market connection failed: '+(s.marketFailureReason??'unknown reason'));
  if(s.feedFailure)reasons.push('pricing feed failed: '+(s.feedFailureReason??'unknown reason'));
  if(s.kalshiPrivateRecovery)reasons.push('Kalshi WS reconnect awaiting clean account reconciliation');
  if(s.polyPrivateRecovery)reasons.push('PolyUS private reconnect awaiting clean account reconciliation');
  if(!s.privateReady)reasons.push('private account feeds not ready');
  if(s.discoveryAgeMs>=DISCOVERY_STALE_MS)reasons.push('market discovery stale (60s)');
  if(s.live&&s.accountAgeMs>=ACCOUNT_SYNC_STALE_MS)reasons.push('account reconciliation stale (15s)');
  if(s.maintenance)reasons.push(s.kalshiMaintenance?'Kalshi exchange maintenance':'PolyUS maintenance window');
  if(s.maintenanceRecovery)reasons.push('awaiting post-maintenance reconciliation');
  if(s.kalshiStatusUnknown)reasons.push('Kalshi exchange status unavailable');
  return reasons;
}
