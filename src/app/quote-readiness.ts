/** Runtime-only readiness gates. Pricing and market book freshness are checked by QuotePlanner. */
export interface RuntimeQuoteState{
  stopping:boolean;managerHalted:boolean;haltReason?:string;guardHalted:boolean;
  marketFailure:boolean;marketFailureReason?:string;feedFailure:boolean;feedFailureReason?:string;
  privateReady:boolean;live:boolean;discoveryAgeMs:number;accountAgeMs:number;maintenance:boolean;
}
export function runtimeQuoteBlocks(s:RuntimeQuoteState):string[]{
  const reasons:string[]=[];
  if(s.stopping)reasons.push('operator shutdown');
  if(s.managerHalted)reasons.push('manager halted: '+(s.haltReason??'unknown reason'));
  if(s.guardHalted)reasons.push('toxicity guard halted');
  if(s.marketFailure)reasons.push('market connection failed: '+(s.marketFailureReason??'unknown reason'));
  if(s.feedFailure)reasons.push('pricing feed failed: '+(s.feedFailureReason??'unknown reason'));
  if(!s.privateReady)reasons.push('private account feeds not ready');
  if(s.discoveryAgeMs>=60000)reasons.push('market discovery stale (60s)');
  if(s.live&&s.accountAgeMs>=15000)reasons.push('account reconciliation stale (15s)');
  if(s.maintenance)reasons.push('PolyUS maintenance window');
  return reasons;
}
