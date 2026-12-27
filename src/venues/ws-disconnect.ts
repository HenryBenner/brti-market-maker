/** Shared classification for venue socket failures. Parse/schema errors must
 * be passed as fatal by the caller, never classified by their message alone. */
export type WsDisconnect={kind:'rotation'|'transport'|'fatal';closeCode?:number};
export const fatalWsReason=(reason:string)=>/\b(?:401|403|4401|4403|unauthorized|unauthenticated|forbidden|auth(?:entication|orization) (?:failed|failure|required|error)|invalid (?:(?:api|access|private|public) )?(?:key|signature|credentials|configuration|config)|access denied|maintenance|(?:exchange|trading|market) (?:halt(?:ed)?|paused|disabled)|certificate (?:expired|invalid)|self.signed certificate)\b/i.test(reason);
export function classifyWsClose(event:Event):WsDisconnect{
  const e=event as CloseEvent,code=e.code,reason=e.reason??'';
  if(fatalWsReason(reason)||[1002,1003,1007,1008,1009,1010,1015,4001,4003,4401,4403].includes(code))return {kind:'fatal',closeCode:code};
  if(code===1001||/max connection age/i.test(reason))return {kind:'rotation',closeCode:code};
  return {kind:[1000,1005,1006,1011,1012,1013].includes(code)||/\b(?:timeout|timed out|EOF|socket hang up|connection reset)\b/i.test(reason)?'transport':'fatal',closeCode:code};
}
export function classifyWsError(reason:string):WsDisconnect{return {kind:fatalWsReason(reason)?'fatal':'transport'};}
