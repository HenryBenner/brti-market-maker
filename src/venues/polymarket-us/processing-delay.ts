import {HttpError} from '../common.js';
/** Exact documented current and legacy labels; never classify a substring or generic 429. */
export function polyProcessingDelayMessage(value:unknown){
  return typeof value==='string'&&/^(Order Processing Max Delay Exceeded|Global Rate Limit Exceeded)[.!]?$/i.test(value.trim());
}
export function isPolyProcessingDelay(e:unknown):e is HttpError{
  return e instanceof HttpError&&(polyProcessingDelayMessage(e.serverMessage)||polyProcessingDelayMessage(e.details));
}
/** Only a single requested order with a bare, explicitly rejected response is
 * unambiguous. Partial/malformed batch replies, 5xx and network failures are
 * not evidence of non-execution and retain the existing emergency path. */
export function isPolyDefiniteDelayCreate(e:unknown,batch=false):e is HttpError{
  return !batch&&isPolyProcessingDelay(e)&&e.method==='POST'&&e.path==='/v1/orders/batched'&&[400,429].includes(e.status)&&e.simpleError;
}
