const EPS=1e-6;
export function boundedProbability(p:number){
  if(!Number.isFinite(p)||p<0||p>1)throw new Error('invalid probability');
  return Math.max(EPS,Math.min(1-EPS,p));
}
export function logit(p:number){const x=boundedProbability(p);return Math.log(x)-Math.log1p(-x);}
export function sigmoid(x:number){
  if(Number.isNaN(x))throw new Error('invalid log odds');
  const e=Math.exp(-Math.abs(x));return boundedProbability(x>=0?1/(1+e):e/(1+e));
}
/** Inputs and result are probabilities. Endpoints retain exact midpoint/model weights. */
export function poolLogOdds(model:number,mid:number|undefined,alpha:number){
  if(!Number.isFinite(alpha)||alpha<0||alpha>1)throw new Error('invalid fair blend alpha');
  const modelP=boundedProbability(model);
  if(mid===undefined)return modelP;
  const midP=boundedProbability(mid);
  return alpha===0?midP:alpha===1?modelP:sigmoid((1-alpha)*logit(midP)+alpha*logit(modelP));
}
