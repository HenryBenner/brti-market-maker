/** Pure statistical computations; floating point here represents probabilities, not cash. */
const TWAP_SECONDS=60;
const discreteVariance=(n:number)=>n*(n+1)*(2*n+1)/(6*TWAP_SECONDS**2);
export function remainingVarianceSeconds(tau:number,printed?:number):number{
  if(!Number.isFinite(tau)||tau<0)throw new Error("invalid time to close");
  if(tau>TWAP_SECONDS)return tau-TWAP_SECONDS+discreteVariance(TWAP_SECONDS);
  const m=printed??TWAP_SECONDS-Math.ceil(tau);
  if(!Number.isInteger(m)||m<0||m>TWAP_SECONDS)throw new Error("invalid realized tick count");
  return discreteVariance(TWAP_SECONDS-m);
}
function logGamma(z:number):number{
  const p=[676.5203681218851,-1259.1392167224028,771.3234287776531,-176.6150291621406,12.507343278686905,-0.13857109526572012,9.984369578019572e-6,1.5056327351493116e-7];
  if(z<0.5)return Math.log(Math.PI)-Math.log(Math.sin(Math.PI*z))-logGamma(1-z);
  z-=1;let x=0.99999999999980993;for(let i=0;i<p.length;i++)x+=p[i]/(z+i+1);
  const t=z+p.length-0.5;return 0.5*Math.log(2*Math.PI)+(z+0.5)*Math.log(t)-t+Math.log(x);
}
function betaFraction(a:number,b:number,x:number):number{
  const tiny=1e-30;let c=1,d=1-(a+b)*x/(a+1);if(Math.abs(d)<tiny)d=tiny;d=1/d;let h=d;
  for(let m=1;m<=200;m++){
    let aa=m*(b-m)*x/((a+2*m-1)*(a+2*m));d=1+aa*d;if(Math.abs(d)<tiny)d=tiny;c=1+aa/c;if(Math.abs(c)<tiny)c=tiny;d=1/d;h*=d*c;
    aa=-(a+m)*(a+b+m)*x/((a+2*m)*(a+2*m+1));d=1+aa*d;if(Math.abs(d)<tiny)d=tiny;c=1+aa/c;if(Math.abs(c)<tiny)c=tiny;d=1/d;const delta=d*c;h*=delta;if(Math.abs(delta-1)<1e-13)return h;
  }throw new Error("Student-t CDF failed to converge");
}
function regularBeta(x:number,a:number,b:number):number{
  if(x<=0)return 0;if(x>=1)return 1;
  const term=Math.exp(logGamma(a+b)-logGamma(a)-logGamma(b)+a*Math.log(x)+b*Math.log1p(-x));
  return x<(a+1)/(a+b+2)?term*betaFraction(a,b,x)/a:1-term*betaFraction(b,a,1-x)/b;
}
export function studentTCdf(x:number,df:number):number{
  if(!Number.isFinite(df)||df<=0||Number.isNaN(x))throw new Error("invalid Student-t parameters");
  if(x===0)return 0.5;if(x===Infinity)return 1;if(x===-Infinity)return 0;
  const a=regularBeta(df/(df+x*x),df/2,0.5)/2;return x>0?1-a:a;
}
export interface DigitalInput {strike:number;spot:number;nowcast?:number;sigma1s:number;tau:number;printed?:number;realizedAverage?:number;df?:number;tieToYes?:boolean}
export function digitalFair(input:DigitalInput):{fair:number;mean:number;varianceSeconds:number;scale:number;std:number;z:number}{
  const {strike,spot,sigma1s,tau,printed,realizedAverage,df=5,tieToYes=true}=input;
  // BRTI is the settlement underlying. The constituent nowcast remains an
  // observational feed value, not a replacement for S_m in the exact TWAP.
  if(![spot,strike,sigma1s,tau,df].every(Number.isFinite)||spot<=0||strike<=0||sigma1s<0||df<=2||tau<0)throw new Error("invalid digital input");
  const m=tau>TWAP_SECONDS?0:printed??0;
  if(tau<TWAP_SECONDS&&printed===undefined)throw new Error("aligned realized tick count required");
  if(m>0&&(realizedAverage===undefined||!Number.isFinite(realizedAverage)||realizedAverage<=0))throw new Error("aligned realized average required");
  if(tau===0&&m!==60)throw new Error("settlement requires all 60 ticks");
  const varianceSeconds=remainingVarianceSeconds(tau,m);
  const mean=m===0?spot:(m*realizedAverage!+(TWAP_SECONDS-m)*spot)/TWAP_SECONDS;
  const std=spot*sigma1s*Math.sqrt(varianceSeconds);
  if(!Number.isFinite(mean)||!Number.isFinite(std))throw new Error('invalid TWAP moments');
  const z=std===0?(mean===strike?0:mean>strike?Infinity:-Infinity):(mean-strike)/std;
  // A standard Student-t has variance df/(df-2); this scale matches the
  // conditional arithmetic-average variance instead of inflating it.
  const scale=std*Math.sqrt((df-2)/df);
  const fair=scale===0?(mean>strike||(mean===strike&&tieToYes)?1:0):studentTCdf((mean-strike)/scale,df);
  return {fair,mean,varianceSeconds,scale,std,z};
}
export function rangeFair(input:DigitalInput,upper:number):number{
  if(upper<=input.strike)throw new Error("invalid range");
  const lower=digitalFair(input).fair,higher=digitalFair({...input,strike:upper}).fair;return Math.max(0,lower-higher);
}

