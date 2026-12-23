/** Pure statistical computations; floating point here represents probabilities, not cash. */
export function remainingVarianceSeconds(tau:number,printed?:number):number{
  if(!Number.isFinite(tau)||tau<0)throw new Error("invalid time to close");
  if(tau>=60)return tau-39.4972;
  const m=printed??60-Math.ceil(tau);
  if(!Number.isInteger(m)||m<0||m>60)throw new Error("invalid realized tick count");
  const n=60-m;return n*(n+1)*(2*n+1)/(6*3600);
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
export function digitalFair(input:DigitalInput):{fair:number;mean:number;varianceSeconds:number;scale:number}{
  const {strike,spot,sigma1s,tau,printed,realizedAverage,df=5,tieToYes=true}=input;
  const s=input.nowcast??spot;
  if(![s,spot,strike,sigma1s,tau,df].every(Number.isFinite)||s<=0||spot<=0||strike<=0||sigma1s<0||df<=2||tau<0)throw new Error("invalid digital input");
  const m=tau>=60?0:printed??0;
  if(tau<60&&printed===undefined)throw new Error("aligned realized tick count required");
  if(m>0&&(realizedAverage===undefined||!Number.isFinite(realizedAverage)||realizedAverage<=0))throw new Error("aligned realized average required");
  if(tau===0&&m!==60)throw new Error("settlement requires all 60 ticks");
  const mean=m===0?s:(m*realizedAverage!+(60-m)*s)/60;
  const varianceSeconds=remainingVarianceSeconds(tau,m);
  const scale=spot*sigma1s*Math.sqrt(varianceSeconds)*Math.sqrt((df-2)/df);
  const fair=scale===0?(mean>strike||(mean===strike&&tieToYes)?1:0):studentTCdf((mean-strike)/scale,df);
  return {fair,mean,varianceSeconds,scale};
}
export function rangeFair(input:DigitalInput,upper:number):number{
  if(upper<=input.strike)throw new Error("invalid range");
  const lower=digitalFair(input).fair,higher=digitalFair({...input,strike:upper}).fair;return Math.max(0,lower-higher);
}

