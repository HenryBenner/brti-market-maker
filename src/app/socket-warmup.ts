/** Schedule one read-only warmup approximately two seconds ahead of each boundary. */
export function nextWarmupAt(now:number,windowMs:number,leadMs=2000){
  const next=(Math.floor(now/windowMs)+1)*windowMs;
  return now<next-leadMs?next-leadMs:next+windowMs-leadMs;
}
export function scheduleSocketWarmup(windowMs:number,warm:()=>Promise<unknown>,report:(e:unknown)=>void,clock=Date.now){
  let timer:ReturnType<typeof setTimeout>,stopped=false;
  const schedule=(after=clock())=>{if(stopped)return;const target=nextWarmupAt(after,windowMs);timer=setTimeout(()=>{if(stopped)return;schedule(Math.max(clock(),target));void Promise.resolve().then(warm).catch(report);},Math.max(1,target-clock()));};
  schedule();return ()=>{stopped=true;clearTimeout(timer);};
}
