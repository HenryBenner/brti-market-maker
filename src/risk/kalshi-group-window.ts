/** Blocks the whole quote loop until a fresh account reconciliation confirms a clean rollover. */
export class KalshiGroupWindow{
  private end:number;private triggered=new Set<string>();private lastTriggeredEnd?:number;private rotating=false;
  constructor(private readonly windowMs:number,now:number){this.end=this.boundary(now);}
  private boundary(now:number){return (Math.floor(now/this.windowMs)+1)*this.windowMs;}
  get windowEndMs(){return this.end;}
  blocked(now:number){return this.rotating||this.triggered.size>0||now>=this.end;}
  trigger(id:string){
    if(this.triggered.has(id))return 'duplicate';
    this.triggered.add(id);
    const consecutive=this.lastTriggeredEnd===this.end-this.windowMs||this.triggered.size>1;
    this.lastTriggeredEnd=this.end;
    return consecutive?'halt':'cooldown';
  }
  async rollover(now:number,clean:boolean,rotate:(end:number)=>Promise<void>){
    if(now<this.end||!clean||this.rotating)return false;
    this.rotating=true;
    const next=this.boundary(now);
    try{await rotate(next);this.end=next;this.triggered.clear();return true;}finally{this.rotating=false;}
  }
}
export function kalshiGroupLimit(env:NodeJS.ProcessEnv=process.env){
  const limit=Number(env.KALSHI_ORDER_GROUP_CONTRACT_LIMIT??env.LIVE_GROUP_LIMIT_CONTRACTS??100);
  if(!Number.isSafeInteger(limit)||limit<1||limit>100)throw new Error('KALSHI_ORDER_GROUP_CONTRACT_LIMIT must be an integer in [1,100]');
  return limit;
}
