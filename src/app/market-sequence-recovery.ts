/** Recover only a recognized public sequencing gap. Never auto-clear a hard halt. */
export class MarketSequenceRecovery{
  private version=0;private since?:number;
  get pending(){return this.since!==undefined;}
  get generation(){return this.version;}
  get fromMs(){return this.since;}
  invalidate(now:number){this.version++;this.since=now;}
  confirm(generation:number,booksFresh:boolean,clean:boolean){
    if(!this.pending||generation!==this.version||!booksFresh||!clean)return false;
    this.since=undefined;return true;
  }
}
