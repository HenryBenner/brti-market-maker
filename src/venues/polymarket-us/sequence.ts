/** Optional sequence metadata: retail V1 unsequenced frames remain supported.
 * Envelope counters are scoped to the subscription; nested counters to the market.
 * A new connection must establish a fresh cursor from a full book snapshot.
 */
export class PolySequenceGap extends Error{}
type Cursor={epoch:string;seq:bigint};
export class PolySequence{
  private readonly cursors=new Map<string,Cursor>();
  accept(scope:string,frame:Record<string,unknown>){
    const previous=this.cursors.get(scope);
    if(frame.epoch==null&&frame.seq==null){if(previous)throw new Error('PolyUS sequence metadata disappeared: '+scope);return true;}
    const epoch=frame.epoch,seq=frame.seq;
    if(typeof epoch!=='string'||!epoch.trim()||epoch.length>128||!(typeof seq==='number'&&Number.isSafeInteger(seq)&&seq>=0||typeof seq==='string'&&/^\d{1,20}$/.test(seq)))throw new Error('invalid PolyUS epoch/seq: '+scope);
    const next={epoch,seq:BigInt(seq as string|number)};
    if(previous){
      if(next.epoch!==previous.epoch)throw new PolySequenceGap('publisher epoch changed: '+scope);
      if(next.seq<=previous.seq)return false; // never refresh stale or duplicate data
      if(next.seq!==previous.seq+1n)throw new PolySequenceGap('sequence gap: '+scope+' expected '+(previous.seq+1n)+' got '+next.seq);
    }
    this.cursors.set(scope,next);return true;
  }
}
