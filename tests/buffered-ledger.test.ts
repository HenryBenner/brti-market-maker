import {test} from 'node:test';
import assert from 'node:assert/strict';
import {DatabaseSync} from 'node:sqlite';
import {mkdtempSync,rmSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {setTimeout as sleep} from 'node:timers/promises';
import {Ledger} from '../src/accounting/ledger.js';
import {price,qty} from '../src/core/fixed-point.js';
import {contract,quote} from './helpers.js';

test('buffered ledger keeps live risk and markout state immediate, batches durable writes, drains on close',async()=>{
  const dir=mkdtempSync(join(tmpdir(),'ledger-buffer-')),path=join(dir,'live.db'),errors:Error[]=[],l=new Ledger(path,{onError:e=>errors.push(e),intervalMs:60_000}),disk=new DatabaseSync(path);
  try{
    const c=contract(),q=quote(),f={venue:c.venue,marketId:c.marketId,orderId:'o',fillId:'f',side:'BID' as const,price:price(4900),qty:qty(100),fee:100n,atMs:1000};
    l.order({...q,status:'PENDING',remaining:q.qty,filled:qty(0),updatedMs:1000});
    assert(l.recordFill(f,price(5000),{contract:c}));assert(!l.recordFill(f,price(5000)));assert.equal(l.netPnl(),9900n);
    l.markout(c.venue,c.marketId,price(4500),31000);assert.equal(l.markoutSampleSize(0),1);assert.equal(l.summary().markout_30s,-50000n);
    assert.throws(()=>l.transaction(()=>{l.addPnl('rollback',1000,'fees_pnl',-12n);throw Error('rollback');}));assert.equal(l.summary().fees_pnl,-100n);
    assert.equal(disk.prepare('SELECT COUNT(*) AS n FROM fills').get()!.n,0);
    // Simulate a disk writer lock. The event loop must continue running and the in-memory risk state must stay current.
    disk.exec('BEGIN IMMEDIATE');const flushed=l.flush();await sleep(50);assert.equal(l.netPnl(),9900n);disk.exec('COMMIT');await flushed;
    assert.equal(disk.prepare('SELECT COUNT(*) AS n FROM fills').get()!.n,1);assert.equal(disk.prepare("SELECT COUNT(*) AS n FROM events WHERE kind='order'").get()!.n,1);assert.equal(disk.prepare("SELECT COUNT(*) AS n FROM pnl WHERE id='rollback'").get()!.n,0);
    assert.equal(disk.prepare('PRAGMA journal_mode').get()!.journal_mode,'wal');
    l.settle(c.venue,c.marketId,true,900000);await l.closeBuffered();assert.equal(disk.prepare('SELECT fair FROM settled_marks').get()!.fair,10000);assert.deepEqual(errors,[]);
  }finally{disk.close();await l.closeBuffered();rmSync(dir,{recursive:true,force:true});}
});

test('buffered ledger refuses an existing nonempty risk database',()=>{
  const dir=mkdtempSync(join(tmpdir(),'ledger-existing-')),path=join(dir,'live.db');try{const l=new Ledger(path);l.record('x','test',1,{});l.close();assert.throws(()=>new Ledger(path,{onError:()=>{}}),/fresh session database/);}finally{rmSync(dir,{recursive:true,force:true});}
});
