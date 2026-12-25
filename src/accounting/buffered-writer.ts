import {Worker} from 'node:worker_threads';
import type {SQLInputValue} from 'node:sqlite';

type Write={sql:string;args:SQLInputValue[]}|{event:{id:string;kind:string;atMs:number;payload:unknown}};
// The worker owns the file connection. Neither fsync nor SQLite lock waits run on the trading thread.
const workerSource=`
const {parentPort,workerData}=require('node:worker_threads');
const {DatabaseSync}=require('node:sqlite');
const db=new DatabaseSync(workerData);
db.exec('PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA busy_timeout=5000;');
const statements=new Map();
function run(sql,args){let stmt=statements.get(sql);if(!stmt){stmt=db.prepare(sql);statements.set(sql,stmt);}stmt.run(...args);}
parentPort.on('message',batch=>{
  try{db.exec('BEGIN IMMEDIATE');try{
    for(const w of batch){if(w.event){const e=w.event;run('INSERT OR IGNORE INTO events VALUES(?,?,?,?)',[e.id,e.kind,e.atMs,JSON.stringify(e.payload,(_,v)=>typeof v==='bigint'?String(v):v)]);}else run(w.sql,w.args);}
    db.exec('COMMIT');
  }catch(e){db.exec('ROLLBACK');throw e;}
  parentPort.postMessage({ok:true});}catch(e){parentPort.postMessage({ok:false,message:String(e)});}
});`;

export class BufferedWriter{
  private readonly worker:Worker;private readonly queue:Write[]=[];
  private timer?:ReturnType<typeof setInterval>;private inFlight?:Promise<void>;private failure?:Error;
  private response?:{resolve:()=>void;reject:(e:Error)=>void};private closed=false;
  constructor(path:string,private readonly onError:(e:Error)=>void,intervalMs=750){
    this.worker=new Worker(workerSource,{eval:true,workerData:path});
    const fail=(e:Error)=>{if(this.closed)return;this.failure=e;this.response?.reject(e);this.onError(e);};
    this.worker.on('error',fail);this.worker.on('exit',code=>{if(!this.closed)fail(new Error('ledger writer exited: '+code));});
    this.worker.on('message',(m:{ok:boolean;message?:string})=>{const r=this.response;if(!r)return;this.response=undefined;if(m.ok)r.resolve();else r.reject(new Error(m.message??'ledger write failed'));});
    this.worker.unref();
    this.timer=setInterval(()=>{void this.flush().catch(e=>this.onError(e instanceof Error?e:new Error(String(e))));},intervalMs);
    this.timer.unref();
  }
  get length(){return this.queue.length;}
  truncate(length:number){this.queue.length=length;}
  write(sql:string,args:SQLInputValue[]){this.queue.push({sql,args});}
  event(id:string,kind:string,atMs:number,payload:unknown){this.queue.push({event:{id,kind,atMs,payload}});}
  async flush(){
    while(this.inFlight)await this.inFlight;
    if(this.failure)throw this.failure;
    if(!this.queue.length)return;
    const batch=this.queue.slice();
    this.worker.ref();
    const task=new Promise<void>((resolve,reject)=>{this.response={resolve,reject};try{this.worker.postMessage(batch);}catch(e){this.response=undefined;reject(e);}}).then(()=>{this.queue.splice(0,batch.length);});
    this.inFlight=task;
    try{await task;}finally{this.inFlight=undefined;this.worker.unref();}
  }
  async close(){
    if(this.closed)return;clearInterval(this.timer);
    try{while(this.queue.length||this.inFlight)await this.flush();if(this.failure)throw this.failure;}
    finally{this.closed=true;await this.worker.terminate();}
  }
}
