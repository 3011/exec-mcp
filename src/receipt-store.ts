import { createRequire } from 'node:module';
import { ExecRejectedError } from './execution-types.js';
export const operationPattern = '^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$';

import type { DatabaseSync } from 'node:sqlite';
import { createHash } from 'node:crypto';
import { closeSync, lstatSync, openSync, chmodSync } from 'node:fs';
import { join } from 'node:path';

export interface RequestShape {
  label?:string|null; tool:'exec'|'start_exec'; shell:'sh'|'bash'; command:string; cwd:string;
  timeout_seconds:number; env?:Record<string,string>; max_output_bytes?:number;
}
const states=['completed','failed','timed_out','cancelled','unconfirmed'] as const;
type Terminal=typeof states[number];
export type Receipt={operation_id:string; exec_id:string; created_at:string; state:'pending'|Terminal; exit_code:number|null};
function check(ok:unknown,reason='receipt_state_invalid'): asserts ok { if(!ok) throw Error(reason); }
function key(id:string){
  check(typeof id==='string' && /^[a-f0-9]{8}-[a-f0-9]{4}-4[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$/i.test(id),'invalid_operation_id');
  return id.toLowerCase();
}
function location(dir:string,tenant:string){
  const s=lstatSync(dir);
  check(s.isDirectory() && (s.mode&0o777)===0o700 && s.uid===process.getuid?.(),'unsafe_receipt_dir');
  check(typeof tenant==='string' && /^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,63}$/.test(tenant),'invalid_receipt_tenant');
  return join(dir,'operations.sqlite');
}
// Caller passes validated effective parameters, NOT transport session/task handles.
function digest(r:RequestShape){
  check(['exec','start_exec'].includes(r.tool) && ['bash','sh'].includes(r.shell)
    && typeof r.command==='string' && r.command.trim() && typeof r.cwd==='string' && r.cwd.startsWith('/')
    && Number.isSafeInteger(r.timeout_seconds) && r.timeout_seconds>0,'invalid_effective_request');
  const env=Object.keys(r.env??{}).sort().map(k=>[k,r.env![k]]);
  check(env.every(([,v])=>typeof v==='string'),'invalid_effective_env');
  return createHash('sha256').update(JSON.stringify([1,r.tool,r.shell,r.command,r.label??null,r.cwd,r.timeout_seconds,r.max_output_bytes??null,env])).digest('hex');
}
function open(path:string){
  const sqlite = createRequire(import.meta.url)('node:sqlite') as typeof import('node:sqlite');
  const db=new sqlite.DatabaseSync(path);
  try {db.exec('PRAGMA busy_timeout=2000; PRAGMA synchronous=FULL;');return db;}
  catch(e){db.close();throw e;}
}
// Provision ONCE in a new private directory. Never call this on server startup.
export function provisionLedger(dir:string,tenant:string){
  const path=location(dir,tenant);
  closeSync(openSync(path,'wx',0o600));
  chmodSync(path,0o600);
  const db=open(path);
  try{
    db.exec("BEGIN IMMEDIATE; CREATE TABLE meta (id INTEGER PRIMARY KEY CHECK(id=1),tenant TEXT NOT NULL,n INTEGER NOT NULL) STRICT; "+
      "CREATE TABLE ops (operation_id TEXT PRIMARY KEY,exec_id TEXT NOT NULL UNIQUE,hash TEXT NOT NULL CHECK(length(hash)=64),"+
      "created_at TEXT NOT NULL,state TEXT NOT NULL CHECK(state IN ('pending','completed','failed','timed_out','cancelled','unconfirmed')),exit_code INTEGER,"+
      "CHECK(state!='pending' OR exit_code IS NULL)) STRICT;");
    db.prepare('INSERT INTO meta VALUES (1,?,0)').run(tenant);
    db.exec('COMMIT');
  }finally{db.close();}
}
export class OperationLedger {
  private db:DatabaseSync;
  private path:string;
  private inode:bigint;
  private device:bigint;
  private closed=false;
  constructor(dir:string,tenant:string){
    this.path=location(dir,tenant);
    const st=lstatSync(this.path,{bigint:true});
    check(st.isFile() && st.size>0n && st.uid===BigInt(process.getuid!()) && (st.mode&0o777n)===0o600n);
    this.inode=st.ino;
    this.device=st.dev;
    this.db=open(this.path);
    try {
      check(this.db.prepare('PRAGMA integrity_check').get()?.integrity_check==='ok');
      const m=this.db.prepare('SELECT tenant,n,(SELECT count(*) FROM ops) AS actual FROM meta WHERE id=1').get();
      check(m && m.tenant===tenant && m.n===m.actual,'receipt_state_or_tenant_mismatch');
      this.alive();
      // A readable but read-only volume cannot provide durable admission.
      this.db.exec('BEGIN IMMEDIATE; UPDATE meta SET n=n WHERE id=1; ROLLBACK;');
    }catch(e){this.db.close();throw e;}
  }
  close(){
    if (!this.closed) this.db.close();
    this.closed = true;
  }
  private alive(){
    const s=lstatSync(this.path,{bigint:true});
    check(!this.closed && s.isFile() && s.size>0n && s.ino===this.inode && s.dev===this.device && s.uid===BigInt(process.getuid!()) && (s.mode&0o777n)===0o600n,'receipt_store_missing_or_replaced');
  }
  private atomic<T>(fn:()=>T):T {
    this.alive();this.db.exec('BEGIN IMMEDIATE');
    try{ const out=fn();this.db.exec('COMMIT');this.alive();return out; }
    catch(e){try{this.db.exec('ROLLBACK')}catch{} throw e;}
  }
  // A match does not take a write lock. claim still serializes races on misses.
  match(id: string, request: RequestShape): Receipt | null {
    this.alive();
    const row = this.db.prepare('SELECT operation_id,exec_id,created_at,state,exit_code,hash FROM ops WHERE operation_id=?').get(key(id));
    if (!row) return null;
    const { hash, ...receipt } = row;
    check(hash === digest(request), 'operation_id_conflict');
    return receipt as Receipt;
  }
  lookup(id:string):Receipt|null {
    this.alive();
    const row=this.db.prepare('SELECT operation_id,exec_id,created_at,state,exit_code FROM ops WHERE operation_id=?').get(key(id));
    return row?{...row} as Receipt:null;
  }
  // Dispatch ONLY on claimed === true, never on a throw or a pending replay.
  claim(id:string,execId:string,r:RequestShape,created=Date.now()){
    const op=key(id),h=digest(r);
    check(typeof execId==='string' && /^exec-[a-zA-Z0-9-]{1,80}$/.test(execId),'invalid_exec_id');
    return this.atomic(()=>{
      const old=this.db.prepare('SELECT hash FROM ops WHERE operation_id=?').get(op);
      if(old)check(old.hash===h,'operation_id_conflict');
      else{
        this.db.prepare("INSERT INTO ops VALUES (?,?,?,?,'pending',NULL)").run(op,execId,h,new Date(created).toISOString());
        check(this.db.prepare('UPDATE meta SET n=n+1 WHERE id=1').run().changes===1);
      }
      const receipt=this.lookup(op);check(receipt);
      return {claimed:!old,receipt};
    });
  }
  finish(id:string,execId:string,state:Terminal,code:number|null){
    check(states.includes(state) && (code===null||Number.isSafeInteger(code)),'invalid_terminal');
    return this.atomic(()=>{
      const changed=this.db.prepare("UPDATE ops SET state=?,exit_code=? WHERE operation_id=? AND exec_id=? AND state='pending'")
        .run(state,code,key(id),execId);
      const row=this.lookup(id);
      check(row && row.exec_id===execId && row.state===state && row.exit_code===code,'receipt_finalization_conflict');
      return {changed:changed.changes===1,receipt:row};
    });
  }
}

export function store<T>(ledger: OperationLedger | null, id: unknown, fn: (db: OperationLedger, key: string) => T): T {
  if (typeof id !== 'string' || !new RegExp(operationPattern).test(id))
    throw new ExecRejectedError('invalid_operation_id', 'Expected lowercase random UUIDv4');
  if (!ledger) throw new ExecRejectedError('receipts_disabled', 'Receipts not configured; this request was not dispatched. Do not retry a prior operation without its key.');
  try {
    return fn(ledger, id);
  } catch (e) {
    if (e instanceof Error && e.message === 'operation_id_conflict')
      throw new ExecRejectedError('operation_conflict', 'Operation already bound to different payload');
    throw new ExecRejectedError('receipt_unavailable', 'Unknown outcome; verify effects, do not replay');
  }
}
