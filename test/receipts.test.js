import test from 'node:test';
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { chmodSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { once } from 'node:events';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { parseConfig } from '../dist/src/config.js';
import { ExecRunner } from '../dist/src/exec-runner.js';
import { createServer } from '../dist/src/server.js';
import { provisionLedger, OperationLedger } from '../dist/src/receipt-store.js';
import { remoteTestEnv } from '../scripts/helpers.js';

const runtime = {skip: !process.getBuiltinModule?.('node:sqlite')};
const spec = () => ({shell:'sh', command:'exit 0', operation_id:randomUUID()});
function config(t, extra={}, provision=true) {
  const dir = mkdtempSync(join(tmpdir(), 'exec-receipt-test-'));
  t.after(() => rmSync(dir, {recursive:true, force:true}));
  if (provision) provisionLedger(dir, 'one');
  return parseConfig({...remoteTestEnv(), EXEC_RECEIPT_DIR:dir, EXEC_RECEIPT_TENANT:'one',
    ALLOWED_CWDS:dir, DEFAULT_CWD:dir, MAX_CONCURRENT_EXECS:'1', LIFECYCLE_LOGS:'false', ...extra});
}
async function serve(t, cfg) {
  const {server, runner} = createServer(cfg);
  server.listen(0, '127.0.0.1');
  await once(server,'listening');
  t.after(async () => {
    server.close();
    await runner.shutdown();
  });
  return async (method,params={}) => {
    const r = await fetch('http://127.0.0.1:'+server.address().port+'/mcp', {
      method:'POST', headers:{'content-type':'application/json'},
      body:JSON.stringify({jsonrpc:'2.0', id:1, method, params})
    });
    assert.equal(r.status,200);
    return (await r.json()).result;
  };
}

test('receipt configuration is per instance and fails on partial/invalid options', () => {
  assert.equal(parseConfig({}).receipts,null);
  for (const env of [
    {EXEC_RECEIPT_DIR:'/tmp'}, {EXEC_RECEIPT_TENANT:'tenant'},
    {EXEC_RECEIPT_DIR:'',EXEC_RECEIPT_TENANT:''},
    {EXEC_RECEIPT_DIR:'relative',EXEC_RECEIPT_TENANT:'abc'},
    {EXEC_RECEIPT_DIR:'/tmp',EXEC_RECEIPT_TENANT:'bad/tenant'}
  ]) assert.throws(()=>parseConfig(env), /receipt configuration/);
});

test('reject missing, wrong-tenant and unsafe ledgers before HTTP listen',runtime,t=>{
  const missing=config(t,{},false);
  assert.throws(()=>createServer(missing),/ENOENT/);
  const valid=config(t);
  const {dir}=valid.receipts;
  assert.throws(()=>provisionLedger(dir,'one'),/EEXIST/);
  assert.throws(()=>createServer({...valid,receipts:{dir,tenant:'two'}}),/tenant_mismatch/);
  chmodSync(join(dir,'operations.sqlite'),0o644);
  assert.throws(()=>createServer(valid),/receipt_state_invalid/);
  chmodSync(join(dir,'operations.sqlite'),0o600);
  chmodSync(dir,0o755);
  assert.throws(()=>createServer(valid),/unsafe_receipt_dir/);
});

test('separate HTTP schemas for enabled and disabled runners; no silent downgrade',runtime,async t=>{
  const yes=await serve(t,config(t));
  const no=await serve(t,parseConfig({}));
  const a=(await yes('tools/list')).tools, b=(await no('tools/list')).tools;
  assert.equal(a.length,b.length+1);
  assert.ok(!b.some(t=>t.name==='get_exec_receipt'));
  assert.ok(a.find(t=>t.name==='start_exec').inputSchema.properties.operation_id);
  const receipt=a.find(t=>t.name==='get_exec_receipt');
  assert.ok(receipt.title && receipt._meta && receipt.outputSchema.properties.status.enum.includes('unknown'));
  const fixture=JSON.parse(readFileSync(new URL('./fixtures/tools-receipt.json',import.meta.url),'utf8'));
  assert.deepEqual([a.find(t=>t.name==='start_exec'),receipt],fixture);
  const {structuredContent:{task_handle}}=await no('tools/call',{name:'begin_task'});
  for (const name of ['start_exec','exec']) {
    const denied=await no('tools/call',{name,arguments:{task_handle,...spec()}});
    assert.equal(denied.isError,true);
    assert.equal(denied.structuredContent.code,name==='exec'?'invalid_argument':'receipts_disabled');
  }
  const missing=await yes('tools/call',{name:'get_exec_receipt',arguments:{operation_id:randomUUID()}});
  assert.deepEqual(missing.structuredContent,{found:false,status:'unknown',exit_code:null});
});

test('same-process replay preserves queued metadata and cancellation persists after shutdown',runtime,async t=>{
  const cfg=config(t);
  const runner=new ExecRunner(cfg);
  t.after(()=>runner.close());
  const busy=runner.start({shell:'sh',command:'sleep 0.3'});
  const taskContext=runner.beginTask({label:'original'});
  const args={...spec(),label:'queued'};
  const queued=runner.start(args,{taskContext});
  assert.equal(queued.status,'queued');
  assert.equal(queued.queue_position,1);
  assert.deepEqual(runner.start(args,{taskContext:runner.beginTask({})}),queued);
  assert.ok(runner.cancel(queued.exec_id).accepted);
  assert.equal(runner.getReceipt(args.operation_id).status,'cancelled');
  assert.equal((await runner.getStatus(busy.exec_id,{waitSeconds:3})).task.status,'completed');
  await runner.shutdown();
  assert.throws(()=>runner.getReceipt(args.operation_id),/Unknown outcome/);
  const next=new ExecRunner(cfg);
  t.after(()=>next.close());
  assert.equal(next.getReceipt(args.operation_id).status,'cancelled');
  assert.equal(next.start(args).exec_id,queued.exec_id);
  assert.equal(next.activeJobs,0);
});

test('one validation per submission; read-only replay matches while another writer owns lock',runtime,async t=>{
  const cfg=config(t), runner=new ExecRunner(cfg);
  t.after(()=>runner.close());
  const validate=t.mock.method(runner,'validate');
  assert.throws(()=>runner.start({...spec(),shell:'bad'}),/shell/);
  assert.equal(runner.metrics.rejectedTotal.get('invalid_shell'),1);
  const args=spec(), first=runner.start(args);
  assert.equal(validate.mock.callCount(),2);
  assert.equal((await runner.getStatus(first.exec_id,{waitSeconds:3})).task.status,'completed');
  const {DatabaseSync}=process.getBuiltinModule('node:sqlite');
  const lock=new DatabaseSync(join(cfg.receipts.dir,'operations.sqlite'));
  try {
    lock.exec('BEGIN IMMEDIATE');
    assert.equal(runner.start(args).exec_id,first.exec_id);
    assert.throws(()=>runner.start({...args,command:'echo changed'}),/different payload/);
  } finally { lock.close(); }
  assert.equal(validate.mock.callCount(),4);
});

test('confirmed transport or supervisor spawn failure persists as failed, not pending',runtime,async t=>{
  for (const [overrides,command] of [
    [{REMOTE_HOST:''},'true'],
    [{REMOTE_BIN:'/not-a-real-bin-'+randomUUID()},'true'],
    [{},'printf test\x00null']
  ]) {
    const cfg=config(t,overrides);
    const runner=new ExecRunner(cfg);
    t.after(()=>runner.close());
    const args={...spec(),command}, first=runner.start(args);
    const state=await runner.getStatus(first.exec_id,{waitSeconds:3});
    assert.equal(state.task.final_state,'spawn_failed');
    assert.equal(runner.getReceipt(args.operation_id).status,'failed');
    await runner.shutdown();
    const next=new ExecRunner(cfg);
    t.after(()=>next.close());
    assert.equal(next.start(args).status,'failed');
    assert.equal(next.activeJobs,0);
  }
});

test('unconfirmed and pending outcomes never dispatch after restart',runtime,t=>{
  const cfg=config(t);
  const ledger=new OperationLedger(cfg.receipts.dir,cfg.receipts.tenant);
  const entries=[];
  for(const state of ['pending','unconfirmed']){
    const args=spec(), id='exec-'+randomUUID();
    ledger.claim(args.operation_id,id,{...args,tool:'start_exec',cwd:cfg.defaultCwd,timeout_seconds:cfg.defaultTimeoutSeconds});
    if (state==='unconfirmed') ledger.finish(args.operation_id,id,state,null);
    entries.push({args,id});
  }
  ledger.close();
  const runner=new ExecRunner(cfg);
  t.after(()=>runner.close());
  for(const {args,id} of entries) {
    assert.equal(runner.getReceipt(args.operation_id).status,'unknown');
    assert.equal(runner.start(args).exec_id,id);
    assert.equal(runner.activeJobs,0);
  }
});
