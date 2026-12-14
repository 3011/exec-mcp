// Usage: node scripts/receipt-smoke.mjs . [CRASH=1|FAULT=missing|FAULT=corrupt]
import assert from 'node:assert/strict';
import {readdirSync,renameSync,writeFileSync,mkdirSync,mkdtempSync,readFileSync,existsSync,realpathSync} from 'node:fs';
import {randomUUID} from 'node:crypto';
import {fork} from 'node:child_process';
import {once} from 'node:events';
import {setTimeout as delay} from 'node:timers/promises';
const root=realpathSync(process.argv[2]||'.');
if(process.argv[3]==='--child') {
  const {createServer}=await import(root+'/dist/src/server.js');
  const {parseConfig}=await import(root+'/dist/src/config.js');
  const {remoteTestEnv}=await import(root+'/scripts/helpers.js');
  const config=parseConfig({...process.env,...remoteTestEnv()});
  assert.equal(config.remote.bin,process.execPath);
  assert.equal(config.remote.host,'fake-remote');
  const {server}=createServer(config);
  server.listen(0,'127.0.0.1');
  await once(server,'listening');
  process.send(server.address().port);
  process.on('disconnect',()=>process.exit(1));
} else {
  const dir=mkdtempSync('/tmp/receipt-case-');
  mkdirSync(dir+'/ledger',{mode:0o700});
  const cfg=Object.fromEntries(process.argv.slice(3).map(arg=>{
    const i=arg.indexOf('='); assert.ok(i>0,'Expected KEY=value');
    return [arg.slice(0,i),arg.slice(i+1).replaceAll('%D',dir)];
  }));
  const {LOOKUP,MODE='start_exec',LEGACY,CRASH,FAULT,KEY,OP_PREFIX='',...extra}=cfg;
  const env={...extra,PATH:process.env.PATH,HOME:dir,TMPDIR:dir,ALLOWED_CWDS:dir,DEFAULT_CWD:dir,
    ARTIFACT_SPOOL_DIR:dir+'/artifacts',HOST:'127.0.0.1',PORT:'0',LIFECYCLE_LOGS:'false'};
  env.EXEC_RECEIPT_DIR=dir+'/ledger';
  env.EXEC_RECEIPT_TENANT=extra.EXEC_RECEIPT_TENANT||'fixture';
  if(LEGACY==='1') {
    delete env.EXEC_RECEIPT_DIR;
    delete env.EXEC_RECEIPT_TENANT;
  } else {
    const {provisionLedger}=await import(root+'/dist/src/receipt-store.js');
    assert.equal(typeof provisionLedger,'function','missing provisionLedger');
    provisionLedger(env.EXEC_RECEIPT_DIR,env.EXEC_RECEIPT_TENANT);
  }
  const checkRedaction=()=>{
    const names=readdirSync(dir+'/ledger');
    assert.ok(names.includes('operations.sqlite'),'no ledger file');
    for(const f of names){
      const buf=readFileSync(dir+'/ledger/'+f);
      for(const token of ['CANARY_CMD','CANARY_ENV','CANARY_LABEL','CANARY_OUTPUT',dir+'/hits']){
        for(const enc of ['utf8','utf16le'])assert.ok(!buf.includes(Buffer.from(token,enc)),f+' contains '+token);
      }
    }
    console.log('PASS command/env/label/output markers absent from ledger files');
  };
  const counter=dir+'/hits';
  const lines=()=>existsSync(counter)?readFileSync(counter,'utf8').trim().split('\n'):[];
  let child,url,id=0;
  async function boot() {
    child=fork(new URL(import.meta.url),[root,'--child'],{cwd:dir,env,execArgv:[]});
    const [port]=await Promise.race([once(child,'message'),once(child,'exit').then(()=>{throw Error('server exited before listen')})]);
    url='http://127.0.0.1:'+port+'/mcp';
  }
  async function stop(){
    if(child&&child.exitCode===null&&!child.signalCode){
      const ended=once(child,'exit');child.kill('SIGKILL');await ended;
    }
  }
  async function rpc(method,params) {
    const n=++id;
    const r=await fetch(url,{method:'POST',redirect:'error',headers:{'content-type':'application/json'},
      body:JSON.stringify({jsonrpc:'2.0',id:n,method,params}),signal:AbortSignal.timeout(8000)});
    assert.equal(r.status,200); const b=await r.json(); assert.equal(b.id,n);
    assert.ok(!b.error,JSON.stringify(b.error));return b.result;
  }
  const raw=(name,args={})=>rpc('tools/call',{name,arguments:args});
  async function ok(name,args={}) {
    const r=await raw(name,args);assert.ok(!r.isError,name+': '+JSON.stringify(r.content).slice(0,350));
    return r.structuredContent;
  }
  const getId=r=>r?.exec_id??r?.receipt?.exec_id??r?.operation?.exec_id??r?.task?.exec_id??r?.record?.exec_id;
  async function finish(exec_id){
    const s=await ok('get_exec_status',{exec_id,wait_seconds:4});
    assert.equal(s.task.status,'completed');assert.equal(s.task.exit_code,0);
  }
  async function run(){
    await boot();
    const tools=(await rpc('tools/list',{})).tools;
    const newHandle=async()=> (await ok('begin_task',{label:'offline receipt probe'})).task_handle;
    const task_handle=await newHandle();
    const basic={task_handle,shell:'sh',command:'printf legacy'};
    const old=await ok('exec',basic);assert.equal(old.stdout_tail,'legacy');
    const old2=await ok('start_exec',basic);await finish(old2.exec_id);
    console.log('PASS legacy: exec + start_exec + get_exec_status without operation_id');
    if(LEGACY==='1')return;
    const submit=tools.find(t=>t.name===MODE);
    assert.ok(submit?.inputSchema.properties.operation_id,'operation_id is not advertised: refusing to test unkeyed retries');
    assert.ok(!submit.inputSchema.required.includes('operation_id'));
    const lookup=LOOKUP||tools.find(t=>!['exec','start_exec'].includes(t.name)&&t.inputSchema?.properties?.operation_id)?.name;
    assert.ok(lookup,'No lookup; pass LOOKUP=name');
    const op=OP_PREFIX+randomUUID(), query={[KEY||'operation_id']:op};
    const notFound=await raw(lookup,query);
    assert.equal(notFound.structuredContent?.found,false,'lookup on fresh UUID must be unknown');
    const args={task_handle,shell:'sh',command:'echo once >> '+counter+'; printf "CANARY_%s" OUTPUT; sleep 0.18; : CANARY_CMD',operation_id:op,label:'CANARY_LABEL',env:{SMOKE:'CANARY_ENV'}};
    if(FAULT){
      const store=dir+'/ledger/operations.sqlite';
      if(FAULT==='missing')renameSync(store,store+'.aside');
      else if(FAULT==='corrupt')writeFileSync(store,'not a valid SQLite file');
      else throw Error('FAULT must be missing or corrupt');
      const denied=await raw(MODE,args);
      assert.equal(denied.isError,true,'dispatch not denied on storage fault');
      await delay(350);assert.deepEqual(lines(),[]);
      console.log('PASS no dispatch after '+FAULT+' ledger; result='+JSON.stringify(denied.structuredContent).slice(0,200));
      return;
    }
    if(CRASH==='1'){
      assert.equal(MODE,'start_exec');
      args.command='echo running >> '+counter+'; sleep 2';
      const first=await ok(MODE,args),eid=getId(first);
      assert.match(eid,/^exec-/);
      for(let i=0;i<100&&!lines().length;i++)await delay(20);
      assert.deepEqual(lines(),['running']);
      await stop();await boot();
      const next=await newHandle();
      const recovered=await raw(lookup,query);
      const short=r=>JSON.stringify(r.structuredContent||r.content).slice(0,800);
      console.log('interrupted lookup',short(recovered));
      assert.equal(getId(recovered.structuredContent),eid);
      const duplicate=await raw(MODE,{...args,task_handle:next});
      console.log('interrupted retry',short(duplicate));
      if(!duplicate.isError)assert.equal(getId(duplicate.structuredContent),eid);
      await delay(2400);
      assert.deepEqual(lines(),['running']);
      const second=await raw(lookup,query);
      console.log('settled lookup',short(second));
      assert.equal(getId(second.structuredContent),eid);
      assert.match(short(second),/pending|uncertain|unknown|interrupted|unconfirmed|indeterminate|orphan|unresolved|in_doubt|ambiguous/i);
      console.log('PASS SIGKILL mid-run: one side effect; uncertain not replayed');
      return;
    }
    const batch=await Promise.all(Array.from({length:8},()=>raw(MODE,args)));
    const replies=batch.filter(b=>!b.isError).map(b=>b.structuredContent);
    assert.ok(replies.length>0,JSON.stringify(batch[0].content).slice(0,300));
    const eid=getId(replies[0]);assert.match(eid,/^exec-/);
    for(const result of replies)assert.equal(getId(result),eid);
    const rejected=batch.filter(b=>b.isError);
    for(const b of rejected)assert.match(JSON.stringify(b.content),/in.progress|in.flight|duplicate|already|pending/i);
    await finish(eid);
    assert.deepEqual(lines(),['once']);
    const receipt=await ok(lookup,query);assert.equal(getId(receipt),eid,JSON.stringify(receipt).slice(0,300));
    console.log('PASS concurrent x8:',eid,'hits=1, explicit in-progress replies='+rejected.length,'lookup='+lookup);
    const conflict=await raw(MODE,{...args,command:'echo conflict >> '+counter});
    assert.equal(conflict.isError,true,'different payload accepted');
    assert.match(JSON.stringify(conflict),/conflict|mismatch|different|reused|already.bound/i);
    const replay=await ok(MODE,args);assert.equal(getId(replay),eid);
    await delay(280);assert.deepEqual(lines(),['once']);
    console.log('PASS conflicting payload rejected; terminal retry preserved original exec_id, hits=1');
    await stop();await boot();
    const next=await newHandle();assert.notEqual(next,task_handle);
    const recovered=await ok(lookup,query);assert.equal(getId(recovered),eid);
    assert.equal(recovered.status??recovered.state??recovered.receipt?.state,'completed','terminal status did not survive reboot');
    assert.equal(recovered.exit_code??recovered.receipt?.exit_code,0,'exit code did not survive reboot');
    checkRedaction();
    const repeat=await ok(MODE,{...args,task_handle:next});assert.equal(getId(repeat),eid);
    await delay(320);assert.deepEqual(lines(),['once']);
    console.log('PASS SIGKILL -> fresh process + fresh task_handle, lookup and identical retry, hits=1');
    const fresh=await ok(MODE,{...args,task_handle:next,operation_id:OP_PREFIX+randomUUID()});
    assert.notEqual(getId(fresh),eid);await finish(getId(fresh));assert.deepEqual(lines(),['once','once']);
    console.log('PASS new operation_id allows same command; final hits=2');
  }
  console.log('Isolated run:',dir);
  const timer=setTimeout(()=>{child?.kill('SIGKILL');process.exit(124)},30000);
  try{await run()}finally{clearTimeout(timer);await stop()}
}
