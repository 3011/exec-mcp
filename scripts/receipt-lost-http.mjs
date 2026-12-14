// Usage: env -u NODE_OPTIONS -u NODE_USE_ENV_PROXY node receipt-lost-http.mjs /path/to/compiled-project
import {mkdtempSync,mkdirSync,readFileSync,existsSync,realpathSync} from 'node:fs';
import {randomUUID} from 'node:crypto';
import {fork} from 'node:child_process';
import {createServer,request} from 'node:http';
import {once} from 'node:events';
import {setTimeout as delay} from 'node:timers/promises';
const root=realpathSync(process.argv[2]||'.');
function check(condition,label){if(!condition)throw Error(label);}
if(process.argv[3]==='--child') {
  const {createServer}=await import(root+'/dist/src/server.js');
  const {parseConfig}=await import(root+'/dist/src/config.js');
  const {remoteTestEnv}=await import(root+'/scripts/helpers.js');
  const config=parseConfig({...process.env,...remoteTestEnv()});
  check(config.remote.bin===process.execPath && config.remote.host==='fake-remote','safety: wrong transport');
  const {server}=createServer(config);
  server.listen(0,'127.0.0.1');await once(server,'listening');
  process.send(server.address().port);
  process.on('disconnect',()=>process.exit(1));
} else {
  const dir=mkdtempSync('/tmp/receipt-lost-');
  const ledger=dir+'/ledger';mkdirSync(ledger,{mode:0o700});
  const tenant='fixture';
  const {provisionLedger}=await import(root+'/dist/src/receipt-store.js');
  provisionLedger(ledger,tenant);
  let child,url,id=0;
  async function boot(t=tenant){
    const env={PATH:process.env.PATH,HOME:dir,TMPDIR:dir,ALLOWED_CWDS:dir,DEFAULT_CWD:dir,
      ARTIFACT_SPOOL_DIR:dir+'/artifacts',HOST:'127.0.0.1',PORT:'0',LIFECYCLE_LOGS:'false',
      EXEC_RECEIPT_DIR:ledger,EXEC_RECEIPT_TENANT:t};
    child=fork(new URL(import.meta.url),[root,'--child'],{cwd:dir,env,execArgv:[],stdio:['ignore','ignore','ignore','ipc']});
    const [port]=await Promise.race([once(child,'message'),once(child,'exit').then(()=>{throw Error('server startup failed')})]);
    url='http://127.0.0.1:'+port+'/mcp';
  }
  async function stop(){
    if(child&&child.exitCode===null&&!child.signalCode){const e=once(child,'exit');child.kill('SIGKILL');await e;}
  }
  function opts(name,args){
    return {method:'POST',redirect:'error',headers:{'content-type':'application/json'},
      body:JSON.stringify({jsonrpc:'2.0',id:++id,method:'tools/call',params:{name,arguments:args}}),signal:AbortSignal.timeout(6000)};
  }
  async function rpc(name,args={}){
    const response=await fetch(url,opts(name,args));
    check(response.status===200,'bad direct HTTP');
    const body=await response.json();check(body.result && !body.error,'RPC envelope error');return body.result;
  }
  async function handle(){
    const h=(await rpc('begin_task')).structuredContent?.task_handle;
    check(h,'no task handle');return h;
  }
  async function lost(args){
    let forwarded=0,ended=false,upstreamCode=0,bytes=0,lost=false;
    const proxy=createServer((req,res)=>{
      forwarded++;
      const back=request(url,{method:'POST',headers:{'content-type':'application/json'}},upstream=>{
        upstreamCode=upstream.statusCode;
        // Count and discard the response stream. Never parse its body, never expose an exec_id.
        upstream.on('data',chunk=>{bytes+=chunk.length});
        upstream.once('end',()=>{ended=true;res.destroy();});
        upstream.once('error',()=>res.destroy());
      });
      back.once('error',()=>res.destroy());
      req.pipe(back);
    });
    proxy.listen(0,'127.0.0.1');await once(proxy,'listening');
    try{
      await fetch('http://127.0.0.1:'+proxy.address().port+'/mcp',opts('start_exec',args));
    }catch(e){lost=e.cause?.code==='UND_ERR_SOCKET'||e.cause?.code==='ECONNRESET';}
    finally{proxy.closeAllConnections();await new Promise(r=>proxy.close(r));}
    check(forwarded===1 && ended && upstreamCode===200 && bytes>0 && lost,'did not prove full upstream response + downstream disconnect');
    console.log('PASS single HTTP forward, upstream 200 body discarded without parsing, downstream socket disconnected');
  }
  async function run(){
    await boot();
    const h=await handle();
    const cases=[0,17].map((code,i)=>{
      const marker=dir+'/hit-'+i;
      return {code,marker,args:{operation_id:randomUUID(),shell:'sh',command:'echo 1 >> '+marker+'; exit '+code}};
    });
    function oneEach(){return cases.every(c=>existsSync(c.marker)&&readFileSync(c.marker,'utf8')==='1\n');}
    for(const c of cases)await lost({...c.args,task_handle:h});
    for(let i=0;i<60&&!oneEach();i++)await delay(50);
    check(oneEach(),'missing or duplicated initial side effect');
    await delay(800);await stop();
    let denied = false;
    try { await boot('wrong-tenant'); } catch (err) { denied = err.message === 'server startup failed'; }
    check(denied && oneEach(), 'wrong tenant must fail before listen');
    await stop();
    console.log('PASS wrong tenant prevented startup; no new effects');
    await boot();
    const next=await handle();check(next!==h,'task handle unchanged');
    for(const c of cases){
      const response=await rpc('get_exec_receipt',{operation_id:c.args.operation_id});
      const row=response.structuredContent,expected=c.code===0?'completed':'failed';
      check(!response.isError && row?.found && row.status===expected && row.exit_code===c.code,'recovery mismatch case '+c.code);
      const replay=await rpc('start_exec',{...c.args,task_handle:next});
      check(!replay.isError && replay.structuredContent?.status===expected,'replay mismatch case '+c.code);
      console.log('PASS new process lookup by operation_id only: '+expected+' / '+c.code);
    }
    await delay(550);check(oneEach(),'duplicate dispatch after recovery');
    console.log('PASS one effect per operation after replay; no exec_id used for lookup');
  }
  const timer=setTimeout(()=>{child?.kill('SIGKILL');process.exit(124)},26000);
  try{await run()}catch(e){console.error('FAIL',e.message);process.exitCode=1}finally{clearTimeout(timer);await stop()}
}
