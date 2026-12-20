import assert from 'node:assert/strict'
import {createHash,randomUUID} from 'node:crypto'
import {EventEmitter} from 'node:events'
import {readFile} from 'node:fs/promises'
import {registerHooks} from 'node:module'
import {PassThrough} from 'node:stream'
import test from 'node:test'
import {dispatch,EngineIsolationError} from '../../core/src/dispatcher.ts'
import {startEnginePool} from '../../core/src/engine-pool.ts'
import {NodeHost} from '../../host-node/src/workspace.ts'

// 只替换 Docker 启动边界。探针、状态帧、异步回收、进程重建和池调度均走正式实现。
export function containerUnit(config:{launch:()=>unknown}){return config.launch()}
const supported=process.platform==='linux' && process.arch==='x64' && !!process.getuid?.()
async function fixture(cleanup:()=>Promise<void>,restart?:'eof'|'crashed'|'timeout'|'invalid',width=1){
  const unit=new URL('../src/unit.ts',import.meta.url).href
  const hooks=registerHooks({resolve(specifier,context,next){
    if(context.parentURL===unit && specifier==='./container.ts')return {url:import.meta.url,shortCircuit:true}
    return next(specifier,context)
  }})
  const {isolatedOpenCode}=await import('../src/systemd.ts').finally(()=>hooks.deregister())
  const executable='/usr/bin/env'
  const sha256=createHash('sha256').update(await readFile(executable)).digest('hex')
  const children:PassThrough[]=[]
  const handshake=Promise.withResolvers<void>()
  const approval={before:async(_index:number)=>{}}
  const launch=(index:number)=>{
    const child=Object.assign(new EventEmitter(),{stdin:new PassThrough(),stdout:new PassThrough()})
    const fault=index===0 && children[index] ? restart : undefined
    children[index]=child.stdout
    child.stdout.write('ready\n')
    child.stdin.on('data',chunk=>{
      const {attempt,shared,answer,stop}=JSON.parse(chunk)
      if(stop){
        child.stdout.end()
        child.emit('close',0)
      }else if(shared && fault){
        restart=undefined
        handshake.resolve()
        child.stdout.write('verified\n')
        if(fault==='eof')child.stdout.end()
        if(fault==='crashed')child.stdout.write('crashed\n')
        if(fault==='invalid')child.stdout.write('online extra\n')
      }else if(shared)child.stdout.write('verified\nonline\n')
      else child.stdout.write((answer?'ok ':'complete ')+attempt+'\n')
    })
    return {child,cleanup:index===0?cleanup:async()=>{}}
  }
  const proof={approved:true,version:'2.5.1',sessionStore:'memory',isolation:'attempt',executable,sha256}
  let count=0
  const pool=await startEnginePool(2,2,()=>{
    const index=count++
    const config={daemon:'rootless' as const,image:'sha256:'+'0'.repeat(64),launch:()=>launch(index)}
    return isolatedOpenCode(async()=>{await approval.before(index);return proof},undefined,config)
  },width)
  const host=new NodeHost()
  const run=(complete:(signal:AbortSignal)=>Promise<string>,signal=AbortSignal.timeout(5000),project=randomUUID())=>dispatch(
    signal,host,pool,'2.5.1',randomUUID(),'合成请求',undefined,complete,project)
  return {pool,host,children,run,proof,handshake,approval}
}

test('常驻进程崩溃只撤销本进程，回收后重建，其他进程、排队和新任务继续交付',
  {skip:!supported,timeout:10000},async()=>{
  const cleaning=Promise.withResolvers<void>()
  const cleaned=Promise.withResolvers<void>()
  const {pool,host,children,run}=await fixture(()=>{cleaning.resolve();return cleaned.promise})
  const started=Promise.withResolvers<void>()
  const healthy=Promise.withResolvers<string>()
  const late=Promise.withResolvers<string>()
  let canceled=0,calls=0
  const first=run(async signal=>{
    calls++
    signal.addEventListener('abort',()=>canceled++)
    started.resolve()
    return late.promise
  })
  const other=run(()=>healthy.promise)
  const queued=run(async()=>'排队答复')
  const results=Promise.allSettled([first,other,queued])
  try{
    await started.promise
    assert.equal(pool.stats!().waiting,1)
    children[0].write('crashed\n')
    await cleaning.promise
    assert.equal(pool.isolationFailure!.aborted,false)
    assert.equal(canceled,1)
    assert.equal(pool.stats!().starts,2)
    cleaned.resolve()
    assert.deepEqual(await queued,{summary:'排队答复'})
    assert.equal(pool.stats!().starts,3)
    late.resolve('旧尝试迟到')
    healthy.resolve('在途答复')
    const [failed,unchanged]=await results
    assert.equal(failed.status,'rejected')
    assert.equal(calls,1)
    assert.deepEqual(unchanged,{status:'fulfilled',value:{summary:'在途答复'}})
    assert.deepEqual(await run(async()=>'新答复'),{summary:'新答复'})
    assert.deepEqual(host.metrics(),{active:0,allocated:4,disposed:4,quarantined:false})
    assert.equal(pool.stats!().managed,0)
  }finally{
    cleaned.resolve()
    healthy.resolve('在途答复')
    late.resolve('旧尝试迟到')
    await results
    await pool.close!().catch(()=>{})
  }
})

test('回收期间取消的请求不重启进程，后续有效请求才重建',{skip:!supported,timeout:10000},async()=>{
  for(const next of [false,true]){
    const cleaning=Promise.withResolvers<void>()
    const cleaned=Promise.withResolvers<void>()
    const {pool,children,run}=await fixture(()=>{cleaning.resolve();return cleaned.promise})
    try{
      children[0].write('crashed\n')
      await cleaning.promise
      const controller=new AbortController()
      const canceled=assert.rejects(run(async()=>assert.fail(),controller.signal),/withdrawn/)
      await new Promise(resolve=>setImmediate(resolve))
      assert.equal(pool.stats!().managed,1)
      controller.abort(Error('withdrawn'))
      cleaned.resolve()
      await canceled
      assert.equal(pool.isolationFailure!.aborted,false)
      if(next)assert.deepEqual(await run(async()=>'有效答复'),{summary:'有效答复'})
    }finally{
      cleaned.resolve()
      // 停服会等已发起的异步启动全部结算，避免过早读取启动数而漏报。
      await pool.close!()
    }
    assert.equal(pool.stats!().starts,next?3:2)
  }
})

for(const fault of ['eof','crashed','timeout'] as const){
  test('重建时再次中断，健康进程交付且故障进程限频恢复 '+fault,{skip:!supported,timeout:10000},async t=>{
    const {pool,host,children,run}=await fixture(async()=>{},fault)
    const started=Promise.withResolvers<void>()
    const healthy=Promise.withResolvers<string>()
    const firstStarted=Promise.withResolvers<void>()
    const first=run(()=>{firstStarted.resolve();return new Promise<string>(()=>{})})
    const other=run(()=>{started.resolve();return healthy.promise})
    const results=Promise.allSettled([first,other])
    try{
      // 两只都必须已开始处理，否则首个任务可能正在握手，自己先触发了重建。
      await Promise.all([started.promise,firstStarted.promise])
      children[0].write('crashed\n')
      await assert.rejects(first)
      if(fault==='timeout'){
        const timeout=AbortSignal.timeout.bind(AbortSignal)
        t.mock.method(AbortSignal,'timeout',(ms:number)=>timeout(ms===9500?50:ms))
      }
      t.mock.timers.enable({apis:['setTimeout']})
      let calls=0
      await assert.rejects(run(async()=>{calls++;return '不应调用'}))
      assert.equal(calls,0)
      assert.equal(pool.isolationFailure!.aborted,false)
      assert.equal(host.quarantined,false)
      const waiting=run(async()=>'排队交付')
      await new Promise(resolve=>setImmediate(resolve))
      assert.equal(pool.stats!().waiting,1)
      healthy.resolve('在途答复')
      assert.deepEqual((await results)[1],{status:'fulfilled',value:{summary:'在途答复'}})
      assert.deepEqual(await waiting,{summary:'排队交付'})
      for(let i=0;i<3;i++)assert.deepEqual(await run(async()=>'继续交付'),{summary:'继续交付'})
      assert.equal(pool.stats!().starts,2)
      t.mock.timers.tick(1000)
      assert.deepEqual(await run(async()=>'恢复交付'),{summary:'恢复交付'})
      assert.equal(pool.stats!().starts,3)
      assert.equal(pool.stats!().managed,0)
    }finally{
      healthy.resolve('退出')
      await pool.close!()
    }
  })
}

test('重建握手期间审批发生变化，禁止交付输入并隔离全池',{skip:!supported,timeout:10000},async()=>{
  const cleaned=Promise.withResolvers<void>()
  const {pool,host,children,run,proof,handshake}=await fixture(async()=>cleaned.resolve(),'timeout')
  let calls=0
  try{
    children[0].write('crashed\n')
    await cleaned.promise
    const pending=run(async()=>{calls++;return '不应调用'})
    await handshake.promise
    proof.sha256='0'.repeat(64)
    children[0].write('online\n')
    await assert.rejects(pending,/engine_changed/)
    assert.equal(calls,0)
    assert.equal(pool.isolationFailure!.aborted,true)
    assert.equal(host.quarantined,true)
  }finally{await pool.close!()}
})

test('启动者撤回后共享重建仍能触发冷却',{skip:!supported,timeout:10000},async t=>{
  const cleaned=Promise.withResolvers<void>()
  const recovered=Promise.withResolvers<void>()
  let count=0
  const {pool,children,run,handshake}=await fixture(async()=>{
    if(++count===1)cleaned.resolve()
    else recovered.resolve()
  },'timeout')
  t.mock.timers.enable({apis:['setTimeout']})
  try{
    children[0].write('crashed\n')
    await cleaned.promise
    const stop=new AbortController()
    const pending=assert.rejects(run(async()=>assert.fail(),stop.signal),/withdrawn/)
    await handshake.promise
    stop.abort(Error('withdrawn'))
    await pending
    children[0].end()
    await recovered.promise
    await new Promise(resolve=>setImmediate(resolve))
    assert.deepEqual(await run(async()=>'健康进程交付'),{summary:'健康进程交付'})
    assert.equal(pool.stats!().starts,2)
    t.mock.timers.tick(1000)
    assert.deepEqual(await run(async()=>'恢复交付'),{summary:'恢复交付'})
    assert.equal(pool.stats!().starts,3)
  }finally{await pool.close!()}
})

test('已占位的同进程任务在审批期间错过重建失败，不再触发第二次启动',{skip:!supported,timeout:10000},async t=>{
  const cleaned=Promise.withResolvers<void>()
  const {pool,children,run,handshake,approval}=await fixture(async()=>cleaned.resolve(),'timeout',2)
  const project=randomUUID()
  const blocked=Promise.withResolvers<void>()
  const proceed=Promise.withResolvers<void>()
  const release=Promise.withResolvers<string>()
  t.mock.timers.enable({apis:['setTimeout']})
  try{
    children[0].write('crashed\n')
    await cleaned.promise
    const pending=assert.rejects(run(async()=>assert.fail(),undefined,project),/engine_restart/)
    await handshake.promise
    let checks=0
    approval.before=async index=>{
      if(index===0 && ++checks===2){blocked.resolve();await proceed.promise}
    }
    const delayed=run(async()=>'交付',undefined,project)
    await blocked.promise
    children[0].end()
    await pending
    // 故障进程仍有一个任务卡在审批，健康进程的两个位此时都可服务。
    const healthy=Promise.all([run(()=>release.promise),run(()=>release.promise)])
    await new Promise(resolve=>setImmediate(resolve))
    const load=pool.stats!().load
    proceed.resolve()
    release.resolve('健康答复')
    await assert.rejects(delayed,/engine_restart/)
    assert.deepEqual(await healthy,[{summary:'健康答复'},{summary:'健康答复'}])
    assert.deepEqual(load,[1,2])
    assert.equal(pool.stats!().starts,2)
    assert.equal(pool.isolationFailure!.aborted,false)
    assert.deepEqual(await run(async()=>'健康进程交付'),{summary:'健康进程交付'})
    assert.equal(pool.stats!().starts,2)
  }finally{proceed.resolve();release.resolve('退出');await pool.close!()}
})

test('重建断流后清理未确认，停领并拒绝返回清理成功',{skip:!supported,timeout:10000},async()=>{
  const cleaned=Promise.withResolvers<void>()
  let calls=0
  const {pool,host,children,run}=await fixture(async()=>{
    if(++calls>1)throw Error('cleanup_failed')
    cleaned.resolve()
  },'eof')
  children[0].write('crashed\n')
  await cleaned.promise
  await assert.rejects(run(async()=>assert.fail()),/cleanup_failed/)
  assert.equal(pool.isolationFailure!.aborted,true)
  assert.equal(host.quarantined,true)
  await assert.rejects(pool.close!(),/cleanup_failed/)
})

test('重建时握手帧错配仍隔离全池',{skip:!supported,timeout:10000},async()=>{
  const cleaned=Promise.withResolvers<void>()
  const {pool,host,children,run}=await fixture(async()=>cleaned.resolve(),'invalid')
  try{
    children[0].write('crashed\n')
    await cleaned.promise
    await assert.rejects(run(async()=>assert.fail()),EngineIsolationError)
    assert.equal(pool.isolationFailure!.aborted,true)
    assert.equal(host.quarantined,true)
  }finally{await pool.close!()}
})

test('崩溃回收后审批摘要变更，禁止重建并隔离全池',{skip:!supported,timeout:10000},async()=>{
  const cleaned=Promise.withResolvers<void>()
  const {pool,host,children,run,proof}=await fixture(async()=>cleaned.resolve())
  try{
    children[0].write('crashed\n')
    await cleaned.promise
    proof.sha256='0'.repeat(64)
    await assert.rejects(run(async()=>assert.fail()),/engine_changed/)
    assert.equal(pool.stats!().starts,2)
    assert.equal(pool.isolationFailure!.aborted,true)
    assert.equal(host.quarantined,true)
  }finally{await pool.close!()}
})

for(const reason of ['cleanup_failed','engine_protocol']){
  test('常驻进程仍需全池隔离 '+reason,{skip:!supported,timeout:10000},async()=>{
    const {pool,children}=await fixture(async()=>{if(reason==='cleanup_failed')throw Error()})
    children[0].write(reason==='cleanup_failed'?'crashed\n':'crashed extra\n')
    await new Promise(resolve=>setImmediate(resolve))
    assert.ok(pool.isolationFailure!.reason instanceof EngineIsolationError)
    assert.equal(pool.isolationFailure!.reason.message,reason)
    await assert.rejects(pool.close!(),/cleanup_failed/)
  })
}

test('计划轮换单独计数，常驻容器未重建', {skip:!supported},async()=>{
  const {pool,children,run}=await fixture(async()=>{})
  try{
    children[0].write('rotated\n')
    await run(async()=>'答复')
    assert.equal(pool.stats!().starts,2)
    assert.equal(pool.stats!().rotations,1)
  }finally{await pool.close!()}
})
