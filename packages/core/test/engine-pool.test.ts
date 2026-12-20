import {test} from 'node:test'
import assert from 'node:assert/strict'
import {randomUUID} from 'node:crypto'
import {startEnginePool} from '../src/engine-pool.ts'
import {type EnginePort,EngineIsolationError,EngineRestartError} from '../src/dispatcher.ts'

const workspace={write(){},candidate(){return {summary:''}}}
function stub(overrides:Partial<EnginePort>={}):EnginePort{
  return {requiresModel:true,settlesOnAbort:true,stats:()=>({starts:1,active:0}),async close(){},
    async probe(){return {approved:true,version:'2.5.1',sessionStore:'memory',isolation:'attempt'}},
    async run(){},...overrides}
}

test('单机调度 100 引擎、1000 工程、10000 会话，分批执行并精确归还',async t=>{
  const gate=Promise.withResolvers<void>()
  const projects=Array.from({length:1000},()=>randomUUID())
  const ids=new Set<string>()
  const seen=new Set<string>()
  const load=Array(100).fill(0)
  const signal=AbortSignal.timeout(30000)
  let n=0,disposed=0
  const pool=await startEnginePool(100,100,()=>{
    const index=n++
    return stub({
      async close(){disposed++},
      async run(_workspace,_signal,id,_prompt,_complete,project){
        assert.ok(id && project && !ids.has(id))
        seen.add(project)
        ids.add(id)
        assert.ok(++load[index]<=10)
        await gate.promise
        load[index]--
      }
    })
  })
  const start=performance.now()
  const runs=Array.from({length:10000},(_,i)=>pool.run(workspace,signal,randomUUID(),'合成',undefined,projects[i%1000]))
  const registered=performance.now()
  const state=pool.stats!()
  assert.deepEqual(state,{starts:100,sessions:0,processes:100,active:1000,managed:10000,waiting:9000,projects:1000,load:Array(100).fill(10)})
  await assert.rejects(pool.run(workspace,signal,randomUUID()),/busy/)
  gate.resolve()
  await Promise.all(runs)
  t.diagnostic(JSON.stringify({registered_ms:registered-start,elapsed_ms:performance.now()-start,rss:process.memoryUsage().rss}))
  assert.equal(ids.size,10000)
  assert.equal(seen.size,1000)
  assert.deepEqual(pool.stats!(),{starts:100,sessions:0,processes:100,active:0,managed:0,waiting:0,projects:0,load:Array(100).fill(0)})
  await pool.close!()
  assert.equal(disposed,100)
})

test('同工程就近运行，满载分流，排队取消不占用或重复释放执行位',async()=>{
  const gate=Promise.withResolvers<void>()
  const owners:number[]=[]
  let index=0
  const pool=await startEnginePool(2,4,()=>{
    const i=index++
    return stub({async run(){owners.push(i);await gate.promise}})
  },2)
  const project=randomUUID(), id=randomUUID(), signal=AbortSignal.timeout(5000)
  const run=(key=project,s=signal,attempt=randomUUID())=>pool.run(workspace,s,attempt,'同文',undefined,key)
  const active=[run(),run(),run(),run(randomUUID())]
  const stop=new AbortController()
  const waiting=run(project,stop.signal,id)
  await assert.rejects(run(project,signal,id),/invalid_attempt/)
  stop.abort()
  await assert.rejects(waiting)
  gate.resolve()
  await Promise.all(active)
  assert.deepEqual(owners,[0,0,1,1])
  assert.equal(pool.stats!().active,0)
  await pool.close!()
  await assert.rejects(run(),/engine_closed/)
})

test('唤醒排队请求后故障进程立即冷却，等候健康进程空位并且只执行一次',async t=>{
  const gates=Array.from({length:4},()=>Promise.withResolvers<void>())
  const owners:number[]=[]
  const project=randomUUID()
  let n=0
  const pool=await startEnginePool(2,3,()=>{
    const index=n++
    return stub({run(){
      owners.push(index)
      return gates[owners.length-1]?.promise??Promise.resolve()
    }})
  },2)
  t.mock.timers.enable({apis:['setTimeout']})
  const runs=Array.from({length:5},()=>pool.run(workspace,AbortSignal.timeout(5000),randomUUID(),'合成',undefined,project))
  const results=Promise.allSettled(runs)
  try{
    await new Promise(resolve=>setImmediate(resolve))
    assert.deepEqual(owners,[0,0,1,1])
    assert.equal(pool.stats!().waiting,1)
    // 第一个释放许可并唤醒，第二个在等待者恢复前使同进程进入冷却。
    gates[0].reject(Error('withdrawn'))
    gates[1].reject(new EngineRestartError('engine_restart'))
    await new Promise(resolve=>setImmediate(resolve))
    assert.equal(pool.stats!().waiting,1)
    gates[2].resolve()
    gates[3].resolve()
    assert.deepEqual((await results).map(result=>result.status),
      ['rejected','rejected','fulfilled','fulfilled','fulfilled'])
    assert.deepEqual(owners,[0,0,1,1,1])
    assert.equal(pool.stats!().managed,0)
    assert.equal(pool.stats!().active,0)
  }finally{
    for(const gate of gates)gate.resolve()
    await pool.close!()
    await results
  }
})

test('启动校验失败回收整批，空闲故障撤销就绪并拒绝等待中的任务',async()=>{
  let n=0,disposed=0
  await assert.rejects(startEnginePool(4,10,()=>stub({
    async close(){disposed++},
    ...(n++===1?{async probe(){throw Error('boot')}}:{})
  })),/boot/)
  assert.equal(disposed,2)
  const gate=Promise.withResolvers<void>()
  const failure=new AbortController()
  const pool=await startEnginePool(1,2,()=>stub({isolationFailure:failure.signal,async run(){await gate.promise}}),1)
  const run=()=>pool.run(workspace,AbortSignal.timeout(5000),randomUUID())
  const current=run()
  const waiting=run()
  await new Promise(resolve=>setImmediate(resolve))
  failure.abort(new EngineIsolationError('engine_crash'))
  await assert.rejects(waiting,/engine_closed/)
  await assert.rejects(run(),/engine_crash/)
  gate.resolve()
  await assert.rejects(current,/engine_crash/)
  await pool.close!()
})
test('隔离故障自动回收其他进程，停服等待同一份回执',async()=>{
  const finished=Promise.withResolvers<void>()
  const crash=new AbortController()
  let n=0,closed=0
  const pool=await startEnginePool(2,10,()=>stub({
    isolationFailure:n++===0?crash.signal:undefined,
    async close(){closed++;await finished.promise}
  }))
  crash.abort(new EngineIsolationError('engine_crash'))
  await new Promise(resolve=>setImmediate(resolve))
  assert.equal(closed,2)
  const closing=pool.close!()
  assert.equal(closing,pool.close!())
  finished.resolve()
  await closing
  assert.equal(closed,2)
})

test('拒绝超出验证范围的同时执行量，启动取消不再创建后续进程',async()=>{
  await assert.rejects(startEnginePool(1,100,stub,21),/invalid_capacity/)
  let created=0,closed=0
  const stop=new AbortController()
  await assert.rejects(startEnginePool(100,10,()=>{
    created++
    return stub({async probe(){stop.abort();throw Error('stop')},async close(){closed++}})
  },10,stop.signal))
  assert.equal(created,2)
  assert.equal(closed,2)
})

test('单机可登记千进程，越界配置在创建首个进程前失败',async()=>{
  let created=0,closed=0
  const make=()=>{created++;return stub({async close(){closed++}})}
  await assert.rejects(startEnginePool(1001,100,make),/invalid_capacity/)
  await assert.rejects(startEnginePool(1,101,make),/invalid_capacity/)
  assert.equal(created,0)
  const pool=await startEnginePool(1000,100,make)
  assert.equal(pool.stats!().processes,1000)
  await pool.close!()
  assert.equal(closed,1000)
})

test('连续负载中跳过队中取消，排空和全取消后新一轮仍按序运行',async()=>{
  const seen:string[]=[]
  const pool=await startEnginePool(1,100,()=>stub({async run(_work,_signal,id){assert.ok(id);seen.push(id)}}),1)
  try{
    for(const mode of ['部分','全部','保留']){
      const ids=Array.from({length:100},()=>randomUUID())
      const stops=ids.map(()=>new AbortController())
      const runs=ids.map((id,i)=>pool.run(workspace,stops[i].signal,id,'同文'))
      for(let i=1;i<ids.length;i++)if(mode==='全部'||(mode==='部分'&&i%2))stops[i].abort()
      const results=await Promise.allSettled(runs)
      assert.deepEqual(results.map(r=>r.status==='rejected'),stops.map(s=>s.signal.aborted))
      assert.deepEqual(seen.splice(0),ids.filter((_,i)=>!stops[i].signal.aborted))
      assert.equal(pool.stats!().managed,0)
    }
  }finally{await pool.close!()}
})
