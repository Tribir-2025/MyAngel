import test, {type TestContext} from 'node:test'
import assert from 'node:assert/strict'
import {createServer} from 'node:http'
import {once} from 'node:events'
import {boundedLifetime, checkNative, nativeOpenCode, type OpenCodeHost} from '../src/native.ts'
import {NodeHost} from '../../host-node/src/workspace.ts'
import {dispatch, EngineRestartError} from '../../core/src/dispatcher.ts'
import {Worker} from '../../core/src/worker.ts'

const proof = {approved:true, version:'2.5.1', sessionStore:'memory', isolation:'attempt', sha256:'a'.repeat(64)}

async function fixture(t:TestContext, mode='', timeout=3000) {
  const task = {task_id:crypto.randomUUID(),project_id:crypto.randomUUID(),user_id:crypto.randomUUID(),account_generation:1}
  const operation = crypto.randomUUID()
  const attempt = crypto.randomUUID()
  const calls:string[] = []
  let claims = 0
  const inputs:unknown[] = []
  const waiting = Promise.withResolvers<void>()
  const server = createServer(async (req,res) => {
    const url = req.url!
    calls.push(req.method+' '+url)
    let body = ''
    for await (const chunk of req) body += chunk
    if (body) inputs.push(JSON.parse(body))
    if (req.headers.authorization !== 'Basic ZmFrZTpmYWtl') return res.writeHead(401).end()
    function send(value:unknown) {
      res.writeHead(200,{'Content-Type':'application/json'}).end(JSON.stringify(value))
    }
    switch (url) {
      case '/api/info':
        if(mode==='holdInfo'){waiting.resolve();return}
        if (mode==='redirect') return res.writeHead(302,{location:'/other'}).end()
        return send({version:mode==='drift'?'2.5.2':'2.5.1'})
      case '/api/session':
        if(mode==='creating'){
          waiting.resolve()
          await new Promise(resolve=>setTimeout(resolve,60))
        }
        return send({data:{id:'ses_1',
        title:mode==='untitled'?undefined:mode==='renamed'?'other':JSON.parse(body).title}})
      case '/api/session/ses_1/prompt':
        return send({data:{type:'user',sessionID:mode==='foreign'?'ses_other':'ses_1',id:'msg_1'}})
      case '/api/experimental/session/ses_1/wait':
        waiting.resolve()
        if (mode==='hang') return
        return res.writeHead(204).end()
      case '/api/session/ses_1/context':
        if (mode==='oversize') return send({data:'x'.repeat(1024*1024)})
        return send({data:[
          {type:'user',id:mode==='other'?'msg_other':'msg_1',text:mode==='wrongText'?'其他问题':mode==='polled'?'本次任务':'合成问题'},
          ...(mode==='middleTool'?[{type:'assistant',finish:'tool-calls',content:[{type:'tool'}]}]:[]),
          ...(mode==='middleError'?[{type:'assistant',finish:'error',error:{},content:[]}]:[]),
          ...(mode==='middleText'?[{type:'assistant',finish:'stop',content:[{type:'text',text:'其他答复'}]}]:[]),
          {type:'assistant',finish:mode==='length'?'length':mode==='toolFinish'?'tool-calls':'stop',content:[
            ...(mode==='toolPart'?[{type:'tool'}]:[]),
            {type:'reasoning',text:'内部推理'},{type:'text',text:'合成答复'}
          ]},
          {type:'idle',outcome:mode==='failed'?'failed':'succeeded'}
        ]})
      case '/api/session/ses_1/interrupt?resume=false': return send({interrupted:true})
      case '/api/session/ses_1': return res.writeHead(mode==='dirty'?500:204).end()
      default: return res.writeHead(404).end()
    }
  })
  server.listen(0,'127.0.0.1')
  await once(server,'listening')
  t.after(()=>{server.close();server.closeAllConnections()})
  const port = (server.address() as {port:number}).port
  const host = new NodeHost()
  const launcher:OpenCodeHost = {
    async probe(){ return proof },
    create(id) {
      assert.equal(id,attempt)
      return {
        async start(){
          if (mode==='slowStart') return new Promise<never>(()=>{})
          return {port,authorization:'Basic ZmFrZTpmYWtl',directory:'/isolated',attempt_id:id,
            ...proof, sha256:mode==='changed'?'b'.repeat(64):proof.sha256, sessionStore:mode==='disk'?'disk':'memory'}
        },
        async dispose(){ calls.push('dispose');if (mode==='hung') return new Promise<never>(()=>{});return mode!=='residue' }
      }
    },
    async prompt(id){ assert.equal(id,attempt);calls.push('prompt');return '合成问题' }
  }
  const engine = nativeOpenCode(launcher,timeout)
  const worker = new Worker({
    async connect(){},
    async status(){return {task_id:task.task_id,status:'pending',operation_id:null}},
    async claim(_,owner){
      claims++
      const end = new Date(Date.now()+30000).toISOString()
      return {...task,owner,attempt_id:attempt,owner_generation:1,expires_at:end,deadline:end}
    },
    async renew(){throw Error('unexpected_renew')},
    async release(){calls.push('release');return {task_id:task.task_id,status:'pending',operation_id:null}},
    async submit(_,id,summary){
      calls.push('submit '+summary)
      return {task_id:task.task_id,status:'completed',operation_id:id}
    }
  },host,engine,1)
  await worker.start()
  return {worker,engine,attempt,host,calls,inputs,waiting,launcher,claims:()=>claims,run:()=>worker.execute(task,operation)}
}

test('V2 原生 HTTP 只下发临时提示，只在清理后提交本轮最终文本',async t=>{
  const f = await fixture(t)
  await f.run()
  assert.deepEqual(f.calls,[
    'GET /api/info','POST /api/session','prompt','POST /api/session/ses_1/prompt',
    'POST /api/experimental/session/ses_1/wait','GET /api/session/ses_1/context',
    'DELETE /api/session/ses_1','dispose','submit 合成答复'
  ])
  assert.deepEqual(f.inputs,[{location:{directory:'/isolated'},title:'MyAngel'},{text:'合成问题'}])
  assert.equal(f.host.metrics().active,0)
})

for (const mode of ['redirect','drift','disk','changed','dirty','residue','hung','failed','length','oversize']) {
  test('V2 拒绝异常结果并先回收再归还租约 '+mode,async t=>{
    const f = await fixture(t,mode)
    await assert.rejects(f.run())
    assert.deepEqual(f.calls.slice(-2),['dispose','release'])
    if (mode==='redirect') assert.ok(!f.calls.includes('GET /other'))
    if (['redirect','drift','disk','changed'].includes(mode)) assert.ok(!f.calls.includes('prompt'))
    if (['redirect','drift','disk','changed','dirty','residue','hung'].includes(mode)) assert.ok(f.host.quarantined)
    assert.equal(f.host.metrics().active,0)
  })
}

for (const mode of ['foreign','other','wrongText','middleTool','middleError','middleText','toolPart','toolFinish']) {
  test('V2 会话或单轮边界异常时隔离宿主，禁止提交和后续认领 '+mode,async t=>{
    const f = await fixture(t,mode)
    await assert.rejects(f.run())
    assert.ok(!f.calls.some(call=>call.startsWith('submit ')))
    assert.deepEqual(f.calls.slice(-2),['dispose','release'])
    assert.ok(f.host.quarantined)
    assert.equal(f.worker.health().ready,false)
    await assert.rejects(f.run(),/not_ready/)
    assert.equal(f.claims(),1)
  })
}

for (const drain of [true,false]) {
  test('V2 '+(drain?'排空':'超时')+' 使用独立信号中断和清理',async t=>{
    const f = await fixture(t,'hang',drain?3000:500)
    const done = assert.rejects(f.run(),drain?/draining/:/engine_timeout/)
    if (drain) {
      await Promise.race([f.waiting.promise,done])
      await f.worker.drain()
    }
    await done
    assert.deepEqual(f.calls.slice(-4),[
      'POST /api/session/ses_1/interrupt?resume=false','DELETE /api/session/ses_1','dispose','release'
    ])
    assert.equal(f.host.metrics().active,0)
  })
}

test('V2 启动挂起仍须回收实例',async t=>{
  const f = await fixture(t,'slowStart',100)
  await assert.rejects(f.run(),/engine_timeout/)
  assert.deepEqual(f.calls,['dispose','release'])
})

test('V2 缺来源或隔离证明无法通过探针',async ()=>{
  for (const bad of [{approved:false},{sha256:''},{isolation:'shared'},{sessionStore:'disk'}]) {
    const adapter = nativeOpenCode({
      async probe(){return {...proof,...bad}},
      create(){throw Error('unexpected_start')},
      async prompt(){throw Error('unexpected_prompt')}
    })
    await assert.rejects(adapter.probe(),/engine_unverified/)
  }
})

test('T04 原生引擎优先使用已领取尝试的输入，不调用旧提示源',async t=>{
  const f = await fixture(t,'polled')
  const result = await dispatch(new AbortController().signal,f.host,f.engine,proof.version,f.attempt,'本次任务')
  assert.equal(result.summary,'合成答复')
  assert.deepEqual(f.inputs,[{location:{directory:'/isolated'},title:'MyAngel'},{text:'本次任务'}])
  assert.ok(!f.calls.includes('prompt'))
})

for(const mode of ['untitled','renamed']) {
  test('V2 未确认固定标题时清理会话，用户输入不会进入自动命名 '+mode,async t=>{
    const f=await fixture(t,mode)
    await assert.rejects(f.run(),/engine_session/)
    assert.deepEqual(f.calls,[
      'GET /api/info','POST /api/session','DELETE /api/session/ses_1','dispose','release'
    ])
    assert.deepEqual(f.inputs,[{location:{directory:'/isolated'},title:'MyAngel'}])
    assert.ok(f.host.quarantined)
    assert.equal(f.host.metrics().active,0)
  })
}

test('创建响应未到时排空仍删除已创建会话，不读取正文',async t=>{
  const f=await fixture(t,'creating')
  const done=assert.rejects(f.run(),/draining/)
  await Promise.race([f.waiting.promise,done])
  await f.worker.drain()
  await done
  assert.deepEqual(f.calls,['GET /api/info','POST /api/session','DELETE /api/session/ses_1','dispose','release'])
  assert.equal(f.host.metrics().active,0)
})

test('旧引擎排空后仅重建一次，取消者不再交付，轮换失败不复用旧进程',async()=>{
  let starts=0,calls=0
  const first=Promise.withResolvers<void>()
  const refreshed=Promise.withResolvers<void>()
  const run=boundedLifetime(async()=>{
    if(++starts>1)throw Error('failed')
    await refreshed.promise
  },2,2)
  const signal=new AbortController().signal
  const count=async()=>{calls++}
  const a=run(signal,()=>first.promise)
  await run(signal,count)
  const cancel=new AbortController()
  const b=run(cancel.signal,count)
  const c=run(signal,count)
  const d=run(signal,count)
  cancel.abort()
  await assert.rejects(b)
  assert.deepEqual([starts,calls],[0,1])
  first.resolve()
  await a
  assert.deepEqual([starts,calls],[1,1])
  refreshed.resolve()
  await Promise.all([c,d])
  assert.deepEqual([starts,calls],[1,3])
  await assert.rejects(run(signal,count),/failed/)
  await assert.rejects(run(signal,count),/failed/)
  assert.deepEqual([starts,calls],[2,3])
})

test('同批跨过轮换目标时仍可并行，到自然空档再换进程',async()=>{
  const signal=new AbortController().signal
  let rotations=0
  const run=boundedLifetime(async()=>{rotations++},2,4)
  const together=Promise.withResolvers<void>()
  await run(signal,async()=>{})
  const waiting=run(signal,()=>together.promise)
  await run(signal,async()=>{together.resolve()})
  await waiting
  assert.equal(rotations,0)
  await run(signal,async()=>{assert.equal(rotations,1)})
})

test('本机版本查询已到达但无响应，确认清理后按超时重建',async t=>{
  const {launcher,attempt,waiting,calls}=await fixture(t,'holdInfo')
  const controller=new AbortController()
  const timeout=AbortSignal.timeout.bind(AbortSignal)
  t.mock.method(AbortSignal,'timeout',(ms:number)=>ms===6500?controller.signal:timeout(ms))
  const checking=checkNative(launcher,attempt)
  await waiting.promise
  controller.abort(new DOMException('timeout','TimeoutError'))
  await assert.rejects(checking,EngineRestartError)
  assert.deepEqual(calls,['GET /api/info','dispose'])
})

test('常驻引擎默认两百次遇空即换，连续满载两百五十次先排空',async()=>{
  let rotations=0
  const run=boundedLifetime(async()=>{rotations++})
  const signal=new AbortController().signal
  const done=async()=>{}
  for(let i=0;i<200;i++)await run(signal,done)
  assert.equal(rotations,0)
  await run(signal,done)
  assert.equal(rotations,1)
  const last=Promise.withResolvers<void>()
  const active=run(signal,()=>last.promise)
  for(let i=2;i<250;i++)await run(signal,done)
  let delivered=false
  const queued=run(signal,async()=>{delivered=true})
  assert.equal(delivered,false)
  assert.equal(rotations,1)
  last.resolve()
  await Promise.all([active,queued])
  assert.equal(delivered,true)
  assert.equal(rotations,2)
})

test('匿名内存越线不中断同批五个请求，空档后只共用一次轮换',async()=>{
  const signal=new AbortController().signal
  let anon=443,arrived=0,delivered=0,rotations=0
  const run=boundedLifetime(async()=>{rotations++},200,250,
    ()=>'file 490000000\ninactive_anon 410000000\nanon '+(anon*1024*1024)+'\n')
  for(let i=0;i<64;i++)await run(signal,async()=>{})
  anon=423
  for(let i=0;i<6;i++)await run(signal,async()=>{})
  // 已经进入两个请求时第 72 次抽样触线，外部服务必须等本批五个请求全部到达才能答复。
  anon=453
  const reply=Promise.withResolvers<void>()
  const wave=Array.from({length:5},()=>run(signal,async()=>{
    arrived++
    await reply.promise
    delivered++
  }))
  const beforeReply=arrived
  anon=128
  reply.resolve()
  await Promise.all(wave)
  assert.equal(beforeReply,5)
  assert.deepEqual([delivered,rotations],[5,0])
  await Promise.all([run(signal,async()=>{}),run(signal,async()=>{})])
  assert.equal(rotations,1)
})

test('持续内存压力只放行二十次且不突破硬上限，排空前不换代',async()=>{
  const signal=new AbortController().signal
  for(const [at,extra] of [[64,20],[248,2]]){
    let pressure=false,rotations=0,admitted=0
    const run=boundedLifetime(async()=>{rotations++},200,250,
      ()=>pressure?'anon 475004928\n':'anon 104857600\n')
    const reply=Promise.withResolvers<void>()
    const prior=run(signal,()=>reply.promise)
    for(let i=1;i<at;i++)await run(signal,async()=>{})
    pressure=true
    const wave=Array.from({length:extra+2},()=>run(signal,async()=>{admitted++}))
    const beforeReply=[admitted,rotations]
    reply.resolve()
    await Promise.all([prior,...wave])
    assert.deepEqual(beforeReply,[extra,0])
    assert.deepEqual([admitted,rotations],[extra+2,1])
  }
})

test('内存采样失败或缺少匿名统计时仍按调用次数轮换',async()=>{
  const signal=new AbortController().signal
  let reads=0,rotations=0
  const run=boundedLifetime(async()=>{rotations++},96,120,()=>{
    if(++reads===1)throw Error('stat')
    return 'file 470000000\ninactive_anon 450000000\n'
  })
  for(let i=0;i<96;i++)await run(signal,async()=>{})
  assert.equal(rotations,0)
  assert.ok(reads>=2)
  await run(signal,async()=>{})
  assert.equal(rotations,1)
})

test('空闲时检测到匿名内存越线，下一次执行前立即轮换',async()=>{
  const signal=new AbortController().signal
  let rotations=0
  const run=boundedLifetime(async()=>{rotations++},undefined,undefined,()=>'anon 461373440\n')
  for(let i=0;i<64;i++)await run(signal,async()=>{})
  assert.equal(rotations,0)
  await run(signal,async()=>{assert.equal(rotations,1)})
})
