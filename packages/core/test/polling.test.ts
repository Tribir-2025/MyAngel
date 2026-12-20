import test from 'node:test'
import assert from 'node:assert/strict'
import {setTimeout as delay} from 'node:timers/promises'
import {Worker} from '../src/worker.ts'
import {startEnginePool} from '../src/engine-pool.ts'
import {EngineIsolationError,type EnginePort} from '../src/dispatcher.ts'
import {ExecutionConnection} from '../../application/src/connection.ts'
import {NodeHost} from '../../host-node/src/workspace.ts'
import {startService} from '../../../apps/service/src/main.ts'

const task = {user_id:crypto.randomUUID(),project_id:crypto.randomUUID(),task_id:crypto.randomUUID(),account_generation:3}
const work = {...task,operation_id:crypto.randomUUID()}
const pending = {task_id:task.task_id,status:'pending',operation_id:null}
const completed = {...pending,status:'completed',operation_id:work.operation_id}
const proof = {approved:true,version:'test',sessionStore:'memory',isolation:'attempt'}
const input = '本次受权输入'
const engine:EnginePort = {
  async probe(){ return proof },
  async run(workspace,_signal,attempt,prompt){
    assert.equal(arguments.length,4)
    assert.equal(attempt,attemptId)
    assert.equal(prompt,input)
    workspace.write('答复')
  }
}
const attemptId = crypto.randomUUID()
type Body = Record<string,any>
function setup(change?:(path:string,body:Body,signal:AbortSignal)=>unknown, slots=1, implementation=engine) {
  const calls:{path:string,body:Body}[] = []
  const transport:typeof fetch = async (url,init) => {
    const path = String(url).replace('https://app.example/api/internal/execution/v1/','')
    assert.equal(new Headers(init?.headers).get('X-Execution-Service-Key'),'private-key')
    assert.equal(init?.redirect,'error')
    const body = JSON.parse(String(init?.body))
    calls.push({path,body})
    const result = await change?.(path,body,init!.signal!)
    if (result instanceof Response) return result
    if (result !== undefined) return Response.json(result)
    switch (path) {
      case 'capabilities': return Response.json({version:1,capabilities:body.required})
      case 'memory/claim': return Response.json({work:null})
      case 'next': return Response.json({work})
      case 'status': case 'release': return Response.json(pending)
      case 'claim': {
        const deadline = new Date(Date.now()+30000).toISOString()
        return Response.json({...task,owner:body.owner,owner_generation:1,attempt_id:attemptId,deadline,expires_at:deadline})
      }
      case 'input':return Response.json({attempt_id:attemptId,prompt:input})
      case 'submit':return Response.json(completed)
      default: throw Error('unexpected_route')
    }
  }
  const app = new ExecutionConnection('https://app.example','private-key',transport)
  const host = new NodeHost()
  return {app,host,calls,worker:new Worker(app,host,implementation,slots)}
}

test('T04 独立协商后只读发现，按当前归属领取，凭同一尝试的输入派发并按原操作提交',async()=>{
  const {worker,calls,host} = setup()
  await worker.start()
  assert.deepEqual(await worker.pollOnce(),completed)
  assert.deepEqual(calls.map(c=>c.path),['capabilities','capabilities','next','status','claim','input','submit'])
  assert.deepEqual(calls[0].body.required,['work.claim','work.renew','work.status','work.submit','work.release'])
  assert.deepEqual(calls[1].body,{version:1,required:['work.next','work.input']})
  const {owner} = calls[2].body
  assert.match(owner,/^[a-f0-9-]{36}$/)
  assert.deepEqual(calls[2].body,{owner,slots:1})
  assert.deepEqual(calls[3].body,task)
  assert.deepEqual(calls[4].body,{...task,owner,slots:1})
  const {lease} = calls[5].body
  assert.equal(lease.attempt_id,attemptId)
  assert.deepEqual(calls[5].body,{lease})
  assert.deepEqual(calls[6].body,{lease,operation_id:work.operation_id,summary:'答复'})
  assert.equal(host.metrics().active,0)
  assert.equal(worker.health().active,0)
})

test('T04 发现能力缺失不请求任务，恢复后空队列不认领，不影响原有直接执行',async()=>{
  let missing = true
  const {worker,calls} = setup((path,body)=>{
    if (path==='capabilities' && body.required.includes('work.next') && missing) return {version:1,capabilities:['work.next']}
    if (path==='next') return {work:null}
  },1,{...engine,async run(workspace,_signal,_attempt,prompt){assert.equal(prompt,undefined);workspace.write('直接执行')}})
  await worker.start()
  await assert.rejects(worker.pollOnce(),/missing_capabilities/)
  assert.equal(calls.some(c=>c.path==='next'),false)
  missing = false
  assert.equal(await worker.pollOnce(),null)
  assert.equal(calls.some(c=>c.path==='claim'),false)
  await worker.execute(task,work.operation_id)
  assert.equal(calls.some(c=>c.path==='input'),false)
})

test('T04 畸形发现或操作号不触发状态查询和认领',async()=>{
  for (const invalid of [undefined,{},[],{...work,task_id:''},{...work,account_generation:-1},{...work,operation_id:'x'}]) {
    const {worker,calls} = setup(path => path==='next'?{work:invalid}:undefined)
    await worker.start()
    await assert.rejects(worker.pollOnce(),/invalid_/)
    assert.equal(calls.at(-1)?.path,'next')
  }
})

test('T04 已完成操作只核对回执，提交后的断线不重发',async()=>{
  for (const existing of [true,false]) {
    let done=existing
    const {worker,calls} = setup(path=>{
      if (path==='status' && done) return completed
      if (path==='submit') {done=true;throw Error('lost')}
    })
    await worker.start()
    assert.deepEqual(await worker.pollOnce(),completed)
    assert.deepEqual(calls.slice(3).map(c=>c.path),existing?['status']:['status','claim','input','submit','status'])
  }
})

test('T04 输入尝试不符、空白、非法 Unicode 或超过 65536 UTF-8 字节均归还且不进入引擎',async()=>{
  for(const bad of [{attempt_id:crypto.randomUUID(),prompt:input},...[null,' ','\ud800','汉'.repeat(21846)].map(prompt=>({attempt_id:attemptId,prompt}))]){
    const {worker,calls,host} = setup(path=>path==='input'?bad:undefined)
    await worker.start()
    await assert.rejects(worker.pollOnce(),/invalid_input/)
    assert.equal(host.metrics().allocated,0)
    assert.deepEqual(calls.slice(-2).map(c=>c.path),['input','release'])
  }
})

test('T04 输入读取受租约保护，过期不分配工作区',async()=>{
  const {worker,calls,host} = setup(async(path,body,signal)=>{
    if (path==='claim'){
      const deadline = new Date(Date.now()+100).toISOString()
      return {...task,owner:body.owner,attempt_id:attemptId,owner_generation:1,expires_at:deadline,deadline}
    }
    if (path==='input') await delay(5000,undefined,{signal})
  })
  await worker.start()
  await assert.rejects(worker.pollOnce())
  assert.equal(host.metrics().allocated,0)
  assert.deepEqual(calls.slice(-2).map(c=>c.path),['input','release'])
})

test('T04 在途发现占用真实执行位，排空取消请求，迟到响应不能领取', {timeout:2500},async()=>{
  const waiting=Promise.withResolvers<void>()
  const {worker,calls}=setup(async(path,_body,signal)=>{
    if (path==='next'){
      waiting.resolve()
      await delay(5000,undefined,{signal}).catch(()=>{})
      return {work}
    }
  })
  await worker.start()
  const poll=assert.rejects(worker.pollOnce())
  await waiting.promise
  assert.equal(await worker.pollOnce(),null)
  await assert.rejects(worker.execute(task,work.operation_id),/busy/)
  assert.equal(calls.filter(c=>c.path==='next').length,1)
  await worker.drain()
  await poll
  assert.equal(calls.at(-1)?.path,'next')
  await assert.rejects(worker.pollOnce(),/not_ready/)
})

test('T04 常驻服务通过核准探针后从空队列继续轮询，满槽停止，排空取消输入并隔离凭据', {timeout:3500},async t=>{
  let discovered=0
  const reading=Promise.withResolvers<void>()
  const {app,calls}=setup(async(path,_body,signal)=>{
    if (path==='next' && ++discovered===1) return {work:null}
    if (path==='input') {
      reading.resolve()
      await delay(10000,undefined,{signal})
    }
  })
  const service=await startService(0,app,60000,engine,15,1)
  t.after(()=>service.close())
  await reading.promise
  await delay(50)
  assert.equal(discovered,2)
  const health=await (await fetch(service.origin+'/health')).text()
  assert.equal(JSON.parse(health).active,1)
  assert.equal((await fetch(service.origin+'/ready')).status,200)
  for (const value of ['private-key',task.user_id,task.task_id,work.operation_id,attemptId,input]) assert.ok(!health.includes(value))
  t.after(()=>assert.equal(calls.at(-1)?.path,'release'))
})

test('T04 一轮填满空位，四个慢输入不会让短任务等待下次轮询', {timeout:6000},async t=>{
  const jobs=Array.from({length:5},()=>({...work,task_id:crypto.randomUUID(),project_id:crypto.randomUUID(),
    operation_id:crypto.randomUUID()}))
  const short=jobs[4]
  const submitted=Promise.withResolvers<void>()
  const slow=new Set<string>()
  let count=0
  const {app,calls}=setup(async(path,body,signal)=>{
    if(path==='next')return {work:jobs[count++]??null}
    if(path==='status'||path==='release')return {...pending,task_id:body.task_id??body.lease.task_id}
    if(path==='claim'){
      const end=new Date(Date.now()+30000).toISOString()
      return {...task,task_id:body.task_id,project_id:body.project_id,owner:body.owner,owner_generation:1,
        attempt_id:body.task_id===short.task_id?attemptId:crypto.randomUUID(),deadline:end,expires_at:end}
    }
    if(path==='input' && body.lease.task_id!==short.task_id){
      slow.add(body.lease.task_id)
      await delay(30000,undefined,{signal})
    }
    if(path==='submit'){
      submitted.resolve()
      return {...completed,task_id:short.task_id,operation_id:short.operation_id}
    }
  })
  const service=await startService(0,app,60000,engine,60000,5)
  try {
    await Promise.race([submitted.promise,delay(2000,undefined,{ref:false})])
    assert.equal(slow.size,4)
    assert.deepEqual(calls.filter(c=>c.path==='submit').map(c=>c.body.lease.task_id),[short.task_id])
    assert.deepEqual(calls.filter(c=>c.path==='next').map(c=>c.body.slots),[5,4,3,2,1])
    assert.equal(calls.filter(c=>c.path==='claim').length,5)
  } finally {
    await service.close()
  }
  assert.equal(calls.filter(c=>c.path==='release').length,4)
})

test('T04 多个空位遇到空队列或未获租约时结束本轮',{timeout:6000},async()=>{
  for(const stop of ['next','claim']){
    const stopped=Promise.withResolvers<void>()
    const {app,calls}=setup(path=>{
      if(path===stop){
        stopped.resolve()
        if(path==='next')return {work:null}
        throw Error('claim_conflict')
      }
    })
    const service=await startService(0,app,60000,engine,60000,5)
    try {
      await stopped.promise
      await delay(30)
      assert.equal(calls.filter(c=>c.path==='next').length,1)
      assert.equal(calls.filter(c=>c.path==='input').length,0)
    } finally {
      await service.close()
    }
  }
})

test('T04 默认真实引擎拒绝审批，不协商下发或领取，记忆仍可独立运行',async t=>{
  const {app,calls}=setup()
  const service=await startService(0,app,60000,undefined,10,1)
  t.after(()=>service.close())
  await delay(35)
  assert.equal((await fetch(service.origin+'/ready')).status,503)
  assert.deepEqual(calls.map(c=>c.path),['capabilities','memory/claim'])
  assert.ok(calls[0].body.required.includes('memory.claim'))
})

test('T04 错误的执行间隔或槽位在监听前拒绝',async()=>{
  const {app}=setup()
  await assert.rejects(startService(0,app,5000,engine,0,1).then(service=>service.close()),/invalid_poll_interval/)
  await assert.rejects(startService(0,app,5000,engine,100,0).then(service=>service.close()),/invalid_slots/)
})

test('T04 启动时原能力协商断线后恢复，常驻调度独立领取并完成提交', {timeout:2500},async t=>{
  let attempts=0
  const sent=Promise.withResolvers<void>()
  const {app,calls}=setup((path,body)=>{
    if (path==='capabilities' && body.required.includes('work.claim') && ++attempts===1) throw Error('offline')
    if (path==='submit') sent.resolve()
    if (path==='next' && calls.some(c=>c.path==='submit')) return {work:null}
  })
  const service=await startService(0,app,60000,engine,15,1)
  t.after(()=>service.close())
  await sent.promise
  assert.equal(attempts,2)
  assert.equal(calls.filter(c=>c.path==='claim').length,1)
  assert.equal(calls.filter(c=>c.path==='input').length,1)
  assert.equal(calls.find(c=>c.path==='submit')?.body.summary,'答复')
  assert.equal((await fetch(service.origin+'/ready')).status,200)
})

test('T04 两个并发槽位按当前余量发现和领取，两个目标的输入与尝试互不混用', {timeout:2500},async()=>{
  const other={...task,project_id:crypto.randomUUID(),task_id:crypto.randomUUID()}
  const otherAttempt=crypto.randomUUID(), otherOperation=crypto.randomUUID()
  const started=Promise.withResolvers<void>(),finish=Promise.withResolvers<void>()
  const {worker,calls}=setup((path,body)=>{
    const end = new Date(Date.now()+10000).toISOString()
    if(path==='next' && body.slots===1) return {work:{...other,operation_id:otherOperation}}
    if(body.task_id===other.task_id && path==='status') return {...pending,task_id:other.task_id}
    if(body.task_id===other.task_id && path==='claim') return {...other,owner:body.owner,owner_generation:1,attempt_id:otherAttempt,deadline:end,expires_at:end}
    if(body.lease?.task_id===other.task_id && path==='input') return {attempt_id:otherAttempt,prompt:'第二个输入'}
    if(body.lease?.task_id===other.task_id && path==='submit') return {...completed,task_id:other.task_id,operation_id:otherOperation}
  },2,{...engine,async run(workspace,_signal,attempt,prompt){
    if(attempt===attemptId) {
      started.resolve()
      await finish.promise
      assert.equal(prompt,input)
    } else {
      assert.equal(attempt,otherAttempt)
      assert.equal(prompt,'第二个输入')
    }
    workspace.write(prompt!)
  }})
  await worker.start()
  const first=worker.pollOnce()
  await started.promise
  const second=worker.pollOnce()
  assert.equal(await worker.pollOnce(),null)
  assert.equal((await second)?.operation_id,otherOperation)
  finish.resolve()
  assert.equal((await first)?.operation_id,work.operation_id)
  const actions=calls.filter(c=>['next','claim'].includes(c.path))
  assert.deepEqual(actions.map(c=>c.body.slots),[2,2,1,1])
  assert.equal(new Set(actions.map(c=>c.body.owner)).size,1)
  assert.deepEqual(calls.filter(c=>c.path==='submit').map(c=>c.body.summary),['第二个输入',input])
})

test('T04 读取输入时有效续租允许继续，归属改变则不派发', {timeout:3000},async()=>{
  for(const changed of [false,true]) {
    const renewed=Promise.withResolvers<void>()
    const {worker,calls,host}=setup(async(path,body,signal)=>{
      if(path==='claim') return {...task,owner:body.owner,owner_generation:1,attempt_id:attemptId,
        expires_at:new Date(Date.now()+450).toISOString(),deadline:new Date(Date.now()+6000).toISOString()}
      if(path==='renew') {
        renewed.resolve()
        return {...body.lease,owner_generation:changed?2:1,expires_at:body.lease.deadline}
      }
      if(path==='input') {
        await renewed.promise
        await delay(15,undefined,{signal})
      }
    })
    await worker.start()
    if(changed) {
      await assert.rejects(worker.pollOnce())
      assert.equal(host.metrics().allocated,0)
      assert.equal(calls.at(-1)?.path,'release')
    } else {
      assert.deepEqual(await worker.pollOnce(),completed)
      const grant=calls.at(-1)?.body.lease
      assert.equal(grant.expires_at,grant.deadline)
    }
  }
})

for (const mode of ['引擎异常','输出被拒']) {
  test('T04 '+mode+'只向应用报告约定的失败类型，普通直连保持原归还协议',async()=>{
    for (const direct of [false,true]) {
      const {worker,calls}=setup(path=>{
        if (path==='submit') return new Response('内部拒绝详情',{status:422})
        if (path==='release') return {...pending,status:'failed'}
      },1,{...engine,async run(workspace){
        if (mode==='引擎异常') throw Error('内部错误详情 private-key')
        workspace.write('无效输出正文')
      }})
      await worker.start()
      await assert.rejects(direct ? worker.execute(task,work.operation_id) : worker.pollOnce())
      const releases=calls.filter(c=>c.path==='release')
      assert.equal(releases.length,1)
      const {lease}=releases[0].body
      assert.equal(lease.attempt_id,attemptId)
      const failure=mode==='引擎异常'?'engine_error':'invalid_output'
      assert.deepEqual(releases[0].body,direct?{lease}:{lease,failure})
      assert.equal(calls.filter(c=>c.path==='submit').length,mode==='引擎异常'?0:1)
    }
  })
}

test('T04 已失败的应用回执可读取且不会重新认领；未知失败类型禁止发出',async()=>{
  const failed={...pending,status:'failed'}
  const {worker,app,calls}=setup(path=>path==='status'||path==='release'?failed:undefined)
  await worker.start()
  assert.deepEqual(await app.status(task),failed)
  await assert.rejects(worker.pollOnce())
  assert.equal(calls.some(c=>c.path==='claim'),false)
  const lease=await app.claim(task,crypto.randomUUID(),1,new AbortController().signal)
  await assert.rejects(app.release(lease,'内部错误详情' as never),/invalid_failure/)
  assert.equal(calls.some(c=>c.path==='release'),false)
  assert.deepEqual(await app.release(lease,'invalid_output'),failed)
})

test('T04 获取输入失败、派发前探针未通过均按普通释放处理',async()=>{
  for (const mode of ['input','probe']) {
    let checks=0
    const {worker,calls}=setup(path=>{
      if(mode==='input' && path==='input') throw Error('input_denied')
    },1,{...engine,async probe(){return {...proof,approved:++checks===1}}})
    await worker.start()
    await assert.rejects(worker.pollOnce())
    const release=calls.at(-1)!
    assert.equal(release.path,'release')
    assert.deepEqual(Object.keys(release.body),['lease'])
  }
})

test('T04 引擎执行期间停机或续租失效不向应用报告业务失败', {timeout:3000},async()=>{
  for(const mode of ['drain','expired']){
    const running=Promise.withResolvers<void>()
    const {worker,calls}=setup((path,body)=>{
      if(path==='claim' && mode==='expired') return {...task,owner:body.owner,owner_generation:1,attempt_id:attemptId,
        expires_at:new Date(Date.now()+450).toISOString(),deadline:new Date(Date.now()+6000).toISOString()}
      if(path==='renew') throw Error('expired')
    },1,{...engine,async run(_workspace,signal){
      running.resolve()
      await delay(6000,undefined,{signal})
    }})
    await worker.start()
    const poll=assert.rejects(worker.pollOnce())
    await running.promise
    if(mode==='drain') await worker.drain()
    await poll
    const release=calls.at(-1)!
    assert.equal(release.path,'release')
    assert.deepEqual(Object.keys(release.body),['lease'])
  }
})

test('T04 提交结果未知且查证仍待处理时只查证，不释放也不报告失败',async()=>{
  const {worker,calls}=setup(path=>{if(path==='submit') throw Error('offline')})
  await worker.start()
  await assert.rejects(worker.pollOnce(),/unconfirmed/)
  assert.deepEqual(calls.slice(3).map(c=>c.path),['status','claim','input','submit','status'])
})

test('T04 同一宿主一个槽位隔离后立即停止另一个槽的引擎与续租，其他宿主仍可提交', {timeout:3000},async()=>{
  const other={...task,task_id:crypto.randomUUID(),project_id:crypto.randomUUID()}
  const started=Promise.withResolvers<AbortSignal>(),finish=Promise.withResolvers<void>()
  const {worker,host,calls}=setup((path,body)=>{
    if (path==='status' && body.task_id===other.task_id) return {...pending,task_id:other.task_id}
    if (path==='claim') {
      const second=body.task_id===other.task_id
      return {...(second?other:task),owner:body.owner,owner_generation:1,
        attempt_id:second?crypto.randomUUID():attemptId,
        expires_at:new Date(Date.now()+450).toISOString(),deadline:new Date(Date.now()+8000).toISOString()}
    }
    if(path==='renew') return {...body.lease,expires_at:body.lease.deadline}
    if(path==='release') return {...pending,task_id:body.lease.task_id}
  },2,{...engine,async run(workspace,signal,attempt){
    if (attempt!==attemptId) throw new EngineIsolationError('隔离条件丢失')
    started.resolve(signal)
    await finish.promise
    workspace.write('迟到结果')
  }})
  await worker.start()
  const first=Promise.allSettled([worker.pollOnce()])
  const signal=await started.promise
  await assert.rejects(worker.execute(other,crypto.randomUUID()),EngineIsolationError)
  const aborted=signal.aborted
  await delay(220)
  finish.resolve()
  assert.equal((await first)[0].status,'rejected')
  assert.equal(aborted,true)
  assert.equal(host.quarantined,true)
  assert.equal(host.metrics().active,0)
  assert.equal(calls.filter(c=>c.path==='release').length,2)
  assert.equal(calls.some(c=>c.path==='submit'||c.path==='renew'||c.body.failure),false)
  const separate=setup()
  await separate.worker.start()
  assert.deepEqual(await separate.worker.pollOnce(),completed)
})

test('T04 输入后已发出的提交遇同宿主隔离仍按原操作查证，不返回待办', {timeout:2000},async()=>{
  const sent=Promise.withResolvers<AbortSignal>(),finish=Promise.withResolvers<void>()
  let committed=false
  const {worker,host,calls}=setup(async (path,_body,signal)=>{
    if(path==='submit'){
      sent.resolve(signal)
      await finish.promise
      committed=true
      throw Error('lost')
    }
    if(path==='status' && committed) return completed
  })
  await worker.start()
  const result=worker.pollOnce()
  const signal=await sent.promise
  host.quarantine()
  const aborted=signal.aborted
  finish.resolve()
  assert.deepEqual(await result,completed)
  assert.equal(aborted,false)
  assert.deepEqual(calls.slice(3).map(c=>c.path),['status','claim','input','submit','status'])
  assert.equal(worker.health().ready,false)
})

const funded:EnginePort={
  requiresModel:true,
  async probe(){return proof},
  async run(workspace,signal,_attempt,_prompt,complete){
    assert.ok(complete)
    workspace.write(await complete(signal))
    await assert.rejects(complete(signal),/already_called/)
  }
}

test('模型通道只提交当前租约和输入摘要，一次执行仅调用一次',async()=>{
  const {worker,calls}=setup(path=>path==='complete'?{attempt_id:attemptId,content:'已核对'}:undefined,1,funded)
  await worker.start()
  assert.deepEqual(await worker.pollOnce(),completed)
  const model=calls.filter(c=>c.path==='complete')
  assert.equal(model.length,1)
  for(const path of ['next','claim']) assert.equal(calls.find(c=>c.path===path)!.body.requires_model,true)
  const digest=await crypto.subtle.digest('SHA-256',new TextEncoder().encode(input))
  assert.deepEqual(model[0].body,{lease:calls.find(c=>c.path==='input')!.body.lease,
    input_digest:Buffer.from(digest).toString('hex')})
  assert.ok(calls.some(c=>c.path==='capabilities' && c.body.required.includes('work.complete')))
  assert.equal(calls.find(c=>c.path==='submit')!.body.summary,'已核对')
})

// 129 个 UTF-8 字节，保留补充平面字符、空格和换行。末尾去掉一个字节就是全文提交边界。
const longModelAnswer='答'.repeat(40)+'🌱  \r\n!'
const answerDigest='1b8851f35f2bcf0165bbd906a6457831b2d1cb8b646d99d1e77d887a2ec72f06'

test('已协商的长模型答复仅提交摘要，失联只查询原操作',async()=>{
  for(const lost of [false,true]){
    let sent=false
    const {worker,calls}=setup((path,body)=>{
      if(path==='capabilities' && body.required.includes('work.complete'))
        return {version:1,capabilities:[...body.required,'work.submit_digest']}
      if(path==='complete')return {attempt_id:attemptId,content:longModelAnswer}
      if(path==='submit'){
        sent=true
        if(lost)throw Error('lost')
      }
      if(path==='status' && sent)return completed
    },1,funded)
    await worker.start()
    assert.deepEqual(await worker.pollOnce(),completed)
    const lease=calls.find(c=>c.path==='input')!.body.lease
    assert.deepEqual(calls.filter(c=>c.path==='submit').map(c=>c.body),
      [{lease,operation_id:work.operation_id,summary_digest:answerDigest}])
    assert.deepEqual(calls.slice(calls.findIndex(c=>c.path==='complete')).map(c=>c.path),
      lost?['complete','submit','status']:['complete','submit'])
  }
})

test('协商后旧应用明确拒绝摘要格式时，原操作只回退一次全文并记住旧协议',async()=>{
  const legacy=[{type:'extra_forbidden',loc:['body','summary_digest']},{type:'missing',loc:['body','summary']}]
  for(const detail of [legacy,'内容不合规',[...legacy,{type:'missing',loc:['body','lease']}],legacy.slice(0,1),null,'']){
    const {worker,calls}=setup((path,body)=>{
      if(path==='capabilities')return {version:1,capabilities:[...body.required,'work.submit_digest']}
      if(path==='complete')return {attempt_id:attemptId,content:longModelAnswer}
      if(path==='submit' && body.summary_digest)return detail
        ? Response.json({detail},{status:422}) : new Response(detail===null?null:'内容不合规',{status:422})
    },1,funded)
    await worker.start()
    if(detail===legacy){
      assert.deepEqual(await worker.pollOnce(),completed)
      assert.equal(calls.filter(c=>c.path==='complete').length,1)
      const lease=calls.find(c=>c.path==='input')!.body.lease
      assert.deepEqual(calls.filter(c=>c.path==='submit').map(c=>c.body),[
        {lease,operation_id:work.operation_id,summary_digest:answerDigest},
        {lease,operation_id:work.operation_id,summary:longModelAnswer}])
      assert.deepEqual(await worker.pollOnce(),completed)
      assert.equal(calls.filter(c=>c.path==='submit').length,3)
      assert.equal(calls.at(-1)!.body.summary,longModelAnswer)
      assert.ok(!calls.some(c=>c.path==='release'))
    }else{
      await assert.rejects(worker.pollOnce())
      assert.equal(calls.filter(c=>c.path==='submit').length,1)
      assert.equal(calls.at(-1)!.body.failure,'invalid_output')
    }
  }
})

test('旧应用、短答、未取得相同模型答复时逐字提交全文',async()=>{
  for(const mode of ['legacy','short','skipped','failed','different']){
    const text=mode==='short'?longModelAnswer.slice(0,-1):longModelAnswer
    const {worker,calls}=setup((path,body)=>{
      if(path==='capabilities' && (mode!=='legacy' || !body.required.includes('work.complete')))
        return {version:1,capabilities:[...body.required,'work.submit_digest']}
      if(path==='complete'){
        if(mode==='failed')throw Error('lost')
        return {attempt_id:attemptId,content:mode==='different'?'其他答复':text}
      }
    },1,{...funded,async run(workspace,signal,_attempt,_prompt,complete){
      assert.ok(complete)
      if(mode==='failed')await assert.rejects(complete(signal))
      else if(mode!=='skipped')await complete(signal)
      workspace.write(text)
    }})
    await worker.start()
    assert.deepEqual(await worker.pollOnce(),completed)
    const lease=calls.find(c=>c.path==='input')!.body.lease
    assert.deepEqual(calls.at(-1),{path:'submit',body:{lease,operation_id:work.operation_id,summary:text}})
  }
})

test('已协商的长答复含内部过程时不得提交正文或摘要',async()=>{
  const {worker,calls}=setup((path,body)=>{
    if(path==='capabilities')return {version:1,capabilities:[...body.required,'work.submit_digest']}
    if(path==='complete')return {attempt_id:attemptId,content:longModelAnswer+'<think>内部</think>'}
  },1,funded)
  await worker.start()
  await assert.rejects(worker.pollOnce(),/invalid_output/)
  assert.equal(calls.filter(c=>c.path==='complete').length,1)
  assert.ok(!calls.some(c=>c.path==='submit'))
  assert.equal(calls.at(-1)?.body.failure,'invalid_output')
})

test('未协商模型时不接单，回包错位时不能提交',async()=>{
  const missing=setup((path,body)=>path==='capabilities' && body.required.includes('work.complete')?
    {version:1,capabilities:[]}:undefined,1,funded)
  await assert.rejects(missing.worker.start(),/missing_capabilities/)
  assert.equal(missing.worker.health().ready,false)
  assert.ok(!missing.calls.some(c=>c.path==='claim'))
  const wrong=setup(path=>path==='complete'?{attempt_id:crypto.randomUUID(),content:'其他任务'}:undefined,1,funded)
  await wrong.worker.start()
  await assert.rejects(wrong.worker.pollOnce(),/invalid_model_result/)
  assert.ok(!wrong.calls.some(c=>c.path==='submit'))
})

test('多轮任务只凭当前尝试和操作的受理回执让出执行位，断线查证不重复提交',async()=>{
  for (const lost of [false,true]) {
    const queued = {...pending,continued:{attempt_id:attemptId,operation_id:work.operation_id}}
    let sent=false
    const {worker,calls}=setup(path=>{
      if(path==='submit'){
        sent=true
        if(lost)throw Error('lost')
        return queued
      }
      if(path==='status' && sent)return queued
    })
    await worker.start()
    assert.deepEqual(await worker.pollOnce(),queued)
    assert.equal(worker.health().active,0)
    assert.equal(calls.filter(c=>c.path==='submit').length,1)
    assert.equal(calls.filter(c=>c.path==='release').length,0)
  }
  for(const key of ['attempt_id','operation_id']){
    const continued={attempt_id:attemptId,operation_id:work.operation_id,[key]:crypto.randomUUID()}
    const {worker}=setup(path=>path==='submit'?{...pending,continued}:undefined)
    await worker.start()
    await assert.rejects(worker.pollOnce(),/unconfirmed/)
  }
})

test('没有应用或端口冲突均不启动引擎，端口冲突时回收已有实例',async t=>{
  let probes=0,closed=0
  const tracked={...engine,async probe(){probes++;return proof},async close(){closed++}}
  const idle=await startService(0,undefined,60000,tracked)
  t.after(()=>idle.close())
  assert.equal(probes,0)
  await assert.rejects(startService(Number(new URL(idle.origin).port),{} as never,60000,tracked),{code:'EADDRINUSE'})
  await assert.rejects(startService(Number(new URL(idle.origin).port),{} as never,60000,async()=>{
    probes++
    return tracked
  }),{code:'EADDRINUSE'})
  assert.equal(probes,0)
  assert.equal(closed,1)
})

test('引擎空闲时崩溃立即停止认领并撤销就绪', {timeout:3500},async t=>{
  const failure=new AbortController()
  const {app,calls}=setup(path=>path==='next' && !failure.signal.aborted ? {work:null} : undefined)
  const service=await startService(0,app,60000,{...engine,isolationFailure:failure.signal},15,1)
  t.after(()=>service.close())
  for(let i=0;i<60 && (await fetch(service.origin+'/ready')).status!==200;i++)await delay(15)
  assert.equal((await fetch(service.origin+'/ready')).status,200)
  failure.abort(new EngineIsolationError('engine_crash'))
  assert.equal((await fetch(service.origin+'/ready')).status,503)
  await delay(70)
  assert.equal(calls.some(c=>c.path==='claim'),false)
  assert.equal((await (await fetch(service.origin+'/health')).json()).workspaces.quarantined,true)
})

test('多进程预热期间及失败后独立服务仍健康，停服能中断预热', {timeout:3000},async()=>{
  for(const mode of ['失败','取消','成功']){
    const {app,calls}=setup(path=>path==='next'?{work:null}:undefined)
    const gate=Promise.withResolvers<EnginePort>()
    let cancelled=false
    const service=await startService(0,app,10,async signal=>{
      signal.addEventListener('abort',()=>{cancelled=true;gate.reject(signal.reason)},{once:true})
      return gate.promise
    },10,20)
    try{
      assert.equal((await fetch(service.origin+'/ready')).status,503)
      assert.equal((await fetch(service.origin+'/health')).status,200)
      assert.ok(calls.some(c=>c.path==='memory/claim'))
      assert.ok(!calls.some(c=>c.path==='next'))
      if(mode==='失败')gate.reject(Error('boot'))
      if(mode==='成功')gate.resolve(engine)
      await delay(50)
      const response=await fetch(service.origin+'/ready')
      assert.equal(response.status,mode==='成功'?200:503)
      assert.equal(calls.some(c=>c.path==='next'),mode==='成功')
      assert.ok(calls.filter(c=>c.path==='memory/claim').length>=2)
    }finally{await service.close()}
    assert.ok(cancelled)
  }
})

test('预热取消时清理失败必须随停服返回，不能误报回收成功', {timeout:2500},async()=>{
  const {app}=setup()
  const service=await startService(0,app,60000,signal=>new Promise((_resolve,reject)=>{
    signal.addEventListener('abort',()=>reject(new EngineIsolationError('cleanup_failed')),{once:true})
  }))
  await assert.rejects(service.close(),/cleanup_failed/)
})

test('协商批量发现后独立领取，同批慢响应和冲突不阻塞其他任务', {timeout:4500},async()=>{
  const jobs=Array.from({length:3},()=>({...work,task_id:crypto.randomUUID(),operation_id:crypto.randomUUID()}))
  const submitted=Promise.withResolvers<void>()
  const blocked=Promise.withResolvers<void>()
  const {app,calls}=setup(async(path,body,signal)=>{
    if(path==='capabilities')return {version:1,capabilities:[...body.required,'work.next_batch']}
    if(path==='next_batch')return {work:jobs}
    if(path==='next')throw Error('single_request')
    if(path==='status')return {...pending,task_id:body.task_id}
    if(path==='claim'){
      if(body.task_id===jobs[0].task_id){
        blocked.resolve()
        await delay(20000,undefined,{signal})
      }
      if(body.task_id===jobs[1].task_id)return new Response('',{status:409})
      const end=new Date(Date.now()+30000).toISOString()
      return {...task,task_id:body.task_id,owner:body.owner,owner_generation:1,
        attempt_id:attemptId,deadline:end,expires_at:end}
    }
    if(path==='submit'){
      submitted.resolve()
      return {...completed,task_id:body.lease.task_id,operation_id:body.operation_id}
    }
  })
  const service=await startService(0,app,60000,engine,60000,3)
  try{
    await Promise.race([Promise.all([submitted.promise,blocked.promise]),delay(1200,undefined,{ref:false})])
    assert.equal(calls.filter(c=>c.path==='next_batch').length,1)
    assert.equal(calls.find(c=>c.path==='next_batch')?.body.slots,3)
    assert.equal(calls.filter(c=>c.path==='status').length,3)
    assert.equal(calls.filter(c=>c.path==='claim').length,3)
    assert.deepEqual(calls.filter(c=>c.path==='submit').map(c=>c.body.operation_id),[jobs[2].operation_id])
    assert.equal(calls.filter(c=>c.path==='input').length,1)
  }finally{await service.close()}
})

test('批量发现先校验整批，拒绝重复任务、越界数量和非法操作号',async()=>{
  const second={...work,task_id:crypto.randomUUID(),operation_id:crypto.randomUUID()}
  for(const invalid of [[work,work],[work,second,{...second,task_id:crypto.randomUUID()}],
    [work,{...second,operation_id:'bad'}],null]){
    const {app,calls}=setup((path,body)=>{
      if(path==='capabilities')return {version:1,capabilities:[...body.required,'work.next_batch']}
      if(path==='next_batch')return {work:invalid}
    })
    const signal=AbortSignal.timeout(5000)
    await app.connectWork(signal)
    await assert.rejects(app.nextBatch(crypto.randomUUID(),2,signal,true),/invalid_work/)
    assert.equal(calls.at(-1)?.body.requires_model,true)
  }
})

test('旧应用持续成功后重新协商批次，升级期间不重复认领',async t=>{
  t.mock.timers.enable({apis:['Date'],now:1000})
  let upgraded=false
  const {app,calls}=setup((path,body)=>{
    if(path==='capabilities' && upgraded)return {version:1,capabilities:[...body.required,'work.next_batch']}
    if(path==='next')return {work:null}
    if(path==='next_batch')return {work:[work]}
  })
  const signal=AbortSignal.timeout(5000), owner=crypto.randomUUID()
  await app.connectWork(signal)
  assert.deepEqual(await app.nextBatch(owner,20,signal),[])
  upgraded=true
  assert.deepEqual(await app.nextBatch(owner,20,signal),[])
  t.mock.timers.tick(30001)
  assert.deepEqual(await app.nextBatch(owner,20,signal),[work])
  assert.deepEqual(calls.map(c=>c.path),['capabilities','next','next','capabilities','next_batch'])
  assert.equal(calls.at(-1)?.body.slots,16)
})

test('发现期间直连占去一个空位，不得为超出余量的引用认领租约', {timeout:4000},async()=>{
  const other={...task,task_id:crypto.randomUUID()}
  const waiting=Promise.withResolvers<void>(), unblock=Promise.withResolvers<void>()
  const inputStarted=Promise.withResolvers<void>(), released=Promise.withResolvers<void>()
  const {worker,calls}=setup(async(path,body)=>{
    if(path==='capabilities')return {version:1,capabilities:[...body.required,'work.next_batch']}
    if(path==='next_batch'){
      waiting.resolve()
      await unblock.promise
      return {work:[work,{...work,task_id:crypto.randomUUID(),operation_id:crypto.randomUUID()}]}
    }
    if(path==='status' && body.task_id===other.task_id){
      inputStarted.resolve()
      await released.promise
      return {...completed,task_id:other.task_id}
    }
  },2)
  await worker.start()
  const batch=worker.pollOnce(()=>{})
  await waiting.promise
  const direct=worker.execute(other,work.operation_id)
  await inputStarted.promise
  unblock.resolve()
  assert.deepEqual(await batch,completed)
  assert.equal(calls.filter(c=>c.path==='claim').length,1)
  assert.equal(worker.health().active,1)
  released.resolve()
  await direct
  assert.equal(worker.health().active,0)
  await worker.drain()
})

function returnJobs(length:number){
  return Array.from({length},()=>({
    ...task,task_id:crypto.randomUUID(),attempt_id:crypto.randomUUID(),owner:crypto.randomUUID(),
    owner_generation:1,expires_at:new Date(Date.now()+60000).toISOString(),
    deadline:new Date(Date.now()+120000).toISOString()
  }))
}

test('大批归还限制同时在途的请求，单次失联不阻塞队列或重发', {timeout:5000},async()=>{
  const jobs=returnJobs(49)
  const gate=Promise.withResolvers<void>()
  let active=0,peak=0
  const {app,calls}=setup(async(path,body)=>{
    if(path!=='release')throw Error('unexpected_route')
    peak=Math.max(peak,++active)
    try{
      await gate.promise
      if(body.lease.task_id===jobs[0].task_id)throw Error('lost_release')
      return {...pending,task_id:body.lease.task_id}
    }finally{active--}
  })
  const finished=Promise.allSettled(jobs.map(job=>app.release(job)))
  await delay(0)
  const firstWave=calls.length
  gate.resolve()
  const receipts=await finished
  assert.ok(firstWave>1 && peak<=16,'并发归还峰值 '+peak)
  assert.deepEqual(calls.map(call=>call.body.lease.task_id),jobs.map(job=>job.task_id))
  assert.equal(receipts[0].status,'rejected')
  assert.ok(receipts.slice(1).every((item,i)=>item.status==='fulfilled' && item.value.task_id===jobs[i+1].task_id))
})

test('归还排队共用原时限，定时器未调度也不发送迟到请求，状态查询仍可用',async t=>{
  const gate=Promise.withResolvers<void>()
  let now=100
  t.mock.method(performance,'now',()=>now)
  const {app,calls}=setup(async(path,body)=>{
    if(path==='release'){
      await gate.promise
      return {...pending,task_id:body.lease.task_id}
    }
  })
  const jobs=returnJobs(17)
  const finished=Promise.allSettled(jobs.map(job=>app.release(job)))
  try{
    assert.deepEqual(await app.status(task),pending)
    now+=10001
  }finally{gate.resolve()}
  const result=await finished
  assert.equal(calls.filter(call=>call.path==='release').length,16)
  assert.equal(result[16].status,'rejected')
  assert.equal((await app.release(jobs[16])).task_id,jobs[16].task_id)
})

test('归还在排队中超时可独立退出，不依赖前排返回',async t=>{
  const gate=Promise.withResolvers<void>()
  const {app,calls}=setup(async(_path,body)=>{
    await gate.promise
    return {...pending,task_id:body.lease.task_id}
  })
  const jobs=returnJobs(17)
  const first=Promise.all(jobs.slice(0,16).map(job=>app.release(job)))
  const timers=t.mock.method(globalThis,'setTimeout')
  const final=app.release(jobs[16]).then(()=>'sent',error=>error.name)
  try{
    const [expire,ms]=timers.mock.calls[0].arguments
    assert.equal(ms,10000)
    expire()
    assert.equal(await Promise.race([final,delay(50,'pending')]),'TimeoutError')
  }finally{gate.resolve();await first}
  assert.equal(calls.length,16)
})

test('拼齐各片后拒绝内部标签和工具块，不提交或重试，不隔离其他请求',async()=>{
  for (const parts of [
    ['<thi','nk>内部片段</think>答复'],['正文<THINK','ING >未闭合'],['隐藏</rea','soning>答复'],
    ['示例 `<think>`\n<think>','实际过程</think>正文'],['```未闭合\n<thinking>','正文'],
    ['开场\n<Function','Call>参数</FunctionCall>'],['<tool_','call id="1">参数'],['<tool_re','sult>过程'],
  ]) {
    const {worker,calls,host}=setup(undefined,1,{...engine,async run(workspace){
      for(const chunk of parts)workspace.write(chunk)
    }})
    await worker.start()
    await assert.rejects(worker.pollOnce(),/invalid_output/)
    assert.ok(!calls.some(c=>c.path==='submit'))
    assert.deepEqual(calls.at(-1),{path:'release',body:{lease:calls.find(c=>c.path==='input')!.body.lease,
      failure:'invalid_output'}})
    assert.deepEqual(host.metrics(),{active:0,allocated:1,disposed:1,quarantined:false})
  }
})

test('正常答复保留空白、公式和相似的普通词，逐字提交',async()=>{
  const text='  看看 a < b 和 <thinker> 的区别。\n  先  核对。 '
  const {worker,calls}=setup(undefined,1,{...engine,async run(workspace){workspace.write(text)}})
  await worker.start()
  assert.deepEqual(await worker.pollOnce(),completed)
  assert.equal(calls.at(-1)?.body.summary,text)
})

test('正常讲解中的反引号示例和围栏代码逐字保留',async()=>{
  const text='行内示例 ` <think> `，代码如下\n```xml\n<tool_call>教学参数</tool_call>\n<reasoning>示例</reasoning>\n```\n'
  const {worker,calls}=setup(undefined,1,{...engine,async run(workspace){
    workspace.write(text.slice(0,10))
    workspace.write(text.slice(10))
  }})
  await worker.start()
  assert.deepEqual(await worker.pollOnce(),completed)
  assert.equal(calls.at(-1)?.body.summary,text)
})

test('先确认整批领取，再按空位读输入，授权拒绝不创建工作区也不阻塞下一项',{timeout:5000},async()=>{
  const jobs=Array.from({length:3},()=>({...work,task_id:crypto.randomUUID(),operation_id:crypto.randomUUID()}))
  const gate=Promise.withResolvers<void>()
  const started=Promise.withResolvers<void>()
  const claimed=Promise.withResolvers<number>()
  const seen:string[]=[]
  const pool=await startEnginePool(1,3,()=>({
    requiresModel:true,settlesOnAbort:true,
    async probe(){return proof}, async close(){}, stats(){return {starts:1,active:0}},
    async run(workspace,_signal,_attempt,prompt){
      seen.push(prompt!)
      started.resolve()
      await gate.promise
      workspace.write(prompt!)
    }
  }),1)
  const {host,worker,calls}=setup((path,body)=>{
    if(path==='capabilities')return {version:1,capabilities:[...body.required,'work.next_batch']}
    if(path==='next_batch')return {work:jobs}
    const id=body.lease?.task_id??body.task_id
    if(path==='status'||path==='release')return {...pending,task_id:id}
    if(path==='claim'){
      const end=new Date(Date.now()+30000).toISOString()
      return {...task,task_id:id,attempt_id:crypto.randomUUID(),owner:body.owner,owner_generation:1,
        deadline:end,expires_at:end}
    }
    if(path==='input'){
      if(id===jobs[1].task_id)return new Response(null,{status:409})
      return {attempt_id:body.lease.attempt_id,prompt:id}
    }
    if(path==='submit')return {...completed,task_id:id,operation_id:body.operation_id}
  },3,pool)
  await worker.start()
  const result=Promise.allSettled([worker.pollOnce(n=>claimed.resolve(n))])
  try{
    await started.promise
    assert.equal(await claimed.promise,3)
    assert.equal(pool.stats!().waiting,2)
    assert.equal(host.metrics().allocated,1)
    assert.equal(calls.filter(c=>c.path==='input').length,1)
    gate.resolve()
    assert.equal((await result)[0].status,'rejected')
    const accepted=[jobs[0],jobs[2]]
    assert.deepEqual(seen,accepted.map(job=>job.task_id))
    assert.deepEqual(calls.filter(c=>c.path==='submit').map(({body})=>
      [body.lease.task_id,body.operation_id,body.summary]),
      accepted.map(job=>[job.task_id,job.operation_id,job.task_id]))
    const releases=calls.filter(c=>c.path==='release')
    assert.equal(releases.length,1)
    assert.equal(releases[0].body.lease.task_id,jobs[1].task_id)
    assert.ok(!releases[0].body.failure)
    assert.deepEqual(host.metrics(),{allocated:2,disposed:2,active:0,quarantined:false})
    assert.equal(pool.stats!().managed,0)
  }finally{
    gate.resolve()
    await worker.drain()
    await result
  }
})

test('常驻池保留工作区回收失败的原因，停止领取且不交付',async()=>{
  const pool=await startEnginePool(1,1,()=>({
    requiresModel:true,settlesOnAbort:true,
    async probe(){return proof}, async close(){}, stats(){return {starts:1,active:0}},
    async run(workspace){workspace.write('答复')}
  }),1)
  const {host,worker,calls}=setup(undefined,1,pool)
  const dispose=host.dispose.bind(host)
  host.dispose=workspace=>{dispose(workspace);return {clean:false}}
  try{
    await worker.start()
    await assert.rejects(worker.pollOnce(),/cleanup_failed/)
    assert.equal(pool.isolationFailure?.reason.message,'cleanup_failed')
    assert.equal(worker.health().ready,false)
    assert.equal(host.quarantined,true)
    assert.equal(pool.stats!().managed,0)
    assert.equal(calls.filter(c=>c.path==='release').length,1)
    assert.ok(!calls.some(c=>c.path==='submit'))
  }finally{await worker.drain()}
})

test('跨批次重复派发只执行一次，同文不同操作继续执行，续轮仍可领取',{timeout:5000},async()=>{
  const second={...work,task_id:crypto.randomUUID(),operation_id:crypto.randomUUID()}
  const replay={...work,task_id:work.task_id.toUpperCase(),operation_id:work.operation_id.toUpperCase()}
  const started=Promise.withResolvers<void>()
  const gate=Promise.withResolvers<void>()
  const nextRound={...pending,continued:{attempt_id:attemptId,operation_id:work.operation_id}}
  let batches=0,rounds=0
  const {worker,calls}=setup((path,body)=>{
    if(path==='capabilities')return {version:1,capabilities:[...body.required,'work.next_batch']}
    if(path==='next_batch')return {work:++batches===1?[replay,second]:[work]}
    const id=body.lease?.task_id??body.task_id
    if(path==='status')return {...pending,task_id:id}
    if(path==='claim'){
      const end=new Date(Date.now()+30000).toISOString()
      return {...task,task_id:id,attempt_id:id===task.task_id && !rounds?attemptId:crypto.randomUUID(),
        owner:body.owner,owner_generation:1,deadline:end,expires_at:end}
    }
    if(path==='input')return {attempt_id:body.lease.attempt_id,prompt:input}
    if(path==='submit'){
      if(id===task.task_id && rounds++===0){
        started.resolve()
        return gate.promise.then(()=>nextRound)
      }
      return {...completed,task_id:id,operation_id:body.operation_id}
    }
  },3,{...engine,async run(workspace,_signal,_attempt,prompt){workspace.write(prompt!)}})
  await worker.start()
  const first=worker.pollOnce()
  try{
    await started.promise
    const counts:number[]=[]
    assert.equal((await worker.pollOnce(n=>counts.push(n)))?.operation_id,second.operation_id)
    assert.deepEqual(counts,[1])
    assert.equal(await worker.pollOnce(n=>counts.push(n)),null)
    await assert.rejects(worker.execute(task,work.operation_id),/busy/)
    assert.deepEqual(calls.filter(c=>c.path==='claim').map(c=>c.body.task_id),[task.task_id,second.task_id])
    gate.resolve()
    assert.deepEqual(await first,nextRound)
    assert.deepEqual(await worker.pollOnce(),completed)
    assert.deepEqual(calls.filter(c=>c.path==='submit').map(c=>[c.body.operation_id,c.body.summary]),
      [work,second,work].map(job=>[job.operation_id,input]))
  }finally{
    gate.resolve()
    await Promise.allSettled([first,worker.drain()])
  }
})

test('旧代际在途不吞新授权，输入失败后同一操作仍能重试',{timeout:5000},async()=>{
  const start=Promise.withResolvers<void>()
  const finish=Promise.withResolvers<void>()
  const next={...work,account_generation:work.account_generation+1}
  let claims=0
  const {worker,calls}=setup((path,body)=>{
    if(path==='next')return {work:claims ? next : work}
    if(path==='claim'){
      claims++
      const end=new Date(Date.now()+30000).toISOString()
      return {...task,account_generation:body.account_generation,owner:body.owner,owner_generation:claims,
        attempt_id:crypto.randomUUID(),deadline:end,expires_at:end}
    }
    if(path==='input'){
      if(body.lease.account_generation===work.account_generation){
        start.resolve()
        return finish.promise.then(()=>new Response(null,{status:409}))
      }
      if(claims===2)return new Response(null,{status:409})
      return {attempt_id:body.lease.attempt_id,prompt:input}
    }
  },2,{...engine,async run(workspace){workspace.write('已核对')}})
  await worker.start()
  const old=assert.rejects(worker.pollOnce())
  try{
    await start.promise
    await assert.rejects(worker.pollOnce())
    assert.deepEqual(await worker.pollOnce(),completed)
    finish.resolve()
    await old
    assert.equal(claims,3)
    assert.deepEqual(calls.filter(c=>c.path==='submit').map(c=>c.body.lease.account_generation),
      [next.account_generation])
    assert.equal(calls.filter(c=>c.path==='release').length,2)
  }finally{
    finish.resolve()
    await worker.drain()
  }
})

test('整批触发模型请求时让出事件循环，取消尚未发出的调用，其余请求无需等前一批返回',{timeout:5000},async()=>{
  const size=128
  const jobs=Array.from({length:size},()=>({...work,task_id:crypto.randomUUID(),operation_id:crypto.randomUUID()}))
  const attempts=new Map<string,number>()
  const release=Promise.withResolvers<void>()
  const firstTurn=Promise.withResolvers<number>()
  const finish=Promise.withResolvers<void>()
  const issued=Promise.withResolvers<void>()
  const cancel=new AbortController()
  const sent:number[]=[]
  let entered=0, cursor=0
  const {worker,app,calls,host}=setup((path,body)=>{
    if(path==='next')return {work:jobs[cursor++]}
    if(path==='status'||path==='release')return {...pending,task_id:body.task_id??body.lease.task_id}
    if(path==='claim'){
      const end=new Date(Date.now()+30000).toISOString()
      const attempt_id=crypto.randomUUID()
      attempts.set(attempt_id,attempts.size)
      return {...task,task_id:body.task_id,attempt_id,owner:body.owner,owner_generation:1,deadline:end,expires_at:end}
    }
    if(path==='input')return {attempt_id:body.lease.attempt_id,prompt:input}
    if(path==='submit')return {...completed,task_id:body.lease.task_id,operation_id:body.operation_id}
  },size,{...funded,async run(workspace,signal,attempt,_prompt,complete){
    const last=++entered===size
    if(last){
      // 先登记观察点，让它在下一批执行之前读取本轮的启动数。
      setImmediate(()=>{
        firstTurn.resolve(sent.length)
        cancel.abort()
      })
      release.resolve()
    }
    await release.promise
    workspace.write(await complete!(last?cancel.signal:signal))
  }})
  app.complete=async lease=>{
    sent.push(attempts.get(lease.attempt_id)!)
    if(sent.length===size-1)issued.resolve()
    await finish.promise
    return '已核对'
  }
  await worker.start()
  const pendingWork=[]
  try{
    for(let i=0;i<size;i++){
      const accepted=Promise.withResolvers<void>()
      pendingWork.push(worker.pollOnce(()=>accepted.resolve()).catch(()=>null))
      await accepted.promise
    }
    const count=await firstTurn.promise
    assert.equal(count,32)
    await issued.promise
    finish.resolve()
    assert.equal((await Promise.all(pendingWork)).filter(Boolean).length,size-1)
    assert.deepEqual(sent,jobs.slice(0,-1).map((_,index)=>index))
    assert.equal(calls.filter(c=>c.path==='submit').length,size-1)
    assert.equal(calls.filter(c=>c.path==='release').length,1)
    assert.equal(host.metrics().active,0)
  }finally{
    finish.resolve()
    release.resolve()
    await worker.drain()
  }
})
