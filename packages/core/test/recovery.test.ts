import test from 'node:test'
import assert from 'node:assert/strict'
import {dispatch, type Workspace, type EnginePort} from '../src/dispatcher.ts'
import {NodeHost} from '../../host-node/src/workspace.ts'
import {openCode} from '../../engine-opencode/src/engine.ts'
import {ExecutionConnection} from '../../application/src/connection.ts'
import {Worker} from '../src/worker.ts'
import {startService} from '../../../apps/service/src/main.ts'

const verified:EnginePort = {
  async probe() {
    return {approved:true, version:'test', sessionStore:'memory', isolation:'attempt'} as const
  },
  async run(workspace) { workspace.write('ok') },
}

test('v5_t04 未核准的引擎和磁盘主库均不能分配工作区', async () => {
  const host = new NodeHost()
  for (const engine of [openCode, {...verified, async probe() {
    return {...await verified.probe(), sessionStore:'disk'}
  }}]) {
    await assert.rejects(dispatch(new AbortController().signal, host, engine), /engine_unverified/)
  }
  assert.equal(host.metrics().allocated, 0)
})

test('v5_t04 两个目标并发执行只能得到各自的结果，回收后句柄失效', async () => {
  const host = new NodeHost()
  const ready = Promise.withResolvers<void>()
  const handles = new Set<Workspace>()
  const execute = (value:string) => dispatch(new AbortController().signal, host, {
    ...verified,
    async run(workspace) {
      handles.add(workspace)
      workspace.write(value)
      if (handles.size === 2) ready.resolve()
      await ready.promise
    }
  })
  assert.deepEqual(await Promise.all([execute('a'),execute('b')]), [{summary:'a'},{summary:'b'}])
  for (const handle of handles) {
    assert.throws(() => handle.candidate(), /workspace_closed/)
    assert.throws(() => handle.write('late'), /workspace_closed/)
  }
  assert.equal(host.metrics().active, 0)
})

test('v5_t04 按编码字节和行数限制碎片输出，超限或异常退出都回收工作区', async () => {
  const host = new NodeHost({maxBytes:6,maxLines:2})
  for (const parts of [['文字','!'], ['a\n','b\nc'], ['a','\r','b\rc']]) {
    await assert.rejects(dispatch(new AbortController().signal, host, {
      ...verified,
      async run(workspace) {
        for (const part of parts) workspace.write(part)
      }
    }), /output_limit/)
  }
  await assert.rejects(dispatch(new AbortController().signal, host, {
    ...verified,
    async run(workspace) { workspace.write('x'); throw Error('exit') }
  }), /exit/)
  assert.deepEqual(await dispatch(new AbortController().signal, host, verified), {summary:'ok'})
  assert.equal(host.metrics().active, 0)
  assert.equal(host.metrics().disposed, 5)
})

test('v5_t04 取消和回收失败均不得交付候选，回收失败隔离宿主', async () => {
  const controller = new AbortController()
  const host = new NodeHost()
  await assert.rejects(dispatch(controller.signal, host, {
    ...verified,
    async run(workspace) { workspace.write('old'); controller.abort() }
  }), {name:'AbortError'})
  assert.equal(host.metrics().active, 0)
  const broken = new NodeHost()
  broken.dispose = () => ({clean:false})
  await assert.rejects(dispatch(new AbortController().signal, broken, verified), /cleanup_failed/)
  await assert.rejects(dispatch(new AbortController().signal, broken, verified), /quarantined/)
})

const task = {
  user_id:crypto.randomUUID(), project_id:crypto.randomUUID(),
  task_id:crypto.randomUUID(), account_generation:1
}
const operation = crypto.randomUUID()
const future = (delay:number) => new Date(Date.now()+delay).toISOString()

function scenario(options:{
  key?:string, engine?:EnginePort, leaseMs?:number, incomplete?:boolean, foreign?:boolean,
  renewal?:'lost'|'changed', disconnect?:'before'|'after', expired?:boolean, rejected?:boolean
} = {}) {
  const calls:string[] = []
  let latest:{owner_generation:number,attempt_id:string,expires_at:string,[field:string]:unknown}
  let committed:string|null = null
  const transport:typeof fetch = async (url, init) => {
    const action = String(url).split('/').at(-1)!
    assert.equal(String(url), 'https://app.example/api/internal/execution/v1/'+action)
    assert.equal(init?.redirect,'error')
    assert.equal(new Headers(init?.headers).get('X-Execution-Service-Key'),options.key ?? 'test')
    const body = JSON.parse(String(init?.body))
    calls.push(action)
    const receipt = () => Response.json({
      task_id:task.task_id, status:committed?'completed':'pending', operation_id:committed
    })
    switch (action) {
      case 'capabilities':
        assert.equal(body.version,1)
        assert.ok(body.required.includes('work.renew'))
        return Response.json({version:1,capabilities:options.incomplete ? ['work.claim'] : body.required})
      case 'status':
        assert.deepEqual(body,task)
        return receipt()
      case 'claim':
        assert.equal(body.slots,1)
        latest = {
          ...task, project_id:options.foreign ? crypto.randomUUID() : task.project_id,
          owner:body.owner, owner_generation:2, attempt_id:crypto.randomUUID(),
          expires_at:future(options.leaseMs ?? 5000), deadline:future(options.expired ? -10 : 10000),
          extra:'不得透传'
        }
        return Response.json(latest)
      case 'renew':
        assert.equal(body.lease.attempt_id,latest.attempt_id)
        if (options.renewal === 'lost') throw Error('offline')
        latest.expires_at = future(5000)
        if (options.renewal === 'changed') latest.owner_generation++
        return Response.json(latest)
      case 'release':
        assert.equal(body.lease.attempt_id,latest.attempt_id)
        return receipt()
      case 'submit':
        assert.equal(body.lease.extra,undefined)
        assert.equal(body.lease.expires_at,latest.expires_at)
        assert.equal(body.summary,'ok')
        assert.equal(body.operation_id,operation)
        if (options.rejected) return new Response(null,{status:422})
        if (options.disconnect === 'before') throw Error('offline')
        committed = operation
        if (options.disconnect === 'after') throw Error('offline')
        return receipt()
      default: throw Error(action)
    }
  }
  const app = new ExecutionConnection('https://app.example',options.key ?? 'test',transport)
  const host = new NodeHost()
  return {worker:new Worker(app,host,options.engine ?? verified,1), host,calls}
}

test('v5_t04 引擎校验先于应用连接，协议能力不全时禁止认领', async () => {
  assert.throws(() => new ExecutionConnection('http://app.example','test'),/https/)
  const blocked = scenario({engine:openCode})
  await assert.rejects(blocked.worker.start(),/engine_unverified/)
  assert.deepEqual(blocked.calls,[])
  const partial = scenario({incomplete:true})
  await assert.rejects(partial.worker.start(),/capabilities/)
  await assert.rejects(partial.worker.execute(task,operation),/not_ready/)
  assert.deepEqual(partial.calls,['capabilities'])
})

test('v5_t04 两个应用使用不同凭据，断线后只查原操作，持久化成功不重跑', async () => {
  const first = scenario({key:'one',disconnect:'after'})
  const second = scenario({key:'two',disconnect:'before'})
  await Promise.all([first.worker.start(),second.worker.start()])
  assert.equal((await first.worker.execute(task,operation)).status,'completed')
  assert.equal((await first.worker.execute(task,operation)).operation_id,operation)
  await assert.rejects(first.worker.execute(task,crypto.randomUUID()),/operation_conflict/)
  await assert.rejects(second.worker.execute(task,operation),/unconfirmed/)
  assert.deepEqual(first.calls,['capabilities','status','claim','submit','status','status','status'])
  assert.deepEqual(second.calls,['capabilities','status','claim','submit','status'])
  assert.equal(first.host.metrics().allocated,1)
})

test('v5_t04 错目标或已过截止不分配工作区', async () => {
  for (const option of [{foreign:true},{expired:true}]) {
    const {worker,host} = scenario(option)
    await worker.start()
    await assert.rejects(worker.execute(task,operation), /lease/)
    assert.equal(host.metrics().allocated,0)
  }
})

test('v5_t04 续租失败或代次变化打断未完成的执行并阻断旧写', {timeout:3000}, async () => {
  for (const renewal of ['lost','changed'] as const) {
    const {worker,calls,host} = scenario({leaseMs:300,renewal,engine:{
      ...verified, async run() { await new Promise(() => {}) }
    }})
    await worker.start()
    await assert.rejects(worker.execute(task,operation),/lease/)
    assert.ok(calls.includes('renew'))
    assert.ok(!calls.includes('submit'))
    assert.equal(host.metrics().active,0)
  }
})

test('v5_t04 正常续租只用最新租约提交，忙时不排本地队列', {timeout:3000}, async () => {
  const {worker,calls} = scenario({leaseMs:300,engine:{
    ...verified, async run(workspace) {
      await new Promise(resolve => setTimeout(resolve,400))
      workspace.write('ok')
    }
  }})
  await worker.start()
  const running = worker.execute(task,operation)
  await assert.rejects(worker.execute(task,operation),/busy/)
  assert.equal((await running).status,'completed')
  assert.deepEqual(calls,['capabilities','status','claim','renew','submit'])
})

test('v5_t04 排空停止认领，撤销未完成任务并只释放本次尝试', async () => {
  const started = Promise.withResolvers<void>()
  const {worker,calls,host} = scenario({engine:{
    ...verified, async run() { started.resolve(); await new Promise(() => {}) }
  }})
  await worker.start()
  const done = assert.rejects(worker.execute(task,operation),/draining/)
  await started.promise
  await worker.drain()
  await done
  await assert.rejects(worker.execute(task,operation),/not_ready/)
  assert.deepEqual(calls,['capabilities','status','claim','release'])
  assert.equal(host.metrics().active,0)
})

test('v5_t04 常驻探针只监听本机，未验证引擎不就绪且不开放任务入口', async () => {
  const service = await startService(0)
  try {
    assert.match(service.origin,/^http:\/\/127\.0\.0\.1:/)
    const health = await fetch(service.origin+'/health')
    assert.equal(health.status,200)
    assert.equal((await health.json() as {active:number}).active,0)
    assert.equal((await fetch(service.origin+'/ready')).status,503)
    assert.equal((await fetch(service.origin+'/execute',{method:'POST'})).status,404)
  } finally {
    await service.close()
  }
})

test('v5_t04 缺少合法业务操作号不得触发认领和执行', async () => {
  const {worker,host,calls} = scenario()
  await worker.start()
  await assert.rejects(worker.execute(task,''),/invalid_operation/)
  assert.deepEqual(calls,['capabilities'])
  assert.equal(host.metrics().allocated,0)
})

test('v5_t04 引擎在握手后变版不可创建工作区', async () => {
  let version = 'first'
  const {worker,host} = scenario({engine:{
    ...verified, async probe() { return {...await verified.probe(),version} }
  }})
  await worker.start()
  version = 'changed'
  await assert.rejects(worker.execute(task,operation),/engine_changed/)
  assert.equal(worker.health().ready,false)
  assert.equal(host.metrics().allocated,0)
})

test('v5_t04 过期执行在定时器触发前返回也不能提交', async t => {
  const now = Date.now()
  const {worker,calls} = scenario({engine:{
    ...verified, async run(workspace) {
      t.mock.method(Date,'now',() => now + 60000)
      workspace.write('ok')
    }
  }})
  await worker.start()
  await assert.rejects(worker.execute(task,operation),/lease_lost/)
  assert.ok(!calls.includes('submit'))
})

test('v5_t04 8192 码点允许补充平面字符，碎片累加到 8193 时拒绝', async () => {
  const host = new NodeHost()
  const execute = (tail:string) => dispatch(new AbortController().signal,host,{
    ...verified,
    async run(workspace) {
      workspace.write('a'.repeat(8191))
      workspace.write(tail)
    }
  })
  assert.equal((await execute('🌱')).summary,'a'.repeat(8191)+'🌱')
  await assert.rejects(execute('ab'),/output_limit/)
  assert.equal(host.metrics().active,0)
})

test('v5_t04 明确拒绝 422 仅释放本次尝试，不能按失联等待到期', async () => {
  const {worker,calls} = scenario({rejected:true})
  await worker.start()
  await assert.rejects(worker.execute(task,operation),/application_422/)
  assert.deepEqual(calls,['capabilities','status','claim','submit','release'])
})

test('v5_t04 探针审批或内存主库失效立即隔离并停止认领', async () => {
  for (const drift of [{approved:false},{sessionStore:'disk'}]) {
    let changed = false
    const {worker,host,calls} = scenario({engine:{
      ...verified, async probe() { return {...await verified.probe(),...changed && drift} }
    }})
    await worker.start()
    changed = true
    await assert.rejects(worker.execute(task,operation),/engine_unverified/)
    assert.equal(host.quarantined,true)
    assert.equal(worker.health().ready,false)
    await assert.rejects(worker.execute(task,operation),/not_ready/)
    assert.deepEqual(calls,['capabilities','status','claim','release'])
  }
})

test('v5_t04 分配前探针挂起时排空立即释放，迟到结果无效', async () => {
  let block = false
  const started = Promise.withResolvers<void>()
  const resume = Promise.withResolvers<void>()
  const {worker,host,calls} = scenario({engine:{
    ...verified,
    async probe() {
      if (block) { started.resolve(); await resume.promise }
      return verified.probe()
    }
  }})
  await worker.start()
  block = true
  const done = assert.rejects(worker.execute(task,operation),/draining/)
  await started.promise
  const draining = worker.drain()
  try {
    await new Promise(resolve => setImmediate(resolve))
    assert.equal(worker.health().active,0)
    assert.deepEqual(calls,['capabilities','status','claim','release'])
  } finally {
    resume.resolve()
    await draining
    await done
  }
  assert.equal(host.metrics().allocated,0)
})

test('v5_t04 引擎启动探针悬挂有独立超时且不连接应用', async t => {
  t.mock.timers.enable({apis:['setTimeout']})
  const resume = Promise.withResolvers<void>()
  const {worker,calls} = scenario({engine:{
    ...verified,
    async probe() { await resume.promise; return verified.probe() }
  }})
  const done = assert.rejects(worker.start(),/probe_timeout/)
  t.mock.timers.tick(10000)
  resume.resolve()
  await done
  assert.deepEqual(calls,[])
})
