import test from 'node:test'
import assert from 'node:assert/strict'
import {runMemoryOnce} from '../src/memory.ts'
import {setTimeout as delay} from 'node:timers/promises'
import {ExecutionConnection} from '../../application/src/connection.ts'
import {startService} from '../../../apps/service/src/main.ts'

const work = {
  user_id:crypto.randomUUID(), project_id:crypto.randomUUID(), operation_id:crypto.randomUUID(),
  expected_revision:7, after_seq:20, through_seq:25
}
const pending = {state:'pending',revision:7}
const committed = {state:'committed',revision:8}
const events = [
  {seq:21,text:'我喜欢早起'},
  {seq:22,text:'做完先检查'},
  {seq:23,text:'我不喜欢早起'},
  {seq:24,text:'做完先检查'},
  {seq:25,text:'我喜欢早起'}
]
const required = ['memory.claim','memory.read','memory.submit','memory.status']

function scenario(respond:(path:string,signal:AbortSignal)=>unknown) {
  const calls:{path:string,body:unknown}[] = []
  const send:typeof fetch = async (url,init) => {
    const path = String(url).replace('https://app.example/api/internal/execution/v1/','')
    calls.push({path,body:JSON.parse(String(init?.body))})
    assert.equal(init?.method,'POST')
    assert.equal(init?.redirect,'error')
    assert.equal(new Headers(init?.headers).get('X-Execution-Service-Key'),'secret')
    const result = await respond(path,init!.signal!)
    return Response.json(result)
  }
  return {calls,app:new ExecutionConnection('https://app.example','secret',send)}
}

test('v5_t06 已绑定应用主动整理、丢回执只查证，不改变引擎就绪门，排空取消下一轮', {timeout:3000}, async t => {
  const stalled = Promise.withResolvers<void>()
  let canceled = false
  let claims = 0
  const {calls,app} = scenario(async (path,signal) => {
    switch (path) {
      case 'capabilities': return {version:1,capabilities:required}
      case 'memory/claim':
        if (++claims === 1) return {work:{...work,foreign:'不得透传'}}
        stalled.resolve()
        await delay(10000,undefined,{signal}).finally(() => { canceled = signal.aborted })
        return {work:null}
      case 'memory/status': return calls.some(c => c.path === 'memory/submit') ? committed : pending
      case 'memory/read': return {events}
      case 'memory/submit': throw Error('offline')
      default: throw Error('unexpected')
    }
  })
  const service = await startService(0,app,60000)
  t.after(async () => {
    await service.close()
    assert.equal(canceled,true)
  })
  assert.equal((await fetch(service.origin+'/ready')).status,503)
  assert.deepEqual(calls[0],{path:'capabilities',body:{version:1,required}})
  await stalled.promise
  await delay(35)
  assert.equal(claims,2)
  assert.deepEqual(calls.slice(1),[
    {path:'memory/claim',body:{}},
    {path:'memory/status',body:{work}},
    {path:'memory/read',body:{work}},
    {path:'memory/submit',body:{work,candidates:[
      {kind:'preference',text:'我喜欢早起',sources:[21,25]},
      {kind:'experience',text:'做完先检查',sources:[22,24]},
      {kind:'preference',text:'我不喜欢早起',sources:[23]}
    ]}},
    {path:'memory/status',body:{work}},
    {path:'memory/claim',body:{}}
  ])
  const health = await (await fetch(service.origin+'/health')).text()
  assert.doesNotMatch(health,/secret|我喜欢|offline/)
  assert.equal(JSON.parse(health).memory,'committed')
})

test('v5_t06 缺少记忆能力不能认领，恢复后重新协商并轮询', {timeout:3000}, async t => {
  let negotiated = false
  const idle = Promise.withResolvers<void>()
  const {calls,app} = scenario(path => {
    if (path === 'capabilities') {
      const capabilities = negotiated ? required : required.slice(1)
      negotiated = true
      return {version:1,capabilities}
    }
    idle.resolve()
    return {work:null}
  })
  const service = await startService(0,app,10)
  t.after(() => service.close())
  await idle.promise
  assert.deepEqual(calls.map(c => c.path),['capabilities','capabilities','memory/claim'])
})

test('v5_t06 已提交、停用或删除后重放只核对原回执', async () => {
  for (const receipt of [committed,{state:'obsolete',revision:12}]) {
    const {calls,app} = scenario(path => path === 'memory/claim' ? {work} : receipt)
    assert.equal(await runMemoryOnce(app,new AbortController().signal),receipt.state)
    assert.deepEqual(calls.map(c => c.path),['memory/claim','memory/status'])
  }
})

test('v5_t06 工作单、回执或证据范围异常阻断提交', async () => {
  const invalid = [
    ...[{expected_revision:-1},{after_seq:0.1},{through_seq:53},{through_seq:20},
      {operation_id:'x'},{user_id:17},{project_id:null}].map(change => ({work:{...work,...change}})),
    ...[{...pending,revision:8},{...pending,revision:'7'},{state:'ok',revision:7}]
      .map(receipt => ({receipt})),
    ...[events.slice(1),events.concat(events[0]),...[
      {seq:24},{seq:21},{seq:26},{text:' '},{text:'🌱'.repeat(2049)}
    ].map(change => [...events.slice(0,-1),{...events[4],...change}])].map(events => ({events}))
  ]
  for (const value of invalid) {
    const {calls,app} = scenario(path => {
      if (path === 'memory/claim') return 'work' in value ? value : {work}
      if (path === 'memory/status') return 'receipt' in value ? value.receipt : pending
      return 'events' in value ? value : {events}
    })
    await assert.rejects(runMemoryOnce(app,new AbortController().signal),/invalid_memory/)
    assert.ok(!calls.some(c => c.path === 'memory/submit'))
  }
})

test('v5_t06 双目标不跨批累积，空候选仍提交，偏好保留原文与码点', async () => {
  const single = {...work,through_seq:21}
  const other = {...single,project_id:crypto.randomUUID(),operation_id:crypto.randomUUID()}
  const text = '请记住'+'🌱'.repeat(2045)
  for (const [scope,entry] of [[single,'新内容'],[other,'新内容'],[work,text]] as const) {
    const {calls,app} = scenario(path => {
      if (path === 'memory/claim') return {work:scope}
      if (path === 'memory/status') return pending
      if (path === 'memory/read') return {events:scope === work
        ? [21,22,23,24,25].map(seq => ({seq,text:seq === 21 ? entry : String(seq)}))
        : [{seq:21,text:entry}]}
      return committed
    })
    assert.equal(await runMemoryOnce(app,new AbortController().signal),'committed')
    assert.deepEqual(calls.at(-1),{path:'memory/submit',body:{work:scope,
      candidates:scope === work ? [{kind:'preference',text,sources:[21]}] : []}})
  }
})

test('v5_t06 失联后仍待定不补发，停机时迟到的读取不能提交', async () => {
  for (const cancel of [false,true]) {
    const controller = new AbortController()
    const {calls,app} = scenario(path => {
      if (path === 'memory/claim') return {work}
      if (path === 'memory/status') return pending
      if (path === 'memory/read') {
        if (cancel) controller.abort()
        return {events}
      }
      throw Error('offline')
    })
    const result = runMemoryOnce(app,controller.signal)
    if (cancel) {
      await assert.rejects(result,{name:'AbortError'})
      assert.deepEqual(calls.map(c => c.path),['memory/claim','memory/status','memory/read'])
    } else {
      assert.equal(await result,'pending')
      assert.deepEqual(calls.slice(3).map(c => c.path),['memory/submit','memory/status'])
    }
  }
})

test('v5_t06 提交时授权失效不能确认进度或改用新修订补写', async () => {
  let revoked = false
  const {calls,app} = scenario(path => {
    if (path === 'memory/claim') return {work}
    if (path === 'memory/status') return revoked ? {state:'obsolete',revision:8} : pending
    if (path === 'memory/read') return {events}
    revoked = true
    throw Error('revoked')
  })
  assert.equal(await runMemoryOnce(app,new AbortController().signal),'obsolete')
  assert.deepEqual(calls.slice(3).map(c => c.path),['memory/submit','memory/status'])
  assert.deepEqual(calls.at(-1)?.body,{work})
})

test('v5_t06 未绑定应用时保持空闲，错误轮询间隔拒绝启动', async t => {
  const service = await startService(0)
  t.after(() => service.close())
  const health = await fetch(service.origin+'/health')
  assert.equal((await health.json() as {memory:string}).memory,'disabled')
  await assert.rejects(startService(0,undefined,0),/invalid_poll_interval/)
})

async function collect(texts:string[]){
  const batch={...work,through_seq:work.after_seq+texts.length}
  const {app,calls}=scenario(path=>{
    if(path==='memory/claim')return {work:batch}
    if(path==='memory/status')return pending
    if(path==='memory/read')return {events:texts.map((text,i)=>({seq:work.after_seq+1+i,text}))}
    return committed
  })
  assert.equal(await runMemoryOnce(app,new AbortController().signal),'committed')
  const submission=calls.at(-1)!
  assert.equal(submission.path,'memory/submit')
  const body=submission.body as {work:typeof work,candidates:unknown[]}
  assert.deepEqual(body.work,batch)
  return body.candidates
}

test('问候、操作短句、空标点和内部标签不作记忆，全被过滤也提交空批次',async()=>{
  const noise=['你好！',' 谢 谢  ','继续','好的。','OK','下一题','！！…','A','1','请记住：','我喜欢  ',
    '请记住<think>内容</think>','<tool_call>请求','我希望<reasoning>过程','我偏好<tool_result>结果']
  assert.deepEqual(await collect([...noise,...noise]),[])
})

test('重复经验只保留一种空白变体，显式偏好保留每份原文和对应来源',async()=>{
  assert.deepEqual(await collect([
    '我喜欢  先听例子。','我喜欢 先听例子。','我喜欢  先听例子。','我不喜欢先听例子。',
    '先  检查边界','先 检查边界','先 检查边界','继续时先做错题','继续时先做错题',
    '读题后  圈关键词','读题后 圈关键词','请记住公式 a < b','仅出现一次的说明',
  ]),[
    {kind:'preference',text:'我喜欢  先听例子。',sources:[21,23]},
    {kind:'preference',text:'我喜欢 先听例子。',sources:[22]},
    {kind:'preference',text:'我不喜欢先听例子。',sources:[24]},
    {kind:'experience',text:'先 检查边界',sources:[26,27]},
    {kind:'experience',text:'继续时先做错题',sources:[28,29]},
    {kind:'preference',text:'请记住公式 a < b',sources:[32]}
  ])
})

test('显式偏好中引用标记的教学例子保留用户原文',async()=>{
  const text='我希望以后解释 `<think>` 时举例。'
  assert.deepEqual(await collect([text]),[{kind:'preference',text,sources:[21]}])
})

test('明确要求记住的正文即使是操作词也保留，单独发出的相同控制词不存记忆',async()=>{
  assert.deepEqual(await collect(['请记住 YES','YES','YES','记住：继续','继续','继续']),[
    {kind:'preference',text:'请记住 YES',sources:[21]},
    {kind:'preference',text:'记住：继续',sources:[24]},
  ])
})

test('前导空白不改变明确偏好或来源，空白后没有实际内容仍跳过',async()=>{
  const text='  我喜欢先看图。'
  assert.deepEqual(await collect([text,'  请记住： ',text]),[{kind:'preference',text,sources:[21,23]}])
})
