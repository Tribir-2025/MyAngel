import test from 'node:test'
import assert from 'node:assert/strict'
import {randomUUID} from 'node:crypto'
import {setTimeout as delay} from 'node:timers/promises'
import {ExecutionConnection} from '../../application/src/connection.ts'
import {startService} from '../../../apps/service/src/main.ts'
import config from '../../../apps/service/application.json' with {type:'json'}

const work={operation_id:randomUUID(),input_digest:'09abcdef'.repeat(8)}
const required=['proposal.window','proposal.run','proposal.status']
const receipt=(state:string)=>({operation_id:work.operation_id,state})
const base='https://app.example/api/internal/execution/v1/'

function setup(reply?:(path:string,body:any,signal:AbortSignal)=>unknown){
  const calls:{path:string,body:any}[]=[]
  const app=new ExecutionConnection('https://app.example','service-key',async(url,init)=>{
    assert.ok(String(url).startsWith(base))
    assert.equal(init?.method,'POST')
    assert.equal(init.redirect,'error')
    assert.equal(new Headers(init.headers).get('X-Execution-Service-Key'),'service-key')
    const path=String(url).slice(base.length)
    const body=JSON.parse(String(init.body))
    if(path==='memory/claim')return Response.json({work:null})
    if(path==='capabilities' && !body.required.includes('proposal.window'))
      return Response.json({version:1,capabilities:body.required})
    calls.push({path,body})
    const result=await reply?.(path,body,init.signal!)
    if(result instanceof Response)return result
    if(result!==undefined)return Response.json(result)
    if(path==='capabilities')return Response.json({version:1,capabilities:required})
    if(path==='proposal/window')return Response.json({work})
    if(path==='proposal/run'||path==='proposal/status')return Response.json(receipt('committed'))
    assert.fail(path)
  })
  return {app,calls}
}

async function health(origin:string){
  const text=await (await fetch(origin+'/health')).text()
  for(const secret of ['service-key',work.operation_id,work.input_digest,'私有正文'])assert.ok(!text.includes(secret))
  return JSON.parse(text)
}

async function checkOnce(app:ExecutionConnection){
  const service=await startService(0,app,60000,undefined,60000,1,0,0,60000)
  try{
    const result=await health(service.origin)
    assert.equal(result.workspaces.active,0)
    return result.proposal
  }finally{await service.close()}
}

test('投递未到达时仅凭受信应用声明和本人原操作的待定回执补交授权，补交丢回执后只查证',async()=>{
  const {proposalRunner}=await import('../src/proposal.ts')
  let recovered=false,negotiated=true
  const {app,calls}=setup(path=>{
    if(path==='capabilities')return {version:1,capabilities:negotiated?[...required,'proposal.recover']:required}
    if(path==='proposal/run')throw Error('请求未到达')
    if(path==='proposal/status')return receipt(recovered?'committed':'pending')
    if(path==='proposal/recover'){
      recovered=true
      throw Error('回执未送达')
    }
  })
  const signal=AbortSignal.timeout(3000)
  await app.connectProposal(signal)
  const poll=proposalRunner(app)
  assert.equal(await poll(signal),'pending')
  await assert.rejects(poll(signal),/proposal_unavailable/)
  assert.equal(await poll(signal),'committed')
  assert.deepEqual(calls.map(c=>c.path),['capabilities','proposal/window','proposal/run',
    'proposal/status','proposal/status','proposal/recover','proposal/status'])
  for(const call of calls.slice(2))assert.deepEqual(call.body,work)
  negotiated=false
  recovered=false
  await app.connectProposal(signal)
  assert.equal(await poll(signal),'pending')
  assert.equal(await poll(signal),'pending')
  assert.equal(calls.filter(c=>c.path==='proposal/recover').length,1)
})

test('查证返回其他操作号或多余字段时不补交授权',async()=>{
  const {proposalRunner}=await import('../src/proposal.ts')
  for(const invalid of [{...receipt('pending'),operation_id:randomUUID()},{...receipt('pending'),override:true}]){
    const {app,calls}=setup(path=>{
      if(path==='capabilities')return {version:1,capabilities:[...required,'proposal.recover']}
      if(path==='proposal/run')return receipt('pending')
      if(path==='proposal/status')return invalid
    })
    const signal=AbortSignal.timeout(3000)
    await app.connectProposal(signal)
    const poll=proposalRunner(app)
    assert.equal(await poll(signal),'pending')
    await assert.rejects(poll(signal),/invalid_proposal_receipt/)
    assert.equal(calls.filter(c=>c.path==='proposal/recover').length,0)
  }
})

test('常驻服务默认轮询规划，显式暂停不协商，非法间隔或缺少协议方法时拒绝启动',async()=>{
  const {app,calls}=setup()
  const service=await startService(0,app,60000,undefined,60000,1,0,0,0)
  try{
    assert.equal((await health(service.origin)).proposal,'disabled')
    assert.deepEqual(calls,[])
    assert.equal(config.proposalPollMs,2000)
  }finally{await service.close()}
  for(const interval of [-1,1.5,NaN,Infinity,2147483648]){
    await assert.rejects(async()=>{
      const service=await startService(0,app,60000,undefined,60000,1,0,0,interval)
      await service.close()
    },/invalid_poll_interval/)
  }
  const missing=Object.assign(app,{proposalStatus:undefined})
  await assert.rejects(checkOnce(missing),/missing_capabilities/)
})

test('独立协商，每次只调度一件，操作号和输入摘要是唯一投递字段',async()=>{
  for(const state of ['committed','obsolete','pending']){
    const {app,calls}=setup(path=>path==='proposal/run'?receipt(state):undefined)
    assert.equal(await checkOnce(app),state)
    assert.deepEqual(calls,[
      {path:'capabilities',body:{version:1,required}},
      {path:'proposal/window',body:{}},
      {path:'proposal/run',body:work}
    ])
  }
  const {app,calls}=setup(path=>path==='proposal/window'?{work:null}:undefined)
  assert.equal(await checkOnce(app),'idle')
  assert.deepEqual(calls.map(c=>c.path),['capabilities','proposal/window'])
})

test('拒绝不完整能力、畸形窗口和夹带正文，投递和查证入口都重建白名单',async()=>{
  for(const name of required){
    const {app,calls}=setup(()=>({version:1,capabilities:required.filter(value=>value!==name)}))
    assert.equal(await checkOnce(app),'failed')
    assert.equal(calls.length,1)
  }
  const invalid=[{...work,operation_id:'错号'},{...work,prompt:'私有正文'},
    ...['0'.repeat(63),'A'.repeat(64),'a'.repeat(65),[work.input_digest],null].map(input_digest=>({...work,input_digest}))]
  for(const window of [{},{work,extra:true},{work:[work]},...invalid.map(work=>({work})),
    new Response('{"work":null,"work":'+JSON.stringify(work)+'}'),
    new Response(JSON.stringify({work}).padEnd(1024*1024+1))]){
    const {app,calls}=setup(path=>path==='proposal/window'?window:undefined)
    assert.equal(await checkOnce(app),'failed')
    assert.equal(calls.length,2)
  }
  const {app,calls}=setup()
  for(const value of invalid){
    const signal=AbortSignal.timeout(3000)
    await assert.rejects(async()=>app.runProposal(value as typeof work,signal),/invalid_proposal/)
    await assert.rejects(async()=>app.proposalStatus(value as typeof work,signal),/invalid_proposal/)
  }
  assert.deepEqual(calls,[])
})

test('投递或查询回执不得换号、附带私有信息或使用未知状态',async()=>{
  for(const lost of [true,false])for(const result of [{...receipt('committed'),operation_id:randomUUID()},
    {...receipt('committed'),text:'私有正文'},receipt('running'),{state:'pending'}]){
    const {app,calls}=setup(path=>{
      if(lost && path==='proposal/run')throw Error('私有正文')
      if(path==='proposal/run'||path==='proposal/status')return result
    })
    assert.equal(await checkOnce(app),'failed')
    assert.equal(calls.filter(c=>c.path==='proposal/run').length,1)
    assert.equal(calls.filter(c=>c.path==='proposal/status').length,lost?1:0)
  }
})

test('投递中断或待定后跨轮只查原意图，查证断线后再次协商也不重发',async()=>{
  for(const lost of [true,false]){
    let status=0,windows=0
    const done=Promise.withResolvers<void>()
    const {app,calls}=setup(path=>{
      if(path==='proposal/window' && ++windows>1){done.resolve();return {work:null}}
      if(path==='proposal/run'){
        if(lost)throw Error('私有正文')
        return receipt('pending')
      }
      if(path==='proposal/status'){
        if(++status===1)throw Error('私有正文')
        return receipt(status===2?'pending':'obsolete')
      }
    })
    const service=await startService(0,app,60000,undefined,60000,1,0,0,5)
    try{
      await Promise.race([done.promise,delay(1800,undefined,{ref:false}).then(()=>assert.fail('未完成核对'))])
      assert.deepEqual(calls.filter(c=>c.path!=='capabilities').slice(0,6),[
        {path:'proposal/window',body:{}},{path:'proposal/run',body:work},
        ...Array(3).fill({path:'proposal/status',body:work}),{path:'proposal/window',body:{}}
      ])
      assert.equal(calls.filter(c=>c.path==='capabilities').length,2)
    }finally{await service.close()}
  }
})

test('支持补交的审批不等待模型生成时长，再协商失败后撤回恢复权限',async t=>{
  const signal=AbortSignal.timeout(3000)
  const timeout=t.mock.method(globalThis,'setTimeout')
  let enabled=true
  const {app}=setup(path=>{
    if(path==='capabilities'){
      if(!enabled)throw Error('协商失败')
      return {version:1,capabilities:[...required,'proposal.recover']}
    }
    if(path==='proposal/recover')return receipt('committed')
  })
  await app.connectProposal(signal)
  await app.runProposal(work,signal)
  await app.recoverProposal!(work,signal)
  enabled=false
  await assert.rejects(app.connectProposal(signal),/proposal_unavailable/)
  assert.equal(app.recoverProposal,undefined)
  assert.deepEqual(timeout.mock.calls.map(c=>c.arguments[1]),[10000,10000,10000,10000])
})

test('未协商补交时仅投递放宽到 125 秒，传输和协商故障不暴露错误正文',async t=>{
  const signal=AbortSignal.timeout(3000)
  const timeout=t.mock.method(globalThis,'setTimeout')
  const {app}=setup(()=>{throw Error('私有正文')})
  for(const operation of [
    ()=>app.connectProposal(signal),()=>app.proposalWindow(signal),
    ()=>app.runProposal(work,signal),()=>app.proposalStatus(work,signal)
  ])await assert.rejects(async()=>operation(),{message:'proposal_unavailable'})
  assert.deepEqual(timeout.mock.calls.map(c=>c.arguments[1]),[10000,10000,125000,10000])
})

test('排空会中止唯一的在途投递，不查证、不启动第二次轮询',async()=>{
  const started=Promise.withResolvers<AbortSignal>()
  const {app,calls}=setup((path,_,signal)=>{
    if(path==='proposal/run'){
      started.resolve(signal)
      return new Promise((_resolve,reject)=>signal.addEventListener('abort',()=>reject(signal.reason),{once:true}))
    }
  })
  const service=await startService(0,app,60000,undefined,60000,1,0,0,5)
  let signal:AbortSignal
  try{
    signal=await Promise.race([started.promise,delay(1800,undefined,{ref:false}).then(()=>assert.fail('未投递'))])
    await delay(20)
    const result=await health(service.origin)
    assert.equal(result.proposal,'running')
    assert.equal(result.memory,'idle')
  }finally{await service.close()}
  assert.equal(signal.aborted,true)
  assert.deepEqual(calls.map(c=>c.path),['capabilities','proposal/window','proposal/run'])
})

test('协商后仅交付固定的题库规划指令，不附带用户数据或业务调用号',async()=>{
  const {app,calls}=setup((path,body)=>{
    if(path==='capabilities')return {version:1,capabilities:[...required,'proposal.policy']}
    if(path==='proposal/policy'){
      assert.deepEqual(Object.keys(body),['instructions'])
      for(const term of ['可用时间','学习目标','题源','quantity_only'])
        assert.ok(body.instructions.includes(term))
      return {digest:'67f70489fde91ae99e688c81f4a133cfd39708305246a137a520ae24ea260bab'}
    }
  })
  const signal=new AbortController().signal
  await app.connectProposal(signal)
  await app.proposalWindow(signal)
  assert.deepEqual(calls.map(c=>c.path),['capabilities','proposal/policy','proposal/window'])
  assert.deepEqual(calls[2].body,{})
})

test('不能确认指令版本时不领取任务',async()=>{
  const {app,calls}=setup(path=>path==='capabilities'?
    {version:1,capabilities:[...required,'proposal.policy']}:{digest:'0'.repeat(64)})
  await assert.rejects(app.connectProposal(new AbortController().signal),/proposal_unavailable/)
  assert.deepEqual(calls.map(c=>c.path),['capabilities','proposal/policy'])
})

test('应用升级后协商指令，恢复较早备份后定期复交同一版本',async t=>{
  t.mock.timers.enable({apis:['Date'],now:1000})
  let upgraded=false
  const {app,calls}=setup(path=>{
    if(path==='capabilities' && upgraded)return {version:1,capabilities:[...required,'proposal.policy']}
    if(path==='proposal/policy')return {digest:'67f70489fde91ae99e688c81f4a133cfd39708305246a137a520ae24ea260bab'}
  })
  const signal=new AbortController().signal
  await app.connectProposal(signal)
  await app.proposalWindow(signal)
  assert.deepEqual(calls.map(c=>c.path),['capabilities','proposal/window'])
  upgraded=true
  t.mock.timers.tick(30_001)
  await app.proposalWindow(signal)
  await app.proposalWindow(signal)
  assert.equal(calls.filter(c=>c.path==='proposal/policy').length,1)
  t.mock.timers.tick(300_001)
  await app.proposalWindow(signal)
  const publications=calls.filter(c=>c.path==='proposal/policy')
  assert.equal(publications.length,2)
  assert.deepEqual(publications[0],publications[1])
})
