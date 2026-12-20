import test from 'node:test'
import config from '../../../apps/service/application.json' with {type:'json'}
import assert from 'node:assert/strict'
import {randomUUID} from 'node:crypto'
import {setTimeout as delay} from 'node:timers/promises'
import {ExecutionConnection} from '../../application/src/connection.ts'
import {startService} from '../../../apps/service/src/main.ts'
import {runSelectionOnce,selectCandidates,selectionPayload} from '../src/selection.ts'

const maximum=Number.MAX_SAFE_INTEGER
const first={priority:1,available_at:0}
const urgent={priority:maximum,available_at:maximum}
const work={operation_id:randomUUID(),limit:3,candidates:[first,urgent,urgent,{...urgent,available_at:maximum-1}]}
const action={operation_id:work.operation_id,selected:[3,1,2]}
const required=['selection.window','selection.propose','selection.status']

test('按整数优先级、可用时间和原始位置选序，不读本机时间、不改输入',()=>{
  const before=structuredClone(work)
  const result=selectCandidates({work})
  assert.deepEqual(result,action)
  assert.ok(Object.isFrozen(result) && Object.isFrozen(result!.selected))
  assert.deepEqual(work,before)
  assert.equal(selectCandidates({work:null}),null)
  assert.deepEqual(selectCandidates({work:{...work,limit:1,candidates:[first]}})?.selected,[0])
})

test('窗口只接受明确的匿名字段，整批校验后才截取',()=>{
  const candidates=Array(9000).fill(first)
  for(const value of [null,{},[],{work:null,secret:'私有正文'},{work:{}},{work:{...work,operation_id:'x'}},
    {work:{...work,prompt:'私有正文'}},{work:{...work,candidates:[]}},
    {work:{...work,candidates:[...candidates,first]}},{work:{...work,limit:51,candidates}},
    ...[0,-1,1.5,'1',5,maximum+1].map(limit=>({work:{...work,limit}}))]){
    assert.throws(()=>selectCandidates(value),/invalid_selection/)
  }
  for(const candidate of [null,{},[],first.priority,{...first,text:'私有正文'},
    ...[-1,0.1,NaN,Infinity,'1',true,null,maximum+1].flatMap(value=>[
      {...first,priority:value},{...first,available_at:value}
    ])]){
    assert.throws(()=>selectCandidates({work:{...work,limit:1,candidates:[urgent,candidate]}}),/invalid_selection/)
  }
})

function setup(reply?:(path:string,body:any,signal:AbortSignal)=>unknown){
  const calls:{path:string,body:any}[]=[]
  const send:typeof fetch=async(url,init)=>{
    const path=String(url).replace('https://app.example/api/internal/execution/v1/','')
    const body=JSON.parse(String(init!.body))
    calls.push({path,body})
    assert.equal(init!.method,'POST')
    assert.equal(init!.redirect,'error')
    assert.equal(new Headers(init!.headers).get('X-Execution-Service-Key'),'private-key')
    const result=await reply?.(path,body,init!.signal!)
    if(result!==undefined) return Response.json(result)
    if(path==='capabilities')return Response.json({version:1,capabilities:body.required})
    if(path==='memory/claim')return Response.json({work:null})
    if(path==='selection/window')return Response.json({work})
    if(path==='selection/propose'||path==='selection/status')return Response.json({operation_id:body.operation_id,state:'committed'})
    assert.fail(path)
  }
  return {app:new ExecutionConnection('https://app.example','private-key',send),calls}
}

test('独立协商，最长窗口的最后一项也参与排序，提交只含同号索引',async()=>{
  const candidates=Array.from({length:9000},()=>({...urgent}))
  candidates[8999].available_at=maximum-1
  const {app,calls}=setup(path=>path==='selection/window'?{work:{...work,limit:50,candidates}}:undefined)
  const signal=AbortSignal.timeout(3000)
  await app.connectSelection(signal)
  assert.equal(await runSelectionOnce(app,signal),'committed')
  assert.deepEqual(calls,[
    {path:'capabilities',body:{version:1,required}},
    {path:'selection/window',body:{}},
    {path:'selection/propose',body:{operation_id:work.operation_id,selected:[8999,...Array.from({length:49},(_,i)=>i)]}}
  ])
})

test('断线后只核对原操作和索引，拒绝错号、额外字段或未知状态',async()=>{
  for(const state of ['committed','obsolete','pending']){
    const {app,calls}=setup(path=>{
      if(path==='selection/propose')throw Error('私有正文')
      if(path==='selection/status')return {operation_id:work.operation_id,state}
    })
    assert.equal(await runSelectionOnce(app,AbortSignal.timeout(3000)),state)
    assert.deepEqual(calls,[{path:'selection/window',body:{}},
      {path:'selection/propose',body:action},{path:'selection/status',body:action}])
  }
  for(const lost of [false,true])for(const receipt of [{operation_id:randomUUID(),state:'committed'},
    {...action,state:'committed'},{operation_id:work.operation_id,state:'accepted'},{state:'pending'}]){
    const {app}=setup(path=>{
      if(lost && path==='selection/propose')throw Error('私有正文')
      if(path!=='selection/window')return receipt
    })
    await assert.rejects(runSelectionOnce(app,AbortSignal.timeout(3000)),/invalid_selection_receipt/)
  }
})

test('空窗、异常候选和停止后的迟到响应均不提交',async()=>{
  for(const mode of ['idle','invalid','drain']){
    const controller=new AbortController()
    const {app,calls}=setup(()=>{
      if(mode==='drain')controller.abort(Error('draining'))
      return {work:mode==='idle'?null:mode==='invalid'?{...work,text:'私有正文'}:work}
    })
    const result=runSelectionOnce(app,controller.signal)
    if(mode==='idle')assert.equal(await result,'idle')
    else await assert.rejects(result,mode==='invalid'?/invalid_selection/:/draining/)
    assert.deepEqual(calls,[{path:'selection/window',body:{}}])
  }
})

test('关闭选序保持旧能力，错误轮询间隔在服务监听前拒绝',async t=>{
  for(const invalid of [-1,0.5,NaN,Infinity,2147483648]){
    await assert.rejects(async()=>{
      const service=await startService(0,undefined,60000,undefined,60000,1,0,invalid)
      await service.close()
    },/invalid_poll_interval/)
  }
  const {app,calls}=setup()
  const service=await startService(0,app,60000)
  t.after(()=>service.close())
  assert.equal((await (await fetch(service.origin+'/health')).json()).selection,'disabled')
  assert.equal(calls.some(({path,body})=>path.startsWith('selection/') || body.required?.includes('selection.window')),false)
})

test('默认配置连接应用后即接管选序，每轮最多十六批',async()=>{
  const reached=Promise.withResolvers<void>()
  let count=0
  const {app,calls}=setup(path=>{
    if(path==='selection/window')return {work:{...work,operation_id:randomUUID()}}
    if(path==='selection/propose' && ++count===16)reached.resolve()
  })
  const service=await startService(0,app,60000,undefined,60000,1,0,config.selectionPollMs)
  try{
    await Promise.race([reached.promise,delay(2000,undefined,{ref:false}).then(()=>assert.fail('本轮未完成'))])
    await delay(10)
    assert.equal(count,16)
    assert.equal(calls.filter(c=>c.path==='selection/window').length,16)
    const health=await (await fetch(service.origin+'/health')).json()
    assert.equal(health.selection,'committed')
    assert.equal(health.workspaces.active,0)
    assert.equal((await fetch(service.origin+'/ready')).status,503)
  }finally{await service.close()}
})

test('协商失败后可恢复，独立记忆继续运行，排空中止在途提交',async()=>{
  const reached=Promise.withResolvers<void>()
  let attempts=0
  const {app,calls}=setup((path,body,signal)=>{
    if(path==='capabilities' && body.required.includes('selection.window') && ++attempts===1){
      return {version:1,capabilities:required.slice(0,2)}
    }
    if(path==='selection/propose'){
      reached.resolve()
      return new Promise((_resolve,reject)=>signal.addEventListener('abort',()=>reject(signal.reason),{once:true}))
    }
  })
  const service=await startService(0,app,60000,undefined,60000,1,0,10)
  try{
    await Promise.race([reached.promise,delay(2000,undefined,{ref:false}).then(()=>assert.fail('未恢复选序'))])
    assert.equal(attempts,2)
    assert.equal(calls.filter(c=>c.path==='selection/window').length,1)
    assert.ok(calls.some(c=>c.path==='memory/claim'))
    const health=await (await fetch(service.origin+'/health')).text()
    assert.equal(JSON.parse(health).selection,'running')
    for(const text of ['private-key',work.operation_id,'available_at','selected'])assert.ok(!health.includes(text))
  }finally{await service.close()}
  assert.equal(calls.filter(c=>c.path==='selection/propose').length,1)
  assert.equal(calls.filter(c=>c.path==='selection/status').length,0)
})

test('轮内不重复同号，待定下一轮重取窗口，批数有界',async()=>{
  let runs=0
  const {app,calls}=setup(path=>{
    if(path==='selection/propose')return {operation_id:work.operation_id,state:++runs===1?'pending':'committed'}
  })
  const signal=AbortSignal.timeout(3000)
  for(const limit of [0,1.5,17])await assert.rejects(runSelectionOnce(app,signal,limit),/invalid_selection_limit/)
  assert.equal(calls.length,0)
  assert.equal(await runSelectionOnce(app,signal,16),'pending')
  assert.equal(calls.length,2)
  assert.equal(await runSelectionOnce(app,signal,16),'committed')
  assert.equal(runs,2)
  assert.equal(calls.filter(c=>c.path==='selection/window').length,3)
})

test('提交与查证均拒绝非法索引和多余正文，传输失败也不回显上游文本',async()=>{
  const {app,calls}=setup(()=>{throw Error('私有正文')})
  const signal=AbortSignal.timeout(3000)
  for(const payload of [{...action,text:'私有正文'}, {...action,operation_id:'x'},
    ...[[],[-1],[9000],[0.1],[0,0],Array.from({length:51},(_,i)=>i)].map(selected=>({...action,selected}))]){
    await assert.rejects(async()=>app.proposeSelection(payload,signal),/invalid_selection/)
    await assert.rejects(async()=>app.selectionStatus(payload,signal),/invalid_selection/)
  }
  assert.equal(calls.length,0)
  await assert.rejects(runSelectionOnce(app,signal),/selection_unavailable/)
})

const selectionCalls={
  'capabilities':(app:ExecutionConnection,signal:AbortSignal)=>app.connectSelection(signal),
  'selection/window':(app:ExecutionConnection,signal:AbortSignal)=>app.selectionWindow(signal),
  'selection/propose':(app:ExecutionConnection,signal:AbortSignal)=>app.proposeSelection(action,signal),
  'selection/status':(app:ExecutionConnection,signal:AbortSignal)=>app.selectionStatus(action,signal)
}

for(const [path,call] of Object.entries(selectionCalls)){
  test(path+' 在解压后超过 1 MiB 时立即取消，错误状态不读取正文',async()=>{
    const data=path==='capabilities'?{version:1,capabilities:required}:
      path==='selection/window'?{work:{...work,candidates:Array(9000).fill(urgent)}}:
        {operation_id:work.operation_id,state:'committed'}
    const bytes=new TextEncoder().encode(JSON.stringify(data).padEnd(1024*1024,' '))
    for(const mode of ['边界','无长度','压缩长度','错误状态']){
      let pulls=0,canceled=false
      const app=new ExecutionConnection('https://app.example','test',async url=>{
        assert.ok(String(url).endsWith('/'+path))
        const body=new ReadableStream<Uint8Array>({
          pull(controller){
            if(++pulls===1)controller.enqueue(bytes)
            else if(pulls===2 && mode!=='边界')controller.enqueue(Uint8Array.of(32))
            else controller.close()
          },
          cancel(){canceled=true}
        },{highWaterMark:0})
        return new Response(body,{status:mode==='错误状态'?503:200,
          headers:mode==='压缩长度'?{'Content-Encoding':'gzip','Content-Length':'2048'}:{}})
      })
      const response=call(app,AbortSignal.timeout(3000))
      if(mode==='边界'){
        const result=await response
        if(path==='selection/window')assert.deepEqual(selectCandidates(result)?.selected,[0,1,2])
        assert.equal(canceled,false)
      }else{
        await assert.rejects(response)
        assert.equal(canceled,true,mode)
        assert.equal(pulls,mode==='错误状态'?0:2,mode)
      }
    }
  })
}

test('按授权容量连续分批，整项不拆，最后不足一批也要保留',()=>{
  const weights=[8,7,19,4,3,9,2]
  const batch={operation_id:work.operation_id,capacity:15,weights}
  assert.deepEqual(selectCandidates({work:batch}),{operation_id:work.operation_id,ends:[2,3,6,7]})
  assert.deepEqual(weights,[8,7,19,4,3,9,2])
  for(const value of [[],[1,0],[true],[1.1],[-1],[maximum+1],Array(50001).fill(1)]){
    assert.throws(()=>selectCandidates({work:{...batch,weights:value}}),/invalid_selection_window/)
  }
  for(const capacity of [0,1.1,maximum+1]){
    assert.throws(()=>selectCandidates({work:{...batch,capacity}}),/invalid_selection_window/)
  }
  assert.throws(()=>selectCandidates({work:{...batch,title:'不得外发'}}),/invalid_selection_window/)
  const all=selectCandidates({work:{...batch,weights:Array(50000).fill(15)}})
  assert.equal(all?.ends?.length,50000)
  assert.equal(all?.ends?.at(-1),50000)
})

test('协商后才领取连续分批，失联时凭原边界查证',async()=>{
  const batch={operation_id:work.operation_id,capacity:3,weights:[1,1,2,5,2]}
  const {app,calls}=setup(path=>{
    if(path==='capabilities')return {version:1,capabilities:[...required,'selection.partition']}
    if(path==='selection/window')return {work:batch}
    if(path==='selection/propose')throw Error('响应丢失')
  })
  const signal=AbortSignal.timeout(3000)
  await app.connectSelection(signal)
  assert.equal(await runSelectionOnce(app,signal),'committed')
  assert.deepEqual(calls[1].body,{partition:true})
  assert.deepEqual(calls[2].body,{operation_id:batch.operation_id,ends:[3,4,5]})
  assert.deepEqual(calls[3],{path:'selection/status',body:calls[2].body})
})

test('常驻服务先连旧应用，应用无中断升级后自动协商新分批能力',async t=>{
  t.mock.timers.enable({apis:['Date'],now:1000})
  let upgraded=false
  const {app,calls}=setup((path,body)=>{
    if(path==='capabilities' && upgraded)return {version:1,capabilities:[...required,'selection.partition']}
    if(path==='selection/window')return {work:body.partition?{operation_id:work.operation_id,capacity:3,weights:[2,2]}:null}
  })
  const signal=AbortSignal.timeout(3000)
  await app.connectSelection(signal)
  upgraded=true
  await app.selectionWindow(signal)
  await app.selectionWindow(signal)
  assert.equal(calls.filter(c=>c.path==='capabilities').length,1)
  t.mock.timers.tick(30001)
  assert.equal(await runSelectionOnce(app,signal),'committed')
  assert.equal(calls.filter(c=>c.path==='capabilities').length,2)
  assert.deepEqual(calls.at(-1)?.body,{operation_id:work.operation_id,ends:[2]})
})

const roster={operation_id:work.operation_id,slots:[
  {group:1,rank:3},{group:0,rank:1},{group:1,rank:1},{group:0,rank:0},{group:1,rank:1}
]}

test('只在相同日程组内调整优先级，平手保留原序，拒绝非排列和附带正文',()=>{
  const before=structuredClone(roster)
  const result=selectCandidates({work:roster})
  assert.deepEqual(result,{operation_id:work.operation_id,order:[2,3,4,1,0]})
  assert.ok(Object.isFrozen(result) && Object.isFrozen(result?.order))
  assert.deepEqual(roster,before)
  for(const slots of [[],Array(9001).fill(roster.slots[0]),[{group:-1,rank:0}], [{group:1,rank:true}],
    [{group:0,rank:maximum+1}], [{group:0,rank:0,title:'不交付标题'}]]){
    assert.throws(()=>selectCandidates({work:{...roster,slots}}),/invalid_selection/)
  }
  for(const order of [[],[0,0],[0,2],[1,true],[0,1.5],Array.from({length:9001},(_,i)=>i)]){
    assert.throws(()=>selectionPayload({operation_id:work.operation_id,order}),/invalid_selection_payload/)
  }
})

test('应用在线升级后单独协商日程分组，回执丢失按原排列查证',async t=>{
  t.mock.timers.enable({apis:['Date'],now:1000})
  let updated=false
  const {app,calls}=setup((path,body)=>{
    if(path==='capabilities')return {version:1,capabilities:[...required,'selection.partition',...(updated?['selection.slots']:[])]}
    if(path==='selection/window')return {work:body.slots?roster:null}
    if(path==='selection/propose')throw Error('已写入但响应丢失')
  })
  const signal=AbortSignal.timeout(3000)
  await app.connectSelection(signal)
  assert.equal(await runSelectionOnce(app,signal),'idle')
  assert.deepEqual(calls.at(-1)?.body,{partition:true})
  updated=true
  t.mock.timers.tick(30001)
  assert.equal(await runSelectionOnce(app,signal),'committed')
  assert.deepEqual(calls.at(-3)?.body,{partition:true,slots:true})
  assert.deepEqual(calls.at(-1),{path:'selection/status',body:{operation_id:work.operation_id,order:[2,3,4,1,0]}})
})
