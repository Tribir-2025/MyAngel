import test from 'node:test'
import assert from 'node:assert/strict'
import {randomUUID} from 'node:crypto'
import {setTimeout as delay} from 'node:timers/promises'
import {ExecutionConnection} from '../../application/src/connection.ts'
import {startService} from '../../../apps/service/src/main.ts'
import {selectDue,runPlanningOnce} from '../src/planning.ts'

const action=()=>({item_id:randomUUID(),operation_id:randomUUID()})
const low={...action(),due_ms:20,priority:0.1}
const future={...action(),due_ms:101,priority:1}
const urgent={...action(),due_ms:100,priority:0.9}

test('按应用时钟、优先级、到期时间和稳定标识选择可执行动作',()=>{
  const same={...urgent,...action(),due_ms:90}
  const alt={...same,...action()}
  const alternatives=[alt,same].sort((a,b)=>a.item_id<b.item_id?-1:1)
  const best=alternatives[0]
  const items=[future,low,urgent,...alternatives]
  for(const list of [items,items.toReversed()]){
    assert.deepEqual(selectDue({now_ms:100,items:list}),{item_id:best.item_id,operation_id:best.operation_id})
  }
  assert.equal(selectDue({now_ms:10,items}),null)
  assert.throws(()=>selectDue({now_ms:NaN,items}))
  for(const row of [{...urgent,due_ms:-1},{...urgent,priority:NaN},{...urgent,priority:2},
    {...urgent,item_id:'x'},{...urgent,operation_id:low.operation_id},{...urgent,secret:'x'}]){
    assert.throws(()=>selectDue({now_ms:100,items:[row,low]}))
  }
  assert.throws(()=>selectDue({now_ms:100,items:[low,low]}))
  assert.throws(()=>selectDue({now_ms:100,items:Array.from({length:33},()=>({...low,...action()}))}))
})

function setup(change?:(path:string,body:any,signal:AbortSignal)=>Promise<unknown>|unknown){
  const calls:string[]=[]
  const send:typeof fetch=async(url,init)=>{
    const route=String(url).split('/v1/')[1]
    calls.push(route)
    assert.equal(new Headers(init!.headers).get('X-Execution-Service-Key'),'service')
    const data=JSON.parse(String(init!.body))
    const result=await change?.(route,data,init!.signal!)
    if(result!==undefined)return Response.json(result)
    if(route==='capabilities')return Response.json({version:1,capabilities:data.required})
    if(route==='memory/claim')return Response.json({work:null})
    if(route==='plan/window')return Response.json({now_ms:100,items:[future,low,urgent]})
    assert.deepEqual(data,{item_id:urgent.item_id,operation_id:urgent.operation_id})
    if(route==='plan/propose'||route==='plan/status')return Response.json({...data,state:'accepted'})
    assert.fail(route)
  }
  return {app:new ExecutionConnection('https://app.example','service',send),calls}
}

test('提交失联只查原操作，无回执和错位回执不能算成功',async()=>{
  for (const state of ['accepted','pending','stale','wrong']){
    const {app,calls}=setup((route,body)=>{
      if(route==='plan/propose')throw Error('lost')
      if(route==='plan/status')return state==='wrong'?{...action(),state:'accepted'}:{...body,state}
    })
    const result=runPlanningOnce(app,AbortSignal.timeout(5000))
    if(state==='wrong')await assert.rejects(result,/invalid_plan/)
    else assert.equal(await result,state)
    assert.deepEqual(calls,['plan/window','plan/propose','plan/status'])
  }
})

test('没有引擎仍能独立调度，协商恢复，关停中断等待且不重发',async()=>{
  const reached=Promise.withResolvers<void>()
  let failed=false
  const {app,calls}=setup((path,body,signal)=>{
    if(path==='capabilities' && body.required.includes('plan.window') && !failed){
      failed=true
      return {version:1,capabilities:[]}
    }
    if(path==='plan/propose'){
      reached.resolve()
      return new Promise((_resolve,reject)=>signal.addEventListener('abort',()=>reject(signal.reason),{once:true}))
    }
  })
  const service=await startService(0,app,60000,undefined,60000,1,10)
  try{
    await Promise.race([reached.promise,delay(3000,undefined,{ref:false}).then(()=>assert.fail('未开始调度'))])
    assert.equal((await fetch(service.origin+'/ready')).status,503)
    assert.equal((await (await fetch(service.origin+'/health')).json()).planning,'running')
    assert.equal(failed,true)
  }finally{await service.close()}
  assert.equal(calls.filter(x=>x==='plan/propose').length,1)
  assert.ok(!calls.includes('plan/status'))
})

test('常驻服务每轮只读一次窗口，最多投递十六条，单项过期不阻塞同批其他项',async()=>{
  const rows=Array.from({length:20},(_,due_ms)=>({...action(),due_ms,priority:1}))
  const reached=Promise.withResolvers<void>()
  const submitted:string[]=[]
  const {app,calls}=setup((path,body)=>{
    if(path==='plan/window')return {now_ms:100,items:[...rows.toReversed(),future]}
    if(path==='plan/propose'){
      submitted.push(body.item_id)
      if(submitted.length===16) reached.resolve()
      return {...body,state:submitted.length===1?'stale':'accepted'}
    }
  })
  const service=await startService(0,app,60000,undefined,60000,1,60000)
  try{
    await Promise.race([reached.promise,delay(2000,undefined,{ref:false}).then(()=>assert.fail('单批未完成'))])
    await delay(10)
    assert.deepEqual(submitted,rows.slice(0,16).map(row=>row.item_id))
    assert.equal(calls.filter(p=>p==='plan/window').length,1)
  }finally{await service.close()}
})

test('按受信窗口计算分段和衰减时间，缺少量值不补默认',()=>{
  const base_ms=2000
  const thresholds={kind:'thresholds',base_ms,value:60,cutoffs:[60,80],delays_ms:[14400000,43200000,86400000]}
  const retention={kind:'retention',base_ms,value:2,retention:0.85,unit_ms:86400000,
    minimum_value:0.1,minimum_ms:3600000,maximum_ms:null}
  const pick=(timing:unknown)=>selectDue({now_ms:base_ms,items:[{...future,due_ms:base_ms,timing}]})
  for(const [value,hours] of [[0,4],[60,12],[80,24]]){
    assert.deepEqual(pick({...thresholds,value}),{item_id:future.item_id,operation_id:future.operation_id,
      planned_ms:base_ms+hours*3600000})
  }
  assert.equal(pick(retention)?.planned_ms,base_ms+Math.floor(-2*Math.log(0.85)*86400000))
  assert.equal(pick({...retention,maximum_ms:14400000})?.planned_ms,base_ms+14400000)
  assert.equal(pick({...retention,value:0.01})?.planned_ms,base_ms+3600000)
  for(const invalid of [{...thresholds,cutoffs:[80,60]},{...retention,value:null},{...retention,value:0},
    {...retention,retention:1},{...retention,minimum_ms:NaN},{...retention,value:Infinity}]){
    assert.throws(()=>pick(invalid),/invalid_plan/)
  }
})
