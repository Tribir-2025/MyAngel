import test from 'node:test'
import {createHook} from 'node:async_hooks'
import {getEventListeners} from 'node:events'
import assert from 'node:assert/strict'
import {ExecutionConnection} from '../../application/src/connection.ts'

const task={user_id:crypto.randomUUID(),project_id:crypto.randomUUID(),task_id:crypto.randomUUID(),account_generation:1}
const owner=crypto.randomUUID(), attempt_id=crypto.randomUUID(),operation_id=crypto.randomUUID()
const end=new Date(Date.now()+60000).toISOString()
const lease={...task,owner,owner_generation:1,attempt_id,expires_at:end,deadline:end}
const intent={item_id:crypto.randomUUID(),operation_id}
const memory={user_id:task.user_id,project_id:task.project_id,operation_id,expected_revision:1,after_seq:0,through_seq:32}
const pending={task_id:task.task_id,status:'pending',operation_id:null}
const receipt={state:'pending',revision:1}
const cases:[string,number,unknown,(app:ExecutionConnection,s:AbortSignal)=>Promise<unknown>][]=[
  ['next',4,{work:null},(app,s)=>app.next(owner,1,s)],
  ['claim',4,lease,(app,s)=>app.claim(task,owner,1,s)],
  ['renew',4,lease,(app,s)=>app.renew(lease,s)],
  ['status',4,pending,(app,s)=>app.status(task,s)],
  ['release',4,pending,app=>app.release(lease)],
  ['submit',4,pending,(app,s)=>app.submit(lease,operation_id,'结果',s)],
  ['plan/window',64,{items:[],now_ms:0},(app,s)=>app.window(s)],
  ['plan/propose',4,{...intent,state:'pending'},(app,s)=>app.propose(intent,s)],
  ['plan/status',4,{...intent,state:'pending'},(app,s)=>app.planStatus(intent,s)],
  ['memory/claim',4,{work:memory},(app,s)=>app.claimMemory(s)],
  ['memory/status',4,receipt,(app,s)=>app.memoryStatus(memory,s)],
  ['memory/submit',4,receipt,(app,s)=>app.submitMemory(memory,[],s)],
  ['memory/read',1024,{events:Array.from({length:32},(_,i)=>({seq:i+1,text:'🐬'.repeat(2048)}))},(app,s)=>app.readMemory(memory,s)],
  ['input',512,{attempt_id,prompt:'文'.repeat(21845)+'a'},(app,s)=>app.input(lease,s)],
  ['complete',128,{attempt_id,content:'🐬'.repeat(4096)},(app,s)=>app.complete(lease,'问题',s)]
]

test('完成、失败和取消后立即释放请求计时器与父信号监听',async()=>{
  const timers=new Set<number>()
  const hook=createHook({
    init(id,type){if(type==='Timeout')timers.add(id)},
    destroy(id){timers.delete(id)}
  })
  const parent=new AbortController()
  let calls=0
  const app=new ExecutionConnection('https://app.example','test',async(url,options)=>{
    calls++
    if(String(url).endsWith('/release'))return Response.json(pending)
    if(calls===2)throw Error('offline')
    if(calls===3){
      parent.abort(Error('stopped'))
      options!.signal!.throwIfAborted()
    }
    return Response.json({work:null})
  })
  hook.enable()
  try{
    await app.next(owner,1,parent.signal)
    assert.equal(getEventListeners(parent.signal,'abort').length,0)
    await assert.rejects(app.next(owner,1,parent.signal),/offline/)
    assert.equal(getEventListeners(parent.signal,'abort').length,0)
    await assert.rejects(app.next(owner,1,parent.signal),/stopped/)
    await app.release(lease)
    await new Promise<void>(resolve=>setImmediate(resolve))
  }finally{hook.disable()}
  assert.equal(timers.size,0)
  assert.equal(getEventListeners(parent.signal,'abort').length,0)
  await assert.rejects(app.next(owner,1,parent.signal),/stopped/)
  assert.equal(calls,4)
})

test('响应首块含非法 UTF-8 时立即取消，不能继续读取后续正文',async()=>{
  let pulls=0,canceled=false
  const app=new ExecutionConnection('https://app.example','test',async()=>new Response(
    new ReadableStream<Uint8Array>({
      pull(controller){
        if(++pulls===1)controller.enqueue(Uint8Array.of(0xff))
        else controller.close()
      },
      cancel(){canceled=true}
    },{highWaterMark:0})
  ))
  await assert.rejects(app.input(lease,AbortSignal.timeout(5000)),/invalid_response/)
  assert.equal(pulls,1)
  assert.equal(canceled,true)
})

test('末块残缺字符不能被丢弃，分块之间的 BOM 不能被剥掉',async()=>{
  for(const tail of [Uint8Array.of(0xf0,0x9f),Uint8Array.of(0xef,0xbb,0xbf)]){
    const app=new ExecutionConnection('https://app.example','test',async()=>new Response(
      new ReadableStream<Uint8Array>({
        start(controller){
          controller.enqueue(Buffer.from(JSON.stringify({attempt_id,prompt:'保留原文'})))
          controller.enqueue(tail)
          controller.close()
        }
      })
    ))
    await assert.rejects(app.input(lease,AbortSignal.timeout(5000)),/invalid_response/)
  }
})

test('单字节分块跨越多批解码时保留中文、补充平面字符和换行',async()=>{
  const prompt='甲🐬乙\r\n'.repeat(128)
  const bytes=Buffer.from(JSON.stringify({attempt_id,prompt}))
  let index=0
  const app=new ExecutionConnection('https://app.example','test',async()=>new Response(
    new ReadableStream<Uint8Array>({
      pull(controller){
        if(index===bytes.length)controller.close()
        else controller.enqueue(bytes.subarray(index,++index))
      }
    })
  ))
  assert.equal(await app.input(lease,AbortSignal.timeout(5000)),prompt)
})

for(const [path,kib,body,send] of cases){
  test(path+' 在解压后按字节截止，跨分块的 UTF-8 正文恰好到界可读',async()=>{
    const plain=Buffer.from(JSON.stringify(body))
    const bytes=Buffer.alloc(kib*1024,32)
    assert.ok(plain.length<=bytes.length)
    bytes.set(plain)
    const cut=Math.max(1,plain.findIndex(b=>b>127)+1)
    for(const exceed of [false,true]){
      let pulls=0,canceled=false
      const app=new ExecutionConnection('https://app.example','test',async url=>{
        assert.ok(String(url).endsWith('/'+path))
        return new Response(new ReadableStream<Uint8Array>({
          pull(c){
            pulls++
            if(pulls===1)c.enqueue(bytes.subarray(0,cut))
            else if(pulls===2)c.enqueue(bytes.subarray(cut))
            else if(pulls===3 && exceed)c.enqueue(Uint8Array.of(32))
            else c.close()
          },
          cancel(){canceled=true}
        },{highWaterMark:0}),{headers:{'Content-Encoding':'gzip','Content-Length':'80'}})
      })
      const result=send(app,AbortSignal.timeout(5000))
      if(exceed)await assert.rejects(result,/application_response_limit/)
      else {
        const actual=await result
        if(path==='input')assert.equal(actual,(body as {prompt:string}).prompt)
        if(path==='complete')assert.equal(actual,(body as {content:string}).content)
        if(path==='memory/read')assert.deepEqual(actual,(body as {events:unknown[]}).events)
      }
      assert.equal(pulls,3)
      assert.equal(canceled,exceed)
    }
  })
}
