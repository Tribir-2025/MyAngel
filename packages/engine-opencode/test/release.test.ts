import assert from 'node:assert/strict'
import test from 'node:test'
import {randomUUID} from 'node:crypto'
import {NodeHost} from '../../host-node/src/workspace.ts'
import {dispatch,verifyEngine} from '../../core/src/dispatcher.ts'
import {systemdOpenCode} from '../src/systemd.ts'
import {linuxOpenCode} from '../src/engine.ts'
import {maxExecutableBytes} from '../src/unit.ts'

test('同一内存盘上限能容纳已核验 Linux 发行物及文件系统开销',()=>{
  assert.ok(maxExecutableBytes>=274344112)
  assert.ok(maxExecutableBytes<=320*1024*1024)
})

test('容器只接收本机已核准的不可变发行镜像和固定发行物',async()=>{
  for(const image of ['latest','alpine:3','sha256:bad','']){
    await assert.rejects(verifyEngine(linuxOpenCode('/missing',image)),/engine_unverified/)
  }
})

// 仅用于已在隔离目录完成供应链核验的固定制品。合成答复不访问外部模型。
const daemon=process.argv.includes('--system-test')?'system':'rootless'
const image=process.argv.find(value=>value.startsWith('--release-image='))?.split('=').at(-1)
const file=process.argv.find(value=>value.startsWith('--verified-linux='))?.split('=').at(-1)
if(file)test('Linux 2.5.1 真实引擎在独立单元内校验、运行及退出',{timeout:90000},async t=>{
  let calls=0
  const id=randomUUID(),prompt='请只回复测试结果。'
  const host=new NodeHost()
  const engine=image?linuxOpenCode(file,image,daemon):systemdOpenCode(async()=>({
    approved:true,version:'2.5.1',sessionStore:'memory',isolation:'attempt',
    sha256:'68a16c6e3c1ee6d1872bfdc8d5f42aeedfed863cfff3fc4a69e895678d9e025b',executable:file}),
  async(attempt,received)=>{
    assert.equal(attempt,id)
    assert.equal(received,prompt)
    calls++
    return '测试完成'
  })
  t.after(()=>engine.close?.())
  await verifyEngine(engine)
  const result=await dispatch(AbortSignal.timeout(45000),host,engine,'2.5.1',id,prompt,undefined,async()=>{
    calls++
    return '测试完成'
  })
  assert.deepEqual(result,{summary:'测试完成'})
  assert.equal(calls,1)
  assert.equal(host.quarantined,false)
})

if(file && image)test('两个独立会话并行，取消不丢失同批结果，迟到答复不得交付',{timeout:90000},async t=>{
  const host=new NodeHost()
  const engine=linuxOpenCode(file,image,daemon)
  t.after(()=>engine.close?.())
  await verifyEngine(engine)
  const pending=Promise.withResolvers<string>()
  const abort=new AbortController()
  const deadline=AbortSignal.timeout(45000)
  let called=0,cancelled=0
  const both=Promise.withResolvers<void>()
  const started=()=>{
    if(++called===2){
      assert.equal(host.metrics().active,2)
      both.resolve()
    }
  }
  const first=dispatch(AbortSignal.any([abort.signal,deadline]),host,engine,'2.5.1',randomUUID(),'取消本次测试',
    undefined,async signal=>{
      signal.addEventListener('abort',()=>cancelled++,{once:true})
      started()
      return pending.promise
    })
  const rejected=assert.rejects(first,/test_cancel/)
  const second=dispatch(deadline,host,engine,'2.5.1',randomUUID(),'保留本次测试',
    undefined,async()=>{
      started()
      await both.promise
      abort.abort(Error('test_cancel'))
      await rejected
      pending.resolve('过期的答复')
      return '仅保留第二次结果'
    })
  const [result]=await Promise.all([second,rejected])
  assert.deepEqual(result,{summary:'仅保留第二次结果'})
  assert.equal(called,2)
  assert.equal(cancelled,1)
  assert.deepEqual(host.metrics(),{active:0,allocated:2,disposed:2,quarantined:false})
})


if(file && image)test('同一进程跨项目并发，同文异答、乱序完成、复用及排空',{timeout:60000},async t=>{
  const engine=linuxOpenCode(file,image,daemon)
  const host=new NodeHost()
  t.after(()=>engine.close?.())
  const started=performance.now()
  await verifyEngine(engine)
  const startup=Math.round(performance.now()-started)
  // 首次长输入必须与短输入一样只产生原文回调，不能额外触发压缩请求。
  const atLimit='x'.repeat(65536)
  let completions=0
  const boundary=await dispatch(AbortSignal.timeout(15000),host,engine,'2.5.1',randomUUID(),atLimit,
    undefined,async()=>{completions++;return '长输入已处理'},randomUUID())
  assert.deepEqual(boundary,{summary:'长输入已处理'})
  assert.equal(completions,1)
  assert.deepEqual(host.metrics(),{active:0,allocated:1,disposed:1,quarantined:false})
  const projects=[randomUUID(),randomUUID(),randomUUID()]
  const size=10
  const timings=[]
  for(let batch=0;batch<6;batch++){
    let calls=0
    const together=Promise.withResolvers<void>()
    const start=performance.now()
    const replies=await Promise.all(Array.from({length:size},(_,i)=>
      dispatch(AbortSignal.timeout(15000),host,engine,'2.5.1',randomUUID(),'计算本目标的答案',undefined,
        async()=>{
          if(++calls===size)together.resolve()
          await together.promise
          await new Promise(resolve=>setTimeout(resolve,(size-i)*8))
          return '结果-'+batch+'-'+i
        },batch%2 ? randomUUID() : projects[i%projects.length])))
    timings.push(Math.round(performance.now()-start))
    assert.deepEqual(replies.map(r=>r.summary),Array.from({length:size},(_,i)=>'结果-'+batch+'-'+i))
    assert.equal(calls,size)
  }
  assert.deepEqual(host.metrics(),{active:0,allocated:61,disposed:61,quarantined:false})
  assert.equal(engine.stats?.().starts,1)
  assert.equal(engine.stats?.().active,0)
  console.log('多项目同文并发',JSON.stringify({startup,timings,...engine.stats?.()}))
  await engine.close!()
  await assert.rejects(verifyEngine(engine))
})
