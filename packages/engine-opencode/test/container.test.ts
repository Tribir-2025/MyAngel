import assert from 'node:assert/strict'
import test from 'node:test'
import {randomUUID} from 'node:crypto'
import {removeAttempt,checkContainers,ownerListBytes} from '../src/container.ts'

const id='a'.repeat(64)

test('取消撞上自动删除时只请求一次移除，等原容器消失后才成功',async()=>{
  const pending=[id,id,id,'']
  const removed:string[]=[]
  await removeAttempt(async()=>pending.shift()!,async value=>{
    removed.push(value)
    throw Error('正在自动移除')
  })
  assert.deepEqual(removed,[id])
  assert.equal(pending.length,0)
})

test('没有容器不调用删除，重复或变化的标识不能当作回收成功',async()=>{
  const removed:string[]=[]
  const remove=async(value:string)=>{removed.push(value)}
  await removeAttempt(async()=>'',remove)
  await assert.rejects(removeAttempt(async()=>id+'\n'+id,remove))
  assert.deepEqual(removed,[])
  const responses=[id,'b'.repeat(64),'']
  await assert.rejects(removeAttempt(async()=>responses.shift()!,remove))
  assert.deepEqual(removed,[id])
  assert.equal(responses.length,1)
})

test('删除返回成功但容器仍存在或查询中断时拒绝放行',{timeout:5000},async()=>{
  await assert.rejects(removeAttempt(async()=>id,async()=>{}))
  let queries=0
  await assert.rejects(removeAttempt(async()=>{
    if(++queries>1) throw Error('查询中断')
    return id
  },async()=>{}),/查询中断/)
})

test('千进程清单保留最后一条标签与启动时钟核对',async()=>{
  const owner='12345678901234567890'
  const names=Array.from({length:1000},()=>'myangel-1234567890-'+owner+'-'+randomUUID()+'.service')
  const rows=names.map(name=>name+' '+name)
  const list=rows.join('\n')
  assert.ok(Buffer.byteLength(list)>65536 && Buffer.byteLength(list)+1<=ownerListBytes)
  let reads=0
  await checkContainers(list,async pid=>{reads++;assert.equal(pid,1234567890);return owner})
  assert.equal(reads,1)
  rows[999]=names[999]+' '+names[0]
  await assert.rejects(checkContainers(rows.join('\n'),async()=>owner),/owner_unknown/)
  rows[999]=rows[0].replaceAll(owner,'9')
  await assert.rejects(checkContainers(rows.join('\n'),async()=>owner),/owner_unknown/)
})
