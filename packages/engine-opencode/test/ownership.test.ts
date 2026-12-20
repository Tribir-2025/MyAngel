import test from 'node:test'
import assert from 'node:assert/strict'
import {attemptName,verifyOwners,verifySystemdOwners} from '../src/ownership.ts'

const id='a75c93e6-11db-4a67-a606-f2851803068c'
const name='myangel-123-456-'+id+'.service'

test('多行 systemd 记录逐行核对，缩进与异常记录均不能掩盖旧实例',async()=>{
  const line='  '+name+' loaded active running'
  await verifySystemdOwners(line+'\n\t'+line,async()=>'456')
  await verifySystemdOwners('  \n')
  await assert.rejects(verifySystemdOwners(line+'\n  '+line.replace('-456-','-555-'),async()=>'456'))
  await assert.rejects(verifySystemdOwners(line+'\n  ???',async()=>'456'))
})

test('滚动升级期间只接受仍在运行的属主，重复尝试只检查一次进程',async()=>{
  let checks=0
  await verifyOwners([name,name.replace('a75c','275c')],async pid=>{
    assert.equal(pid,123)
    checks++
    return '456'
  })
  assert.equal(checks,1)
  await verifyOwners([],async()=>{throw Error()})
})

test('重启时拒绝复用的进程号、无法核对的单元和旧版无归属标记的尝试',async()=>{
  await assert.rejects(verifyOwners([name],async()=>'789'))
  await assert.rejects(verifyOwners([name],async()=>{throw Error('无进程')}))
  for(const bad of ['myangel-'+id+'.service','',name+' ',name.replace('123','../123')]){
    await assert.rejects(verifyOwners([bad],async()=>'456'))
  }
})

test('在 Linux 上可复核真实父进程，尝试名不含会话标识',{skip:process.platform!=='linux'},async()=>{
  const first=await attemptName()
  const second=await attemptName()
  assert.notEqual(first,second)
  assert.ok(first.startsWith('myangel-'+process.pid+'-'))
  await verifyOwners([first,second])
  await assert.rejects(verifyOwners([name.replace('-123-','-2147483647-')]))
})
