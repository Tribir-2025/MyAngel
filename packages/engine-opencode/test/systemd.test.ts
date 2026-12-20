import test from 'node:test'
import assert from 'node:assert/strict'
import {execFileSync} from 'node:child_process'
import {createHash,randomUUID} from 'node:crypto'
import {existsSync} from 'node:fs'
import {mkdtemp,readFile,rm,writeFile} from 'node:fs/promises'
import {setTimeout as delay} from 'node:timers/promises'
import {NodeHost} from '../../host-node/src/workspace.ts'
import {dispatch,EngineIsolationError,verifyEngine} from '../../core/src/dispatcher.ts'
import {systemdOpenCode} from '../src/engine.ts'

const release = {approved:true,version:'2.5.1',sessionStore:'memory',isolation:'attempt',
  executable:'/missing',sha256:'0'.repeat(64)}
test('未经核准的版本不可领取任务', async()=>{
  const engine = systemdOpenCode(async()=>({...release,approved:false}),async()=>assert.fail())
  await assert.rejects(engine.probe(),/engine_unverified/)
})

const units = () => execFileSync('/usr/bin/systemctl',
  ['--user','list-units','--plain','--no-legend','myangel-*.service'],{encoding:'utf8'}).trim()

const supported=process.platform==='linux' && process.arch==='x64' && !!process.getuid?.() &&
  existsSync('/run/user/'+process.getuid()+'/bus') && existsSync('/usr/bin/systemd-run') &&
  existsSync('/sys/fs/cgroup/cgroup.controllers')
test('Linux 临时服务隔离与真实进程组回收',{skip:!supported,timeout:60000},async t=>{
  const dir = await mkdtemp('/tmp/myangel-test-')
  const executable = dir+'/engine'
  const file = await readFile(new URL('./cli.fixture',import.meta.url))
  const sha256 = createHash('sha256').update(file).digest('hex')
  const proof = {...release,executable,sha256}
  const baseline = units()
  const old = process.env.MYANGEL_HOST_MARKER
  process.env.MYANGEL_HOST_MARKER='private'
  t.after(async()=>{
    if (old===undefined) delete process.env.MYANGEL_HOST_MARKER
    else process.env.MYANGEL_HOST_MARKER=old
    await rm(dir,{recursive:true,force:true})
    assert.equal(units(),baseline)
  })
  await writeFile(executable,file,{mode:0o700})
  await t.test('摘要不符时拒绝接单',async()=>{
    const engine = systemdOpenCode(async()=>({...proof,sha256:release.sha256}),async()=>assert.fail())
    await assert.rejects(engine.probe(),/engine_unverified/)
  })
  await t.test('两次并发执行各自只取一次模型结果',async()=>{
    const seen:string[]=[]
    const gate = Promise.withResolvers<void>()
    const host = new NodeHost()
    const engine = systemdOpenCode(async()=>proof,async(id,text)=>{
      seen.push(id)
      if(seen.length===2) gate.resolve()
      await gate.promise
      return '答复 '+text
    })
    const ids = [randomUUID(),randomUUID()]
    const signal = AbortSignal.timeout(12000)
    const answers = await Promise.all(ids.map((id,i)=>dispatch(signal,host,engine,'2.5.1',id,'任务'+i)))
    assert.deepEqual(answers,[{summary:'答复 任务0'},{summary:'答复 任务1'}])
    assert.deepEqual(seen.sort(),ids.sort())
    assert.equal(host.quarantined,false)
    assert.equal(units(),baseline)
  })
  await t.test('取消传到模型，已脱离父进程的孙进程同样回收',async()=>{
    const abort = new AbortController()
    const host = new NodeHost()
    let canceled = false
    const engine = systemdOpenCode(async()=>proof,async(_id,_text,signal)=>{
      signal.addEventListener('abort',()=>{canceled=true})
      abort.abort(Error('revoked'))
      return new Promise<string>(()=>{})
    })
    await assert.rejects(dispatch(abort.signal,host,engine,'2.5.1',randomUUID(),'取消'),/revoked/)
    assert.equal(canceled,true)
    assert.equal(host.quarantined,false)
    assert.equal(units(),baseline)
  })
  for(const text of ['错位','重复','残留','篡改']) await t.test('隔离违规 '+text,async()=>{
    const host = new NodeHost()
    let calls=0
    const engine = systemdOpenCode(async()=>proof,async()=>{calls++;return '正常'})
    await assert.rejects(dispatch(AbortSignal.timeout(8000),host,engine,'2.5.1',randomUUID(),text),EngineIsolationError)
    assert.equal(host.quarantined,true)
    assert.equal(calls,['错位','残留'].includes(text)?0:1)
    assert.equal(units(),baseline)
  })
  await t.test('启动崩溃时即刻隔离并回收，诊断只返回固定类别',async()=>{
    const broken=`#!/node
process.stderr.write('panic (main th')
setTimeout(()=>process.stderr.write('read): abort() called\\n'+'隐私测试'.repeat(100000)),20)
setInterval(()=>{},1000)
`
    await writeFile(executable,broken)
    const digest=createHash('sha256').update(broken).digest('hex')
    const engine=systemdOpenCode(async()=>({...proof,sha256:digest}),async()=>assert.fail())
    const host=new NodeHost()
    await assert.rejects(dispatch(AbortSignal.timeout(5000),host,engine,'2.5.1',randomUUID(),'不下发'),
      (error:unknown)=>error instanceof EngineIsolationError && error.message==='engine_crash')
    assert.equal(host.quarantined,true)
    assert.equal(units(),baseline)
  })
  await t.test('探针核实引擎版本与磁盘回退，未通过不领取',async()=>{
    const fallback=file.toString()
      .replace("if (req.url==='/api/session')","if (req.url==='/api/session') fs.writeFileSync('/tmp/session.db','test'); if (req.url==='/api/session')")
      .replace("if (req.url===session && req.method==='DELETE') res.writeHead(204).end()", "if (req.url===session && req.method==='DELETE') {fs.unlinkSync('/tmp/session.db');res.writeHead(204).end()}")
    for(const source of [fallback,fallback.replaceAll('/tmp/session.db','/opt/session.db'),file.toString().replace('"version":"2.5.1"','"version":"0"'),
      file.toString().replace("const config =", "fs.writeFileSync('/tmp/session.db','test'); const config =")]){
      await writeFile(executable,source)
      const digest=createHash('sha256').update(source).digest('hex')
      const engine=systemdOpenCode(async()=>({...proof,sha256:digest}),async()=>assert.fail())
      await assert.rejects(engine.probe(),/engine_unverified/)
      assert.equal(units(),baseline)
    }
  })
  await t.test('首次慢探针被取消后才允许返回',async()=>{
    const trapped = file.toString().replace('const fs =', "process.on('SIGTERM',()=>{}); process.stdin.removeAllListeners('end'); const fs =")
      .replace("process.stdin.on('end',()=>process.exit(0))","process.stdin.on('end',()=>{})")
    const slow=trapped.replace("if (req.url==='/api/info')","if (req.url==='/api/info') await new Promise(r=>setTimeout(r,8000)); if (req.url==='/api/info')")
    await writeFile(executable,slow)
    const digest=createHash('sha256').update(slow).digest('hex')
    const engine=systemdOpenCode(async()=>({...proof,sha256:digest}),async()=>assert.fail())
    const controller=new AbortController()
    const probing=verifyEngine(engine,controller.signal)
    for(let i=0;i<50 && units()===baseline;i++) await delay(40)
    assert.notEqual(units(),baseline)
    await delay(650)
    controller.abort(Error('drain'))
    await assert.rejects(probing,/drain/)
    assert.equal(units(),baseline)
  })
  await t.test('进程退出时中止在途模型请求，不等租约超时',async()=>{
    await writeFile(executable,file)
    const host=new NodeHost()
    let canceled=false
    const engine=systemdOpenCode(async()=>proof,async(_id,_text,signal)=>{
      signal.addEventListener('abort',()=>{canceled=true})
      return new Promise<string>(()=>{})
    })
    await assert.rejects(dispatch(AbortSignal.timeout(6000),host,engine,'2.5.1',randomUUID(),'崩溃'),EngineIsolationError)
    assert.equal(canceled,true)
    assert.equal(host.quarantined,true)
    assert.equal(units(),baseline)
  })
  await t.test('已审批程序被替换后拒绝执行',async()=>{
    const engine=systemdOpenCode(async()=>proof,async()=>assert.fail())
    await engine.probe()
    await writeFile(executable,file.toString()+'\n')
    const host=new NodeHost()
    await assert.rejects(engine.run(host.allocate(),AbortSignal.timeout(5000),randomUUID(),'替换'),EngineIsolationError)
    assert.equal(units(),baseline)
  })
})
