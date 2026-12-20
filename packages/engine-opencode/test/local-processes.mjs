import assert from 'node:assert/strict'
import {execFileSync} from 'node:child_process'
import {readFileSync} from 'node:fs'
import {randomUUID} from 'node:crypto'
import {dispatch} from '../../core/src/dispatcher.ts'
import {startEnginePool} from '../../core/src/engine-pool.ts'
import {linuxOpenCode} from '../src/engine.ts'
import {NodeHost} from '../../host-node/src/workspace.ts'

// 显式指定已核验的本机发行物才运行。普通单测不启动额外引擎。
const option=key=>process.argv.find(arg=>arg.startsWith('--'+key+'='))?.split('=')[1]
if(option('processes'))await main()
async function main(){
  const n=Number(option('processes')), per=Number(option('sessions')), limit=Number(option('active')??10)
  const rounds=Number(option('rounds')??3)
  const size=Number(option('payload-bytes')??0)
  assert.ok(Number.isSafeInteger(rounds) && rounds>=2)
  assert.ok(Number.isSafeInteger(size) && size>=0 && size<=65536)
  const prompt=size?'x'.repeat(size):'同文异答验证'
  assert.ok(option('verified-linux') && option('release-image'))
  assert.ok(limit<=per)
  const recover=process.argv.includes('--recover')
  if(recover)assert.ok(n===2 && limit===5 && per>=6)
  const uid=process.getuid()
  const docker=(...args)=>execFileSync('/usr/bin/docker',['--host','unix:///run/user/'+uid+'/docker.sock',...args],{encoding:'utf8',timeout:5000}).trim()
  const mine=()=>docker('ps','-a','--no-trunc','--filter','name=myangel-'+process.pid+'-','--format','{{.ID}}').split('\n').filter(Boolean)
  const engines=[]
  const host=new NodeHost()
  const start=performance.now()
  const round=()=>Math.round(performance.now()-start)
  const pool=await startEnginePool(n,per,()=>{
    const engine=linuxOpenCode(option('verified-linux'),option('release-image'))
    engines.push(engine)
    return engine
  },limit)
  try{
    console.log('已预热',n,round())
    const ids=mine()
    assert.equal(ids.length,n)
    if(recover)return await recovery({ids,mine,docker,host,pool})
    const groups=ids.map(id=>'/sys/fs/cgroup/user.slice/user-'+uid+'.slice/user@'+uid+'.service/user.slice/docker-'+id+'.scope/')
    const file=(g,k)=>readFileSync(g+k,'utf8').trim()
    const stat=(g,k)=>Object.fromEntries(file(g,k).split('\n').map(row=>row.split(' ')))
    const sample=()=>groups.map(g=>[Number(file(g,'memory.current')),Number(stat(g,'memory.stat').anon),Number(stat(g,'memory.events').oom)])
    // file 已包含 shmem，不能将两者相加。max 是触及上限的次数，不等于内存不足终止。
    const settled=()=>{
      const group=groups.map(g=>{
        const {anon,file,shmem}=stat(g,'memory.stat')
        const {max,oom,oom_kill}=stat(g,'memory.events')
        return [anon,file,shmem,max,oom,oom_kill].map(Number)
      })
      assert.ok(group.every(row=>row.every(Number.isFinite) && !row[4] && !row[5]))
      // 只有显式用 --expose-gc 启动测试驱动时，额外采集其回收后的堆，子进程保持自然回收。
      const measured=typeof globalThis.gc==='function'
      if(measured)globalThis.gc()
      const {rss,heapUsed,external}=process.memoryUsage()
      return {anon_file_shmem_max_oom_kill:group,allocated:host.metrics().allocated,disposed:host.metrics().disposed,
        parentRss:rss,parentHeap:heapUsed,parentExternal:external,parentForcedGC:measured}
    }
    let peak=0,anon=0,oom=0
    const tick=()=>{const m=sample();peak=Math.max(peak,m.reduce((s,r)=>s+r[0],0));anon=Math.max(anon,m.reduce((s,r)=>s+r[1],0));oom=Math.max(oom,...m.map(r=>r[2]))}
    let error
    const meter=setInterval(()=>{try{tick()}catch(e){error=e;clearInterval(meter)}},40)
    try{
      console.log('预热后',JSON.stringify(settled()))
      for(let batch=0;batch<rounds;batch++){
        const begin=round(),gate=Promise.withResolvers(),all=n*per
        const stop=new AbortController(),deadline=AbortSignal.timeout(30000+500*n)
        let count=0,arrived
        deadline.addEventListener('abort',()=>gate.resolve(),{once:true})
        const projects=Array.from({length:n*10},()=>randomUUID())
        const work=Array.from({length:all},(_,i)=>{
          return dispatch(i===0?AbortSignal.any([stop.signal,deadline]):deadline,host,pool,'2.5.1',randomUUID(),prompt,undefined,async signal=>{
            if(++count===n*limit){
              arrived=round()-begin
              assert.equal(pool.stats().sessions,n*limit)
              assert.ok(engines.every(e=>e.stats().active===limit))
              if(batch===0){
                const pids=ids.map(id=>docker('top',id,'-eo','pid,comm').split('\n').find(l=>/\sengine$/.test(l))?.trim().split(/\s+/)[0])
                console.log('同时在途',count,'独立进程',pids)
                assert.ok(pids.every(Boolean));assert.equal(new Set(pids).size,n)
              }
              if(batch===1)stop.abort()
              gate.resolve()
            }
            await gate.promise
            return '结果-'+i+'-'+batch
          },projects[i%projects.length])
        })
        const results=await Promise.allSettled(work)
        if(error)throw error
        console.log('轮次',batch,JSON.stringify({arrived,elapsed:round()-begin,calls:count,success:results.filter(x=>x.status==='fulfilled').length,fail:results.filter(x=>x.status==='rejected').slice(0,2).map(x=>x.reason.message)}))
        assert.equal(count,all)
        assert.ok(arrived!==undefined && !deadline.aborted)
        for(let i=0;i<all;i++)if(batch===1&&i===0)assert.equal(results[i].status,'rejected');else assert.equal(results[i].value?.summary,'结果-'+i+'-'+batch)
        assert.ok(!host.quarantined && !host.metrics().active && host.metrics().allocated===host.metrics().disposed)
        assert.equal(pool.stats().managed,0)
        assert.equal(pool.stats().starts,n)
        console.log('排空后',JSON.stringify(settled()))
      }
      if(rounds>3){
        await new Promise(resolve=>setTimeout(resolve,5000))
        if(error)throw error
        tick()
        console.log('空闲五秒',JSON.stringify(settled()))
      }
    }finally{clearInterval(meter);console.log('内存采样',JSON.stringify({peak,anon,oom,starts:engines.map(e=>e.stats().starts)}))}
    assert.equal(oom,0)
  }finally{await pool.close();assert.equal(mine().length,0);console.log('容器已全部回收')}
}

// 只终止本轮启动并核对过标签的一个临时容器。测试真实断流，精确崩溃帧另由 resident.test.ts 注入。
async function recovery({ids,mine,docker,host,pool}){
  const ready=Promise.withResolvers(),release=Promise.withResolvers()
  const deadline=AbortSignal.timeout(30000)
  const run=complete=>dispatch(deadline,host,pool,'2.5.1',randomUUID(),'断流合成请求',undefined,complete,randomUUID())
  const canceled=new Set()
  let calls=0
  const work=Array.from({length:10},(_,i)=>run(async signal=>{
    signal.addEventListener('abort',()=>canceled.add(i),{once:true})
    if(++calls===10)ready.resolve()
    await release.promise
    return '在途-'+i
  }))
  const done=Promise.allSettled(work)
  try{
    await Promise.race([ready.promise,done])
    assert.equal(calls,10)
    assert.equal(pool.stats().sessions,10)
    const [victim,survivor]=ids
    const name=docker('inspect','-f','{{.Name}} {{index .Config.Labels "myangel.attempt"}}',victim)
    const [path,label]=name.split(' ')
    assert.equal(path,'/'+label)
    assert.ok(label.startsWith('myangel-'+process.pid+'-'))
    const queued=Promise.allSettled([run(async()=>'补位答复')])
    await new Promise(resolve=>setImmediate(resolve))
    assert.equal(pool.stats().waiting,1)
    const begin=performance.now()
    docker('stop','--time=1',victim)
    assert.deepEqual(await queued,[{status:'fulfilled',value:{summary:'补位答复'}}])
    const elapsed=Math.round(performance.now()-begin)
    assert.equal(canceled.size,5)
    const failed=new Set(canceled)
    assert.equal(pool.stats().starts,3)
    assert.equal(pool.stats().sessions,5)
    const current=mine()
    assert.ok(current.length===2 && current.includes(survivor) && !current.includes(victim))
    release.resolve()
    const results=await done
    for(const [i,r] of results.entries()){
      if(failed.has(i))assert.equal(r.status,'rejected')
      else assert.deepEqual(r,{status:'fulfilled',value:{summary:'在途-'+i}})
    }
    const fresh=await Promise.all(Array.from({length:10},(_,i)=>run(async()=>'新答复-'+i)))
    fresh.forEach((r,i)=>assert.equal(r.summary,'新答复-'+i))
    assert.deepEqual(host.metrics(),{active:0,allocated:21,disposed:21,quarantined:false})
    assert.equal(pool.stats().managed,0)
    assert.equal(pool.stats().starts,3)
    console.log('断流恢复',JSON.stringify({elapsed,failed:failed.size,healthy:5,queued:1,fresh:fresh.length,...host.metrics()}))
  }finally{
    release.resolve()
    await done
  }
}
