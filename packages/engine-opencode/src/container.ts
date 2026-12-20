import {execFile,spawn} from 'node:child_process'
import {promisify} from 'node:util'
import {verifyOwners} from './ownership.ts'
import {setTimeout as delay} from 'node:timers/promises'
import {EngineIsolationError} from '../../core/src/dispatcher.ts'

// 服务进程只接本人的本机无特权守护进程。隔离测试可由受信调用方指定本机系统守护进程。
export type Container={image:string,daemon:'rootless'|'system'}
type Limits={memory:number,tasks:number}
const binary='/usr/bin/docker'
const execute=promisify(execFile)
const environment={PATH:'/usr/bin:/bin',HOME:'/nonexistent',LANG:'C'}
// 仅含固定发行物的只读层。摘要覆盖文件名、权限、内容及归档元数据。
const release='sha256:6c0b313e33b242a6607253caebead3b5b3d7fba808615b10b5dd838b09dbeffc'

// --rm 与取消并发时，守护进程可能仍在移除同一个容器。
// 仅按原标识请求一次移除，只有查询确认本次标签已消失才完成回收。
export async function removeAttempt(ids:()=>Promise<string>,remove:(id:string)=>Promise<unknown>){
  const id=await ids()
  if(!id)return
  if(!/^[a-f0-9]{64}$/.test(id))throw Error()
  await remove(id).catch(()=>{})
  const deadline=performance.now()+1000
  for(;;){
    const remaining=await ids()
    if(!remaining)return
    if(remaining!==id || performance.now()>=deadline)throw Error()
    await delay(40)
  }
}

// 单行含名称、空格、标签和换行，最长 170 字节。仅清单放宽到可容纳千进程的大小。
export const ownerListBytes=256*1024
export async function checkContainers(list:string,read?:(pid:number)=>Promise<string>){
  const names=list?list.split('\n').map(row=>{
    const [unit,label,...extra]=row.split(' ')
    if(!unit || unit!==label || extra.length)throw Error('owner_unknown')
    return unit
  }):[]
  await verifyOwners(names,read)
}

export async function containerUnit(config:Container,name:string,binds:string[],worker:string,limits:Limits,signal:AbortSignal,probe:boolean){
  signal.throwIfAborted()
  const uid=process.getuid?.()
  if(!uid || !/^sha256:[a-f0-9]{64}$/.test(config.image)) throw new EngineIsolationError('engine_unverified')
  const socket=config.daemon==='rootless'?'/run/user/'+uid+'/docker.sock':'/var/run/docker.sock'
  const cli=['--host','unix://'+socket,'--config','/nonexistent']
  const cmd=async(...args:string[])=>(await execute(binary,[...cli,...args],{
    env:environment,timeout:3000,maxBuffer:args.includes('label=myangel.attempt')?ownerListBytes:65536
  })).stdout.trim()
  if(config.daemon==='rootless' && !(await cmd('info','--format','{{json .SecurityOptions}}')).includes('"name=rootless"'))
    throw new EngineIsolationError('engine_unverified')
  signal.throwIfAborted()
  const description=await cmd('image','inspect','--format',
    '{{json .RootFS.Layers}} {{json .Config.Env}} {{json .Config.Volumes}} {{json .Config.Healthcheck}} {{json .Config.Entrypoint}}',config.image)
  if(description!==JSON.stringify([release])+' null null null null') throw new EngineIsolationError('engine_unverified')
  signal.throwIfAborted()
  if(probe){
    const list=await cmd('container','ls','--all','--no-trunc','--filter','label=myangel.attempt',
      '--format','{{.Names}} {{.Label "myangel.attempt"}}')
    await checkContainers(list)
    signal.throwIfAborted()
  }
  const label='myangel.attempt='+name
  const ids=()=>cmd('container','ls','--all','--quiet','--no-trunc','--filter','label='+label)
  const cleanup=()=>removeAttempt(ids,id=>cmd('container','rm','--force',id))
  const mounts=[...binds,'/usr/bin/env:/usr/bin/env'].flatMap(pair=>{
    const [src,dst]=pair.split(':')
    return ['--mount','type=bind,src='+src+',dst='+dst+',readonly']
  })
  // 单次 run 避免在 create 和 start 之间留下无人认领的容器。
  const args=['run','--rm','-i','--pull=never','--name',name,'--label',label,'--network=none','--ipc=private',
    '--cgroupns=private','--user','1000:1000','--cap-drop=ALL','--security-opt=no-new-privileges',
    '--read-only','--log-driver=none','--ulimit','core=0','--memory',String(limits.memory),
    '--memory-swap',String(limits.memory),'--pids-limit',String(limits.tasks),'--cpus=1','--workdir=/tmp',
    '--tmpfs','/tmp:rw,noexec,nosuid,nodev,size=64m,uid=1000,mode=0700',
    ...mounts,'--entrypoint=/usr/bin/env',config.image,'-i','HOME=/tmp','PATH=/','/node','/'+worker,'--private-pid']
  const child=spawn(binary,[...cli,...args],{env:environment,stdio:['pipe','pipe','ignore']})
  return {child,cleanup}
}
