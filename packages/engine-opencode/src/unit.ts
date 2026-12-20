import {execFile,spawn} from 'node:child_process'
import {attemptName,verifySystemdOwners} from './ownership.ts'
import {containerUnit,type Container} from './container.ts'
import {readFile,stat} from 'node:fs/promises'
import {setTimeout as delay} from 'node:timers/promises'
import {fileURLToPath} from 'node:url'
import {promisify} from 'node:util'
import {cancellable,EngineIsolationError,EngineRestartError} from '../../core/src/dispatcher.ts'

const execute = promisify(execFile)
const root = fileURLToPath(new URL('../../../',import.meta.url))
const worker = 'packages/engine-opencode/src/isolated.ts'
const sources = ['package.json',worker,'packages/engine-opencode/src/native.ts',
  'packages/core/src/application.ts','packages/core/src/dispatcher.ts']
// 2.5.1 的 Linux x64 文件为 274344112 字节。核验上限和每次尝试的内存盘容量共用此值。
export const maxExecutableBytes=288*1024*1024
const memory = 512*1024*1024
const tasks = 64
const properties = [
  'PrivateNetwork=yes','PrivateUsers=yes','PrivateDevices=yes','NoNewPrivileges=yes',
  'KillMode=control-group','RuntimeMaxSec=140','TimeoutStopSec=1','UMask=0077','LimitCORE=0',
  'MemoryMax='+memory,'MemorySwapMax=0','TasksMax='+tasks,'CPUQuota=100%',
  'TemporaryFileSystem=/:ro','TemporaryFileSystem=/tmp:rw,size=64M,mode=0700',
  'TemporaryFileSystem=/opt:rw,size='+maxExecutableBytes+',mode=0700','TemporaryFileSystem=/sys:ro','WorkingDirectory=/tmp',
  'BindReadOnlyPaths=/lib/x86_64-linux-gnu /lib64 /usr/bin/env',
  'RestrictNamespaces=yes','RestrictSUIDSGID=yes','RestrictAddressFamilies=AF_INET AF_UNIX AF_NETLINK',
  'SystemCallFilter=~@mount @debug @reboot @swap @module @raw-io @clock @cpu-emulation @obsolete @privileged'
]

export function mountPath(path:string){
  if (!/^\/[a-zA-Z0-9._+/-]+$/.test(path) || path.split('/').includes('..')) throw Error('engine_unverified')
  return path
}

function environment(){
  return {PATH:'/usr/bin:/bin',LANG:'C',XDG_RUNTIME_DIR:'/run/user/'+process.getuid!()}
}

async function control(...args:string[]){
  const result = await execute('/usr/bin/systemctl',['--user',...args],{env:environment(),timeout:2200,maxBuffer:8192})
  return result.stdout.trim()
}

// 管理器接受配置不等于内核已限流。只有实际生效才可交付输入。
async function limits(unit:string){
  const group = await control('show','-p','ControlGroup','--value',unit)
  if (!/^\/[a-zA-Z0-9_@./-]+$/.test(group) || group.includes('..') || !group.endsWith('/'+unit)) throw Error()
  const dir = '/sys/fs/cgroup'+group
  const [bytes,swap,pids,cpu] = await Promise.all(['memory.max','memory.swap.max','pids.max','cpu.max']
    .map(async name=>(await readFile(dir+'/'+name,'utf8')).trim()))
  const [quota,period] = cpu.split(' ').map(Number)
  if (bytes!==String(memory) || swap!=='0' || pids!==String(tasks) ||
    !(period>0 && quota>0 && quota<=period)) throw Error()
  return dir
}

async function removed(unit:string,dir?:string){
  if (await control('show','-p','LoadState','--value',unit)!=='not-found') return false
  if (dir) {
    try {await stat(dir);return false}
    catch (e) {if ((e as NodeJS.ErrnoException).code!=='ENOENT') throw e}
  }
  return true
}

// 只允许固定状态帧，模型输入和输出均来自父进程，子进程无法指定其他模型或任务。
async function* frames(source:AsyncIterable<Buffer>){
  let text=''
  for await (const chunk of source){
    text+=chunk.toString('utf8')
    while(text.includes('\n')){
      const end=text.indexOf('\n')
      if(end>128) throw new EngineIsolationError('engine_protocol')
      yield text.slice(0,end)
      text=text.slice(end+1)
    }
    if(text.length>128) throw new EngineIsolationError('engine_protocol')
  }
  if(text) throw new EngineIsolationError('engine_protocol')
}

export type Complete = (attempt:string,prompt:string,signal:AbortSignal)=>Promise<string>
export type Input = {attempt:string,prompt:string,complete:Complete,project?:string}

export async function isolatedUnit(executable:string,sha256:string,parent:AbortSignal,input?:Input){
  parent.throwIfAborted()
  const unit=await attemptName()
  if(!input){
    const list=await control('list-units','--plain','--all','--no-legend','--no-pager','--full','myangel-*-????????????.service')
    await verifySystemdOwners(list)
  }
  parent.throwIfAborted()
  const binds = [mountPath(process.execPath)+':/node',mountPath(executable)+':/engine',
    ...sources.map(path=>mountPath(root+path)+':/'+path)]
  const args = ['--user','--pipe','--wait','--quiet','--collect','--service-type=exec','--unit='+unit,
    ...[...properties,...binds.map(b=>'BindReadOnlyPaths='+b)].flatMap(p=>['-p',p]),
    '--','/usr/bin/env','-i','HOME=/tmp','PATH=/','/node','/'+worker]
  const child=spawn('/usr/bin/systemd-run',args,{env:environment(),stdio:['pipe','pipe','ignore']})
  const cancel=new AbortController()
  const signal=AbortSignal.any([parent,cancel.signal,AbortSignal.timeout(130000)])
  const exit=new Promise<boolean>(resolve=>{
    child.once('error',()=>resolve(false))
    child.once('close',code=>resolve(code===0))
  })
  child.stdin.on('error',()=>cancel.abort(Error('engine_pipe')))
  const lines=frames(child.stdout)
  const read=async()=>{
    const line=await cancellable(signal,()=>lines.next())
    if(line.done || line.value==='unsafe') throw new EngineIsolationError('engine_isolation')
    if(line.value==='crashed') throw new EngineIsolationError('engine_crash')
    if(line.value==='failed') throw Error('engine_failed')
    return line.value
  }
  let dir:string|undefined
  let clean=false
  try{
    if(await read()!=='ready') throw new EngineIsolationError('engine_start')
    try{dir=await limits(unit)}catch{throw new EngineIsolationError('engine_limits')}
    signal.throwIfAborted()
    child.stdin.write(JSON.stringify({sha256,check:!input})+'\n')
    if(await read()!=='verified') throw new EngineIsolationError('engine_changed')
    let answer=''
    let status:Promise<string>|undefined
    if(input){
      child.stdin.write(JSON.stringify({attempt:input.attempt,prompt:input.prompt})+'\n')
      if(await read()!=='complete') throw new EngineIsolationError('engine_protocol')
      // 引擎在等待模型时可能崩溃。并行监听退出，立即撤销调用并拒绝迟到结果。
      status=read()
      answer=await Promise.race([
        status.then(()=>{throw new EngineIsolationError('engine_protocol')}),
        cancellable(signal,()=>input.complete(input.attempt,input.prompt,signal))
      ])
      signal.throwIfAborted()
      if(typeof answer!=='string' || !answer.trim() || Buffer.byteLength(answer)>16384) throw Error('engine_output')
      child.stdin.write(JSON.stringify({answer})+'\n')
    }
    if(await (status??read())!=='ok' || !(await cancellable(signal,()=>lines.next())).done ||
      !await cancellable(signal,()=>exit)) throw new EngineIsolationError('engine_exit')
    clean=true
    return answer
  }finally{
    cancel.abort()
    child.stdin.destroy()
    child.stdout.resume()
    try{
      // 启动被取消时可能尚未注册服务。等待启动器退出后再核实单元和整个控制组消失。
      if(!clean) await control('stop',unit).catch(()=>{})
      await cancellable(AbortSignal.timeout(3000),()=>exit)
      let gone=false
      for(let i=0;i<15;i++){
        if(await removed(unit,dir)){gone=true;break}
        await delay(40)
      }
      if(!gone) throw Error()
    }catch{
      child.kill('SIGKILL')
      throw new EngineIsolationError('cleanup_failed')
    }
  }
}


// 一个服务复用一个 OpenCode 进程。只有状态帧从容器返回，任务原文、回执和计费回调由父进程按尝试号持有。
export async function startResident(container:Container,sha256:string,signal:AbortSignal,onFailure:(error:EngineIsolationError)=>void,onRotate:()=>void){
  const binds=[mountPath(process.execPath)+':/node','/lib/x86_64-linux-gnu:/lib/x86_64-linux-gnu','/lib64:/lib64',
    ...sources.map(path=>mountPath(root+path)+':/'+path)]
  const {child,cleanup}=await containerUnit(container,await attemptName(),binds,worker,{memory,tasks},signal,true)
  const pending=new Map<string,{
    request:Input, stop:AbortController, done:PromiseWithResolvers<string>, answer?:string, called:boolean
  }>()
  const lines=frames(child.stdout)
  const exit=new Promise<boolean>(resolve=>{
    child.once('error',()=>resolve(false))
    child.once('close',code=>resolve(code===0))
  })
  const write=(frame:object)=>child.stdin.write(JSON.stringify(frame)+'\n')
  let stopped=false
  let closing:Promise<void>|undefined
  let failure:EngineIsolationError|undefined
  function close(reason?:EngineIsolationError){
    if(closing)return closing
    stopped=true
    failure=reason
    if(reason)onFailure(reason)
    for(const job of pending.values())job.stop.abort()
    return closing=(async()=>{
      try{
        if(child.stdin.writable)write({stop:true})
        await cancellable(AbortSignal.timeout(3000),()=>exit)
      }catch{child.kill('SIGKILL')}
      try{await cleanup()}
      catch{failure=new EngineIsolationError('cleanup_failed');onFailure(failure)}
      for(const job of pending.values())job.done.reject(failure??Error('engine_exit'))
      pending.clear()
      if(failure)throw failure
    })()
  }
  child.stdin.on('error',()=>{void close().catch(()=>{})})
  async function expect(value:string){
    const frame=await cancellable(signal,()=>lines.next())
    if(frame.done || frame.value==='crashed')throw new EngineRestartError('engine_restart')
    if(frame.value!==value)throw new EngineIsolationError('engine_start')
  }
  try{
    await expect('ready')
    write({sha256,shared:true})
    await expect('verified')
    await expect('online')
  }catch(error){
    // 先确认容器已消失，清理失败优先于断流和启动超时。
    await close()
    if(signal.aborted && error===signal.reason)throw new EngineRestartError('engine_restart')
    throw error
  }

  async function listen(){
    for await(const frame of lines){
      if(stopped)return
      // 已上线进程的明确崩溃按断流处理，确认回收后下次探测才可重建。
      if(frame==='crashed')return
      if(frame==='rotated'){onRotate();continue}
      const [event,attempt,extra]=frame.split(' ')
      const job=pending.get(attempt)
      if(!job || extra!==undefined)throw Error()
      if(event==='complete' && !job.called){
        job.called=true
        const {request,stop}=job
        void cancellable(stop.signal,()=>request.complete(attempt,request.prompt,stop.signal)).then(answer=>{
          if(stop.signal.aborted)return
          if(!answer?.trim() || Buffer.byteLength(answer)>16384)throw Error()
          job.answer=answer
          write({attempt,answer})
        }).catch(error=>{if(!stop.signal.aborted)stop.abort(error)})
      }else if(event==='ok' || event==='failed'){
        pending.delete(attempt)
        if(event==='ok' && job.answer) job.done.resolve(job.answer)
        else job.done.reject(Error('engine_failed'))
      }else throw Error()
    }
  }
  // 管道正常断开可以在回收后重建。会话错配、协议异常及清理失败必须停领。
  void listen().then(()=>close(),error=>close(
    error instanceof EngineIsolationError ? error : new EngineIsolationError('engine_protocol')
  )).catch(()=>{})
  return {
    get stopped(){return stopped},
    get active(){return pending.size},
    close,
    async run(request:Input,parent:AbortSignal){
      parent.throwIfAborted()
      const {attempt,prompt,project}=request
      if(stopped || pending.has(attempt))throw Error('engine_busy')
      const done=Promise.withResolvers<string>()
      const stop=new AbortController()
      const limit=AbortSignal.timeout(130000)
      const cancel=()=>stop.abort(parent.reason??Error('engine_timeout'))
      let grace:ReturnType<typeof setTimeout>|undefined
      const interrupt=()=>{
        if(stopped || !pending.has(attempt))return
        write({attempt,cancel:true})
        // 单会话正常中断不影响同批任务。失去响应时限时回收，不无限阻塞排空。
        grace=setTimeout(()=>{void close().catch(()=>{})},4000)
      }
      parent.addEventListener('abort',cancel,{once:true})
      limit.addEventListener('abort',cancel,{once:true})
      stop.signal.addEventListener('abort',interrupt,{once:true})
      pending.set(attempt,{request,stop,done,called:false})
      write({attempt,prompt,project})
      try{
        const answer=await done.promise
        stop.signal.throwIfAborted()
        return answer
      }catch(error){
        if(error instanceof EngineIsolationError)throw error
        stop.signal.throwIfAborted()
        throw error
      }finally{
        clearTimeout(grace)
        parent.removeEventListener('abort',cancel)
        limit.removeEventListener('abort',cancel)
        stop.signal.removeEventListener('abort',interrupt)
        stop.abort()
      }
    }
  }
}
