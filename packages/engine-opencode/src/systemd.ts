import type {Container} from './container.ts'
import {createHash} from 'node:crypto'
import {createReadStream} from 'node:fs'
import {realpath,stat} from 'node:fs/promises'
import {uuid} from '../../core/src/application.ts'
import {cancellable,EngineIsolationError,EngineRestartError,type EnginePort,type RestartControl} from '../../core/src/dispatcher.ts'
import {isolatedUnit,startResident,mountPath,maxExecutableBytes,type Complete} from './unit.ts'

type Approval = Awaited<ReturnType<EnginePort['probe']>> & {executable:string,sha256:string}
type Approve = (signal:AbortSignal)=>Promise<Readonly<Approval>>

async function checked(approve:Approve,signal:AbortSignal){
  const proof={...await cancellable(signal,()=>approve(signal))}
  if(process.platform!=='linux' || process.arch!=='x64' || !process.getuid?.() ||
    proof.approved!==true || proof.version!=='2.5.1' || proof.sessionStore!=='memory' ||
    proof.isolation!=='attempt' || typeof proof.sha256!=='string' || !/^[0-9a-f]{64}$/.test(proof.sha256) ||
    typeof proof.executable!=='string' || await realpath(mountPath(proof.executable))!==proof.executable) throw Error()
  const file=await stat(proof.executable,{bigint:true})
  if(!file.isFile() || file.size>BigInt(maxExecutableBytes) || !(file.mode & 0o111n) || (file.mode & 0o022n)) throw Error()
  return {...proof,key:[proof.executable,proof.sha256,file.dev,file.ino,file.size,file.ctimeNs].join(':')}
}

// 审批和模型调用必须由受信调用方提供。缓存仅绑定本次服务实例和已核准程序身份。
export function systemdOpenCode(approve:Approve,complete?:Complete):EnginePort{
  return isolatedOpenCode(approve,complete)
}

export function isolatedOpenCode(approve:Approve,complete?:Complete,container?:Container):EnginePort{
  let identity:string|undefined
  let restart:RestartControl|undefined
  const failure=new AbortController()
  let starts=0,rotations=0,closed=false
  let resident:Awaited<ReturnType<typeof startResident>>|undefined
  let starting:ReturnType<typeof startResident>|undefined
  async function authorized(signal:AbortSignal){
    try{
      const proof=await checked(approve,signal)
      if(identity!==proof.key)throw Error()
      return proof
    }catch{
      signal.throwIfAborted()
      throw new EngineIsolationError('engine_changed')
    }
  }
  async function online(config:Container,sha256:string,signal:AbortSignal){
    if(resident && !resident.stopped)return resident
    await resident?.close()
    if(closed)throw Error('engine_closed')
    signal.throwIfAborted()
    // 已分配的任务也可能在审批期间错过上一次失败，启动前再核对冷却状态。
    if(restart?.paused())throw new EngineRestartError('engine_restart')
    starting??=startResident(config,sha256,AbortSignal.timeout(9500),error=>failure.abort(error),()=>{rotations++})
      .then(unit=>{starts++;return resident=unit})
      .catch(error=>{
        // 即使触发重建的任务已撤回，异常握手也必须通知全池。
        if(!resident)throw error
        if(error instanceof EngineRestartError)restart?.pause()
        else{
          const fatal=error instanceof EngineIsolationError ? error : new EngineIsolationError('engine_unverified')
          failure.abort(fatal)
          throw fatal
        }
        throw error
      }).finally(()=>{starting=undefined})
    const unit=await cancellable(signal,()=>starting!)
    if(closed)throw Error('engine_closed')
    return unit
  }
  return {
    ...(!complete && {requiresModel:true as const}),
    settlesOnAbort:true,
    settlesProbeOnAbort:true,
    isolationFailure:failure.signal,
    bindRestart(control){restart=control},
    stats(){return {starts,rotations,active:resident?.active??0}},
    async close(){
      closed=true
      await starting?.catch(()=>{})
      await resident?.close()
      // 重建失败的进程尚未成为 resident，停服仍须报告它未能确认的清理。
      const error=failure.signal.reason
      if(error instanceof EngineIsolationError && error.message==='cleanup_failed')throw error
    },
    async probe(parent){
      failure.signal.throwIfAborted()
      if(closed)throw Error('engine_closed')
      const signal=parent ?? AbortSignal.timeout(10000)
      try{
        const proof=await checked(approve,signal)
        if(identity===undefined){
          const hash=createHash('sha256')
          for await(const chunk of createReadStream(proof.executable,{signal})) hash.update(chunk)
          if(hash.digest('hex')!==proof.sha256) throw Error()
          if(!container)await isolatedUnit(proof.executable,proof.sha256,signal)
          signal.throwIfAborted()
          identity??=proof.key
        }
        if(identity!==proof.key) throw Error()
        // 初次上线须预热。已核验进程的重建随有效请求执行，避免探针超时打断清理。
        if(container && !resident)await online(container,proof.sha256,signal)
        return {approved:true,version:proof.version,sessionStore:proof.sessionStore,isolation:proof.isolation}
      }catch(error){
        if(error instanceof EngineIsolationError && ['cleanup_failed','engine_crash','engine_protocol'].includes(error.message)) throw error
        signal.throwIfAborted()
        throw Error('engine_unverified')
      }
    },
    async run(workspace,parent,attempt,prompt,model,project){
      parent.throwIfAborted()
      if(closed || !identity || !uuid(attempt) || (project!==undefined && !uuid(project)) || typeof prompt!=='string' || !prompt.trim() ||
        Buffer.byteLength(prompt)>65536) throw Error('engine_input')
      const previous=resident
      const proof=await authorized(parent)
      if(!complete && !model) throw Error('missing_capabilities')
      const invoke:Complete=complete ?? ((_id,_prompt,signal)=>model!(signal))
      const input={attempt,prompt,project,complete:invoke}
      const unit=container && await online(container,proof.sha256,parent)
      // 旧进程回收和新进程握手可能持续数秒，仅对更换过进程的请求复核身份。
      if(unit && unit!==previous)await authorized(parent)
      const answer=unit ? await unit.run(input,parent) :
        await isolatedUnit(proof.executable,proof.sha256,parent,input)
      parent.throwIfAborted()
      workspace.write(answer)
    }
  }
}
