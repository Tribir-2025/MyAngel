import type {ReleaseFailure} from './application.ts'

// 在所有分片拼齐后识别内部标记。原文已经核账，不在提交前删改内容。
export function hasInternalBlock(text:string) {
  if (!text.includes('<')) return false
  // 仅检测时跳过完整的 Markdown 代码示例，交付仍使用原文。
  const visible = text.replace(/```[\s\S]*?```|`[^`\r\n]+`/g,' ')
  return /<\s*\/?\s*(?:think(?:ing)?|reasoning(?:_content)?|analysis|function_?calls?|tool(?:_?calls?|_?use|_?result|_?output)?|invoke)(?=[\s/>]|$)/iu.test(visible)
}

export type Candidate = {summary:string}
export interface Workspace {
  write(chunk:string):void
  candidate():Candidate
}

export interface HostPort {
  readonly quarantined:boolean
  readonly quarantineSignal:AbortSignal
  allocate():Workspace
  dispose(workspace:Workspace):{clean:boolean}
  quarantine():void
}

export class EngineIsolationError extends Error {}
// 仅限已确认回收的常驻进程启动中断，不包括协议及身份校验失败。
export class EngineRestartError extends Error {}
export type RestartControl = {pause():void,paused():boolean}

export type ModelCall = (signal:AbortSignal)=>Promise<string>
export interface EnginePort {
  close?():Promise<void>
  readonly isolationFailure?:AbortSignal
  // 共享启动可能比发起请求更晚结束，重建结果须直接反馈给所属进程池。
  bindRestart?(control:RestartControl):void
  // 常驻池先分配执行位。回调内再凭当前租约请求输入、核验选中的引擎和创建工作区。
  schedule?<T>(signal:AbortSignal, attempt:string, project:string, execute:(engine:EnginePort)=>Promise<T>):Promise<T>
  stats?():{starts:number,rotations?:number,active:number,sessions?:number,managed?:number,waiting?:number,processes?:number,projects?:number,load?:number[]}
  readonly requiresModel?:true
  // 声明此能力的适配器在取消后自行限时回收，回收完成前不得释放执行位。
  readonly settlesOnAbort?:true
  // 探针若也会创建真实进程，取消时由它限时回收后返回。
  readonly settlesProbeOnAbort?:true
  probe(signal?:AbortSignal):Promise<{approved:boolean, version:string, sessionStore:string, isolation:string}>
  run(workspace:Workspace, signal:AbortSignal, attempt?:string, prompt?:string, complete?:ModelCall, project?:string):Promise<void>
}

export async function cancellable<T>(signal:AbortSignal, run:() => Promise<T>) {
  signal.throwIfAborted()
  const canceled = Promise.withResolvers<never>()
  const abort = () => canceled.reject(signal.reason)
  signal.addEventListener('abort', abort, {once:true})
  try {
    return await Promise.race([canceled.promise, run()])
  } finally {
    signal.removeEventListener('abort', abort)
  }
}

export async function verifyEngine(engine:EnginePort, parent?:AbortSignal) {
  const timeout = new AbortController()
  const timer = setTimeout(() => timeout.abort(Error('probe_timeout')),10000)
  const signal = parent ? AbortSignal.any([parent,timeout.signal]) : timeout.signal
  try {
    signal.throwIfAborted()
    const proof = engine.settlesProbeOnAbort ? await engine.probe(signal) :
      await cancellable(signal,() => engine.probe(signal))
    signal.throwIfAborted()
    if (proof.approved !== true || !proof.version?.trim() ||
        proof.sessionStore !== 'memory' || proof.isolation !== 'attempt') {
      throw Error('engine_unverified')
    }
    return proof.version
  } finally {
    clearTimeout(timer)
  }
}

// 工作区只向本次执行开放。引擎不接收应用凭据、宿主对象或其他尝试的句柄。
export async function dispatch(signal:AbortSignal, host:HostPort, engine:EnginePort, expectedVersion?:string,
  attempt?:string, prompt?:string, onEngineFailure?:(failure:ReleaseFailure)=>void, complete?:ModelCall, project?:string):Promise<Candidate> {
  signal.throwIfAborted()
  try {
    const actualVersion = await verifyEngine(engine,signal)
    if (expectedVersion !== undefined && expectedVersion !== actualVersion) throw Error('engine_changed')
  } catch (error) {
    // 排空或丢失租约只撤销本次执行，其余探针失败都停止宿主接收新任务。
    if (!signal.aborted || error instanceof EngineIsolationError) host.quarantine()
    throw error
  }
  signal.throwIfAborted()
  if (host.quarantined) throw Error('quarantined')
  const workspace = host.allocate()
  let failure:ReleaseFailure = 'engine_error'
  try {
    const run = () => engine.requiresModel ? engine.run(workspace,signal,attempt,prompt,complete,project) :
      engine.run(workspace,signal,attempt,prompt)
    if (engine.settlesOnAbort) await run()
    else await cancellable(signal,run)
    signal.throwIfAborted()
    const candidate = workspace.candidate()
    if (hasInternalBlock(candidate.summary)) {
      failure = 'invalid_output'
      throw Error(failure)
    }
    return candidate
  } catch (error) {
    // 仅在实际执行或读取候选结果失败时报告。审批、分配及其他槽位的取消都不算本任务失败。
    if (!signal.aborted) onEngineFailure?.(failure)
    if (error instanceof EngineIsolationError) host.quarantine()
    throw error
  } finally {
    let clean = false
    try {
      clean = host.dispose(workspace).clean === true
    } finally {
      if (!clean) {
        host.quarantine()
        throw new EngineIsolationError('cleanup_failed')
      }
    }
  }
}
