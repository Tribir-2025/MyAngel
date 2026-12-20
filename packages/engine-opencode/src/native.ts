import {request} from 'node:http'
import {Buffer} from 'node:buffer'
import {uuid} from '../../core/src/application.ts'
import {cancellable, EngineIsolationError, EngineRestartError, type EnginePort} from '../../core/src/dispatcher.ts'

// 仅支持已核对接口的版本。来源审批与进程、目录、网络隔离由受信宿主实测，不能从配置推断。
type Proof = Awaited<ReturnType<EnginePort['probe']>> & {sha256:string}
type Endpoint = Proof & {attempt_id:string, port:number, authorization:string, directory:string}
export interface OpenCodeHost {
  probe(signal?:AbortSignal):Promise<Proof>
  // 先取得回收句柄再启动。启动中断也须停止整棵进程树并检查临时目录。
  create(attempt:string):{
    start(signal:AbortSignal):Promise<Endpoint>
    bindSession?(id:string):void
    checkStorage?():Promise<void>
    dispose(signal:AbortSignal):Promise<boolean>
  }
  prompt(attempt:string, signal:AbortSignal):Promise<string>
}

// 临时会话删除后，常驻程序仍可能持有内存。轮换只等待本代任务，不能阻塞旧会话接收答复。
export function boundedLifetime(replace:()=>Promise<void>,limit=200,hardLimit=250,readMemoryStat?:()=>string){
  let used=0,active=0
  let drained:PromiseWithResolvers<void>|undefined
  let replacing:Promise<void>|undefined
  function underPressure(){
    // 预热期匿名内存可能瞬时偏高。此后每八次只读一次本容器统计，不将可回收的文件缓存计入。
    if(!readMemoryStat || used<64 || used%8!==0)return false
    try{
      const anon=/^anon (\d+)$/m.exec(readMemoryStat())
      return anon!==null && Number(anon[1])>=440*1024*1024
    }catch{return false} // 统计缺失仍按调用次数排空。
  }
  let pressureStop:number|undefined
  function shouldRotate(){
    if(used>=hardLimit || (used>=limit && active===0))return true
    // 有在途任务时允许同批请求到齐。只记首次触线，持续满载也不会延后排空。
    if(pressureStop===undefined && underPressure())pressureStop=used+20
    return pressureStop!==undefined && (active===0 || used>=pressureStop)
  }
  return async(signal:AbortSignal,run:()=>Promise<void>)=>{
    signal.throwIfAborted()
    // 检查与占位之间不让出执行权。进入排空后即使内存回落，新请求也等同一轮换。
    while(replacing || shouldRotate()){
      if(!replacing){
        drained=Promise.withResolvers<void>()
        if(!active)drained.resolve()
        replacing=drained.promise.then(replace).then(()=>{
          used=0
          pressureStop=undefined
          drained=undefined
          replacing=undefined
        })
      }
      const ready=replacing
      await cancellable(signal,()=>ready)
      signal.throwIfAborted()
    }
    used++
    active++
    try{await run()}
    finally{if(!--active)drained?.resolve()}
  }
}

function verified(p:Proof) {
  return p.approved === true && p.version === '2.5.1' && p.sessionStore === 'memory' &&
    p.isolation === 'attempt' && typeof p.sha256 === 'string' && /^[0-9a-f]{64}$/i.test(p.sha256)
}

// 直连本机独立进程，禁止自动重定向、共享连接和错误正文透传。
async function api(endpoint:Endpoint,signal:AbortSignal,path:string,method='GET',body?:object,status=200) {
  signal.throwIfAborted()
  const headers = {authorization:endpoint.authorization,...(body && {'content-type':'application/json'})}
  const response = await new Promise<import('node:http').IncomingMessage>((resolve,reject)=>{
    const req = request({hostname:'127.0.0.1',port:endpoint.port,path:'/api'+path,
      agent:false,method,headers,signal},resolve)
    req.on('error',reject)
    req.end(body ? JSON.stringify(body) : undefined)
  })
  try {
    if (response.statusCode && response.statusCode >= 300 && response.statusCode < 400) {
      throw new EngineIsolationError('engine_redirect')
    }
    if (response.statusCode !== status) throw Error('engine_status')
    if (status === 204) return
    const chunks:Buffer[] = []
    let size = 0
    for await (const chunk of response) {
      size += chunk.length
      if (size > 1024*1024) throw Error('engine_response_limit')
      chunks.push(chunk)
    }
    return JSON.parse(new TextDecoder('utf8',{fatal:true}).decode(Buffer.concat(chunks)))
  } finally {
    response.destroy()
  }
}

// 接单前在无用户输入的临时单元中核对实际版本，创建并删除空会话以触发存储初始化。
export async function checkNative(host:OpenCodeHost,attempt:string){
  const limit=AbortSignal.timeout(6500)
  const instance=host.create(attempt)
  try{
    const endpoint=await cancellable(limit,()=>instance.start(limit))
    if(!verified(endpoint) || (await api(endpoint,limit,'/info'))?.version!==endpoint.version) throw Error()
    const created=(await api(endpoint,limit,'/session','POST',{
      location:{directory:endpoint.directory},title:'MyAngel'
    }))?.data
    if(typeof created?.id!=='string' || !/^ses_[a-zA-Z0-9_-]+$/.test(created.id)) throw Error()
    await instance.checkStorage?.()
    await api(endpoint,limit,'/session/'+created.id,'DELETE',undefined,204)
  }catch(error){
    const timedOut=error===limit.reason ||
      (error instanceof Error && error.name==='AbortError' && error.cause===limit.reason)
    if(limit.aborted && timedOut)throw new EngineRestartError('engine_restart')
    throw error
  }finally{
    const cleanup=AbortSignal.timeout(1500)
    if(!await cancellable(cleanup,()=>instance.dispose(cleanup))) throw new EngineIsolationError()
  }
}

// /prompt 只确认入队。当前仅授权一问一答，额外消息或工具痕迹都要隔离宿主。
function summary(messages:unknown, id:string, text:string) {
  if (!Array.isArray(messages) || messages.length !== 3) throw new EngineIsolationError('engine_turn')
  const [user,reply,idle] = messages
  if (user?.type !== 'user' || user.id !== id || user.text !== text ||
      user.files?.length || user.agents?.length || user.skills?.length ||
      reply?.type !== 'assistant' || idle?.type !== 'idle') {
    throw new EngineIsolationError('engine_context')
  }
  if (reply.finish === 'tool-calls' || (Array.isArray(reply.content) &&
      reply.content.some((part:unknown) => !part || typeof part !== 'object' ||
        !('type' in part) || (part.type !== 'reasoning' && part.type !== 'text')))) {
    throw new EngineIsolationError('engine_tool')
  }
  if (idle.outcome !== 'succeeded' || idle.error !== undefined ||
      reply.finish !== 'stop' || reply.error !== undefined || !Array.isArray(reply.content)) {
    throw Error('engine_incomplete')
  }
  const parts:string[] = []
  for (const part of reply.content) {
    if (part.type === 'reasoning') continue
    if (part.type !== 'text' || typeof part.text !== 'string') throw Error('engine_content')
    parts.push(part.text)
  }
  return parts.join('')
}

export function nativeOpenCode(host:OpenCodeHost,timeoutMs=120000):EnginePort {
  if (!Number.isSafeInteger(timeoutMs) || timeoutMs<1 || timeoutMs>2147483647) throw Error('invalid_timeout')
  let digest:string|undefined
  return {
    settlesOnAbort:true,
    async probe(signal){
      const p = await host.probe(signal)
      signal?.throwIfAborted()
      if (!verified(p) || (digest && digest !== p.sha256)) throw Error('engine_unverified')
      digest = p.sha256
      return {approved:true,version:p.version,sessionStore:p.sessionStore,isolation:p.isolation}
    },
    async run(workspace,parent,attempt,prompt){
      parent.throwIfAborted()
      if (!digest || !uuid(attempt)) throw Error('engine_unverified')
      const instance = host.create(attempt)
      const timeout = new AbortController()
      const timer = setTimeout(()=>timeout.abort(Error('engine_timeout')),timeoutMs)
      const signal = AbortSignal.any([parent,timeout.signal])
      let endpoint:Endpoint|undefined
      let session = ''
      let pending = false
      try {
        endpoint = Object.freeze({...await cancellable(signal,()=>instance.start(signal))})
        if (!verified(endpoint) || endpoint.sha256 !== digest || endpoint.attempt_id !== attempt ||
            !Number.isInteger(endpoint.port) || endpoint.port<1 || endpoint.port>65535 ||
            typeof endpoint.authorization !== 'string' || !/^Basic [A-Za-z0-9+/]+=*$/.test(endpoint.authorization) ||
            typeof endpoint.directory !== 'string' || !endpoint.directory.trim() ||
            (await api(endpoint,signal,'/info'))?.version !== endpoint.version) {
          throw new EngineIsolationError('engine_changed')
        }
        // 无标题的根会话会用第一条输入再次请求模型命名，单轮执行禁止这条额外调用。
        const title = 'MyAngel'
        // 请求发出后可能已建会话，等到拿回编号再执行取消和删除，避免常驻实例留下孤儿会话。
        signal.throwIfAborted()
        const created = (await api(endpoint,AbortSignal.timeout(2000),'/session','POST',{
          location:{directory:endpoint.directory},title
        }).catch(()=>{throw new EngineIsolationError('engine_session')}))?.data
        if (typeof created?.id !== 'string' || !/^ses_[a-zA-Z0-9_-]+$/.test(created.id) ||
            created.parentID || created.fork) throw new EngineIsolationError('engine_session')
        session = '/session/'+created.id
        instance.bindSession?.(created.id)
        if (created.title !== title) throw new EngineIsolationError('engine_session')
        signal.throwIfAborted()
        await instance.checkStorage?.()
        const text = prompt === undefined ? await cancellable(signal,()=>host.prompt(attempt,signal)) : prompt
        if (typeof text !== 'string' || !text.trim() || Buffer.byteLength(text)>65536) throw Error('engine_prompt')
        pending = true
        const queued = (await api(endpoint,signal,session+'/prompt','POST',{text}))?.data
        if (queued?.type !== 'user' || queued.sessionID !== created.id || !queued.id ||
            typeof queued.id !== 'string') throw new EngineIsolationError('engine_queue')
        await api(endpoint,signal,'/experimental'+session+'/wait','POST',undefined,204)
        const result = summary((await api(endpoint,signal,session+'/context'))?.data,queued.id,text)
        await instance.checkStorage?.()
        pending = false
        signal.throwIfAborted()
        workspace.write(result)
      } catch (error) {
        if (error instanceof EngineIsolationError) throw error
        signal.throwIfAborted()
        throw Error('engine_failed')
      } finally {
        clearTimeout(timer)
        // 即使租约已过期也要尝试中断、删除并回收。各步独立限时，最后一步始终执行。
        let clean = true
        if (endpoint && session) {
          if (pending) {
            try {
              const stopped = await api(endpoint,AbortSignal.timeout(1000),session+'/interrupt?resume=false','POST')
              if (typeof stopped?.interrupted !== 'boolean') clean = false
            } catch { clean = false }
          }
          try {
            await api(endpoint,AbortSignal.timeout(1000),session,'DELETE',undefined,204)
          } catch { clean = false }
        }
        try {
          const limit = AbortSignal.timeout(2500)
          if (await cancellable(limit,()=>instance.dispose(limit)) !== true) clean = false
        } catch { clean = false }
        if (!clean) throw new EngineIsolationError('cleanup_failed')
      }
    }
  }
}
