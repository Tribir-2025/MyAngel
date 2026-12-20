import {EngineIsolationError,EngineRestartError,verifyEngine,type EnginePort} from './dispatcher.ts'

// 同一台机器共享应用领取端和租约。仅调度已授权的会话，只保留在途编号和执行位，正文和账本仍归调用方。
export async function startEnginePool(count:number, perProcess:number, create:()=>EnginePort, activeLimit=10, boot?:AbortSignal) {
  if(!Number.isSafeInteger(count) || count<1 || count>1000 ||
     !Number.isSafeInteger(perProcess) || perProcess<1 || perProcess>100 ||
     !Number.isSafeInteger(activeLimit) || activeLimit<1 || activeLimit>20)throw Error('invalid_capacity')
  const width=Math.min(activeLimit,perProcess)
  const cooling=new Map<number,ReturnType<typeof setTimeout>>()
  let capacity=count*width
  const waiting=new Map<string,PromiseWithResolvers<void>>()
  // 游标跟随 Map 的插入顺序，每次出队跳过已取消项，无需从队首重扫。
  let turns=waiting.entries()
  let running=0
  function admit(){
    if(!waiting.size || running>=capacity)return
    const next=turns.next()
    if(next.done){turns=waiting.entries();return}
    running++
    const [id,turn]=next.value
    waiting.delete(id)
    if(!waiting.size)turns=waiting.entries()
    turn.resolve()
  }
  function release(){running--;admit()}
  function pause(index:number){
    // 重建已确认失败。短时移除该进程的容量，继续使用其余进程，不主动重试任务。
    if(closing || cooling.has(index))return
    // 在途请求仍计入 running，先扣空位，已占的位置在各自归还时扣减。
    capacity-=width-load[index]
    cooling.set(index,setTimeout(()=>{
      capacity+=width-load[index]
      cooling.delete(index)
      for(let i=0;i<width && waiting.size;i++)admit()
    },1000))
  }
  function stopWaiting(){
    for(const timer of cooling.values())clearTimeout(timer)
    cooling.clear()
    for(const turn of waiting.values())turn.reject(Error('engine_closed'))
    waiting.clear()
  }
  const engines:EnginePort[]=[]
  const failure=new AbortController()
  failure.signal.addEventListener("abort",stopWaiting,{once:true})
  const attempts=new Set<string>()
  const projects=new Map<string,Map<number,number>>()
  const load=Array<number>(count).fill(0)
  let closing:Promise<void> | undefined
  let version=''
  function close(){
    return closing??=Promise.resolve().then(dispose)
  }
  async function dispose(){
    stopWaiting()
    let failed=false
    for(let i=0;i<engines.length;i+=4){
      const group=await Promise.allSettled(engines.slice(i,i+4).map(async e=>e.close?.()))
      if(group.some(result=>result.status==='rejected'))failed=true
    }
    if(failed)throw new EngineIsolationError('cleanup_failed')
  }
  try{
    // 分批启动，单个引擎独立核验和限时。未通过时等同批收尾后回收全部已启动实例。
    for(let i=0;i<count;i+=2){
      boot?.throwIfAborted()
      failure.signal.throwIfAborted()
      const batch=Array.from({length:Math.min(2,count-i)},()=>{
        const engine=create()
        const index=engines.length
        engines.push(engine)
        engine.bindRestart?.({pause:()=>pause(index),paused:()=>cooling.has(index)})
        if(!engine.requiresModel || !engine.settlesOnAbort || !engine.close || !engine.stats)
          throw Error('unsupported_engine')
        const signal=engine.isolationFailure
        if(signal){
          signal.throwIfAborted()
          signal.addEventListener('abort',()=>failure.abort(signal.reason),{once:true})
        }
        return engine
      })
      const probes=await Promise.allSettled(batch.map(e=>verifyEngine(e,boot)))
      for(const result of probes){
        if(result.status==='rejected')throw result.reason
        version||=result.value
        if(result.value!==version)throw new EngineIsolationError('engine_changed')
      }
    }
    failure.signal.throwIfAborted()
    boot?.throwIfAborted()
  }catch(error){await close();throw error}

  // 任一进程触发隔离时全池已停领，立即释放闲置资源。最终停服仍等待同一次清理，并传回清理失败。
  failure.signal.addEventListener('abort',()=>{void close().catch(()=>{})},{once:true})

  function check(){
    failure.signal.throwIfAborted()
    if(closing)throw Error('engine_closed')
  }
  function select(key:string){
    // 活动项目优先就地执行。满载才分流，新项目落在最空闲的进程。
    for(const i of projects.get(key)?.keys()??[])if(load[i]<width && !cooling.has(i))return i
    let index=-1
    for(let i=0;i<count;i++)
      if(load[i]<width && !cooling.has(i) && (index<0 || load[i]<load[index]))index=i
    return index
  }
  async function schedule<T>(signal:AbortSignal,attempt:string,project:string|undefined,
    execute:(engine:EnginePort)=>Promise<T>):Promise<T>{
    check()
    signal.throwIfAborted()
    if(!attempt || attempts.has(attempt))throw Error('invalid_attempt')
    if(attempts.size>=count*perProcess)throw Error('busy')
    attempts.add(attempt)
    const key=project??attempt
    let index=-1
    try{
      do{
        check()
        signal.throwIfAborted()
        if(running>=capacity){
          const turn=Promise.withResolvers<void>()
          waiting.set(attempt,turn)
          const cancel=()=>{if(waiting.delete(attempt))turn.reject(signal.reason)}
          signal.addEventListener('abort',cancel,{once:true})
          try{await turn.promise}
          finally{signal.removeEventListener('abort',cancel)}
        }else running++
        index=select(key)
        // 唤醒后进程可能刚进入冷却。退还许可，继续等健康执行位，仍保留本次尝试。
        if(index<0)release()
      }while(index<0)
    }catch(error){attempts.delete(attempt);throw error}
    const locations=projects.get(key)??new Map<number,number>()
    // 取得运行许可后，选位和占位在同一事件循环内完成。
    load[index]++
    projects.set(key,locations)
    locations.set(index,(locations.get(index)??0)+1)
    const engine=engines[index]
    try{
      check()
      signal.throwIfAborted()
      const result=await execute(engine)
      check()
      signal.throwIfAborted()
      return result
    }catch(error){
      if(error instanceof EngineRestartError && !engine.bindRestart)pause(index)
      if(error instanceof EngineIsolationError)failure.abort(error)
      throw error
    }finally{
      attempts.delete(attempt)
      load[index]--
      if(cooling.has(index))capacity--
      const left=locations.get(index)!-1
      if(left)locations.set(index,left)
      else locations.delete(index)
      if(!locations.size)projects.delete(key)
      release()
    }
  }

  const pool:EnginePort={
    requiresModel:true,settlesOnAbort:true,isolationFailure:failure.signal,close,
    stats(){
      let starts=0,sessions=0,rotations=0
      for(const engine of engines){
        const stats=engine.stats!()
        starts+=stats.starts
        rotations+=stats.rotations??0
        sessions+=stats.active
      }
      return {starts,...(rotations && {rotations}),sessions,active:running,managed:attempts.size,waiting:waiting.size,
        processes:engines.length,projects:projects.size,load:load.slice()}
    },
    async probe(){check();return {approved:true,version,sessionStore:'memory',isolation:'attempt'}},
    schedule,
    async run(workspace,signal,attempt,prompt,complete,project){
      if(!attempt)throw Error('invalid_attempt')
      return schedule(signal,attempt,project,async engine=>{
        try{
          if(await verifyEngine(engine,signal)!==version)throw Error('engine_changed')
        }catch(error){
          if(signal.aborted && !(error instanceof EngineIsolationError))throw error
          throw new EngineIsolationError('engine_changed')
        }
        check()
        await engine.run(workspace,signal,attempt,prompt,complete,project)
      })
    }
  }
  return pool
}
