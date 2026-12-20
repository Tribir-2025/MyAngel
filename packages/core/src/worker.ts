import {cancellable,dispatch,EngineIsolationError,verifyEngine,type HostPort,type EnginePort} from './dispatcher.ts'
import {uuid,SubmissionRejected} from './application.ts'
import type {ApplicationPort, WorkPort, Work, Lease, Task, Receipt, ReleaseFailure} from './application.ts'

function confirmed(receipt:Receipt, operation:string) {
  if (receipt.operation_id && receipt.operation_id !== operation) throw Error('operation_conflict')
  if (receipt.status !== 'completed' || receipt.operation_id !== operation) throw Error('unconfirmed')
  return receipt
}

// 只折叠同一执行在途期间的重复通知。不以对话正文判重，也不缓存终态。
function operationKey(task:Task,operation:string) {
  return [task.user_id,task.account_generation,task.project_id,task.task_id,operation].join('/').toLowerCase()
}

// 每轮允许两批发现窗口同时发起模型请求。只分散启动时刻，不等上一批答复。
const modelBurst=32

export class Worker {
  #app:ApplicationPort & Partial<WorkPort>
  #host:HostPort
  #engine:EnginePort
  #slots:number
  #owner = crypto.randomUUID()
  #version = ''
  #draining = false
  #active = new Map<AbortController,Promise<Receipt|null>>()
  #inFlight = new Set<string>()
  #launched=0
  #turn=Promise.resolve()
  #discovering?:AbortController
  #workConnected = false

  constructor(app:ApplicationPort & Partial<WorkPort>, host:HostPort, engine:EnginePort, slots:number) {
    if (!Number.isSafeInteger(slots) || slots < 1) throw Error('invalid_slots')
    this.#app = app
    this.#host = host
    this.#engine = engine
    // 常驻服务空闲期间也可能失去隔离，立即停止发现和认领。
    if(engine.isolationFailure?.aborted)host.quarantine()
    else engine.isolationFailure?.addEventListener('abort',()=>host.quarantine(),{once:true})
    this.#slots = slots
  }

  async start(signal?:AbortSignal) {
    const version = await verifyEngine(this.#engine,signal)
    if (signal) await cancellable(signal,()=>this.#app.connect(signal))
    else await this.#app.connect()
    if(this.#engine.requiresModel){
      const app=this.#app
      if(!app.connectModel || !app.complete) throw Error('missing_capabilities')
      const limit=AbortSignal.timeout(10000)
      const check=signal ? AbortSignal.any([signal,limit]) : limit
      await cancellable(check,()=>app.connectModel!(check))
    }
    signal?.throwIfAborted()
    this.#version = version
  }

  health() {
    const ready = !!this.#version && !this.#draining && !this.#host.quarantined
    return {ready,draining:this.#draining,version:this.#version,active:this.#active.size,slots:this.#slots}
  }

  async drain() {
    this.#draining = true
    for (const controller of this.#active.keys()) controller.abort(Error('draining'))
    await Promise.allSettled(this.#active.values())
    await this.#engine.close?.()
  }

  get pollingReady() { return this.#workConnected && this.health().ready }

  // 发现时先占一位。返回后按实际余量分别占位，所有认领都有结论后才继续发现。
  async pollOnce(onClaimed?:(count:number)=>void, limit=this.#slots):Promise<Receipt|null> {
    if (!this.health().ready) throw Error('not_ready')
    const free = Math.min(limit,this.#slots-this.#active.size)
    if (free<1 || this.#discovering) return null
    const controller = new AbortController()
    this.#discovering = controller
    const result = Promise.resolve().then(()=>this.#discover(controller,free,onClaimed))
    this.#active.set(controller,result)
    try {
      return await result
    } finally {
      if (this.#discovering === controller) this.#discovering = undefined
      this.#active.delete(controller)
    }
  }

  async #discover(controller:AbortController, free:number, onClaimed?:(count:number)=>void) {
    const app = this.#app
    if (!app.connectWork || !app.next || !app.input) throw Error('missing_capabilities')
    const signal = AbortSignal.any([controller.signal,this.#host.quarantineSignal])
    let jobs:Work[]
    try {
      if (!this.#workConnected) {
        await cancellable(signal,()=>app.connectWork!(signal))
        signal.throwIfAborted()
        this.#workConnected = true
      }
      if(onClaimed && app.nextBatch){
        jobs=await cancellable(signal,()=>app.nextBatch!(this.#owner,free,signal,this.#engine.requiresModel))
      }else{
        const work=await cancellable(signal,()=>app.next!(this.#owner,free,signal,this.#engine.requiresModel))
        jobs=work ? [work] : []
      }
      signal.throwIfAborted()
    } catch (error) {
      this.#workConnected = false
      throw error
    }
    if (!jobs.length) return null
    if (!this.health().ready) throw Error('not_ready')
    // 发现期间直连任务可能已占用其他位。没有选中的引用仍留在应用，不会提前取得租约。
    const input=app.input.bind(app)
    const batch=[]
    const available=this.#slots-this.#active.size+1
    for(const job of jobs){
      const key=operationKey(job,job.operation_id)
      if(this.#inFlight.has(key))continue
      this.#inFlight.add(key)
      batch.push({key,job})
      if(batch.length===available)break
    }
    if(!batch.length)return null
    let outstanding=batch.length
    let claimed=0
    const settled=()=>{
      if(--outstanding) return
      if(this.#discovering===controller)this.#discovering=undefined
      if(claimed===batch.length)onClaimed?.(claimed)
    }
    // 将发现占位移交给各任务。每条独立续租、排空和提交，单条冲突不取消同批其他任务。
    this.#active.delete(controller)
    const results=await Promise.allSettled(batch.map(({key,job:{operation_id,...task}})=>{
      const current=new AbortController()
      let granted=false
      const result=this.#run(Object.freeze(task),operation_id,free,current,input,()=>{
        granted=true
        claimed++
        settled()
      }).finally(()=>{
        this.#inFlight.delete(key)
        this.#active.delete(current)
        if(!granted)settled()
      })
      this.#active.set(current,result)
      return result
    }))
    for(const result of results)if(result.status==='rejected')throw result.reason
    // 单次调用只取一条。常驻轮询只使用批次终态，任务回执由各自的应用提交确认。
    return results[0].status==='fulfilled' ? results[0].value : null
  }

  async execute(task:Task, operation:string):Promise<Receipt> {
    if (!this.health().ready) throw Error('not_ready')
    if (!uuid(operation)) throw Error('invalid_operation')
    const free = this.#slots - this.#active.size
    const frozen=Object.freeze({...task})
    const key=operationKey(frozen,operation)
    if (!free || this.#inFlight.has(key)) throw Error('busy')
    this.#inFlight.add(key)
    const controller = new AbortController()
    const result = this.#run(frozen,operation,free,controller)
    this.#active.set(controller,result)
    try {
      return await result
    } finally {
      this.#inFlight.delete(key)
      this.#active.delete(controller)
    }
  }

  async #run(task:Task, operation:string, free:number, controller:AbortController,
    readInput?:WorkPort['input'], onGranted?:()=>void):Promise<Receipt> {
    const app = this.#app
    const signal = AbortSignal.any([controller.signal,this.#host.quarantineSignal])
    const previous = await cancellable(signal,()=>app.status(task,signal))
    signal.throwIfAborted()
    if (previous.status !== 'pending' || previous.operation_id !== null) return confirmed(previous,operation)

    const start = performance.now()
    if (!this.health().ready) throw Error('not_ready')
    // 发现期间其他工作可能已经进出，重新计入为本次请求保留的执行位。
    if (readInput) free = this.#slots-this.#active.size+1
    let lease = await app.claim(task,this.#owner,free,signal,this.#engine.requiresModel)
    // 同时检查墙钟与单调时钟。保守扣除请求往返时间，禁止慢回包延长可写窗口。
    const end = (grant:Lease) => Math.min(Date.parse(grant.expires_at),Date.parse(grant.deadline))
    let cutoff = start + (end(lease)-Date.now())
    const remaining = () => Math.min(cutoff-performance.now(),end(lease)-Date.now())
    let expiry:ReturnType<typeof setTimeout>
    let renewal:ReturnType<typeof setTimeout>
    let renewing:Promise<void>|undefined
    let finishing = false
    let submitting = false
    let failure:ReleaseFailure|undefined
    const loseLease = () => controller.abort(Error('lease_lost'))
    const check = () => {
      if (this.#host.quarantined) throw Error('quarantined')
      if (!(remaining() > 0)) loseLease()
      signal.throwIfAborted()
    }
    const arm = () => {
      check()
      clearTimeout(expiry)
      expiry = setTimeout(loseLease,Math.min(remaining(),2147483647))
      if (!finishing && Date.parse(lease.expires_at) < Date.parse(lease.deadline)) {
        renewal = setTimeout(() => { renewing = renew() },Math.min(remaining()/3,2147483647))
      }
    }
    const renew = async () => {
      try {
        check()
        const sent = performance.now()
        const next = await cancellable(signal,()=>app.renew(lease,signal))
        check()
        if (end(next) <= end(lease)) throw Error('lease_not_extended')
        cutoff = sent + (end(next)-Date.now())
        lease = next
        arm()
      } catch {
        loseLease()
      }
    }
    try {
      arm()
      // 领取回执不依赖排队长度。等待时继续续租，不占用工作区，也不提前保留输入。
      onGranted?.()
      let modelAnswer:string|undefined
      const execute=async(engine:EnginePort)=>{
        check()
        const prompt = readInput ? await cancellable(signal,()=>readInput(lease,signal)) : undefined
        check()
        // 引擎只能消费本次运行的原始输入。应用验证租约并独占预算、模型选择与使用回执。
        let requested=false
        const complete=async(cancel:AbortSignal)=>{
          if(requested) throw Error('already_called')
          requested=true
          if(!prompt || !app.complete || finishing) throw Error('missing_capabilities')
          const current=AbortSignal.any([signal,cancel])
          if(this.#slots>modelBurst){
            if(this.#launched===modelBurst){
              this.#launched=0
              this.#turn=this.#turn.then(()=>new Promise<void>(resume=>setImmediate(resume)))
            }
            this.#launched++
            await cancellable(current,()=>this.#turn)
            check()
          }
          modelAnswer=await cancellable(current,()=>app.complete!(lease,prompt,current))
          return modelAnswer
        }
        return dispatch(signal,this.#host,engine,this.#version,lease.attempt_id,prompt,
          reason => { failure = reason },complete,lease.project_id)
      }
      const candidate = this.#engine.schedule
        ? await this.#engine.schedule(signal,lease.attempt_id,lease.project_id,async engine=>{
            try{return await execute(engine)}
            catch(error){
              // 选中进程的探针或工作区回收触发隔离时，全池同步停领并清理。
              if(this.#host.quarantined && !(error instanceof EngineIsolationError))
                throw new EngineIsolationError('engine_changed')
              throw error
            }
          })
        : await execute(this.#engine)
      finishing = true
      clearTimeout(renewal!)
      await renewing
      check()
      submitting = true
      let receipt:Receipt
      try {
        // 写入已经发出后，宿主隔离不能撤销应用可能已完成的提交。失联仍查原操作。
        receipt = await app.submit(lease,operation,candidate.summary,controller.signal,modelAnswer===candidate.summary)
      } catch (error) {
        if (error instanceof SubmissionRejected) {
          submitting = false
          failure = 'invalid_output'
          throw error
        }
        // 写请求未确认时只按原任务查证，不能重发或主动归还成待办。
        receipt = await app.status(task)
      }
      // 当前轮已持久化，后续输入由应用重新授权领取。回执失联只查原尝试。
      if (readInput && receipt.status==='pending' && receipt.operation_id===null &&
          receipt.continued?.attempt_id===lease.attempt_id && receipt.continued.operation_id===operation) {
        return receipt
      }
      return confirmed(receipt,operation)
    } finally {
      finishing = true
      clearTimeout(renewal!)
      clearTimeout(expiry!)
      if (!submitting) {
        await renewing
        clearTimeout(expiry!)
        // 旧直连、停机和租约失效只归还。重试安排或终态由应用判定，不传错误正文。
        const report = readInput && !controller.signal.aborted && remaining()>0 && failure
        const release = report ? app.release(lease,report) : app.release(lease)
        await release.catch(() => { /* 失联时由应用按原租约回收 */ })
      }
    }
  }
}
