import {uuid,SubmissionRejected} from '../../core/src/application.ts'
import {Buffer} from 'node:buffer'
import {addAbortListener} from 'node:events'
import {createHash} from 'node:crypto'
import type {PlanningPort,Intent} from '../../core/src/planning.ts'
import {proposalPayload,questionPlanInstructions,type Proposal,type ProposalPort} from '../../core/src/proposal.ts'
import {selectionPayload,type Selection,type SelectionPort} from '../../core/src/selection.ts'
import type {ApplicationPort, WorkPort, Work, Lease, Task, Receipt, ReleaseFailure} from '../../core/src/application.ts'
import type {MemoryWork, MemoryReceipt, MemoryPort, Candidate} from '../../core/src/memory.ts'

function natural(value:unknown):value is number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0
}

function memoryWork(value:unknown):MemoryWork|null {
  if (value === null) return null
  if (!value || typeof value !== 'object') throw Error('invalid_memory_work')
  const {user_id,project_id,operation_id,expected_revision,after_seq,through_seq} = value as Partial<MemoryWork>
  if (!uuid(user_id) || !uuid(project_id) || !uuid(operation_id) ||
      !natural(expected_revision) || !natural(after_seq) || !natural(through_seq) ||
      through_seq <= after_seq || through_seq-after_seq > 32) throw Error('invalid_memory_work')
  return Object.freeze({user_id,project_id,operation_id,expected_revision,after_seq,through_seq})
}

function memoryReceipt({state,revision}:Record<string,unknown>,work:MemoryWork):MemoryReceipt {
  if (!natural(revision) || !(state === 'pending' || state === 'committed' || state === 'obsolete') ||
      (state === 'pending' && revision !== work.expected_revision) ||
      (state === 'committed' && revision < work.expected_revision)) throw Error('invalid_memory_receipt')
  return {state,revision}
}

const windowSize=16
const required = ['work.claim','work.renew','work.status','work.submit','work.release']

function scope({user_id,project_id,task_id,account_generation}:Task):Task {
  if (![user_id,project_id,task_id].every(uuid) ||
    !Number.isSafeInteger(account_generation) || account_generation < 0) throw Error('invalid_task')
  return {user_id,project_id,task_id,account_generation}
}

function reference(work:unknown):Work {
  if (!work || typeof work !== 'object' || !('operation_id' in work) || !uuid(work.operation_id)) {
    throw Error('invalid_work')
  }
  return Object.freeze({...scope(work as Work),operation_id:work.operation_id})
}

function leaseOf(data:Record<string,unknown>, task:Task, owner:string):Lease {
  const {attempt_id,owner_generation,expires_at,deadline} = data
  if (!uuid(attempt_id) || typeof owner_generation !== 'number' ||
      !Number.isSafeInteger(owner_generation) || owner_generation < 0 ||
      typeof expires_at !== 'string' || typeof deadline !== 'string' ||
      ![expires_at,deadline].every(s => /T.*(Z|\+00:00)$/.test(s) && Number.isFinite(Date.parse(s))) ||
      data.owner !== owner || Object.entries(scope(task)).some(([key,value]) => data[key] !== value)) {
    throw Error('invalid_lease')
  }
  return Object.freeze({...scope(task),owner,attempt_id,owner_generation,expires_at,deadline})
}

function receiptOf(data:Record<string,unknown>, task:Task):Receipt {
  const {task_id,status,operation_id} = data
  if (task_id !== task.task_id || !(operation_id === null || uuid(operation_id)) ||
      !(status === 'pending' || status === 'running' || status === 'completed' ||
        status === 'expired' || status === 'canceled' || status === 'failed')) throw Error('invalid_receipt')
  const continued = data.continued
  if (continued !== undefined) {
    if (status!=='pending' || operation_id!==null || typeof continued!=='object' || !continued ||
        !('attempt_id' in continued) || !uuid(continued.attempt_id) ||
        !('operation_id' in continued) || !uuid(continued.operation_id)) throw Error('invalid_receipt')
    return {task_id,status,operation_id,continued:{attempt_id:continued.attempt_id,operation_id:continued.operation_id}}
  }
  return {task_id,status,operation_id}
}

// 正文按已有字段上限留足 JSON 转义空间。未声明大正文的操作只接收短回执。
function responseLimit(path:string){
  if(path==='capabilities'||path.startsWith('selection/')||path==='memory/read')return 1024*1024
  if(path==='input')return 512*1024
  if(path==='complete')return 128*1024
  if(path==='next_batch')return 8192
  if(path==='plan/window')return 64*1024
  return 4096
}

// fetch 已解压正文。按实际字节数计量，超限退出异步迭代时立即取消流。
async function boundedJson(response:Response,path:string) {
  if (!response.body) throw Error('invalid_response')
  const limit=responseLimit(path)
  const decoder=new TextDecoder('utf8',{fatal:true})
  const parts:string[]=[]
  let size=0, text=''
  for await (const chunk of response.body) {
    if (chunk.byteLength > limit-size) throw Error('application_response_limit')
    size+=chunk.byteLength
    // 同一个解码器保留跨块字符，遇到非法字节就停止读取。
    try { parts.push(decoder.decode(chunk,{stream:true})) }
    catch { throw Error('invalid_response') }
    // 单字节分块也只保留一小批碎片，避免为每个字节留一个字符串节点。
    if(parts.length===256){
      text+=parts.join('')
      parts.length=0
    }
  }
  try {
    text+=parts.join('')+decoder.decode()
    const value=JSON.parse(text)
    // 意图信封的字段和值均不含冒号。核对分隔符个数，拒绝被 JSON.parse 覆盖的重名字段。
    if(path.startsWith('proposal/') && text.split(':').length!==JSON.stringify(value).split(':').length)
      throw Error('invalid_response')
    return value
  } catch {
    throw Error('invalid_response')
  }
}

class FullSubmissionRequired extends Error {}

function legacySubmission(detail:unknown) {
  if (!Array.isArray(detail) || detail.length!==2) return false
  const has=(type:string,field:string)=>detail.some(e=>e?.type===type && Array.isArray(e.loc) &&
    e.loc.length===2 && e.loc[0]==='body' && e.loc[1]===field)
  return has('missing','summary') && has('extra_forbidden','summary_digest')
}

export class ExecutionConnection implements ApplicationPort, WorkPort, MemoryPort, PlanningPort, SelectionPort, ProposalPort {
  #base:string
  #key:string
  #send:typeof fetch

  constructor(origin:string, key:string, send:typeof fetch = fetch) {
    const url = new URL(origin)
    if (url.protocol !== 'https:' || url.username || url.password ||
        url.pathname !== '/' || url.search || url.hash) throw Error('https_origin_required')
    if (!key.trim()) throw Error('key_required')
    this.#base = url.origin+'/api/internal/execution/v1/'
    this.#key = key
    this.#send = send
  }

  async #post(path:string, body:object, signal?:AbortSignal):Promise<Record<string,unknown>> {
    const limit=path==='proposal/run' && !this.#canRecover?125000:path==='complete'?110000:10000
    signal?.throwIfAborted()
    // 高频续租和短请求结束时就释放计时器及父信号监听，不等超时或垃圾回收。
    const controller=new AbortController()
    const parent=signal && addAbortListener(signal,()=>controller.abort(signal.reason))
    const timer=setTimeout(()=>controller.abort(new DOMException('Timeout','TimeoutError')),limit).unref()
    try{
      if(path==='release')return await this.#release(body,controller.signal,performance.now()+limit)
      return await this.#request(path,body,controller.signal)
    }finally{
      clearTimeout(timer)
      parent?.[Symbol.dispose]()
    }
  }

  // 停服时立即取消全部执行，归还按一个发现窗口并发。排队也计入原请求时限。
  async #release(body:object,budget:AbortSignal,deadline:number){
    if(this.#returning<windowSize)this.#returning++
    else await new Promise<void>((resolve,reject)=>{
      const resume=()=>{
        budget.removeEventListener('abort',cancel)
        resolve()
      }
      const cancel=()=>{
        this.#pendingReturns.delete(resume)
        reject(budget.reason)
      }
      this.#pendingReturns.add(resume)
      budget.addEventListener('abort',cancel,{once:true})
    })
    try{
      budget.throwIfAborted()
      // 同批超时回调之间可能先执行出队微任务。
      if(performance.now()>=deadline)throw new DOMException('release_timeout','TimeoutError')
      return await this.#request('release',body,budget)
    }finally{
      const next=this.#returnOrder.next().value
      if(next){
        this.#pendingReturns.delete(next)
        if(!this.#pendingReturns.size)this.#returnOrder=this.#pendingReturns.values()
        next()
      }else{this.#returnOrder=this.#pendingReturns.values();this.#returning--}
    }
  }

  #returning=0
  #pendingReturns=new Set<()=>void>()
  #returnOrder=this.#pendingReturns.values()
  async #request(path:string, body:object, signal:AbortSignal):Promise<Record<string,unknown>> {
    const response = await this.#send(this.#base+path, {
      method:'POST', redirect:'error',
      headers:{'Content-Type':'application/json','X-Execution-Service-Key':this.#key},
      body:JSON.stringify(body), signal
    })
    if (!response.ok) {
      if (path==='submit' && response.status===422 && 'summary_digest' in body) {
        // 启动协商后应用可能回滚。仅“缺正文且多摘要”两项同时出现才确认旧协议。
        const rejection=await boundedJson(response,path).catch(()=>null)
        if (legacySubmission(rejection?.detail)) throw new FullSubmissionRequired()
        throw new SubmissionRejected('application_422')
      }
      await response.body?.cancel().catch(()=>{})
      if (path === 'submit' && response.status === 422) throw new SubmissionRejected('application_422')
      throw Error('application_'+response.status)
    }
    const data = await boundedJson(response,path)
    if (!data || typeof data !== 'object' || Array.isArray(data)) throw Error('invalid_response')
    return data as Record<string,unknown>
  }

  async #negotiate(required:string[], signal?:AbortSignal) {
    const {version,capabilities} = await this.#post('capabilities',{version:1,required},signal)
    if (version !== 1 || !Array.isArray(capabilities) ||
        !required.every(name => capabilities.includes(name))) throw Error('missing_capabilities')
    return capabilities as unknown[]
  }

  async connect(signal?:AbortSignal) {
    await this.#negotiate(required,signal)
  }

  async connectPlanning(signal:AbortSignal){
    await this.#negotiate(['plan.window','plan.propose','plan.status'],signal)
  }

  window(signal:AbortSignal){return this.#post('plan/window',{},signal)}
  propose(action:Intent,signal:AbortSignal){return this.#post('plan/propose',action,signal)}
  planStatus(action:Intent,signal:AbortSignal){return this.#post('plan/status',action,signal)}

  #canPartition=false
  #canSlots=false
  #retrySelectionAt=Infinity
  async connectSelection(signal:AbortSignal){
    const available=await this.#negotiate(['selection.window','selection.propose','selection.status'],signal)
    this.#canPartition=available.includes('selection.partition')
    // 常驻进程可能先于应用升级，旧窗口持续成功时也要重新协商。
    this.#canSlots=available.includes('selection.slots')
    this.#retrySelectionAt=this.#canPartition && this.#canSlots?Infinity:Date.now()+30_000
  }

  async #selection(path:string,body:object,signal:AbortSignal){
    try{
      return await this.#post('selection/'+path,body,signal)
    }catch{
      // 不向调用方传递上游错误原文或解析失败的响应片段。
      signal.throwIfAborted()
      throw Error('selection_unavailable')
    }
  }

  async selectionWindow(signal:AbortSignal){
    if(Date.now()>=this.#retrySelectionAt)await this.connectSelection(signal)
    const options={...(this.#canPartition?{partition:true}:{}),...(this.#canSlots?{slots:true}:{})}
    const data=await this.#selection('window',options,signal)
    if(data.work && typeof data.work==='object' &&
        ((!this.#canPartition && 'weights' in data.work) || (!this.#canSlots && 'slots' in data.work)))
      throw Error('missing_capabilities')
    return data
  }
  proposeSelection(action:Selection,signal:AbortSignal){return this.#selection('propose',selectionPayload(action),signal)}
  selectionStatus(action:Selection,signal:AbortSignal){return this.#selection('status',selectionPayload(action),signal)}

  #retryProposalAt=Infinity
  #canRecover=false
  get recoverProposal(){
    return this.#canRecover ? this.#recoverProposal : undefined
  }
  #recoverProposal(action:Proposal,signal:AbortSignal){
    return this.#proposal('recover',proposalPayload(action),signal)
  }

  async connectProposal(signal:AbortSignal){
    this.#canRecover=false
    try{
      const capabilities=await this.#negotiate(['proposal.window','proposal.run','proposal.status'],signal)
      if(capabilities.includes('proposal.policy')){
        const response=await this.#proposal('policy',{instructions:questionPlanInstructions},signal)
        const digest=await crypto.subtle.digest('SHA-256',new TextEncoder().encode(questionPlanInstructions))
        if(response.digest!==Buffer.from(digest).toString('hex'))throw Error('policy_mismatch')
        // 应用恢复到较早备份时，重新交付相同版本无需重启。
        this.#retryProposalAt=Date.now()+300_000
      }else{
        // 升级应用不要求同时重启常驻服务。
        this.#retryProposalAt=Date.now()+30_000
      }
      this.#canRecover=capabilities.includes('proposal.recover')
    }catch{
      signal.throwIfAborted()
      throw Error('proposal_unavailable')
    }
  }

  async #proposal(path:string,body:object,signal:AbortSignal){
    try{
      return await this.#post('proposal/'+path,body,signal)
    }catch{
      signal.throwIfAborted()
      throw Error('proposal_unavailable')
    }
  }

  async proposalWindow(signal:AbortSignal){
    if(Date.now()>=this.#retryProposalAt)await this.connectProposal(signal)
    return this.#proposal('window',{},signal)
  }
  runProposal(action:Proposal,signal:AbortSignal){return this.#proposal('run',proposalPayload(action),signal)}
  proposalStatus(action:Proposal,signal:AbortSignal){return this.#proposal('status',proposalPayload(action),signal)}

  #canSubmitDigest=false
  async connectModel(signal?:AbortSignal){
    const available=await this.#negotiate(['work.complete'],signal)
    this.#canSubmitDigest=available.includes('work.submit_digest')
  }

  async complete(lease:Lease,prompt:string,signal:AbortSignal){
    const digest=await crypto.subtle.digest('SHA-256',new TextEncoder().encode(prompt))
    signal.throwIfAborted()
    const {attempt_id,content}=await this.#post('complete',{lease,input_digest:Buffer.from(digest).toString('hex')},signal)
    if(attempt_id!==lease.attempt_id || typeof content!=='string' || !content.trim() ||
      !content.isWellFormed() || Buffer.byteLength(content)>16384 || [...content].length>8192) throw Error('invalid_model_result')
    return content
  }

  async connectMemory(signal:AbortSignal) {
    await this.#negotiate(['memory.claim','memory.read','memory.submit','memory.status'],signal)
  }

  async claimMemory(signal:AbortSignal) {
    return memoryWork((await this.#post('memory/claim',{},signal)).work)
  }

  async memoryStatus(work:MemoryWork,signal:AbortSignal) {
    return memoryReceipt(await this.#post('memory/status',{work},signal),work)
  }

  async readMemory(work:MemoryWork,signal:AbortSignal) {
    const {events} = await this.#post('memory/read',{work},signal)
    if (!Array.isArray(events) || events.length !== work.through_seq-work.after_seq) {
      throw Error('invalid_memory_range')
    }
    return events.map((event,index) => {
      const {seq,text} = event ?? {}
      if (seq !== work.after_seq+index+1 || typeof text !== 'string' || !text.trim() ||
          text.length > 4096 || !text.isWellFormed() || [...text].length > 2048) {
        throw Error('invalid_memory_event')
      }
      return {seq,text}
    })
  }

  async submitMemory(work:MemoryWork,candidates:Candidate[],signal:AbortSignal) {
    return memoryReceipt(await this.#post('memory/submit',{work,candidates},signal),work)
  }

  #canBatch=false
  #retryBatchAt=Infinity
  async connectWork(signal:AbortSignal) {
    const capabilities=await this.#negotiate(['work.next','work.input'],signal)
    this.#canBatch=capabilities.includes('work.next_batch')
    this.#retryBatchAt=this.#canBatch?Infinity:Date.now()+30_000
  }

  async next(owner:string, slots:number, signal:AbortSignal, requiresModel=false) {
    if (!uuid(owner) || !Number.isSafeInteger(slots) || slots < 1) throw Error('invalid_discovery')
    const {work} = await this.#post('next',{owner,slots,...(requiresModel && {requires_model:true})},signal)
    return work === null ? null : reference(work)
  }

  async nextBatch(owner:string, slots:number, signal:AbortSignal, requiresModel=false) {
    if(slots>1 && Date.now()>=this.#retryBatchAt)await this.connectWork(signal)
    if (!this.#canBatch || slots===1) {
      const task=await this.next(owner,slots,signal,requiresModel)
      return task ? [task] : []
    }
    if (!uuid(owner) || !Number.isSafeInteger(slots) || slots < 1) throw Error('invalid_discovery')
    const limit=Math.min(slots,windowSize)
    const {work}=await this.#post('next_batch',{owner,slots:limit,...(requiresModel && {requires_model:true})},signal)
    if (!Array.isArray(work) || work.length>limit) throw Error('invalid_work')
    const jobs=work.map(reference)
    if (new Set(jobs.map(job=>job.task_id.toLowerCase())).size!==jobs.length) throw Error('invalid_work')
    return jobs
  }

  async input(lease:Lease, signal:AbortSignal) {
    const {attempt_id,prompt} = await this.#post('input',{lease},signal)
    if (!uuid(attempt_id) || attempt_id !== lease.attempt_id || typeof prompt !== 'string' ||
        !prompt.trim() || !prompt.isWellFormed() || Buffer.byteLength(prompt)>65536) throw Error('invalid_input')
    return prompt
  }

  async status(task:Task, signal?:AbortSignal) {
    return receiptOf(await this.#post('status',scope(task),signal),task)
  }

  async claim(task:Task, owner:string, slots:number, signal:AbortSignal, requiresModel=false) {
    if (!uuid(owner) || !Number.isSafeInteger(slots) || slots < 1) throw Error('invalid_claim')
    return leaseOf(await this.#post('claim',{...scope(task),owner,slots,...(requiresModel && {requires_model:true})},signal),task,owner)
  }

  async renew(lease:Lease, signal:AbortSignal) {
    const next = leaseOf(await this.#post('renew',{lease},signal),lease,lease.owner)
    if (next.attempt_id !== lease.attempt_id || next.owner_generation !== lease.owner_generation ||
        Date.parse(next.deadline) !== Date.parse(lease.deadline)) throw Error('lease_changed')
    return next
  }

  async submit(lease:Lease, operation_id:string, summary:string, signal:AbortSignal, matchesModel=false) {
    if (!uuid(operation_id)) throw Error('invalid_operation')
    // 应用持有已结算的完整答复。只有本次候选与该答复逐字一致时才可省去重复传输。
    if (this.#canSubmitDigest && matchesModel && Buffer.byteLength(summary)>128) {
      const summary_digest=createHash('sha256').update(summary,'utf8').digest('hex')
      try {
        return receiptOf(await this.#post('submit',{lease,operation_id,summary_digest},signal),lease)
      } catch (error) {
        if (!(error instanceof FullSubmissionRequired)) throw error
        this.#canSubmitDigest=false
        signal.throwIfAborted()
      }
    }
    return receiptOf(await this.#post('submit',{lease,operation_id,summary},signal),lease)
  }

  async release(lease:Lease, failure?:ReleaseFailure) {
    if (failure !== undefined && failure !== 'engine_error' && failure !== 'invalid_output') {
      throw Error('invalid_failure')
    }
    return receiptOf(await this.#post('release',{lease,failure}),lease)
  }
}
