export type Task = Readonly<{
  user_id:string
  project_id:string
  task_id:string
  account_generation:number
}>

export type Lease = Task & Readonly<{
  owner:string
  owner_generation:number
  attempt_id:string
  expires_at:string
  deadline:string
}>

export type Receipt = {
  task_id:string
  status:'pending'|'running'|'completed'|'canceled'|'expired'|'failed'
  operation_id:string|null
  continued?:{attempt_id:string,operation_id:string}
}

// 仅在应用明确拒绝且本次请求未写入时抛出。失联与回执冲突必须另行查证。
export class SubmissionRejected extends Error {}

export type ReleaseFailure = 'engine_error'|'invalid_output'

export interface ApplicationPort {
  connect(signal?:AbortSignal):Promise<void>
  status(task:Task, signal?:AbortSignal):Promise<Receipt>
  claim(task:Task, owner:string, slots:number, signal:AbortSignal, requiresModel?:boolean):Promise<Lease>
  renew(lease:Lease, signal:AbortSignal):Promise<Lease>
  submit(lease:Lease, operation_id:string, summary:string, signal:AbortSignal, matchesModel?:boolean):Promise<Receipt>
  release(lease:Lease, failure?:ReleaseFailure):Promise<Receipt>
}

// 常驻发现与直接执行分开协商，旧调用方仍只需原来的五项工作能力。
export type Work = Task & Readonly<{operation_id:string}>

export interface WorkPort {
  connectModel?(signal?:AbortSignal):Promise<void>
  complete?(lease:Lease, prompt:string, signal:AbortSignal):Promise<string>
  connectWork(signal:AbortSignal):Promise<void>
  next(owner:string, slots:number, signal:AbortSignal, requiresModel?:boolean):Promise<Work|null>
  nextBatch?(owner:string, slots:number, signal:AbortSignal, requiresModel?:boolean):Promise<Work[]>
  input(lease:Lease, signal:AbortSignal):Promise<string>
}

export const uuid = (value:unknown):value is string => typeof value === 'string' &&
  /^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/i.test(value)
