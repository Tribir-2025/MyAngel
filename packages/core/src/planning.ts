import {uuid} from './application.ts'

export type Intent=Readonly<{item_id:string,operation_id:string,planned_ms?:number}>
export interface PlanningPort{
  connectPlanning(signal:AbortSignal):Promise<void>
  window(signal:AbortSignal):Promise<unknown>
  propose(action:Intent,signal:AbortSignal):Promise<unknown>
  planStatus(action:Intent,signal:AbortSignal):Promise<unknown>
}

function timestamp(v:unknown):v is number{
  return typeof v==='number' && Number.isSafeInteger(v) && v>=0
}

function record(value:unknown,keys:string[]):value is Record<string,unknown>{
  return !!value && typeof value==='object' && !Array.isArray(value) &&
    Object.keys(value).length===keys.length && keys.every(key=>Object.hasOwn(value,key))
}

function finite(value:unknown):value is number {
  return typeof value==='number' && Number.isFinite(value)
}

// 只接受两种声明式策略，不执行应用下发的代码。单位和边界由授权应用明确提供。
function plannedAt(rule:unknown){
  if(record(rule,['kind','base_ms','value','cutoffs','delays_ms']) && rule.kind==='thresholds'){
    const {base_ms,value,cutoffs,delays_ms}=rule
    if(!timestamp(base_ms) || !finite(value) || !Array.isArray(cutoffs) || cutoffs.length>16 ||
      !Array.isArray(delays_ms) || delays_ms.length!==cutoffs.length+1 || !delays_ms.every(timestamp) ||
      !cutoffs.every((n,i)=>finite(n) && (!i || n>cutoffs[i-1]))) throw Error('invalid_plan_thresholds')
    const index=cutoffs.findIndex(limit=>value<limit)
    const result=base_ms+delays_ms[index<0?cutoffs.length:index]
    if(timestamp(result)) return result
  }
  if(record(rule,['kind','base_ms','value','retention','unit_ms','minimum_value','minimum_ms','maximum_ms']) &&
    rule.kind==='retention'){
    const {base_ms,value,retention,unit_ms,minimum_value,minimum_ms,maximum_ms}=rule
    if(!timestamp(base_ms) || !finite(value) || value<=0 || !finite(retention) || retention<=0 ||
      retention>=1 || !timestamp(unit_ms) || unit_ms===0 || !finite(minimum_value) || minimum_value<=0 ||
      !timestamp(minimum_ms) || (maximum_ms!==null && (!timestamp(maximum_ms) || maximum_ms<minimum_ms)))
      throw Error('invalid_plan_retention')
    const estimate=-Math.max(minimum_value,value)*Math.log(retention)*unit_ms
    const result=base_ms+Math.floor(Math.min(maximum_ms??Infinity,Math.max(minimum_ms,estimate)))
    if(timestamp(result)) return result
  }
  throw Error('invalid_plan_policy')
}

// 只消费应用授权的短窗口。忽略本机时钟，避免时钟偏差提前触发。
function eligible(window:unknown):Intent[]{
  if(!record(window,['now_ms','items']) || !timestamp(window.now_ms) ||
    !Array.isArray(window.items) || window.items.length>32) throw Error('invalid_plan_window')
  const ids=new Set<string>(), operations=new Set<string>()
  const ready:(Intent & {due_ms:number,priority:number})[]=[]
  for(const entry of window.items){
    const keys=['item_id','operation_id','priority','due_ms']
    if(!record(entry,keys) && !record(entry,[...keys,'timing'])) throw Error('invalid_plan_item')
    const timing=Object.hasOwn(entry,'timing')?{planned_ms:plannedAt(entry.timing)}:{}
    const {item_id,operation_id,priority,due_ms}=entry
    if(!uuid(item_id) || !uuid(operation_id) || ids.has(item_id.toLowerCase()) ||
      operations.has(operation_id.toLowerCase()) || !timestamp(due_ms) || typeof priority!=='number' ||
      !Number.isFinite(priority) || priority<0 || priority>1) throw Error('invalid_plan_item')
    ids.add(item_id.toLowerCase())
    operations.add(operation_id.toLowerCase())
    if(due_ms>window.now_ms) continue
    ready.push({item_id,operation_id,due_ms,priority,...timing})
  }
  return ready.sort((a,b)=>b.priority-a.priority || a.due_ms-b.due_ms ||
    (a.item_id<b.item_id?-1:a.item_id>b.item_id?1:0))
    .map(({item_id,operation_id,planned_ms})=>
      Object.freeze({item_id,operation_id,...(planned_ms!==undefined && {planned_ms})}))
}

export function selectDue(window:unknown):Intent|null{
  return eligible(window)[0]??null
}

export async function runPlanningOnce(app:PlanningPort,signal:AbortSignal,limit=1){
  signal.throwIfAborted()
  if(!Number.isSafeInteger(limit) || limit<1 || limit>16) throw Error('invalid_plan_limit')
  const actions=eligible(await app.window(signal)).slice(0,limit)
  signal.throwIfAborted()
  let state='idle'
  for(const action of actions){
    signal.throwIfAborted()
    const next=await submit(app,action,signal)
    if(state!=='pending') state=next
  }
  return state
}

async function submit(app:PlanningPort,action:Intent,signal:AbortSignal){
  let response:unknown
  try{
    response=await app.propose(action,signal)
  }catch{
    // 应用可能已受理。只查同号回执，禁止换号重试或推断已经交付。
    signal.throwIfAborted()
    response=await app.planStatus(action,signal)
  }
  signal.throwIfAborted()
  if(!record(response,[...Object.keys(action),'state']) || response.item_id!==action.item_id ||
    response.planned_ms!==action.planned_ms ||
    response.operation_id!==action.operation_id ||
    typeof response.state!=='string' || !['accepted','pending','stale'].includes(response.state)){
    throw Error('invalid_plan_receipt')
  }
  return response.state
}
