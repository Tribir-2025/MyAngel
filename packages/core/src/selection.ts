import {uuid} from './application.ts'

export type Selection = Readonly<{operation_id:string} & (
  {selected:readonly number[],ends?:never,order?:never} |
  {ends:readonly number[],selected?:never,order?:never} |
  {order:readonly number[],selected?:never,ends?:never}
)>
export interface SelectionPort {
  connectSelection(signal:AbortSignal):Promise<void>
  selectionWindow(signal:AbortSignal):Promise<unknown>
  proposeSelection(action:Selection,signal:AbortSignal):Promise<unknown>
  selectionStatus(action:Selection,signal:AbortSignal):Promise<unknown>
}

const maxWeights=50000
const maxCandidates=9000
const maxSelected=50

function exact(value:unknown,keys:string[]):value is Record<string,unknown>{
  return !!value && typeof value==='object' && !Array.isArray(value) &&
    Object.keys(value).length===keys.length && keys.every(key=>Object.hasOwn(value,key))
}

function natural(value:unknown):value is number{
  return typeof value==='number' && Number.isSafeInteger(value) && value>=0
}

// 传输层也只接收同号索引。重新构造字段，避免把候选或其他对象属性带回应用。
export function selectionPayload(value:unknown):Selection {
  if(exact(value,['operation_id','order']) && uuid(value.operation_id) && Array.isArray(value.order)){
    const order=[...value.order]
    if(!order.length || order.length>maxCandidates || new Set(order).size!==order.length ||
        !order.every(n=>natural(n) && n<order.length))throw Error('invalid_selection_payload')
    return Object.freeze({operation_id:value.operation_id,order:Object.freeze(order)})
  }
  if(exact(value,['operation_id','ends']) && uuid(value.operation_id) && Array.isArray(value.ends)){
    const ends=[...value.ends]
    if(!ends.length || ends.length>maxWeights ||
        !ends.every((n,i)=>natural(n) && n>(i?ends[i-1]:0) && n<=maxWeights))
      throw Error('invalid_selection_payload')
    return Object.freeze({operation_id:value.operation_id,ends:Object.freeze(ends)})
  }
  if(!exact(value,['operation_id','selected']) || !uuid(value.operation_id) ||
    !Array.isArray(value.selected) || !value.selected.length || value.selected.length>maxSelected)
    throw Error('invalid_selection_payload')
  const selected=[...value.selected]
  if(!selected.every(index=>natural(index) && index<maxCandidates) || new Set(selected).size!==selected.length)
    throw Error('invalid_selection_payload')
  return Object.freeze({operation_id:value.operation_id,selected:Object.freeze(selected)})
}

export function selectCandidates(window:unknown):Selection|null {
  if(!exact(window,['work']))throw Error('invalid_selection_window')
  const {work}=window
  if(work===null)return null
  if(exact(work,['operation_id','slots'])){
    const {operation_id,slots}=work
    if(!uuid(operation_id) || !Array.isArray(slots) || !slots.length || slots.length>maxCandidates)
      throw Error('invalid_selection_window')
    // 每组只占用原组的位置。优先级序号越小越靠前，相同序号保持原来的相对顺序。
    const groups=new Map<number,number[]>()
    for(const [index,item] of slots.entries()){
      if(!exact(item,['group','rank']) || !natural(item.group) || !natural(item.rank))
        throw Error('invalid_selection_candidate')
      const indices=groups.get(item.group)??[]
      indices.push(index)
      groups.set(item.group,indices)
    }
    const order:number[]=[]
    for(const positions of groups.values()){
      const ranked=[...positions].sort((a,b)=>slots[a].rank-slots[b].rank || a-b)
      positions.forEach((position,i)=>{order[position]=ranked[i]})
    }
    return selectionPayload({operation_id,order})
  }
  if(exact(work,['operation_id','weights','capacity'])){
    const {operation_id,weights,capacity}=work
    if(!uuid(operation_id) || !natural(capacity) || !capacity || !Array.isArray(weights) ||
        !weights.length || weights.length>maxWeights)throw Error('invalid_selection_window')
    // 保持授权顺序，整项纳入，首次达到容量就封批。只回传每批的右开边界。
    let remaining=capacity
    const ends:number[]=[]
    for(const [i,weight] of weights.entries()){
      if(!natural(weight) || !weight)throw Error('invalid_selection_window')
      remaining-=weight
      if(remaining<=0 || i===weights.length-1){
        ends.push(i+1)
        remaining=capacity
      }
    }
    return selectionPayload({operation_id,ends})
  }
  if(!exact(work,['operation_id','limit','candidates']) || !uuid(work.operation_id) ||
    !natural(work.limit) || work.limit<1 || work.limit>maxSelected || !Array.isArray(work.candidates) ||
    work.candidates.length<work.limit || work.candidates.length>maxCandidates)throw Error('invalid_selection_window')

  const rows:{index:number,priority:number,available_at:number}[]=[]
  for(const item of work.candidates){
    if(!exact(item,['priority','available_at']) || !natural(item.priority) || !natural(item.available_at))
      throw Error('invalid_selection_candidate')
    rows.push({index:rows.length,priority:item.priority,available_at:item.available_at})
  }
  // 应用已决定哪些候选可参与。这里只比较原始整数，完全相同时保留原序。
  rows.sort((a,b)=>b.priority-a.priority || a.available_at-b.available_at || a.index-b.index)
  return selectionPayload({operation_id:work.operation_id,selected:rows.slice(0,work.limit).map(row=>row.index)})
}

export async function runSelectionOnce(app:SelectionPort,signal:AbortSignal,limit=1){
  signal.throwIfAborted()
  if(!Number.isSafeInteger(limit) || limit<1 || limit>16)throw Error('invalid_selection_limit')
  const seen=new Set<string>()
  let last='idle'
  for(let count=0;count<limit;count++){
    const window=await app.selectionWindow(signal)
    signal.throwIfAborted()
    const action=selectCandidates(window)
    if(!action || seen.has(action.operation_id.toLowerCase()))break
    seen.add(action.operation_id.toLowerCase())
    let receipt:unknown
    try{
      receipt=await app.proposeSelection(action,signal)
    }catch{
      // 提交可能已经成功。只按原操作和原索引查证，待定时下一轮重新取窗口。
      signal.throwIfAborted()
      receipt=await app.selectionStatus(action,signal)
    }
    signal.throwIfAborted()
    if(!exact(receipt,['operation_id','state']) || receipt.operation_id!==action.operation_id ||
      (receipt.state!=='pending' && receipt.state!=='committed' && receipt.state!=='obsolete'))
      throw Error('invalid_selection_receipt')
    last=receipt.state
    if(last==='pending')break
  }
  return last
}
