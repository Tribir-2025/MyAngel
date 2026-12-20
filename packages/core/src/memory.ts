import {hasInternalBlock} from './dispatcher.ts'

export type MemoryWork = Readonly<{
  user_id:string
  project_id:string
  operation_id:string
  expected_revision:number
  after_seq:number
  through_seq:number
}>

export type MemoryEvent = {seq:number,text:string}
export type Candidate = {kind:'preference'|'experience',text:string,sources:number[]}
export type MemoryReceipt = {state:'pending'|'committed'|'obsolete',revision:number}

export interface MemoryPort {
  connectMemory(signal:AbortSignal):Promise<void>
  claimMemory(signal:AbortSignal):Promise<MemoryWork|null>
  memoryStatus(work:MemoryWork,signal:AbortSignal):Promise<MemoryReceipt>
  readMemory(work:MemoryWork,signal:AbortSignal):Promise<MemoryEvent[]>
  submitMemory(work:MemoryWork,candidates:Candidate[],signal:AbortSignal):Promise<MemoryReceipt>
}

// 只识别用户允许的明确偏好。操作和问候必须整句匹配，避免误删带具体内容的指令。
const preference = /^(请记住|记住|我喜欢|我希望|我偏好|我更喜欢|我习惯|我不喜欢)/u
const control = /^(?:你好|您好|在吗|谢谢|多谢|收到|明白了?|知道了|好[的吧啊]?|嗯+|可以|是的?|不用了|再见|请?继续|继续吧|下一[题关页]|上一[题关页]|开始|结束|停止|取消|重试|再来一次|ok(?:ay)?|hello|hi|thanks?|thankyou|yes|no|continue)$/iu

// AutoDream 仅按本次工作单内的原文合并。冲突偏好各留来源，重复经验仅交应用审核。
function consolidate(events:MemoryEvent[]) {
  const groups = new Map<string,number[]>()
  for (const {seq,text} of events) {
    const sources = groups.get(text)
    if (sources) sources.push(seq)
    else groups.set(text,[seq])
  }
  const candidates = new Map<string,Candidate>()
  for (const [text,sources] of groups) {
    if (hasInternalBlock(text)) continue
    const visible = text.trimStart()
    const prefix = preference.exec(visible)?.[0]
    if (!prefix && sources.length < 2) continue
    const body = visible.slice(prefix?.length ?? 0).replace(/[\s\p{P}]/gu,'')
    if (!body) continue
    if (!prefix && (control.test(body) || !/\p{L}/u.test(body) || /^.$/u.test(body))) continue
    // 只有重复经验按空白去重，保留证据最多的一份原文。明确偏好中的空格可能有实际含义。
    const key = prefix ? text : text.trim().replace(/\s+/gu,' ')
    if ((candidates.get(key)?.sources.length ?? 0) >= sources.length) continue
    candidates.set(key,{kind:prefix ? 'preference' : 'experience',text,sources})
  }
  return [...candidates.values()]
}

export async function runMemoryOnce(app:MemoryPort,signal:AbortSignal) {
  signal.throwIfAborted()
  const work = await app.claimMemory(signal)
  if (!work) return 'idle'
  signal.throwIfAborted()
  const previous = await app.memoryStatus(work,signal)
  if (previous.state !== 'pending') return previous.state

  signal.throwIfAborted()
  const events = await app.readMemory(work,signal)
  signal.throwIfAborted()
  try {
    return (await app.submitMemory(work,consolidate(events),signal)).state
  } catch {
    // 回执失联仅核查原操作。再次认领和进度均由应用控制。
    signal.throwIfAborted()
    return (await app.memoryStatus(work,signal)).state
  }
}
