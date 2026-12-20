import config from '../../../apps/service/application.json' with {type:'json'}
import {uuid} from './application.ts'

// 仅交付固定规划策略。用户原文、授权证据和计费参数由应用保管。
export const questionPlanInstructions=config.planningInstructions ||
  '请按可用时间、学习目标、已完成记录和题源安排练习与复习。只使用提供的知识点，避免重复出题。repair_mode 为 quantity_only 时仅调整 question_count。'

export type Proposal = Readonly<{operation_id:string,input_digest:string}>
export interface ProposalPort {
  connectProposal(signal:AbortSignal):Promise<void>
  proposalWindow(signal:AbortSignal):Promise<unknown>
  runProposal(action:Proposal,signal:AbortSignal):Promise<unknown>
  proposalStatus(action:Proposal,signal:AbortSignal):Promise<unknown>
  recoverProposal?(action:Proposal,signal:AbortSignal):Promise<unknown>
}

function exact(value:unknown,keys:string[]):value is Record<string,unknown>{
  return !!value && typeof value==='object' && !Array.isArray(value) &&
    Object.keys(value).length===keys.length && keys.every(key=>Object.hasOwn(value,key))
}

export function proposalPayload(value:unknown):Proposal {
  if(!exact(value,['operation_id','input_digest']))throw Error('invalid_proposal_payload')
  const {operation_id,input_digest}=value
  if(!uuid(operation_id) || typeof input_digest!=='string' || !/^[0-9a-f]{64}$/.test(input_digest))
    throw Error('invalid_proposal_payload')
  return Object.freeze({operation_id,input_digest})
}

function verifiedState(receipt:unknown,action:Proposal){
  if(!exact(receipt,['operation_id','state']) || receipt.operation_id!==action.operation_id ||
    (receipt.state!=='pending' && receipt.state!=='committed' && receipt.state!=='obsolete'))
    throw Error('invalid_proposal_receipt')
  return receipt.state
}

// 每个串行轮询器最多保留一个未确认的操作号和摘要。只有应用能决定截止、准入与结算。
export function proposalRunner(app:ProposalPort){
  let pending:Proposal|undefined
  return async (signal:AbortSignal)=>{
    signal.throwIfAborted()
    let receipt:unknown
    if(pending){
      receipt=await app.proposalStatus(pending,signal)
      signal.throwIfAborted()
      // 只允许补交原操作的授权。未协商、回执丢失或格式不符时继续查证。
      if(verifiedState(receipt,pending)==='pending' && app.recoverProposal){
        receipt=await app.recoverProposal(pending,signal)
      }
    }else{
      const window=await app.proposalWindow(signal)
      signal.throwIfAborted()
      if(!exact(window,['work']))throw Error('invalid_proposal_window')
      if(window.work===null)return 'idle'
      pending=proposalPayload(window.work)
      try{
        receipt=await app.runProposal(pending,signal)
      }catch{
        // 即使查证也断线，下一轮仍只查原意图，不能再次触发模型。
        signal.throwIfAborted()
        receipt=await app.proposalStatus(pending,signal)
      }
    }
    signal.throwIfAborted()
    const state=verifiedState(receipt,pending)
    if(state!=='pending')pending=undefined
    return state
  }
}
