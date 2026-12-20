import {Buffer} from 'node:buffer'
import type {HostPort, Workspace} from '../../core/src/dispatcher.ts'

// 只接收本次执行的候选摘要，不开放文件路径，不把长输出溢写到磁盘。
export class NodeHost implements HostPort {
  #active = new Map<Workspace, () => void>()
  #allocated = 0
  #quarantine = new AbortController()
  #limits:Readonly<{maxBytes:number, maxLines:number}>

  constructor({maxBytes = 16384, maxLines = 256} = {}) {
    if (![maxBytes,maxLines].every(n => Number.isSafeInteger(n) && n > 0)) throw Error('invalid_limits')
    this.#limits = {maxBytes,maxLines}
  }

  get quarantineSignal() { return this.#quarantine.signal }
  get quarantined() { return this.quarantineSignal.aborted }
  quarantine() { this.#quarantine.abort(Error('quarantined')) }

  allocate():Workspace {
    if (this.quarantined) throw Error('quarantined')
    const {maxBytes,maxLines} = this.#limits
    let summary:string|null = ''
    const read = () => {
      if (summary === null) throw Error('workspace_closed')
      return summary
    }
    const workspace:Workspace = Object.freeze({
      write(chunk:string) {
        const prev = read()
        if (typeof chunk === 'string' && chunk.length <= maxBytes) {
          const next = prev + chunk
          if (Buffer.byteLength(next) <= maxBytes && [...next].length <= 8192 &&
              next.split(/\r\n|[\r\n\u2028\u2029]/).length <= maxLines) {
            summary = next
            return
          }
        }
        summary = null
        throw Error('output_limit')
      },
      candidate() {
        const result = read()
        if (!result.trim()) throw Error('empty_output')
        return {summary:result}
      }
    })
    this.#active.set(workspace, () => { summary = null })
    this.#allocated++
    return workspace
  }

  dispose(workspace:Workspace) {
    const close = this.#active.get(workspace)
    if (!close) return {clean:false}
    close()
    this.#active.delete(workspace)
    return {clean:true}
  }

  metrics() {
    const active = this.#active.size
    return {active, allocated:this.#allocated, disposed:this.#allocated-active, quarantined:this.quarantined}
  }
}
