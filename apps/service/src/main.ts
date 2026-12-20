import {createServer} from 'node:http'
import {setTimeout as delay} from 'node:timers/promises'
import {once} from 'node:events'
import {pathToFileURL} from 'node:url'
import {Worker} from '../../../packages/core/src/worker.ts'
import {startEnginePool} from '../../../packages/core/src/engine-pool.ts'
import {runPlanningOnce,type PlanningPort} from '../../../packages/core/src/planning.ts'
import {proposalRunner,type ProposalPort} from '../../../packages/core/src/proposal.ts'
import {runSelectionOnce,type SelectionPort} from '../../../packages/core/src/selection.ts'
import {EngineIsolationError,verifyEngine,type EnginePort} from '../../../packages/core/src/dispatcher.ts'
import {NodeHost} from '../../../packages/host-node/src/workspace.ts'
import {openCode,linuxOpenCode} from '../../../packages/engine-opencode/src/engine.ts'
import type {ApplicationPort,WorkPort} from '../../../packages/core/src/application.ts'
import {runMemoryOnce,type MemoryPort} from '../../../packages/core/src/memory.ts'
import {ExecutionConnection} from '../../../packages/application/src/connection.ts'
import config from '../application.json' with {type:'json'}

function pollWindows(interval:number, connect:(signal:AbortSignal)=>Promise<void>,
  run:(signal:AbortSignal)=>Promise<string>) {
  const controller=new AbortController()
  const {signal}=controller
  let last='starting'
  async function poll(){
    let connected=false
    while(!signal.aborted){
      try{
        if(!connected) await connect(signal)
        connected=true
        last='running'
        last=await run(signal)
      }catch{
        connected=false
        last='failed'
      }
      await delay(interval,undefined,{signal}).catch(()=>{ /* 排空取消等待 */ })
    }
  }
  const running=poll()
  return {
    health:()=>signal.aborted?'draining':last,
    stop(){controller.abort();return running}
  }
}

function pollMemory(app:MemoryPort,interval:number) {
  const controller = new AbortController()
  const {signal} = controller
  let last = 'starting'
  async function poll() {
    let negotiated = false
    while (!signal.aborted) {
      try {
        if (!negotiated) await app.connectMemory(signal)
        negotiated = true
        for (let count=0; count<16 && !signal.aborted; count++) {
          last = await runMemoryOnce(app,signal)
          if (last !== 'committed') break
        }
      } catch {
        negotiated = false
        last = 'failed'
      }
      await delay(interval,undefined,{signal}).catch(() => { /* 排空取消等待 */ })
    }
  }
  const running = poll()
  return {
    health:() => signal.aborted ? 'draining' : last,
    stop() {
      controller.abort()
      return running
    }
  }
}

function pollWork(worker:Worker, interval:number) {
  const controller = new AbortController()
  const {signal} = controller
  let last = 'starting'
  function discover(remaining:number) {
    if (remaining<1 || signal.aborted) return
    const {ready,active,slots}=worker.health()
    if (!ready || active>=slots) return
    void worker.pollOnce(count=>discover(remaining-count),remaining).then(
      receipt => { last = receipt?.status ?? 'idle' },
      () => { last = 'failed' }
    )
  }
  async function poll() {
    while (!signal.aborted) {
      const {ready,version,active,slots} = worker.health()
      if (!ready && version) return // 已经运行过的宿主被隔离，不得自行恢复。
      if (!ready) {
        try { await worker.start(signal) } catch { last = 'failed' }
      }
      // 一轮最多领取开始时的空位数，空队列、冲突或认领失败均等下一轮。
      discover(slots-active)
      await delay(interval,undefined,{signal}).catch(() => { /* 排空取消等待 */ })
    }
  }
  const running = poll()
  return {
    health:()=>signal.aborted ? 'draining' : worker.health().active ? 'running' : last,
    stop() { controller.abort(); return running }
  }
}

// 记忆整理独立运行。生产入口固定使用审批门，测试引擎同样经过完整核验。
export async function startService(port = 8790, application?:ApplicationPort & MemoryPort & Partial<WorkPort & PlanningPort & SelectionPort & ProposalPort>,
  pollMs = config.memoryPollMs, source:EnginePort | ((signal:AbortSignal)=>Promise<EnginePort>) = openCode, workPollMs = config.workPollMs, slots = config.workSlots,
  planningPollMs = 0, selectionPollMs = 0, proposalPollMs = 0) {
  if (![planningPollMs,selectionPollMs,proposalPollMs].every(n=>Number.isSafeInteger(n) && n>=0 && n<=2147483647))
    throw Error('invalid_poll_interval')
  if (proposalPollMs && application && (!application.connectProposal || !application.proposalWindow ||
    !application.runProposal || !application.proposalStatus)) throw Error('missing_capabilities')
  if (selectionPollMs && application && (!application.connectSelection || !application.selectionWindow ||
    !application.proposeSelection || !application.selectionStatus)) throw Error('missing_capabilities')
  if (planningPollMs && application && (!application.connectPlanning || !application.window ||
    !application.propose || !application.planStatus)) throw Error('missing_capabilities')
  if (![pollMs,workPollMs].every(n=>Number.isSafeInteger(n) && n>=1 && n<=2147483647)) throw Error('invalid_poll_interval')
  if (!Number.isSafeInteger(slots) || slots<1) throw Error('invalid_slots')
  const host = new NodeHost()
  const boot = new AbortController()
  let engine:EnginePort | undefined
  let worker:Worker | undefined
  let work:ReturnType<typeof pollWork> | undefined
  let approved = false
  async function startWork(){
    if(!application)return
    try {
      engine=typeof source==='function' ? await source(boot.signal) : source
      worker=new Worker(application,host,engine,slots)
      boot.signal.throwIfAborted()
      await verifyEngine(engine,boot.signal)
      boot.signal.throwIfAborted()
      approved=true
      work=pollWork(worker,workPollMs)
    } catch(error) {
      // 引擎未通过核验时只停领执行任务，记忆和其他独立轮询继续工作。
      await engine?.close?.()
      if(error instanceof EngineIsolationError)throw error
    }
  }

  const server = createServer((request,response) => {
    if (request.method !== 'GET' || (request.url !== '/health' && request.url !== '/ready')) {
      response.writeHead(404).end()
      return
    }
    const health = worker?.health() ?? {ready:false,draining:false,version:'',active:0,slots:0}
    const ready = worker?.pollingReady ?? false
    const status = request.url === '/ready' && !ready ? 503 : 200
    response.writeHead(status,{'Content-Type':'application/json','Cache-Control':'no-store'})
    const reason = !application ? 'application_missing' : !approved || host.quarantined ? 'engine_unverified'
      : !health.version ? 'application_unconfirmed' : !ready ? 'work_unconfirmed' : ''
    response.end(JSON.stringify({...health,ready,reason,engine:engine?.stats?.(),
      proposal:proposal?.health() ?? 'disabled',
      planning:planning?.health() ?? 'disabled',selection:selection?.health() ?? 'disabled',
      work:work?.health() ?? 'disabled',memory:memory?.health() ?? 'disabled',workspaces:host.metrics()}))
  })
  try {
    server.listen(port,'127.0.0.1')
    await once(server,'listening')
  } catch(error) {
    if (application && typeof source!=='function') await source.close?.()
    throw error
  }
  const address = server.address()
  if (!address || typeof address === 'string') throw Error('missing_address')
  const planning = application && planningPollMs ? pollWindows(planningPollMs,
    signal=>application.connectPlanning!(signal),signal=>runPlanningOnce(application as PlanningPort,signal,16)) : undefined
  const selection = application && selectionPollMs ? pollWindows(selectionPollMs,
    signal=>application.connectSelection!(signal),signal=>runSelectionOnce(application as SelectionPort,signal,16)) : undefined
  const proposal = application && proposalPollMs ? pollWindows(proposalPollMs,
    signal=>application.connectProposal!(signal),proposalRunner(application as ProposalPort)) : undefined
  const memory = application && pollMemory(application,pollMs)
  const startup = startWork()
  void startup.catch(()=>host.quarantine())
  return {
    origin:'http://127.0.0.1:'+address.port,
    async close() {
      try {
        boot.abort()
        await Promise.all([planning?.stop(),selection?.stop(),proposal?.stop(),memory?.stop(),work?.stop(),
          startup.then(()=>approved ? worker?.drain() : undefined)])
      } finally {
        await new Promise<void>((resolve,reject) =>
          server.close(error => error ? reject(error) : resolve()))
      }
    }
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const app = config.origin
    ? new ExecutionConnection(config.origin,process.env.EXECUTION_SERVICE_KEY?.trim() ?? '')
    : undefined
  const create = ()=>linuxOpenCode(config.linuxExecutable,config.releaseImage)
  const processes=config.workProcesses
  const source=config.linuxExecutable && config.releaseImage
    ? (signal:AbortSignal)=>startEnginePool(processes,config.workSlots,create,config.activePerProcess,signal)
    : openCode
  const service = await startService(8790,app,config.memoryPollMs,source,config.workPollMs,config.workSlots*processes,
    config.planningPollMs,config.selectionPollMs,config.proposalPollMs)
  const stop = () => {
    process.off('SIGINT',stop)
    process.off('SIGTERM',stop)
    void service.close()
  }
  process.once('SIGINT',stop)
  process.once('SIGTERM',stop)
}
