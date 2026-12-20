// 仅由 unit.ts 在本次独占的临时文件系统和网络内启动，外部参数和凭据不传给引擎。
import {spawn,type ChildProcessByStdio} from 'node:child_process'
import {createHash,randomBytes,randomUUID} from 'node:crypto'
import {once} from 'node:events'
import {createReadStream,createWriteStream,existsSync,readFileSync} from 'node:fs'
import {mkdir,opendir,readdir,readFile,statfs} from 'node:fs/promises'
import {createServer,type IncomingMessage} from 'node:http'
import {networkInterfaces} from 'node:os'
import {createInterface} from 'node:readline'
import {pipeline} from 'node:stream/promises'
import type {Readable,Writable} from 'node:stream'
import {uuid} from '../../core/src/application.ts'
import {cancellable,EngineIsolationError,EngineRestartError} from '../../core/src/dispatcher.ts'
import {boundedLifetime,checkNative,nativeOpenCode,type OpenCodeHost} from './native.ts'

const input=createInterface({input:process.stdin,crlfDelay:Infinity})
const lines=input[Symbol.asyncIterator]()
input.on('close',()=>process.exit(1))
const send=(status:string)=>process.stdout.write(status+'\n')
async function receive(){
  const line=await lines.next()
  if(line.done || line.value.length>400000) throw Error()
  return JSON.parse(line.value)
}
const random=()=>randomBytes(32).toString('hex')
const directory='/tmp/work'
const containerized=process.argv[2]==='--private-pid'
const program=containerized?'/engine':'/opt/engine'

async function noDatabase(){
  const count={left:2048}
  for(const root of ['/tmp','/opt','/dev/shm']) if(existsSync(root)) await scan(root,count)
}
async function scan(dir:string,count:{left:number}){
  for await(const entry of await opendir(dir)){
    if(--count.left<0 || entry.isSymbolicLink() || /\.(?:sqlite3?|db)(?:$|[-.])/i.test(entry.name)) throw new EngineIsolationError()
    if(dir==='/opt' && entry.name!=='engine') throw new EngineIsolationError()
    if(entry.isDirectory()) await scan(dir+'/'+entry.name,count)
  }
}

async function modelRequest(req:IncomingMessage,token:string,prompt:string){
  if(req.method!=='POST' || req.url!=='/v1/chat/completions' ||
    req.headers.authorization!=='Bearer '+token) throw Error()
  let size=0
  const chunks:Buffer[]=[]
  for await(const b of req){
    if((size+=b.length)>512*1024) throw Error()
    chunks.push(b)
  }
  const data=JSON.parse(Buffer.concat(chunks).toString('utf8'))
  if(data.model!=='text' || data.stream!==true || !Array.isArray(data.messages)) throw Error()
  const turns=data.messages.filter((item:{role:string})=>item.role!=='system')
  if(turns.length!==1 || turns[0].role!=='user') throw Error()
  const content=turns[0].content
  if(content!==prompt && !(Array.isArray(content) && content.length===1 &&
    content[0].type==='text' && content[0].text===prompt)) throw Error()
}

function stream(answer:string){
  const chunk=(delta:object,finish_reason:string|null)=>'data: '+JSON.stringify({
    object:'chat.completion.chunk',id:'chatcmpl_local',model:'text',created:Math.floor(Date.now()/1000),
    choices:[{index:0,delta,finish_reason}]
  })+'\n\n'
  return chunk({role:'assistant',content:answer},null)+chunk({},'stop')+'data: [DONE]\n\n'
}

function env(port:number,token:string,password:string){
  const config={model:'gateway/text',small_model:'gateway/text',snapshot:false,autoupdate:false,automations:false,
    // 每个会话只执行一次应用授权的原文。自动压缩会把长输入换成另一条模型请求。
    compaction:{auto:false},
    enabled_providers:['gateway'],permission:'deny',provider:{gateway:{npm:'@ai-sdk/openai-compatible',
      name:'Gateway',options:{baseURL:'http://127.0.0.1:'+port+'/v1',apiKey:token},
      models:{text:{name:'text',limit:{context:16000,output:2048}}}}}}
  return {PATH:'/',HOME:'/tmp/home',TMPDIR:'/tmp/temp',XDG_CONFIG_HOME:'/tmp/config',XDG_CACHE_HOME:'/tmp/cache',
    XDG_DATA_HOME:'/tmp/data',XDG_STATE_HOME:'/tmp/state',OPENCODE_DB:':memory:',OPENCODE_SERVER_PASSWORD:password,
    OPENCODE_DISABLE_PROJECT_CONFIG:'1',OPENCODE_DISABLE_AUTOUPDATE:'1',OPENCODE_DISABLE_MODELS_FETCH:'1',
    OPENCODE_DISABLE_DEFAULT_PLUGINS:'1',OPENCODE_DISABLE_CLAUDE_CODE:'1',OPENCODE_DISABLE_EXTERNAL_SKILLS:'1',
    OPENCODE_DISABLE_LSP_DOWNLOAD:'1',OPENCODE_DISABLE_SHARE:'1',DO_NOT_TRACK:'1',
    OPENCODE_CONFIG_CONTENT:JSON.stringify(config)}
}

type Location={directory:string,project?:string,users:number}
type Job={attempt:string,prompt:string,project?:string,location?:Location,session?:string,controller:AbortController,
  answer:PromiseWithResolvers<string>,called:boolean,expected?:string}

async function serve(sha256:string,shared:boolean,single?:{attempt:string,prompt:string}){
  let unsafe=false
  const token=random()
  const password=random()
  const jobs=new Map<string,Job>()
  const sessions=new Map<string,Job>()
  // 文字任务不使用文件工具。按项目分配空目录，同项目共享位置，每个尝试使用独立会话。
  const locations:Location[]=[]
  function acquire(project:string){
    let location=locations.find(item=>item.project===project)??locations.find(item=>!item.users)
    if(!location){
      location={directory:directory+'/'+locations.length,users:0}
      locations.push(location)
    }
    location.project=project
    location.users++
    return location
  }
  let warming=shared
  const api=createServer(async(req,res)=>{
    const id=req.headers['x-opencode-session-id']
    const job=shared ? (typeof id==='string' ? sessions.get(id) : undefined) : jobs.values().next().value
    try{
      if(!job || job.called)throw Error()
      job.called=true
      await modelRequest(req,token,job.prompt)
      if(!shared)await noDatabase()
      if(job.controller.signal.aborted){res.destroy();return}
      if(!warming)send(shared?'complete '+job.attempt:'complete')
      const answer=warming ? 'ready' : shared ? await job.answer.promise : (await receive()).answer
      if(job.controller.signal.aborted){res.destroy();return}
      if(typeof answer!=='string' || !answer.trim() || Buffer.byteLength(answer)>16384)throw Error()
      job.expected=answer
      res.writeHead(200,{'content-type':'text/event-stream'}).end(stream(answer))
    }catch{
      if(!shared)unsafe=true
      res.writeHead(403).end()
    }
  })
  api.listen(0,'127.0.0.1')
  await once(api,'listening')
  const address=api.address()
  if(!address || typeof address==='string') throw Error()
  const proof={approved:true,version:'2.5.1',sessionStore:'memory',isolation:'attempt',sha256}
  let processHandle:ChildProcessByStdio<Writable,Readable,Readable>|undefined
  let exited:Promise<boolean>|undefined
  let port=0
  const host:OpenCodeHost={
    async probe(){return proof},
    async prompt(){throw Error()},
    create(attempt){
      const job=jobs.get(attempt)
      return {
        bindSession(id){
          if(!job || sessions.has(id))throw new EngineIsolationError()
          job.session=id
          sessions.set(id,job)
        },
        async start(){
          if(!processHandle){
            const child=spawn(program,['serve','--stdio','--hostname','127.0.0.1','--port','0'],{
              cwd:directory,env:env(address.port,token,password),stdio:['pipe','pipe','pipe']})
            processHandle=child
            // Bun 崩溃后可能卡在报告阶段。只检查开头 8 KiB，持续排空但不保留或透传错误正文。
            let remaining=8192,tail=''
            processHandle.stderr.on('data',(chunk:Buffer)=>{
              if(!remaining) return
              const count=Math.min(remaining,chunk.length)
              const text=tail+chunk.toString('latin1',0,count)
              remaining-=count
              if(/panic ?\(main thread\):|Bun has crashed\./.test(text)){
                remaining=0
                send('crashed')
                child.kill('SIGKILL')
              }
              tail=remaining?text.slice(-32):''
            })
            exited=new Promise<boolean>(resolve=>{
              child.once('error',()=>resolve(false))
              child.once('close',code=>resolve(code===0))
            })
            child.stdin.on('error',()=>{unsafe=true})
            const output=createInterface({input:child.stdout})
            const first=await output[Symbol.asyncIterator]().next()
            output.close()
            child.stdout.resume()
            if(first.done)throw new EngineRestartError('engine_restart')
            if(first.value.length>1024)throw new EngineIsolationError()
            const url=new URL(JSON.parse(first.value).url)
            if(url.protocol!=='http:' || url.hostname!=='127.0.0.1') throw new EngineIsolationError()
            await noDatabase()
            port=Number(url.port)
            if(shared)exited.then(()=>{if(processHandle===child)process.exit(1)})
          }
          const location=job?.location?.directory??directory
          if(location!==directory)await mkdir(location,{recursive:true})
          return {...proof,attempt_id:attempt,port,directory:location,
            authorization:'Basic '+Buffer.from('opencode:'+password).toString('base64')}
        },
        checkStorage:shared?undefined:noDatabase,
        async dispose(){
          if(shared)return true
          processHandle?.stdin.end()
          if(!await exited)return false
          await noDatabase()
          return true
        }
      }
    }
  }
  const engine=nativeOpenCode(host)
  const runResident=boundedLifetime(async()=>{
    try{
      const old=processHandle
      if(!old || !exited)throw Error()
      processHandle=undefined
      old.stdin.end()
      if(!await cancellable(AbortSignal.timeout(3000),()=>exited!) || unsafe)throw Error()
      await noDatabase()
      await checkNative(host,randomUUID())
      await noDatabase()
      send('rotated')
    }catch(error){
      finish(error instanceof EngineRestartError ? 'crashed' : 'unsafe')
      throw new EngineIsolationError()
    }
  },undefined,undefined,()=>readFileSync('/sys/fs/cgroup/memory.stat','utf8'))
  async function execute(job:Job){
    const {attempt,prompt,controller}=job
    jobs.set(attempt,job)
    const run=async()=>{
      let result:string|undefined
      try{
        if(shared)job.location=acquire(job.project??attempt)
        await engine.run({write:text=>{result=text},candidate(){throw Error()}},controller.signal,attempt,prompt)
        if(!job.expected || job.expected!==result)throw new EngineIsolationError()
      }finally{
        if(job.session)sessions.delete(job.session)
        if(job.location){
          // 禁止将有文件残留的位置交给下一项目。
          try{
            if((await readdir(job.location.directory)).length)throw new EngineIsolationError()
          }catch{throw new EngineIsolationError()}
          job.location.users--
          if(!job.location.users)job.location.project=undefined
        }
      }
      // 完整校验、回收并写出成功帧后才允许开始下一代，预热不发送业务回执。
      if(shared && !warming)send('ok '+attempt)
    }
    try{
      if(shared && !warming)await runResident(controller.signal,run)
      else await run()
    }finally{jobs.delete(attempt)}
  }
  function create(attempt:string,prompt:string,project?:string):Job{
    return {attempt,prompt,project,
      controller:new AbortController(),called:false,answer:Promise.withResolvers<string>()}
  }
  try{
    if(!single)await checkNative(host,randomUUID())
    if(!shared && !single)return
    await engine.probe()
    if(single)return await execute(create(single.attempt,single.prompt))
    // 在报告就绪前跑通十个无业务数据的本地探针。拒绝外网，探针不发起应用调用或模型计费。
    await Promise.all(Array.from({length:10},()=>execute(create(randomUUID(),'ready'))))
    warming=false
    await noDatabase()
    send('online')
    for(;;){
      const {attempt,prompt,project,answer,cancel,stop}=await receive()
      if(stop)break
      if(!uuid(attempt))throw Error()
      const current=jobs.get(attempt)
      if(cancel){
        current?.controller.abort()
        current?.answer.resolve('')
      }else if(answer!==undefined){
        current?.answer.resolve(answer)
      }else{
        if(current || !prompt || (project!==undefined && !uuid(project)))throw Error()
        void execute(create(attempt,prompt,project)).catch(error=>{
          if(error instanceof EngineIsolationError)finish('unsafe')
          else send('failed '+attempt)
        })
      }
    }
  }finally{
    api.close()
    api.closeAllConnections()
    if(unsafe)throw new EngineIsolationError()
  }
}

async function privateContainer(){
  if(process.pid!==1 || process.getuid?.()!==1000 || (await statfs('/proc')).type!==0x9fa0 ||
    (await readdir('/proc')).filter(name=>/^\d+$/.test(name)).join(',')!=='1')return false
  const status=await readFile('/proc/self/status','utf8')
  if(!/^NoNewPrivs:\s*1$/m.test(status) || !/^CapEff:\s*0+$/m.test(status))return false
  const [memory,swap,tasks,cpu]=await Promise.all(['memory.max','memory.swap.max','pids.max','cpu.max']
    .map(async file=>(await readFile('/sys/fs/cgroup/'+file,'utf8')).trim()))
  const [quota,period]=cpu.split(' ').map(Number)
  return memory===String(512*1024*1024) && swap==='0' && tasks==='64' && quota>0 && quota<=period
}

async function run(){
  if(process.cwd()!=='/tmp' || (await statfs('/tmp')).type!==0x01021994 ||
    Object.keys(networkInterfaces()).join(',')!=='lo' || ['/home','/run','/mnt'].some(existsSync) ||
    (containerized ? !await privateContainer() : existsSync('/proc'))) throw new EngineIsolationError()
  // 父进程失联时 stdin 关闭会主动退出。每个会话单独超时。
  send('ready')
  const {sha256,check,shared}=await receive()
  // 容器内直接读取已锁定摘要的只读镜像层，不再为每个任务复制整个程序。
  // 普通只读绑定不能阻止宿主修改原文件，系统单元仍须先复制到独立内存盘。
  if(!containerized){
    if((await statfs('/opt')).type!==0x01021994) throw new EngineIsolationError()
    await pipeline(createReadStream('/engine'),createWriteStream(program,{flags:'wx',mode:0o500}))
  }
  const hash=createHash('sha256')
  for await (const b of createReadStream(program)) hash.update(b)
  if(hash.digest('hex')!==sha256) throw new EngineIsolationError()
  send('verified')
  for(const name of ['work','temp','home','config','cache','data','state']) await mkdir('/tmp/'+name)
  if(shared && !containerized)throw Error()
  await serve(sha256,shared,check || shared ? undefined : await receive())
}
function finish(status:string){
  process.stdout.write(status+'\n',()=>process.exit(0))
}
run().then(()=>finish('ok'),error=>{
  if(error instanceof EngineRestartError)finish('crashed')
  else finish(error instanceof EngineIsolationError?'unsafe':'failed')
})
