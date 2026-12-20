import {execFileSync} from 'node:child_process'
import {createHash,randomUUID} from 'node:crypto'
import {renameSync,writeFileSync} from 'node:fs'
import {join} from 'node:path'

const root=import.meta.dirname
const source=['apps/service','packages','package.json','pnpm-lock.yaml','LICENSE','README.md']
const git=(...args:string[])=>execFileSync('git',args,{cwd:root,env:{...process.env,TZ:'UTC'}})
const args=process.argv.slice(2)
if(args.length>1 || (args.length===1 && args[0]!=='--release')){
  throw new Error('用法为 node package-myangel.ts [--release]')
}
const commit=git('rev-parse','--verify','HEAD^{commit}').toString().trim()
function verifyHead(){
  if(git('status','--porcelain','--untracked-files=all','--',...source).length ||
     git('rev-parse','HEAD').toString().trim()!==commit){
    throw new Error('运行目录存在未提交的修改或版本已变化，请核对后重新打包')
  }
  if(args.length){
    const main=git('ls-remote','--exit-code','https://github.com/Tribir-2025/MyAngel.git','refs/heads/main')
    if(main.toString().trim()!==commit+'\trefs/heads/main') throw new Error('正式发布须使用最新 main 提交')
  }
}

verifyHead()
const tree=commit+'^{tree}'
const entries=git('ls-tree','-rz',tree,'--',...source).toString().split('\0').filter(Boolean)
const files:string[]=[]
for(const line of entries){
  const [info,name]=line.split('\t')
  if(name.includes('/test/'))continue
  if(!/^100644 blob [0-9a-f]+$/.test(info) ||
    !(source.slice(2).includes(name) || name==='apps/service/application.json' ||
      name==='packages/engine-opencode/README.md' ||
      /^(apps\/service|packages\/[a-z-]+)\/src\/[a-z0-9-]+\.ts$/.test(name))){
    throw new Error('运行目录存在未经核对的文件，请检查发布清单')
  }
  files.push(name)
}
for(const required of [...source.slice(2),'apps/service/application.json','apps/service/src/main.ts',
  'packages/core/src/worker.ts','packages/application/src/connection.ts','packages/engine-opencode/src/engine.ts',
  'packages/host-node/src/workspace.ts']){
  if(!files.includes(required))throw new Error('缺少运行文件 '+required)
}

// 固定时间、路径、文件模式与内容来源，避免本机换行和工作区文件混入。
const archive=git('-c','core.autocrlf=false','archive','--format=zip','--prefix=MyAngel/',
  '--mtime=2000-01-01T00:00:00Z','-0',tree,...files)
const sha256=createHash('sha256').update(archive).digest('hex')
verifyHead()
if(args.length && (!git('show','HEAD:myangel.zip').equals(archive) ||
    git('show','HEAD:myangel.zip.sha256').toString()!==sha256+'  myangel.zip\n')){
  throw new Error('main 上的发布包与运行文件不一致，请重新打包提交')
}
const output=join(root,'myangel.zip')
const temp=output+'.'+randomUUID()+'.tmp'
writeFileSync(temp,archive,{flag:'wx'})
renameSync(temp,output)
writeFileSync(temp,sha256+'  myangel.zip\n',{flag:'wx'})
renameSync(temp,output+'.sha256')
console.log(JSON.stringify({commit,output,sha256,files:files.length,release:args.length===1}))
