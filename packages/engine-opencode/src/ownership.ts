import {randomUUID} from 'node:crypto'
import {readFile,stat} from 'node:fs/promises'

// 仅供同一 Linux 宿主上的实例判断是否仍有旧尝试。启动时钟取自 /proc 的第 22 字段。
async function started(pid:number){
  const path='/proc/'+pid+'/stat'
  if((await stat(path)).uid!==process.getuid!())throw Error('owner_unknown')
  const row=await readFile(path,'utf8')
  const fields=row.slice(row.lastIndexOf(')')+2).split(' ')
  if(!row.startsWith(pid+' (') || !/^[RSID]$/.test(fields[0]) || !/^[0-9]+$/.test(fields[19]))
    throw Error('owner_unknown')
  return fields[19]
}

export async function attemptName(){
  return 'myangel-'+process.pid+'-'+await started(process.pid)+'-'+randomUUID()+'.service'
}

// systemctl 已按尝试名称筛选，输出有缩进时逐行取单元名，不丢弃无法识别的记录。
export async function verifySystemdOwners(list:string,read=started){
  const names=list.trim()?list.trim().split('\n').map(row=>row.trim().split(/\s+/)[0]):[]
  await verifyOwners(names,read)
}

export async function verifyOwners(names:string[],read=started){
  const owners=new Map<number,string>()
  for(const name of names){
    const match=/^myangel-([1-9]\d{0,9})-(\d{1,20})-[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}\.service$/.exec(name)
    if(!match)throw Error('owner_unknown')
    const pid=Number(match[1])
    if(!owners.has(pid))owners.set(pid,await read(pid))
    if(owners.get(pid)!==match[2])throw Error('owner_unknown')
  }
}
