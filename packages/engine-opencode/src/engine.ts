import type {EnginePort} from '../../core/src/dispatcher.ts'
import {isolatedOpenCode} from './systemd.ts'
export {systemdOpenCode} from './systemd.ts'

// 服务仅装配已核验的发行物。路径来自宿主，摘要和版本不接受外部配置覆盖。
export function linuxOpenCode(executable:string,image:string,daemon:'rootless'|'system'='rootless'):EnginePort{
  if(!executable || !/^sha256:[a-f0-9]{64}$/.test(image)) return openCode
  return isolatedOpenCode(async()=>({
    approved:true,executable,version:'2.5.1',sessionStore:'memory',isolation:'attempt',
    sha256:'68a16c6e3c1ee6d1872bfdc8d5f42aeedfed863cfff3fc4a69e895678d9e025b'
  }),undefined,{image,daemon})
}

// 未配置时不能领取执行任务。
export const openCode:EnginePort = Object.freeze({
  async probe() {
    return {approved:false, version:'', sessionStore:'unknown', isolation:'unknown'}
  },
  async run() { throw Error('engine_unverified') }
})
