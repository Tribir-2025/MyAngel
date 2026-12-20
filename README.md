# MyAngel

**面向 Agent 应用的任务执行服务。** MyAngel 从宿主应用领取工作，在独立会话中执行，并把结果交回宿主。它也可以独立轮询排期、选序、记忆整理和规划任务。

[下载发行包](https://github.com/Tribir-2025/MyAngel/releases/latest) · [服务配置](apps/service/application.json) · [OpenCode 适配器](packages/engine-opencode/README.md) · [MIT 许可证](LICENSE)

## 快速开始

需要 Node.js 26。发行包包含可直接运行的 TypeScript 服务，无需编译或安装第三方 npm 依赖。OpenCode 引擎和容器镜像由部署方单独提供。

从同一版本下载 [myangel.zip](https://github.com/Tribir-2025/MyAngel/releases/latest/download/myangel.zip) 和 [myangel.zip.sha256](https://github.com/Tribir-2025/MyAngel/releases/latest/download/myangel.zip.sha256)。在空目录核对来源和摘要，完成安全检查后运行以下命令。

```sh
sha256sum -c myangel.zip.sha256
unzip myangel.zip
cd MyAngel
node apps/service/src/main.ts
```

在另一个终端检查服务。

```sh
curl -i http://127.0.0.1:8790/health
curl -i http://127.0.0.1:8790/ready
```

默认配置只启动本机探针。`/health` 返回 200，`/ready` 返回 503 且 `reason` 为 `application_missing`。接入宿主、核准引擎并完成任务轮询后，`/ready` 才会返回 200。

## 接入宿主应用

MyAngel 主动连接宿主的 HTTPS 接口。宿主负责身份、授权、模型调用、任务状态以及用户数据的持久化。服务只监听本机健康检查端口。具体请求和响应见 [v1 接口适配器](packages/application/src/connection.ts)。

1. 在 [application.json](apps/service/application.json) 将 `origin` 设为宿主的 HTTPS 源地址，例如 `https://api.example.org`。保留协议与主机，按需指定端口。客户端自动追加 `/api/internal/execution/v1/`。
2. 由运行环境注入 `EXECUTION_SERVICE_KEY`。不要把密钥写入配置文件、日志或发行包。
3. 需要模型执行时，按 [OpenCode 运行指南](packages/engine-opencode/README.md) 配置 `linuxExecutable` 和 `releaseImage`。重启后分别查看 `work`、`planning`、`selection`、`memory` 和 `proposal`。
4. 观察一次任务从领取、续租到提交的完整过程。若提交响应中断，服务会按原操作号查询回执，避免重复提交。

## 并发与资源

| 配置 | 默认值 | 含义 |
| --- | ---: | --- |
| `workProcesses` | 1 | 常驻引擎进程数 |
| `workSlots` | 10 | 每进程管理的会话位数 |
| `activePerProcess` | 10 | 每进程同时执行的任务上限 |
| `workPollMs` | 400 | 任务发现间隔，单位为毫秒 |
| `memoryPollMs` | 5000 | 记忆整理轮询间隔，单位为毫秒 |
| `planningPollMs` | 15000 | 排期轮询间隔，单位为毫秒 |

会话位表示调度容量。实际吞吐量还受宿主授权、模型响应时间、内存和 CPU 限额影响。调整并发时同时观察排队时间、工作区数量和取消后的资源回收。

每次尝试使用临时工作区。完成、超时或取消后释放会话和句柄。收到 `SIGTERM` 或 `SIGINT` 后停止领取并排空在途工作。宿主应保留用户输入、最终答复、任务回执及恢复所需的事实。

## 开发与发布

从源码仓库根目录运行测试。涉及 Linux 隔离或真实引擎的用例有额外条件，详见适配器文档。

```sh
node --test
node package-myangel.ts
```

打包需要 Git 2.43+。脚本从已提交的运行文件生成 ZIP 和 SHA-256，排除测试、密钥及外部引擎。将核验后的两份文件一起提交。合入 `main` 后运行 `node package-myangel.ts --release`，确认本地提交、远端发布分支与包内容一致。

欢迎通过 [Issues](https://github.com/Tribir-2025/MyAngel/issues) 提交最小复现、Node.js 版本、操作系统和已脱敏的探针结果。使用和分发遵循 [MIT 许可证](LICENSE)。

## 部署策略

可在服务端 apps/service/application.json 的 planningInstructions 中提供经过审批的规划指令。空值使用通用策略。接入已校验策略摘要的应用时，请在启动前核对双方的配置和摘要。不要提交实际部署配置。
