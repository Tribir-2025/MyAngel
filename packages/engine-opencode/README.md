# OpenCode 运行指南

[返回 MyAngel](../../README.md) · [引擎入口](src/engine.ts) · [进程池](../core/src/engine-pool.ts)

MyAngel 的 Linux 适配器使用常驻 OpenCode 进程池执行无工具文本任务。每次任务尝试拥有独立会话。服务按会话标识匹配响应，取消或超时时中断任务并清理工作区。

## 运行条件

- 使用普通 Linux 用户和无根 Docker，确认当前用户可以访问自己的 Docker 套接字。
- 准备已核验的 OpenCode Linux 可执行文件和匹配的本地发行镜像。当前适配器固定核对 OpenCode 2.5.1 和 [代码中的 SHA-256](src/engine.ts)。升级时需重新审查发行物并更新核验记录。
- 在 [服务配置](../../apps/service/application.json) 填写 `linuxExecutable` 的绝对路径，以及 `releaseImage` 的本地不可变镜像 ID，格式为 `sha256:` 加 64 位小写十六进制字符。不要填写浮动标签。

## 运行与恢复

先完成[宿主接入](../../README.md#接入宿主应用)，再启动服务。引擎只在探测和应用协商完成后领取执行任务。出现异常时先查本机 `/health` 的 `reason`。

| 状态 | 建议操作 |
| --- | --- |
| `application_missing` | 填写宿主 HTTPS 源，核对服务授权 |
| `engine_unverified` | 核对可执行文件、镜像 ID、容器运行权限和隔离条件 |
| `application_unconfirmed` | 检查宿主的接口版本和能力协商结果 |
| `work_unconfirmed` | 检查任务轮询和宿主返回的执行权限 |

常驻进程使用内存会话库。会话清理未获确认或工作区隔离失效时，检查引擎与宿主状态后再恢复服务。不要将临时会话数据库作为业务备份。

## 验证

在完整源码仓库中执行以下测试。运行真实进程实验前先确认可用 CPU、内存和 Docker 权限。

```sh
node --test packages/core/test/engine-pool.test.ts
node --test packages/core/test/recovery.test.ts
node packages/engine-opencode/test/local-processes.mjs \
  --verified-linux="$OPENCODE_BIN" --release-image="$IMAGE_ID" \
  --processes=2 --sessions=6 --active=5 --rounds=3
```

最后一条命令使用你已核验的本地文件和镜像。对比运行前后的活跃会话、容器数量及工作区占用。容量评估还应覆盖持续写入、取消、进程中断与宿主重连。
