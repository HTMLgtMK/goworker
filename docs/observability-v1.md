# Goworker OpenTelemetry V1

## 目标与边界

车机助手的目标：发送 Prompt 到第一段有效音频（TTFA）控制在 1 秒内。V1 先建立
Goworker 的 Run、LLM、Tool 和准备/持久化阶段的性能与结果观测；不调整 ReAct、
权限审批、Provider 重试规则、历史存储、ACP payload、TTS 播报策略。Android
Kotlin 端 TTFA 及跨 ACP 客户端 traceparent 透传为 V2，不能将 V1 首文本指标当作
真实听到声音的时间。

## 模块和数据流

```
PC CLI / ACP client -> daemon -> ai-runtime -> ai-core
Android Kotlin -> ACP in-process -> Go AAR -> 同一份 runtime/core
                             |
             Generic Agent / Run lifecycle hooks
                             |
               TelemetryMiddleware + Run adapter
                             |
                  ai-runtime/observe.Observer
                             |
                  ai-runtime/telemetry (OTel SDK)
                             | OTLP/HTTP protobuf
                        Collector
                    /              \
           Prometheus                Tempo
                    \              /
                          Grafana
```

- ai-core 仅保留通用 LifecycleMiddleware 合同与业务 Outcome，不引用观测 API 或 OTel。
  Agent 主循环不包含 Span、统计计数、标签分类、purpose 标记等 Telemetry 逻辑。
  model_input、tool_call、tool_approval、tool_execute 四个阶段通过成对 Hook 暴露；
  BeforeTool/AfterTool 的原有策略与执行语义不变。Lifecycle hook 的返回完成函数按
  注册逆序执行，所有拒绝、未知工具、非法参数、失败与取消路径均正确收口，不依赖
  tool_call_id 存储中间状态。
- ai-runtime/middlewares/telemetry.go 在 per-Run 实例中将上述 Hook 映射为观测操作和
  次数统计。SessionDeps.AgentMiddlewareFactories 可注入自己实现的 middleware，无需
  为新的横切需求修改核心 Agent。RunMiddleware 在 Runtime 统一接收 accepted / started /
  finished，以及 prepare、persist 和 token 生命周期，由独立 run_telemetry.go 适配；
  queued early-cancel 只触发 accepted/finished，终态 Hook 在 journal 后、done 前执行。
  Hook 只允许派生与关联已有 context，原运行取消、deadline 和 authority 保持不变。
- ai-runtime/observe 定义 Observer、Operation、Observation 和 context 辅助函数，
  由宿主注入 SDK，默认 nil/no-op。观测事件不写入对话 history 或 EventHub。
- ai-runtime/telemetry 创建每个宿主独立的 TracerProvider/MeterProvider，不设置全局
  provider。OTel 和 Collector 的配置由 daemon app 装配，CLI、mobile Host、stdio worker
  都使用相同实现。资源包含 service.name、进程级随机 service.instance.id、platform。
- SDK 采用异步、有界 BatchSpanProcessor（2048 条队列），定时聚合 Metrics（默认 10s），
  每次 export 超时 5s，关闭时最多等待 6s；Collector 不可用不能阻塞业务。队列满会丢弃
  Trace。V1 不做磁盘补偿，也不保证离线时每条数据都可恢复。
- OTel 配置仅启动时读取。未开启时默认不创建 exporter；初始化配置有误时告警并关闭观测，
  不影响助手启动。无需传送完整 Prompt、LLM 正文、CWD、工具参数/返回值、经纬度、API key
  或上游错误消息。只记录分类、时间、计数、已注册的 provider/model/tool 名称。指标
  标签中没有 session/run/tool-call ID；这些关联值只写入 Trace。单个指标最多 2000
  组属性。不要在名称字段嵌入个人数据。

## 生命周期和观测口径

```
acp.prompt (同步 prompt RPC)
└─ run (已接纳 Run)
   ├─ run.queue
   ├─ run.prepare (工具收集、Provider 装配)
   ├─ model.input.prepare
   │  ├─ memory.retrieve (实际检索)
   │  └─ context.compress (真正触发压缩)
   │      └─ llm.inference [purpose=compression]
   ├─ llm.inference [purpose=chat, mode=stream/nonstream]
   │   events: first_chunk, first_text
   ├─ tool.call
   │  ├─ tool.approval
   │  │  └─ llm.inference [purpose=reviewer]
   │  └─ tool.execute
   │     ├─ device.wait (仅连接未绑定时)
   │     └─ device.rpc (实际 x-device/call)
   ├─ llm.inference [purpose=chat]
   └─ session.persist
```

Run 使用 SessionManager 的独立宿主 context，RunMiddleware 通过 LifecycleParent 仅复制 ACP 的 SpanContext 而不是请求取消
或授权值。同步 Prompt 可以关联父 span；独立 run/start、CLI 或直接 Session.Run 是独立
run 根。V1 不从外部未验证 metadata 接受 Trace Context。Run 指标适用于被接纳的 Run，
不是全部 admission 请求；ACP span 描述 RPC 成功与否，与 Run 业务结果分开。

LLM span 覆盖 Provider 实际 Chat/ChatStream 请求（每次物理调用各记录一次，包括
Stream 失败后 Chat fallback），stream 必须在 SSE reader 完成/中断时结束而非返回 channel
时。首 chunk 取已解析的首片响应（可能是控制、thinking 或 tool delta），首文本取
非空白 assistant 文本（非流式为首个响应文本可用时）；完整 duration 包括接收及流结束
交付时间。只记录 provider 报告的 token usage，不估算缺失用量。后台 title、greeting、
memory consolidation 等直接调用也经 Provider 记录，各自 purpose 分类；它们不算
正式 Run/TTFA 样本。没有 buffer 中的原始内容。

工具调用分三层：一次模型请求的逻辑调用 tool.call（未知工具、无效参数也记账）、审批
tool.approval（包括策略与人等）、实际执行 tool.execute（只在真正执行时记账）。
Outcome 使用 success/error/timeout/cancelled/denied/invalid。设备绑定等待的超时仍按
既有契约返回失败文本，同时通过通用 ToolOutcome 状态标记 timeout/cancelled，避免误统计为成功。
对于尚无结构化业务错误状态的设备 RPC result 字符串，RPC 成功只代表传输/适配层成功；
不通过猜测文本判断业务成功率，后续若协议有明确 status 可接入。Execute 记录 Go error
及适配器明确报告的失败，不改变任何 tool result。

Run 完成由 Runtime terminal state 决定，span 在终态 journal 后、发布 done 前结束。
首文本只计首个非空白模型文本，排除 harness 错误；可能是中间回复，不能保证可播报。
没有首文本的 Run 不生成首文本 histogram 样本，成功率分母独立于首文本样本。
每 Run 模型轮次统计 ReAct chat 逻辑轮次；实际 LLM 请求次数来自 LLM histogram count，
不能混用。每 Run 工具请求数含未执行、审批拒绝、未知和参数异常。

## 指标

时长为秒 (s)，使用显式 histogram buckets，1 秒附近细分。每项 duration 的 count
即对应调用次数，outcome 分组统计结果，无重复 Counter。

| Instrument | Signal |
|---|---|
| goworker.acp.prompt.duration, goworker.acp.first_text.duration | ACP 服务端时间、首文本发送前 |
| goworker.run.duration, goworker.run.queue.duration | 被接纳 Run、排队 |
| goworker.run.prepare.duration, goworker.model.input.prepare.duration | 准备阶段 |
| goworker.memory.retrieve.duration, goworker.context.compress.duration | 实际检索和压缩 |
| gen_ai.client.inference.duration, gen_ai.client.inference.time_to_first_chunk | 物理 LLM 请求、首 chunk |
| goworker.llm.first_text.duration, goworker.run.first_text.duration | 模型、Run 首文本 |
| gen_ai.client.token.usage | input/output 用量 |
| goworker.tool.call.duration, goworker.tool.approval.duration, goworker.tool.execute.duration | 请求、审批、执行 |
| goworker.device.wait.duration, goworker.device.rpc.duration | 连接等待、设备 RPC |
| goworker.session.persist.duration | 历史提交 |
| goworker.run.model.rounds, goworker.run.tool.calls | 每轮次数 |

GenAI 命名参考 [GenAI semantic conventions](https://github.com/open-telemetry/semantic-conventions-genai/blob/main/docs/gen-ai/client-inference.md)，
SDK 固定 Go OTel v1.48.0，Prometheus 通过 OTLP 单位/名称转换使用
`goworker_run_duration_seconds_bucket`、`_sum`、`_count` 等。实际 exporter 的
配置决定最终名称，部署包使用默认转换。

## 本地启动

```bash
docker compose -f deploy/observability/compose.yaml up -d
```

打开 http://127.0.0.1:3000（官方 Dev 镜像初始 admin/admin，保持 loopback；不要用于公网）。
Dashboard -> Goworker 文件夹，三个面板：Agent Overview、LLM Performance、Tool
Performance。Explore 选择 Tempo，搜索 service.name=goworker-runtime，点击 Trace
看 waterfall；Prometheus 查询聚合与 outcome。首次需要产生请求并等待一次 exporter
周期，rate/increase 至少需要两个采样点。镜像是研发/测试使用，生产部署需独立的认证、
TLS、保留期限和资源管理。持久化 volume 为 telemetry-data。

Goworker config.yaml：

```yaml
telemetry:
  enabled: true
  endpoint: http://127.0.0.1:4318 # OTLP HTTP base URL，不含 /v1/traces
  service_name: goworker-runtime
  platform: pc # pc/android/server; 不填由 GOOS 推导
  trace_sample_ratio: 1.0 # 研发全量，生产可降低；Metrics 不随 Trace 采样
  metrics_interval: 10s
```

Exporter 使用 HTTP protobuf，基地址追加 /v1/traces 与 /v1/metrics。远端 TLS 用
https；PC 可通过标准 OTEL_EXPORTER_OTLP_HEADERS 环境变量提供鉴权头（不要提交密钥）。
部署包不开放 Grafana 到 LAN；测试 Android 真机时显式绑定 PC 局域网地址，例如：

```bash
OTLP_BIND_IP=192.168.1.100 docker compose -f deploy/observability/compose.yaml up -d
```

PC 和 Android 均配置该 LAN 地址、Android platform=android。只在受信任测试网络
开放端口 4318，防火墙限制到测试设备。当前 AAR 使用与 daemon 相同的 config.yaml
读取配置，不另启 Collector；真实数据中心可迁到常驻服务端，无业务 API 变更。

详细镜像部署规范参考 [Grafana docker-otel-lgtm](https://github.com/grafana/docker-otel-lgtm)，
传输参考 [OTLP](https://opentelemetry.io/docs/specs/otlp/)。

## 后续 V2 / 验收

- Android Kotlin 建立 Prompt root，使用 ACP capability-gated metadata 传递 W3C
  traceparent；Go AAR 仅在合法 trace context 中关联。Android 同一单调时钟测量发送、
  首个可读 assistant chunk、PromptCompleted、TTS submit 和实际播放起点/代理指标，
  区分无音频、取消、失败、冷启动与热启动，成功率分母为符合播报条件的 Prompt。
- 当前 Android Nova 自动 TTS 等待 PromptCompleted 才执行 speakResponse。先用基线
  实测验证该等待间隔，再考虑流式播报且保留审批、tool/thinking/error 过滤。
- V1 验收：默认关闭；真实 OTLP HTTP receiver 可接收同一 Trace ID 的 Run/LLM/Tool，
  包括首 chunk、token 指标与结果分类；无 prompt/参数/正文泄漏；慢/不可用 exporter
  不阻塞调用；独立的生命周期 Hook 验证拒绝、未知、非法参数、取消、重复收口、上下文保存及排队取消；完整 Go CI（格式、vet、race、构建、daemon 四变体及版本脚本）。
  在有 Docker 的机器上运行 Dashboard smoke test，并在 Android 实机验证上报；仅
  凭 Go 端测试不能声称实机 TTFA 已达标。
