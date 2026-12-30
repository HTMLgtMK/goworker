# Implementation Plan: MemoryService

**Branch**: `feat/prepare-model-input` (planning only) | **Date**: 2026-09-06 | **Spec**: [spec.md](spec.md)

**Input**: `/specs/010-memory-service/spec.md`, MemoryService Plan V2 and the accepted owner/composition-root decisions.

## Summary

将旧的同步固化替换为本地、可恢复的 `已提交证据 → 提取候选 → 合并建议 → 校验提交`；为管理入口、命令和召回提供同一个 owner-bound 记忆域。每个本地 profile 有持久 `OwnerID`；`daemon/internal/app` 是 composition root，AgentPlugin 是唯一子装配点与生命周期 owner。`ai-runtime` 仅借用读与通知 ports。保持前台 Request Builder、压缩和 `/rewind` 锚点不变。

## Technical Context

| Area | Plan |
| --- | --- |
| Language / build | Go 1.27.1 workspace；遵守 `ai-memory` / `ai-runtime` / `daemon` 当前 Go 1.26.1 module 声明，不能为驱动静默抬升 module floor。Linux/Darwin CLI、Android gomobile、可裁剪插件。 |
| Dependencies / storage | 标准库、现有 session 与 Provider ports、SQLite `database/sql`；driver 首选 `modernc.org/sqlite`。PR1 先验证实际链接驱动的交叉构建和 Android AAR 运行探针，再锁版本。旧 JSONL 仅作为旧后端和迁移源。 |
| Project type / scale | 单 profile、单写宿主、单后台 worker；无多租户、分布式 lease、向量索引、管理 Web UI 和 TCP 管理服务。 |
| Performance goals | run 提交后只投非阻塞提示，不连新数据库/模型；前台召回维持既有预算和有限读超时；后台每批有上下文、字节、Token、时间和每日用量上限。 |
| Defaults | `memory.backend=service`；`memory.service.automatic=false`、`memory.service.http.enabled=false`；新链路启动时固定 backend 和 owner。自动开启要求可信证据及显式后台 provider 配置；其他数值见 [operations](contracts/operations.md)。 |
| Testing | 表驱动和真实会话 JSONL、SQLite 故障夹具；假 Provider 与故障注入，不访问生产证据/模型；四种 daemon build tags、正式交叉构建、真实 AAR、`go test -race` 和受影响逻辑覆盖率目标 ≥80%。 |

## Constitution Check

- **I 模块边界**：`ai-memory` 根定义类型、用例和 ports；子包 import 根，根不 import `ai-runtime`、daemon 或具体子包。HTTP transport 引用 Service 用例，不引用 Store。`ai-core` 保持零 memory 依赖。
- **II 无重依赖**：仅 SQLite driver 例外选型需量化论证；不新增队列、搜索、HTTP framework 和 agent framework。仓库已有 JSONL 不能满足跨实体原子性；驱动兼容门禁失败就重评，不默认换成 CGO 或跳过移动端。
- **III 安全默认**：可信 owner 和权限不明时拒绝记忆访问；未知来源不进自动提取；自动与管理监听默认关闭。模型输出不赋予权限，不变更 command policy、审批和通用工具限制。
- **IV 测试优先**：每 PR 先加可失败的回归夹具、再实现；验证旧模式、真实证据和失败路径。单写切换前必须通过 race、权限、前台模型调用与压缩回归。
- **V 可观测性**：不修改现有命令 assess/decision 审计。记忆的稳定 reason code 和必要元数据同 SQLite 事务持久化；不复制命令审计文件到新域，不输出记忆正文。

**Post-design gate**：设计符合模块、权限、测试、可观测性边界；SQLite 采用与产品发布仍受上面的兼容实测和各阶段验收约束。

## Project Structure

### Documentation (this feature)

```text
specs/010-memory-service/
├── spec.md
├── plan.md
├── research.md
├── data-model.md
├── quickstart.md
├── contracts/{host-runtime,http,operations}.md
├── checklists/requirements.md
└── tasks.md                       # /speckit-tasks
```

### Source Code (repository root)

```text
ai-memory/
├── service.go, model.go, ports.go  # 不改发布模块边界；旧 Client 暂保留
├── store/sqlite/                   # driver、迁移、owner、事务
├── scheduler/                     # 单 worker、恢复、预算
├── extractor/                     # 单次模型调用、证据投影与输出校验
├── consolidation/                 # 结构化建议；首版不加通用工具 loop
├── internal/projection/           # 两个后台模型共享的类型化出站白名单
├── retriever/                     # 复用关键词规则、统一权限及 scope 过滤
└── server/                        # net/http handler；无宿主/DB 所有权
ai-runtime/
├── session/evidence.go            # 已提交原件、分支快照、短提交栅栏
├── agent/{spec,memory_adapter,checkpoint,session}.go
└── config/{spec,config}.go
daemon/                            # App 落装配；AgentPlugin 持有一份服务
├── internal/app/{plugins,service}.go, internal/app/config/
├── internal/plugins/agent/{plugin,memory_cmd,tools,commands}.go
├── internal/cli/stdin/stdin.go
└── mobile/                        # 检查宿主信任接线、AAR 与启动关闭；默认不开 HTTP
```

**Structure Decision**：新实现从各自端口依赖 `ai-memory` 根；根不扮演装配器。插件经窄、显式的 capability 向 App HTTP 提供同一个服务；不新增模块或第二个后台进程。配置身份属于 App，库与 session repo 的关停顺序属于插件。

## Phases and release gates

| PR | Deliverable | Exit gate |
| --- | --- | --- |
| **1 — Identity, storage, import foundation** | 可信 profile、目录/单写锁、owner-bound Service/事务、旧数据导入和禁用默认；先提供手动用例及检索基本过滤供测试，不切流量。 | 含实际驱动的无 CGO 交叉构建及 Android AAR 调用探针，不接受未链接驱动的通过记录；跨 owner、同库第二写者、导入中断、手动 CAS/forget 事务测试通过。无默认行为变化。 |
| **2 — Real evidence and extraction** | 真实只读 EvidenceReader、同步与异步 run 的同一宿主授权、原件持久 eligibility、恢复、预算和候选事务。在隔离测试或不面向正式读写的演练模式运行。 | 压缩、回退、半写、掉通知、停用期间无补提、重启全部通过；Provider 只接允许的结构化字段，无自动正式写。 |
| **3 — Consolidation and unified recall** | 单次受限合并、确定性策略、冲突裁决、原始证据 lineage 与 forget fencing、共用 Retriever；准备命令、注入、工具和旧固化入口的替换适配。 | fake Provider 全域集成及出站载荷校验通过；所有入口仍默认 legacy，准备中的新 pipeline 不接正式流量。 |
| **4 — Authenticated management and atomic cutover** | App 注册默认关闭的本地 HTTP；执行单写切换、停用所有旧写路径、保留配置回退保护。HTTP、命令、worker 与注入共用 Service。 | 双写数为零；隔离、管理授权、目录误配、旧/新状态交界、启动失败与在途 HTTP 写入关停竞态验收通过。本地小范围验证只在显式激活后。 |
| **5 — Full validation and rollout** | 多会话并发、故障/隐私抽检、质量与消耗对照、操作者手册、灰度计划。 | 所有 SC 有验收产物；未达到召回、成本或兼容门槛时保持 `automatic=false`，管理仍可用。 |

### Dependency notes

- 导入完成不等于切换。停止该 profile 的旧写进程 → 持锁导入并验证 → 持久化切换标记 → 发布新读写入口。标记后启动新库失败不得回落旧库；配置关闭仅暂停后台/HTTP或明确禁用用例。完整契约见 [operations](contracts/operations.md)。
- Evidence Reader 先做真实提交语义和分支失败夹具；新提取 watermark 不从旧 `AdvanceCursor` 继承。无可信来源/归属的历史不自动回填。
- SQLite write transactions 仅包数据校验和提交；合并与 HTTP 更新交错走 revision + owner + forget generation 防护。迁移和遗忘须测试 crash/restart；前台当次已送出的输入不能撤回。

## Complexity Tracking

| Tradeoff | Why Needed | Simpler Alternative Rejected Because |
| --- | --- | --- |
| SQLite driver adds transitive deps to previously stdlib-only memory module | 需要候选、进度、版本、正式记忆、冲突及审计的崩溃原子性；SQLite 由独立适配器吸收，保留发布边界。 | 两份 JSONL 无统一事务；自己实现 WAL/恢复和约束更复杂。先验证 `gomobile` 与无 CGO 交叉构建再 pin。[研究](research.md#r2--store-型式与事务) |
