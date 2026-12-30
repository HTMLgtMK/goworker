# Research: MemoryService

## R1 — Owner 与装配边界

**Decision**：本地 profile 在配置根下保存一次分配的随机、不透明 `OwnerID`。`daemon/internal/app` 提供可信 profile、配置和管理入口；AgentPlugin 装配并持有一份 Service、Store、worker 和 EvidenceReader。所有入口借用相同 Service，相应授权在宿主边界完成。`ai-runtime` 通过窄接口做召回和提交提示，SDK 不组装服务。

**Rationale**：`daemon/internal/app/paths.go` 已统一实例目录，`application.go` 管插件与入口的有序启停；`daemon/internal/plugins/agent/plugin.go` 已持有会话 repo、共享 Provider 工厂和 Client。ACP `handler.go` 的连接 ID 只负责路由，`Prompt` 不构建已认证账号；全局配置写授权不是记忆授权。`ai-runtime/session/store.go` 的 workspace 是路径记录而非稳定 workspace ID。

**Alternatives considered**：按连接或 CWD 归属（重连、改目录不稳定）；按 socket/进程名归属（同 profile 的 CLI/daemon 不一致）；`ai-runtime` 组装（会话 SDK 会持有 I/O 生命周期和宿主授权策略）。首版不做账号体系和 workspace/project 发号。

## R2 — Store 型式与事务

**Decision**：用 SQLite 单文件逻辑库及明确的跨实体事务，根包经窄 port 调用；现有 FileStore 仅保留作旧后端和迁移源。首选 CGO-free [`modernc.org/sqlite`](https://pkg.go.dev/modernc.org/sqlite)。PR1 用临时 build tag 把同一候选适配器及驱动实际接入发布 CLI 入口和 `daemon/mobile` 验证产物；在确认 Android `./mobile` 的依赖闭包包含驱动、且通过实际 AAR JNI 路径在 app 私有目录完成读写/回滚/重开后才锁版本。Linux/Darwin 无 CGO 发布矩阵也必须构建含驱动的产物。普通 AAR 编译通过、孤立模块测试或只看 `go list` 都不能替代这个门禁；探针不进默认产物。SQLite API 用 `database/sql`，driver 只落在实现包；短写事务从 immediate 开始，有界 busy 与取消；连接初始化校验事务耐久参数和外键。首版不以 WAL 提升吞吐为目标，采用默认 rollback-journal + FULL synchronous 验证单写；不能把 SQLite 的写事务锁当成宿主所有权锁。

**T001 implementation check (2026-12-19)**：`modernc.org/sqlite@v1.64.0` 是目前候选；模块声明 `go 1.26.0`，与三个目标模块 `go 1.26.1` 相容，CGo-free。它在本机通过 `GOOS=android GOARCH=arm64 CGO_ENABLED=0 GOWORK=off go -C <module-cache>/modernc.org/sqlite@v1.64.0 build .`；模块 `go.mod` 有 5 个 direct 和 6 个 indirect requirements，包闭包 144 项。上游 pkg.go.dev 平台表未列 Android，因此只算初筛，不算正式支持证据。T002 完成了以下实测后才关闭兼容门禁。

**T002 implementation check (2026-12-19)**：隔离安装仓库锁定 revision 的 `gomobile`/`gobind` 并初始化；候选驱动链接的 CLI smoke 与 Android AAR 均在 CGO 关闭下成功，AAR 包含四个 ABI 的 `libgojni.so`，绑定导出了仅由 `memory_sqlite_smoke` tag 提供的探针。对应 `go list -deps` 闭包包含 `modernc.org/sqlite`。通过 `goworkerclient` 的 instrumentation harness 在 Redmi Note 8 Pro（Android 11）app-private files 目录实际打开数据库、写入、回滚、关闭并重开验证，4 个 client instrumentation tests 全部通过。原 AAR 已恢复、临时 Kotlin harness 已移除。

**T003 implementation check (2026-12-19)**：在 `ai-memory/go.mod` 固定 `modernc.org/sqlite@v1.64.0`，模块声明仍为 Go 1.26.1；`ai-memory/go.sum` 收录该驱动及传递依赖校验和。默认构建依赖闭包不含驱动；`memory_sqlite_smoke` tag 下驱动被链接，单测、race 测试及 Android arm64 CGO-off build 通过。独立 daemon mobile 默认构建不含该驱动，只有 smoke tag 包含；`ai-core` 无 SQLite 依赖。


**Rationale**：旧 `ai-memory/store.go` 在独立 JSONL 文件各自提交，不能同时提交变更、候选处置、作业和游标。SQLite 提供原子事务、复合唯一约束和 CAS，不必维护自制 WAL。数据读写量和部署形态不需要外部数据库或分布式队列。SQLite 的事务锁不等于宿主所有权锁，运行期间还需私有目录中的非阻塞文件锁。

**Alternatives considered**：在两份 JSONL 上补事务（会自己实现日志、恢复和索引一致性）；外部数据库（本地启动和移动端负担不匹配）；仅单进程 mutex（挡不住 CLI/daemon 两个进程）。[SQLite transactions](https://www.sqlite.org/lang_transaction.html) · [Use of transactions in Go](https://go.dev/doc/database/execute-transactions).

## R3 — 已提交证据与失效范围

**Decision**：证据引用由 canonical session ID、持久 incarnation、已发布原始消息的 `msg_id` 和首次对应 `head` 行末偏移组成。按日志记录位置重放，不把孤儿 `msg` 或未发布的压缩变更当提交；按压缩当时的活跃路径展开覆盖段、按 `CloneOf` 解析副本。当前分支原件减去已确认原件和已占用候选，是待处理集合。提交后的进程内提示只加速，启机和周期扫描以已提交日志为准。通过 repo 适配器读取只读快照，后台不持有 live SessionRuntime；以短源版本栅栏保护最终提交，删除或切到不包含原件的分支时使未完成工作失效。

**Rationale**：`ai-runtime/session/store.go` 的 `PendingAfterCursor` 沿活跃路径，锚点丢失时可能重新读整段；压缩会复制尾部并换 ID，`OriginalMessages` 又没有按当前活跃分支筛选。真实证据的选择和失效检查必须在接入 worker 之前验证；单写切换默认从切换点开始，不自动补提所有历史。

**Alternatives considered**：仅靠 run-done callback（消息写入后可能在通知前崩溃，回调也不是证据提交边界）；把 checkpoint cursor 迁作进度（压缩/分支语义不同）；盲读全量原始记录（会提取断开的分支）。

## R4 — 提取和合并，不给模型写权限

**Decision**：保留两阶段。Extractor 用一次有界结构化调用产生候选；初版 Consolidator 使用宿主预取的固定候选及相关旧记录、一次有界结构化建议，不开通用 tool loop。确定性规则和事务在 Service/Store；敏感或来源不明的证据在出站前排除。模型 key、authority 与来源标签均只是提议。

**Rationale**：现有 `ai-memory/consolidate.go` 已有独立窄 LLM adapter 和结构化调用，可复用 Provider 基础而不借用用户 Session。宿主可校验大小、来源、范围、确定性 key、权限和并发版本。用户明确纠正可在有受支持的可验证字段时自动替换；其他不确定内容进入人工队列。

**Alternatives considered**：一轮直接写库（不能审查候选，恢复与验证更难）；首版多轮 consolidation tools（尚无证据收益，增加预算和权限面）；模型自报置信度决定权限（不可验证）。

## R5 — 切换、忘记与管理传输

**Decision**：迁移期间旧后端独占正式读写。新库离线/影子验证；停机导入并校验后做不可隐式反转的 profile 切换，之后自动写入可单独关闭。新 HTTP 首版走本地 Unix socket，默认关闭、具独立本地管理认证，非 CLI 宿主不开 listener；同一 Service 执行管理与命令用例。不承诺清除会话历史、备份或已经发出的请求。

**Rationale**：`daemon/internal/plugins/agent/memory_cmd.go` 的显式命令有直写；`ai-runtime/agent/checkpoint.go`、插件 `/new` 与 `Stop`、stdin 的退出路径都有旧固化入口；单改 `Checkpoint` 会留旁路。`daemon/internal/app/service.go` 的 service registry 先于插件停机，HTTP 只能借用服务、不能关闭 Store。Forget 需要同事务清除服务可读副本、将来源关联失效、封闭旧作业和稳定逻辑身份，不能靠模型判定已删除。

**Alternatives considered**：双写后来对账（删除、冲突、游标无法可靠重放）；直接配置退回旧 JSONL（会丢已在新库提交的变更）；默认监听 loopback/TCP 或借用 provider 管理权限（不是同一权限，也不是同一信任边界）；用 session history 清除代替受管库遗忘（破坏会话历史语义）。
