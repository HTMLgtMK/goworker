# Dispatcher MCP Quickstart & Acceptance Gates

> **Superseded; do not execute.** This acceptance plan is for the frozen, unimplemented direct-task MCP proposal. Use [Feature orchestration acceptance gates](../012-feature-orchestrator/quickstart.md); no second task submission surface is planned.

> 这是实现完成后的验收手册。新增工具、配置、测试夹具和 UI 尚未落地；本文命令里的现有构建/启动路径已对照两仓 README，未实际启动服务。

## 环境和样本

- 同级目录 `goworker`、`goworker-vscode-extension`、`vscode-acp-ui`。Node 22+，Go workspace 使用项目版本。按 [daemon README](../../README.md) 和 frontend README 的 Web Quick Start 起服务，不直接起一套旁路 mock UI。
- 用新临时 profile（`GOWORKER_CONFIG_DIR`）和临时 Git repo；创建 code 与 general 样本。配置一个可控 fake ACP worker 能产出提交/冲突、请求权限、延迟和生成 10k 可见事件；不跑生产 repo 或带真实内容的 worker 测试。已有真实 worker 的流程验收另用隔离测试仓和用户授权。
- 配置 `dispatch.enabled=true`、`dispatch.mcp.enabled=true`、`dispatch.mcp.agent_enabled=true`，批准临时工作区与 worker。Web operator 和 VS Code host 使用新文档的显式配对流程。另准备 viewer 与不同 canonical session，测越权和只读。不要把凭据放进命令行或 fixture。

## 建运行环境

```bash
# Go repo root
cmake -B build && cmake --build build
GOWORKER_CONFIG_DIR="$TEST_PROFILE" ./build/bin/goworker --daemon
# Another terminal, same profile
GOWORKER_CONFIG_DIR="$TEST_PROFILE" ./build/bin/goworker status
```

```bash
# Build the sibling vscode-acp-ui SDK first (npm run build:sdk).
# goworker-vscode-extension root
npm install
npm run typecheck && npm test && npm run build
npm run build --workspace @goworker/web
```

用相同 profile 托管起 `goworker web --entry <已构建的 gateway.js> --workspace <临时仓库> --host 127.0.0.1`，浏览器打开输出的 URL；再跑 `npm run smoke --workspace @goworker/web-host`。从扩展仓 F5 打开 Extension Development Host（或 `code --extensionDevelopmentPath="$PWD" --disable-extensions <临时仓库>`），`goworker.socketPath`/profile 路径与 daemon 对齐。从 Activity Bar 打开 GOWORKER。两端都检查实际 dispatcher 能力握手，不把 chat socket 连接成功当成 dispatcher 成功。

## 双端验收矩阵

| Gate | 操作 | Pass condition |
| --- | --- | --- |
| A — MCP wire + admission | 用标准 MCP client 连测试 transport，分别生出 Agent、viewer、operator 的 catalog；并发 20 个同键、20 个不同键，模拟持久写失败和重启。 | Agent / viewer 不存在授权外工具；直接调用同样失败；同键同 id，失败无回执，额度上限为 2 时并行不超限，无退出后重复投递。 |
| B — chat → task | 在 Web 和 VS Code 的主 Agent 中提交测试任务；拒绝一次、通过一次、切到另一个 chat 查 id；分别切 Auto/strict/只读。 | 准确预览、拒绝无副作用，通过后能点任务卡进同一详情；历史重放能再次点；未授权、Auto/strict 场景不静默批准，不影响原聊天。 |
| C — task catalog/create | 在两端分别选 workspace 和 worker 创建，再筛选/搜索/翻页；模拟 stale cursor、容量满、无 worker、旧 daemon。 | 已有任务仍能查看，状态计数是全集，失败保留表单/选择，Agent 与 frontend 创出的记录字段一致；仅授权 operator 能创建。 |
| D — trace & permissions | 打开 10k 事件任务；向上加载，再两次断开/重连；用序号比较基线。让 worker 请求权限，同时两端观察或关闭其中一端；再测试无观察者超时、损坏/旧日志。 | 完整可见事件严格同序、不丢不重，首屏 ≤2s，历史/实时显示同一 trace。确认重复拒绝安全，未授权页不能应答，超时不放行，断开不结束 worker，handle 建立不显示执行完成。 |
| E — review | 临时仓库做快进、分叉、手工合并后 Complete、工作树清理失败、零提交、取消中竞态。General 做验收和拒绝。两端并发相反操作。 | 仅授权的一个决定成功，失败保留任务和产物，清理重试不二次合并；代码和 general 文案正确，真实 Git/任务状态符合。 |
| F — hardening & release | 缺 grant、viewer 写、跨 session、旧指令未授权、Origin/cross-site、权限过期、日志截断、旧库升级。关闭 flag、切换兼容客户端、重启演练。 | 零越权副作用；失败不静默回未知入口；旧数据/id 保留。新版和旧版不相容时给出行动提示，不影响主 Agent。 |

Go 验证从 workspace 根运行 `go test -race ./ai-dispatch/... ./ai-runtime/... ./daemon/...`，再对 `./daemon/...` 分别用 `goworker_no_dispatcher`、`goworker_no_agent` 及两者组合运行构建/受影响测试；覆盖率检查针对新 service、MCP、observer 和 permission broker。重复 README Android AAR 交叉构建以验证 no-dispatcher 发行包。采集两端截图/trace fixture、状态迁移与审计摘要（无凭据）、兼容版本和真实浏览器耗时。不能执行的命令标未验证，不用单测冒充 UI 验收。
