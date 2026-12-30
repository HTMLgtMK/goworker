# Frontend Contract: Web and VS Code Task Workbench

> **Superseded**: This direct-task workbench contract is not implemented. Use the Feature Review Console contract in [spec 012](../../012-feature-orchestrator/contracts/frontend.md).

## Information architecture

沿用当前 Control Panel 的任务/worker 导航和详情的 ACP UI；不另做一个只显示状态的任务页面。**完整 trace 是详情主栏；状态、产物、审批是上下文。** Web 保留 `/ws/control-panel` 与 `/ws/task/:id`；VS Code 保留树视图、TaskPanel 和 webview IPC。两个宿主共享 TS DTO、请求状态机、表单/按钮和 trace reducer，区别只在平台导航、鉴权和连接。

| Surface | Visible / interaction |
| --- | --- |
| Task catalog | header `任务`、`新建`、刷新按钮、在线/重连状态；筛选状态、worker、类型/来源，搜索任务标题/ID；渲染现有分组树和 worker 钻取。行显示标题首行、状态、worker、更新时间、来源，待审批/待 worker 权限有明确徽标。总计使用服务端过滤计数，滚动加载下一页。首次加载有骨架，空列表可新建，「无匹配」可重置筛选，失败支持重试，断线保留旧数据并标过期。 |
| Create dialog | 工作区选择（已批准 id/标签，默认可信当前工作区）、kind 和 worker（可自动路由）、多行 prompt。确认区展示最终参数、code 隔离 / general 独立产物目录；不用 text input 自选 repo、command 或 env。提交前校验并显示字段错误；提交中禁重复点击、保留输入；容量满/网络失败重试沿用请求键，编辑形成新键。成功打开详情并更新列表。 |
| Detail header | 标题、ID（可复制）、状态/更新时间、worker、工作区、来源；授权时可回原聊天。显示权限/审核提示和 `allowed_actions`；权限不足是只读，不是「任务不存在」。加载与错误不掩盖已显示 trace。Web deep link 以 task id 导航；VS Code 用 host command 打开或聚焦同一面板，不接受远程给定的命令 URI。 |
| Main trace | 只读 composer，不支持假装发送/恢复 worker。原始指令在顶，虚拟滚动列表与「加载前文」；worker 的用户可见文本、plan、tool call/result、diff、状态与未知更新有同套 renderer。保留定位/滚动锚点；非底部不抢滚动，显示新事件计数。显示重连、历史不完整、执行已结束、任务完成/待审核四类独立反馈。 |
| Review & actions | 详情右栏；窄 Web 或 VS Code 窄窗口折到标题下的「产物与审核」可展开区。显示 commit 列表/diff、目标分支、产物路径或 general 结果、待清理说明和原因。`approve/reject/complete/cancel` 根据状态和权限出现，点开确认卡再执行：同屏展示任务、作用对象与影响；高影响动作默认焦点放取消。不把审核按钮做成聊天指令或让模型点击。 |
| Live permission | 复用 ACP 权限卡，显示任务 ID、操作标题/范围、有效期，operator 才能允许一次/拒绝；viewer 看脱敏待处理状态。页面没打开时列表有待处理数，点入定位到权限卡；关闭/重连可重新见到仍有效请求，另一个页面已处理则本地卡锁定并更新说明。 |
| Chat handoff | 基于受信 dispatcher 受理回执显示「已派发」引用卡（ID、worker、初始状态，点击打开详情）。由 daemon 记录的可见 task ref 做事件呈现，在同会话重放仍能点击；不把模型随手输出的链接当受信动作。目标不可读时提示权限/已不可用，不泄漏其他任务。 |

## Status and actions

| View state | Enabled operator actions / feedback |
| --- | --- |
| `queued`, `dispatching`, `working` | Cancel（说明可能立即停止 worker）；请求成功展示「取消中」，只在实际状态到达后展示「已取消」。直播权限是单独提示，不伪造新任务状态。 |
| `awaiting_review` | 代码：Approve（预览目标与提交、仅快进）、Reject、人工合并后 Complete；没 commit 只允许按无产物拒绝/结束。general：Approve/Reject，不出现 Git 文案。出现不可快进说明，引导用户手工验证；不显示重试自动合并。 |
| `merging` | 按钮禁用、显示持久操作状态；若已验证合入且清理挂起，显示「重试收尾」。 |
| `done`, `rejected`, `failed`, `cancelled` | 只读状态与可用产物；cleanup 仍 pending 时只显示「重试清理」（按权限确认）。不提供重跑或重新合并。 |
| `stale_revision` / 权限临时失效 / 断线 | 停用写按钮并留住当前视图；刷新后重新核对和确认，禁止静默提交相同动作的新版本。网络写超时显示「结果待确认」复用请求键，直到拿到回执。 |

## Browser/IPC messages and ownership

| Path | Typed contract |
| --- | --- |
| Existing control-panel channel | 新命令 `dispatcherCatalogQuery{requestId,filters,cursor?}`、`dispatcherPreview{requestId,workspaceId,kind,worker?,prompt}`、`dispatcherCreate{requestId,workspaceId,kind,worker?,prompt,previewId,requestKey}`；结果用 `dispatcherCatalogPage` / `dispatcherPreviewed` / `dispatcherCreated` / `dispatcherRequestError` 匹配 requestId，附 `{capabilities,loading,stale}`。workers/workspaces 随 create dialog 惰性读，走 `dispatcherOptionsQuery` / `dispatcherOptions`。本地主机对前端可调用动作做 allowlist。 |
| Existing task channel / TaskPanel IPC | init + `taskHeader`，`taskReview{taskId,revision,...}`，`taskTraceEnvelope{epoch,seq,update}` 或 `taskTraceState`；`taskLoadEarlier{requestId,beforeSeq,epoch}` / `taskHistoryPage`；`taskAction{requestId,action,expectedRevision,reviewRevision?,requestKey}` / `taskActionResult`；复用权限显示/应答消息，携带 task/permission 关联并严格校验当前面板。 |
| Host disposal/reconnect | 宿主检查视图与 id/权限绑定、过滤过期 requestId；同任务 observer 建立延迟时，如果 view 已关闭立即释放。Web WS 和 VS Code host 重连都按最后连续 seq 接续；没有 host checkpoint 时走首次查询。列表仅在可见/活动时合并刷新（活动任务有界轮询，操作成功立即失效一次，不对每个 task N+1 查询），切页保留筛选。 |

- UI 不暴露 stdout 诊断、授权票据或不受验证的路径/链接。后端数据永远按文本处理；Markdown/diff 按现有安全渲染规则，拒绝来自 worker 输出的任意 HTML、`command:` 或本机文件跳转。
- 全键盘可达：对话框焦点归还触发点；确认/取消可键盘操作；状态不靠颜色单独表达；屏幕阅读器公告批量更新而不是读每个 token。窄宽度维持 trace 的可读宽度，长行独立滚动。深浅色沿用既有主题变量，不造独立视觉系统。
- 能力发现：未编译/未启用隐藏 Task 能力，不影响 Agent Chat；正常兼容的旧 daemon 可显示现有旧视图但不假装支持新的人审操作；新模式授权失败或协议不兼容明确提示更新/配对，绝不回退到未授权写路径。两端共享同版本的 wire fixtures。
