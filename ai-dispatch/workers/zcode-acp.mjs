#!/usr/bin/env node
/**
 * zcode-acp：把 ZCode（zcode.cjs app-server，"ZCode Protocol"）桥成 ACP agent，
 * 供 goworker dispatcher 作为 worker 派发任务（ai-dispatch WorkerSpec 直启）。
 *
 * ZCode Protocol（实测逆向，2026-11-16，zcode.cjs 0.17.1）：
 *   - 行分隔 JSON，无 jsonrpc 信封；请求 {id,method,params}、应答 {id,result}、
 *     通知 {method,params}；server 会反向请求客户端（必须应答）。
 *   - session/create {workspace:{workspaceKey,workspacePath}} → result.session.sessionId
 *   - session/send {sessionId,content} → result.accepted；随后经
 *     session/subscribe {sessionId,deliveryKind:"desktop-continuous"} 订阅
 *     session/event 通知：type ∈ model.streaming(kind text_delta/thinking_delta)、
 *     turn.started、turn.completed{response,resultType}、session.updated、
 *     session.titleUpdated、工具调用类（待实测补全）。
 *   - server→client：session/requestRuntimePreferences → {nativeSearchEnhancementsEnabled:false}；
 *     interaction/requestOfficialMcpAuthHeaders → {}。
 *   - 权限：zcode --mode build 会反向请求客户端审批（interaction/*，形状待实测），
 *     适配器转发为 ACP session/request_permission；孤儿请求回空 result 兜底。
 *
 * ACP 侧：仅实现 dispatcher 用到的最小面——initialize / session/new /
 * session/load(→resume) / session/prompt(+cancel)；fs 能力声明为不支持
 * （worker 的文件读写走 zcode 自己的 shell 工具）。
 */
import { spawn } from "node:child_process";
import { appendFileSync } from "node:fs";

const ZCODE_CJS = process.env.ZCODE_CJS ?? "/Applications/ZCode.app/Contents/Resources/glm/zcode.cjs";
const ZCODE_MODE = process.env.ZCODE_MODE ?? "build";

/** ACP 常量（不引 SDK，保持单文件可执行）。 */
const PROTOCOL_VERSION = 1;
const STOP_END_TURN = "end_turn";
const STOP_CANCELLED = "cancelled";

// ---- stdin 行分割（ACP 侧） ----
let acpBuf = "";
process.stdin.setEncoding("utf8");
process.stdout.setEncoding("utf8");

// ACP = JSON-RPC 2.0（daemon 的 ai-acp 是标准信封），应答与通知都带 jsonrpc:"2.0"。
const sendAcp = (msg) => {
    if (process.env.ZCODE_ACP_DEBUG === "1" && msg.method === "session/update") {
        appendFileSync(
            process.env.ZCODE_ACP_DEBUG_LOG ?? "/tmp/zcode-probe/adapter-debug.log",
            JSON.stringify({ outboundUpdate: msg.params?.update?.sessionUpdate, status: msg.params?.update?.status, toolCallId: msg.params?.update?.toolCallId }) + "\n",
        );
    }
    process.stdout.write(JSON.stringify(msg) + "\n");
};
const respondAcp = (id, result) => sendAcp({ jsonrpc: "2.0", id, result });
const respondAcpError = (id, code, message) => sendAcp({ jsonrpc: "2.0", id, error: { code, message } });

// ---- zcode app-server 子进程（懒建，一个 ACP 会话一个） ----
let zcode = null;
let zcodeBuf = "";
const zcodePending = new Map(); // id → {resolve, reject}
let zcodeNextId = 1;
/** 当前 ACP sessionId（= zcode sessionId）→ 事件回调上下文。 */
let activeSession = null; // { acpSessionId, zcodeSessionId, done }

function startZcode(cwd) {
    if (zcode !== null) return;
    zcode = spawn("node", [ZCODE_CJS, "app-server", ...(cwd ? ["--cwd", cwd] : [])], {
        stdio: ["pipe", "pipe", "pipe"],
    });
    zcode.stdout.setEncoding("utf8");
    zcode.stderr.setEncoding("utf8");
    zcode.stderr.on("data", (c) => process.stderr.write(`[zcode-acp stderr] ${c}`));
    zcode.stdout.on("data", (chunk) => {
        zcodeBuf += chunk;
        let idx;
        while ((idx = zcodeBuf.indexOf("\n")) >= 0) {
            const line = zcodeBuf.slice(0, idx).trim();
            zcodeBuf = zcodeBuf.slice(idx + 1);
            if (line.length === 0) continue;
            let msg;
            try {
                msg = JSON.parse(line);
            } catch {
                continue;
            }
            handleZcodeMessage(msg);
        }
    });
    zcode.on("exit", () => {
        // zcode 挂了：若 prompt 在途，ACP 侧报错收尾
        if (activeSession?.done === false && activeSession?.resolvePrompt) {
            activeSession.resolvePrompt(STOP_CANCELLED);
            activeSession.resolvePrompt = undefined;
        }
        zcode = null;
    });
}

function zcodeRequest(method, params) {
    return new Promise((resolve, reject) => {
        const id = zcodeNextId++;
        zcodePending.set(id, { resolve, reject });
        zcode.stdin.write(JSON.stringify({ id, method, params }) + "\n");
    });
}

function handleZcodeMessage(msg) {
    // server 反向请求：已知方法给已知应答，未知方法回空 result（协议要求必答）。
    if (msg.id !== undefined && msg.method !== undefined) {
        appendFileSync(
            process.env.ZCODE_ACP_DEBUG_LOG ?? "/tmp/zcode-probe/adapter-debug.log",
            JSON.stringify({ serverRequest: msg.method, params: msg.params }) + "\n",
        );
        if (msg.method === "session/requestRuntimePreferences") {
            sendZcode({ id: msg.id, result: { nativeSearchEnhancementsEnabled: false } });
        } else if (msg.method === "interaction/requestPermission") {
            // zcode 的工具审批 → ACP session/request_permission → 宿主策略
            //（无人值守 deny / ask 转订阅者）。应答取被选中 option 的 zcode response。
            forwardPermission(msg);
        } else {
            sendZcode({ id: msg.id, result: {} });
        }
        return;
    }
    // server 应答（client 请求的 result/error）
    if (msg.id !== undefined) {
        const pending = zcodePending.get(msg.id);
        if (pending !== undefined) {
            zcodePending.delete(msg.id);
            if (msg.error !== undefined) pending.reject(new Error(msg.error.message ?? JSON.stringify(msg.error)));
            else pending.resolve(msg.result);
        }
        return;
    }
    // 通知：session/event → ACP session/update；state.updated → turn 完成判定
    if (msg.method === "session/event") {
        handleSessionEvent(msg.params);
    }
}

function sendZcode(obj) {
    zcode?.stdin.write(JSON.stringify(obj) + "\n");
}

// ---- 权限转发：zcode interaction/requestPermission → ACP session/request_permission ----
/** serverRequestId → zcode options（应答时按 ACP 选中的 optionId 找 zcode response）。 */
const pendingPermissions = new Map();
let acpNextId = 1;

function acpRequest(method, params) {
    return new Promise((resolve, reject) => {
        const id = `zc-${acpNextId++}`;
        pendingPermissions.set(id, { resolve, reject, method });
        sendAcp({ jsonrpc: "2.0", id, method, params });
    });
}

function forwardPermission(msg) {
    const options = Array.isArray(msg.params?.options) ? msg.params.options : [];
    const firstInput = msg.params?.input ?? {};
    const inputSummary = Object.entries(firstInput)
        .slice(0, 2)
        .map(([k, v]) => `${k}=${String(v).slice(0, 40)}`)
        .join(" ");
    const title = `${msg.params?.sessionId?.slice(0, 0) ?? ""}${options[0]?.name ?? "工具审批"}${inputSummary.length > 0 ? ` ${inputSummary}` : ""}`.trim();
    const acpOptions = options
        .filter((o) => typeof o.optionId === "string" && o.optionId.length > 0)
        .map((o) => ({ optionId: o.optionId, ...(o.name !== undefined ? { name: o.name } : {}), ...(o.kind !== undefined ? { kind: o.kind } : {}) }));
    if (acpOptions.length === 0) {
        // 没有可转发的选项：按取消处理，zcode 侧给 deny 兜底
        const deny = options.find((o) => o.kind === "deny") ?? options[options.length - 1];
        sendZcode({ id: msg.id, ...(deny?.response !== undefined ? { result: deny.response } : { result: { decision: "deny", reason: "no options" } }) });
        return;
    }
    acpRequest("session/request_permission", {
        sessionId: activeSession?.acpSessionId ?? "",
        toolCall: { toolCallId: firstInput.toolCallId ?? msg.params?.requestId ?? "unknown", title },
        options: acpOptions,
    })
        .then((response) => {
            const outcome = response?.outcome;
            const selectedId = outcome?.outcome === "selected" ? outcome.optionId : undefined;
            const chosen =
                selectedId !== undefined
                    ? options.find((o) => o.optionId === selectedId)
                    : options.find((o) => o.kind === "deny") ?? options[options.length - 1];
            sendZcode({
                id: msg.id,
                ...(chosen?.response !== undefined
                    ? { result: chosen.response }
                    : { result: { decision: "deny", reason: "permission cancelled" } }),
            });
        })
        .catch(() => {
            const deny = options.find((o) => o.kind === "deny") ?? options[options.length - 1];
            sendZcode({ id: msg.id, ...(deny?.response !== undefined ? { result: deny.response } : { result: { decision: "deny" } }) });
        });
}

// ---- session/event → ACP session/update 映射 ----
function handleSessionEvent(params) {
    const session = activeSession;
    if (session === null || params.sessionId !== session.zcodeSessionId) {
        return;
    }
    const type = params.type;
    if (process.env.ZCODE_ACP_DEBUG === "1") {
        appendFileSync(
            process.env.ZCODE_ACP_DEBUG_LOG ?? "/tmp/zcode-probe/adapter-debug.log",
            JSON.stringify({ type, payload: params.payload, seq: params.seq }) + "\n",
        );
    }
    const payload = params.payload ?? {};
    const update = (body) =>
        sendAcp({ jsonrpc: "2.0", method: "session/update", params: { sessionId: session.acpSessionId, update: body } });
    switch (type) {
        case "model.streaming": {
            if (payload.kind === "text_delta" && typeof payload.delta === "string" && payload.delta.length > 0) {
                update({ sessionUpdate: "agent_message_chunk", content: { type: "text", text: payload.delta } });
            } else if (payload.kind === "thinking_delta" && typeof payload.delta === "string" && payload.delta.length > 0) {
                update({ sessionUpdate: "agent_thought_chunk", content: { type: "text", text: payload.delta } });
            }
            // done=true 的终结 delta 不另发（turn.completed 收尾）
            break;
        }
        case "turn.completed":
        case "turn.failed": {
            if (session.done === false && session.resolvePrompt) {
                const failed = type === "turn.failed" || payload.resultType === "error";
                session.resolvePrompt(failed ? STOP_CANCELLED : STOP_END_TURN);
                session.resolvePrompt = undefined;
            }
            break;
        }
        case "tool.updated": {
            // zcode 工具生命周期（实测 kind：scheduled → batch 成败汇总；运行中态待补）
            const toolCallId = typeof payload.toolCallId === "string" ? payload.toolCallId : undefined;
            const toolName = typeof payload.toolName === "string" ? payload.toolName : undefined;
            const acpKind = toolName === "Bash" ? "execute" : toolName === "Write" || toolName === "Edit" ? "edit" : toolName === "Read" || toolName === "Grep" ? "read" : "other";
            if (type === "tool.updated" && payload.kind === "scheduled" && toolCallId !== undefined && toolName !== undefined) {
                // 入参在模型流里（inputRef）时拿不到全量，等 permission.requested 回填
                // 结构化 title；这里先给工具名。
                const title =
                    payload.input !== null && payload.input !== undefined && typeof payload.input === "object"
                        ? structuredToolTitle(toolName, payload.input)
                        : toolName;
                update({
                    sessionUpdate: "tool_call",
                    toolCallId,
                    title,
                    kind: acpKind,
                    status: "pending",
                });
                break;
            }
            if (payload.kind === "batch" && Array.isArray(payload.toolCallIds)) {
                const failed = (payload.errorCount ?? 0) > 0;
                const status = failed ? "failed" : "completed";
                for (const id of payload.toolCallIds) {
                    if (typeof id !== "string") continue;
                    update({
                        sessionUpdate: "tool_call_update",
                        toolCallId: id,
                        status,
                        ...(failed ? { content: { type: "text", text: `权限被拒/执行失败（errorCount=${payload.errorCount ?? 0}）` } } : {}),
                    });
                }
                break;
            }
            // 其余 tool.updated 形态（running/completed 单体）暂不映射——实测补全。
            break;
        }
        default:
            // 其余事件（title/telemetry/hooks…）不映射；工具调用类形状待实测后在此补。
            break;
    }
}


/** 结构化工具标题：`Tool({"command":...})` 形状——UI 压缩视图解析出关键信息展示。 */
function structuredToolTitle(toolName, input) {
    if (input !== null && input !== undefined && typeof input === "object") {
        return `${toolName}(${JSON.stringify(input)})`;
    }
    return toolName;
}

// ---- ACP 请求处理 ----
const handlers = {
    initialize(params) {
        return {
            protocolVersion: PROTOCOL_VERSION,
            agentCapabilities: { loadSession: true, promptCapabilities: { audio: false } },
            agentInfo: { name: "zcode", version: "0.17.1" },
            authMethods: [],
        };
    },
    async session_new(params) {
        startZcode(params.cwd);
        const result = await zcodeRequest("session/create", {
            workspace: { workspaceKey: params.cwd ?? "default", workspacePath: params.cwd ?? process.cwd() },
        });
        const zcodeSessionId = result?.session?.sessionId;
        if (typeof zcodeSessionId !== "string" || zcodeSessionId.length === 0) {
            throw new Error(`zcode session/create returned no sessionId: ${JSON.stringify(result).slice(0, 200)}`);
        }
        await zcodeRequest("session/subscribe", {
            sessionId: zcodeSessionId,
            deliveryKind: "desktop-continuous",
        });
        const acpSessionId = zcodeSessionId;
        activeSession = { acpSessionId, zcodeSessionId, done: true };
        return { sessionId: acpSessionId, modes: { currentModeId: ZCODE_MODE, availableModes: [{ id: ZCODE_MODE, name: "zcode build" }] } };
    },
    async session_load(params) {
        startZcode(params.cwd);
        const result = await zcodeRequest("session/resume", {
            sessionId: params.sessionId,
            workspace: { workspaceKey: params.cwd ?? "default", workspacePath: params.cwd ?? process.cwd() },
        });
        const zcodeSessionId = result?.session?.sessionId ?? params.sessionId;
        await zcodeRequest("session/subscribe", { sessionId: zcodeSessionId, deliveryKind: "desktop-continuous" });
        activeSession = { acpSessionId: params.sessionId, zcodeSessionId, done: true };
        return { sessionId: params.sessionId, modes: { currentModeId: ZCODE_MODE, availableModes: [{ id: ZCODE_MODE, name: "zcode build" }] } };
    },
    async session_prompt(params) {
        const session = activeSession;
        if (session === null || session.acpSessionId !== params.sessionId) {
            throw new Error(`zcode-acp: unknown session ${params.sessionId}`);
        }
        const text = (params.prompt ?? [])
            .map((block) => (block.type === "text" ? block.text : `[${block.type}]`))
            .join("\n");
        const donePromise = new Promise((resolve) => {
            session.resolvePrompt = resolve;
            session.done = false;
        });
        const accepted = await zcodeRequest("session/send", { sessionId: session.zcodeSessionId, content: text });
        if (accepted?.accepted === false) {
            session.done = true;
            return { stopReason: STOP_CANCELLED };
        }
        const stopReason = await donePromise;
        session.done = true;
        return { stopReason };
    },
    async session_cancel(params) {
        const session = activeSession;
        if (session !== null && session.acpSessionId === params.sessionId) {
            await zcodeRequest("session/stop", { sessionId: session.zcodeSessionId }).catch(() => undefined);
            if (session.done === false && session.resolvePrompt) {
                session.resolvePrompt(STOP_CANCELLED);
                session.resolvePrompt = undefined;
                session.done = true;
            }
        }
        return {};
    },
};

// ---- ACP stdin 主循环 ----
process.stdin.on("data", (chunk) => {
    acpBuf += chunk;
    let idx;
    while ((idx = acpBuf.indexOf("\n")) >= 0) {
        const line = acpBuf.slice(0, idx).trim();
        acpBuf = acpBuf.slice(idx + 1);
        if (line.length === 0) continue;
        let msg;
        try {
            msg = JSON.parse(line);
        } catch {
            continue;
        }
        handleAcpMessage(msg);
    }
});

function handleAcpMessage(msg) {
    // ACP client 对本适配器 request_permission 的裁决应答
    if (msg.id !== undefined && msg.method === undefined && pendingPermissions.has(msg.id)) {
        const pending = pendingPermissions.get(msg.id);
        pendingPermissions.delete(msg.id);
        pending.resolve(msg.result);
        return;
    }
    if (msg.id === undefined || msg.method === undefined) {
        return; // 其余 ACP 通知：当前不消费
    }
    const methodKey = msg.method.replaceAll("/", "_");
    const handler = handlers[methodKey];
    if (handler === undefined) {
        respondAcpError(msg.id, -32601, `Method not found: ${msg.method}`);
        return;
    }
    Promise.resolve()
        .then(() => handler(msg.params ?? {}))
        .then(
            (result) => respondAcp(msg.id, result),
            (error) => respondAcpError(msg.id, -32000, error instanceof Error ? error.message : String(error)),
        );
}

process.stdin.on("end", () => {
    zcode?.kill("SIGKILL");
    process.exit(0);
});
