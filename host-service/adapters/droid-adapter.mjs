import { spawn } from "child_process";
import { EventEmitter } from "events";

const DROID_PROVIDER_ID = "droid";
const DROID_TRANSPORT = "stream-jsonrpc";
const STOP_SIGKILL_DELAY_MS = 5000;
const STDERR_RING_BUFFER_LIMIT_BYTES = 16 * 1024;
// A6 quirk 防呆：idle 先於 terminal assistant message 抵達時緩衝等待；
// 反向（assistant 先到、idle 一直不到）以逾時保底完成 turn，避免卡死。
const TURN_COMPLETION_TIMEOUT_MS = 10_000;

// ---------------------------------------------------------------------------
// 輔助函式
// ---------------------------------------------------------------------------

// 合併 create_message content[] 內所有 { type: "text" } block 的文字。
export function extractTextContent(content) {
  if (typeof content === "string") return content;
  if (!Array.isArray(content)) return "";
  const parts = [];
  for (const block of content) {
    if (!block || typeof block !== "object") continue;
    if (block.type === "text" && typeof block.text === "string") {
      parts.push(block.text);
    }
  }
  return parts.join("");
}

// tool_result content 字串化：string 直通、其餘 JSON.stringify（無法序列化則 String()）。
export function stringifyDroidToolContent(content) {
  if (content == null) return "";
  if (typeof content === "string") return content;
  try {
    return JSON.stringify(content);
  } catch {
    return String(content);
  }
}

// C3 動態層：回應時只回傳 request options[] 中真實存在的 value，勿自行發明。
// allow=true → 偏好 proceed_once，否則第一個 option；allow=false → 偏好 cancel，否則最後一個。
export function pickDroidPermissionOption(options, allow) {
  const list = Array.isArray(options) ? options : [];
  const values = list
    .map((opt) => (opt && typeof opt.value === "string" ? opt.value : null))
    .filter((v) => typeof v === "string" && v.length > 0);
  if (values.length === 0) {
    // 無可用 option：回退到協議常量（forward-compat 允許任意字串）。
    return allow ? "proceed_once" : "cancel";
  }
  if (allow) {
    return values.includes("proceed_once") ? "proceed_once" : values[0];
  }
  return values.includes("cancel") ? "cancel" : values[values.length - 1];
}

// ask_user 回應正規化：組 [{ index, question, answer }]。
// answers 可為 UI 陣列（[{ index, answer }]）或 map（{ [index]: answer }）。
export function normalizeDroidAskUserAnswers(questions, answers) {
  const qs = Array.isArray(questions) ? questions : [];
  const byIndex = new Map();
  if (Array.isArray(answers)) {
    for (const entry of answers) {
      if (!entry || typeof entry !== "object") continue;
      if (entry.index != null) byIndex.set(String(entry.index), entry.answer);
    }
  } else if (answers && typeof answers === "object") {
    for (const [key, value] of Object.entries(answers)) {
      byIndex.set(String(key), value);
    }
  }
  return qs.map((q) => {
    const index = q && q.index != null ? q.index : null;
    const question = q && typeof q.question === "string" ? q.question : "";
    let answer = index != null ? byIndex.get(String(index)) : undefined;
    if (answer === undefined && byIndex.size > 0) {
      // 單題無明確 index 對應時，取第一個提供的答案。
      answer = byIndex.values().next().value;
    }
    return { index, question, answer: answer == null ? "" : String(answer) };
  });
}

// ---------------------------------------------------------------------------
// JSON-RPC line client（Factory envelope 版：帶 "type" 欄位區分 request/response/notification）
// 與 claude-code-adapter 的純 JSON-RPC client 不共用，只沿用逐行緩衝結構。
// ---------------------------------------------------------------------------

export class DroidRpcClient {
  constructor(proc, { onNotification, onServerRequest, onParseError } = {}) {
    this.proc = proc;
    this.pending = new Map(); // id -> { resolve, reject }
    this.nextId = 1;
    this._buf = "";
    this.onNotification = onNotification || null;
    this.onServerRequest = onServerRequest || null;
    this.onParseError = onParseError || null;
    proc.stdout.on("data", (chunk) => this._onData(chunk));
  }

  _onData(chunk) {
    this._buf += chunk.toString("utf8");
    let idx;
    while ((idx = this._buf.indexOf("\n")) >= 0) {
      const line = this._buf.slice(0, idx).trim();
      this._buf = this._buf.slice(idx + 1);
      if (!line) continue;
      let msg;
      try {
        msg = JSON.parse(line);
      } catch {
        // 非 JSON 行（CLI banner/warning）：C1#16 忽略。
        this.onParseError?.(line);
        continue;
      }
      this._dispatch(msg);
    }
  }

  _dispatch(msg) {
    if (!msg || typeof msg !== "object") return;
    if (msg.type === "response") {
      const entry = this.pending.get(String(msg.id));
      if (!entry) return;
      this.pending.delete(String(msg.id));
      if (msg.error) {
        entry.reject(
          Object.assign(new Error(msg.error.message || "droid rpc error"), {
            code: msg.error.code,
            data: msg.error.data,
          })
        );
      } else {
        entry.resolve(msg.result ?? {});
      }
      return;
    }
    if (msg.type === "notification") {
      return this.onNotification?.(msg.method, msg.params || {});
    }
    if (msg.type === "request") {
      return this.onServerRequest?.(msg);
    }
  }

  request(method, params = {}) {
    const id = String(this.nextId++);
    const payload = { jsonrpc: "2.0", type: "request", id, method, params };
    return new Promise((resolve, reject) => {
      this.pending.set(id, { resolve, reject });
      try {
        this.write(payload);
      } catch (err) {
        this.pending.delete(id);
        reject(err);
      }
    });
  }

  respond(id, result) {
    this.write({ jsonrpc: "2.0", type: "response", id: String(id), result });
  }

  respondError(id, code, message) {
    this.write({
      jsonrpc: "2.0",
      type: "response",
      id: id == null ? null : String(id),
      error: { code, message },
    });
  }

  write(obj) {
    if (!this.proc.stdin || !this.proc.stdin.writable) {
      throw new Error("droid stdin not writable");
    }
    this.proc.stdin.write(JSON.stringify(obj) + "\n");
  }

  failAllPending(err) {
    for (const { reject } of this.pending.values()) reject(err);
    this.pending.clear();
  }
}

// ---------------------------------------------------------------------------
// Adapter
// ---------------------------------------------------------------------------

export class DroidAdapter {
  constructor(options = {}) {
    this.command = options.command || "droid";
    this.getConfiguredCommandFn =
      typeof options.getConfiguredCommand === "function"
        ? options.getConfiguredCommand
        : null;
    this.spawnFn = options.spawnFn || spawn;
    this.providerId = DROID_PROVIDER_ID;
    this.capabilities = {
      interactiveSession: true,
      resume: true, // Phase 0 V3 若否 → 改 false 並同步 registry
      permissionResponses: true,
      historyImport: false,
      interrupt: true,
      workspacePolicy: true,
    };
  }

  getConfiguredCommand() {
    if (!this.getConfiguredCommandFn) return null;
    const value = this.getConfiguredCommandFn();
    return typeof value === "string" && value.trim() ? value.trim() : null;
  }

  resolveCommand() {
    return this.getConfiguredCommand() || this.command;
  }

  startSession({
    sessionId,
    cwd,
    agentId,
    resumeSessionId,
    model,
    reasoningEffort,
    approvalPolicy,
    dangerousMode,
    imageInputEnabled,
    native,
    runtimeEnv,
    turnCompletionTimeoutMs,
  } = {}) {
    const extraArgs = Array.isArray(native?.args) ? native.args : [];
    const mergedEnv =
      runtimeEnv && typeof runtimeEnv === "object" && !Array.isArray(runtimeEnv)
        ? { ...process.env, ...runtimeEnv }
        : { ...process.env };
    const args = [
      "exec",
      "--input-format",
      "stream-jsonrpc",
      "--output-format",
      "stream-jsonrpc",
      ...extraArgs,
    ];
    // V3 結果若要求 CLI 層 resume：resumeSessionId && args.push("-s", resumeSessionId)
    const proc = this.spawnFn(this.resolveCommand(), args, {
      cwd,
      stdio: ["pipe", "pipe", "pipe"],
      env: mergedEnv,
    });
    return new DroidSession(sessionId, proc, {
      cwd,
      agentId,
      resumeSessionId,
      model,
      reasoningEffort,
      autonomyLevel: approvalPolicy, // C3 靜態層
      dangerousMode,
      imageInputEnabled,
      turnCompletionTimeoutMs,
    });
  }

  sendMessage(session, payload) {
    session.send(payload);
  }

  respondToControl(session, payload) {
    return session.respondToControl(payload);
  }

  stopSession(session) {
    session.stop();
  }

  interruptSession(session) {
    return session.interrupt();
  }

  killSession(session) {
    session.kill();
  }

  supportsInteractiveSession() {
    return true;
  }

  supportsResume() {
    return this.capabilities.resume;
  }

  supportsPermissionResponses() {
    return true;
  }
}

// ---------------------------------------------------------------------------
// Session
// ---------------------------------------------------------------------------

export class DroidSession extends EventEmitter {
  constructor(id, proc, options = {}) {
    super();
    this.id = id;
    this.proc = proc;
    this.cwd = options.cwd;
    this.agentId = options.agentId;
    this.provider = DROID_PROVIDER_ID;
    this.transport = DROID_TRANSPORT;
    this.model = options.model || null;
    this.reasoningEffort = options.reasoningEffort || null;
    this.providerResumeId = options.resumeSessionId || null;
    this.providerThreadId = this.providerResumeId;
    this.providerProtocolVersion = null; // R2：記錄 factoryProtocolVersion 供診斷
    this.availableModels = [];
    this.alive = true;

    this._ready = false;
    this._turnSequence = 0;
    this._activeTurnId = null;
    this._pendingIdle = false; // A6 quirk 緩衝
    this._sawTerminalAssistant = false;
    this._completionTimer = null;
    this._turnCompletionTimeoutMs =
      Number.isFinite(options.turnCompletionTimeoutMs) &&
      options.turnCompletionTimeoutMs > 0
        ? options.turnCompletionTimeoutMs
        : TURN_COMPLETION_TIMEOUT_MS;
    this._pendingControls = new Map(); // requestId -> { kind, subtype, params }
    this._pendingMessages = []; // codex drainPendingMessages 模式
    this._toolCallNames = new Map(); // toolUseId -> name（tool.result 回填 name）
    this._deltaBuffers = new Map(); // messageId:blockIndex -> collected delta（收集不發，見策略）
    this._sending = false;
    this._terminatingIntentionally = false;

    this._stderrBuf = Buffer.alloc(0);

    this.rpc = new DroidRpcClient(proc, {
      onNotification: (method, params) => this._onNotification(method, params),
      onServerRequest: (msg) => this._onServerRequest(msg),
      onParseError: () => {
        /* 非 JSON 行忽略（C1#16）；此處保留鉤子供除錯 */
      },
    });

    proc.stderr?.on("data", (chunk) => this._appendStderr(chunk));
    proc.on("exit", (code) => this._onProcExit(code));
    proc.on("error", (err) =>
      this._emitRuntimeError(`droid spawn error: ${err?.message || err}`)
    );

    this._initialize(options);
  }

  _appendStderr(chunk) {
    const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(String(chunk), "utf8");
    this._stderrBuf = Buffer.concat([this._stderrBuf, buf]);
    if (this._stderrBuf.length > STDERR_RING_BUFFER_LIMIT_BYTES) {
      this._stderrBuf = this._stderrBuf.slice(
        this._stderrBuf.length - STDERR_RING_BUFFER_LIMIT_BYTES
      );
    }
  }

  _stderrTail() {
    return this._stderrBuf.toString("utf8");
  }

  async _initialize({
    resumeSessionId,
    model,
    reasoningEffort,
    autonomyLevel,
    dangerousMode,
  } = {}) {
    try {
      let result;
      if (resumeSessionId) {
        result = await this.rpc.request("droid.load_session", {
          sessionId: resumeSessionId,
          loadAllMessages: false,
        });
      } else {
        const params = {
          cwd: this.cwd,
          ...(model ? { modelId: model } : {}),
          ...(reasoningEffort ? { reasoningEffort } : {}),
          ...(dangerousMode === true
            ? { skipPermissionsUnsafe: true }
            : autonomyLevel
            ? { autonomyLevel }
            : {}),
        };
        result = await this.rpc.request("droid.initialize_session", params);
      }
      this.providerResumeId = result.sessionId || resumeSessionId || null;
      this.providerThreadId = this.providerResumeId;
      this.model = result.settings?.modelId || this.model;
      this.availableModels = Array.isArray(result.availableModels)
        ? result.availableModels
        : [];
      if (typeof result.factoryProtocolVersion === "string") {
        this.providerProtocolVersion = result.factoryProtocolVersion;
      }
      this._ready = true;
      this.emit("event", {
        type: "session.ready",
        provider: this.provider,
        model: this.model,
        cwd: this.cwd,
        toolsCount: 0,
      });
      this._drainPendingMessages();
    } catch (err) {
      this._emitRuntimeError(
        `droid session initialize failed: ${err?.message || err}${
          this._stderrTail() ? ` | stderr: ${this._stderrTail()}` : ""
        }`
      );
      this.kill();
    }
  }

  // ---- outbound ----

  send(payload) {
    if (!this.alive) throw new Error(`Droid session ${this.id} is not alive`);
    this._pendingMessages.push(payload);
    this._drainPendingMessages();
  }

  async _drainPendingMessages() {
    if (!this._ready || !this.alive || this._sending) return;
    if (this._pendingMessages.length === 0) return;
    if (this._pendingControls.size > 0) return; // control 未決不搶送（codex 慣例）
    if (this._activeTurnId) return; // 單 turn 序列化
    this._sending = true;
    let turnId = null;
    try {
      const payload = this._pendingMessages.shift();
      const text =
        typeof payload === "string" ? payload : payload?.text ?? "";
      turnId = `droid-turn-${++this._turnSequence}`;
      this._activeTurnId = turnId;
      this._pendingIdle = false;
      this._sawTerminalAssistant = false;
      this._deltaBuffers.clear();
      this.emit("event", {
        type: "session.notice",
        provider: this.provider,
        subtype: "turn.started",
        payload: { turn: { id: turnId } },
      });
      await this.rpc.request("droid.add_user_message", { text });
      // （V6 通過後：images 由 payload.images 映射）
    } catch (err) {
      this._completeTurn("failed", err?.message || String(err));
    } finally {
      this._sending = false;
    }
  }

  respondToControl(payload = {}) {
    if (!this.alive) throw new Error(`Session ${this.id} is not alive`);
    const requestId = String(payload.requestId || payload.request_id || "");
    const pending = this._pendingControls.get(requestId);
    if (!pending) throw new Error(`Unknown droid control request: ${requestId}`);
    if (pending.kind === "ask_user") {
      const cancelled = payload.cancelled === true;
      const answers = normalizeDroidAskUserAnswers(
        pending.params.questions,
        payload.answers
      );
      this.rpc.respond(requestId, { cancelled, answers });
    } else {
      if (typeof payload.allow !== "boolean") {
        throw new Error("Droid control response requires boolean allow");
      }
      const options = Array.isArray(pending.params.options)
        ? pending.params.options
        : [];
      const selectedOption = pickDroidPermissionOption(options, payload.allow);
      this.rpc.respond(requestId, { selectedOption });
    }
    this._pendingControls.delete(requestId);
    this._drainPendingMessages();
  }

  async interrupt() {
    if (!this.alive || !this._activeTurnId) return;
    try {
      await this.rpc.request("droid.interrupt_session", {});
    } catch {
      /* 盡力而為 */
    }
    this._completeTurn("interrupted");
  }

  stop() {
    this._terminatingIntentionally = true;
    this.rpc.request("droid.close_session", { reason: "other" }).catch(() => {});
    if (this.proc.stdin && this.proc.stdin.writable) this.proc.stdin.end();
    if (this.alive) {
      this.proc.kill("SIGTERM");
      setTimeout(() => {
        if (this.alive) this.proc.kill("SIGKILL");
      }, STOP_SIGKILL_DELAY_MS);
    }
  }

  kill() {
    this._terminatingIntentionally = true;
    if (this.alive) this.proc.kill("SIGKILL");
  }

  getPendingControlRequests() {
    return [...this._pendingControls.entries()].map(([requestId, pending]) => ({
      provider: this.provider,
      request_id: requestId,
      subtype: pending.subtype,
      payload: pending.params,
    }));
  }

  // ---- inbound ----

  _onNotification(method, params) {
    if (method !== "droid.session_notification") {
      this.emit("event", {
        type: "session.notice",
        provider: this.provider,
        subtype: method,
        payload: params,
      });
      return;
    }
    const n = params?.notification;
    if (!n || typeof n !== "object") return;
    switch (n.type) {
      case "droid_working_state_changed":
        if (n.newState === "idle") {
          this._pendingIdle = true;
          this._maybeCompleteTurn();
        }
        return;
      case "create_message": {
        const msg = n.message || {};
        if (msg.role === "assistant") {
          const text = extractTextContent(msg.content);
          if (text) {
            this.emit("event", {
              type: "message.assistant",
              provider: this.provider,
              text,
              delta: false,
            });
          }
          this._sawTerminalAssistant = true;
          this._maybeCompleteTurn();
        }
        return; // role=user/tool_use 的 create_message 首版忽略（user 回聲）
      }
      case "assistant_text_delta":
      case "thinking_text_delta":
      case "assistant_text_complete":
        this._handleStreamingDelta(n);
        return;
      case "tool_call": {
        const t = n.toolUse || {};
        if (t.id != null) this._toolCallNames.set(t.id, t.name || "tool");
        this.emit("event", {
          type: "tool.call",
          provider: this.provider,
          call_id: t.id || null,
          name: t.name || "tool",
          input: t.input || {},
        });
        return;
      }
      case "tool_result":
        this.emit("event", {
          type: "tool.result",
          provider: this.provider,
          call_id: n.toolUseId || null,
          name: this._toolCallNames.get(n.toolUseId) || "tool",
          content: {
            stdout: stringifyDroidToolContent(n.content),
            stderr: "",
            success: !n.isError,
          },
          is_error: n.isError === true,
        });
        return;
      case "error":
        this._emitRuntimeError(n.message || "droid error");
        if (
          n.errorType === "ProcessExitError" ||
          n.errorType === "ConnectionError"
        ) {
          this._completeTurn("failed", n.message || "droid error");
        }
        return;
      case "session_token_usage_changed":
      case "permission_resolved":
      default:
        // C1#13-15 保底：未知 variant 原樣轉包，絕不 throw。
        this.emit("event", {
          type: "session.notice",
          provider: this.provider,
          subtype: `droid.${n.type}`,
          payload: n,
        });
    }
  }

  // Delta 策略：收集不發。final create_message 一次發全文（codex agentMessage 同款保守起步）。
  // V4 驗證 web-chat 對 delta:true 渲染行為後再開直發。
  _handleStreamingDelta(n) {
    if (n.type === "assistant_text_complete") {
      const key = `${n.messageId}:${n.blockIndex}`;
      this._deltaBuffers.delete(key);
      return;
    }
    if (typeof n.textDelta !== "string") return;
    const key = `${n.messageId}:${n.blockIndex}`;
    this._deltaBuffers.set(key, (this._deltaBuffers.get(key) || "") + n.textDelta);
    // 刻意不 emit：final create_message 才發完整文字一次。
  }

  _onServerRequest(msg) {
    const requestId = String(msg.id);
    const params = msg.params || {};
    if (msg.method === "droid.request_permission") {
      const confirmationType =
        params?.toolUses?.[0]?.confirmationType || "exec";
      this._pendingControls.set(requestId, {
        kind: "permission",
        subtype: confirmationType,
        params,
      });
      this.emit("event", {
        type: "control.request",
        provider: this.provider,
        request_id: requestId,
        subtype: confirmationType,
        payload: params,
      });
      return;
    }
    if (msg.method === "droid.ask_user") {
      this._pendingControls.set(requestId, {
        kind: "ask_user",
        subtype: "user_input",
        params,
      });
      this.emit("event", {
        type: "control.request",
        provider: this.provider,
        request_id: requestId,
        subtype: "user_input",
        payload: params,
      });
      return;
    }
    this.rpc.respondError(
      msg.id,
      -32601,
      `Unsupported droid request: ${msg.method}`
    );
    this._emitRuntimeError(`Unsupported droid request: ${msg.method}`);
  }

  // A6 quirk：idle 與 terminal assistant message 都到才完成 turn。
  _maybeCompleteTurn() {
    if (!this._activeTurnId) return;
    if (this._pendingIdle && this._sawTerminalAssistant) {
      this._completeTurn("completed");
      return;
    }
    // 單訊號逾時防呆（雙向）：idle 或 assistant 只到其一、另一訊號遲遲不來
    // → 逾時保底完成，避免卡死（idle-only 案例：純 tool 活動或空回覆的 turn）。
    if ((this._pendingIdle || this._sawTerminalAssistant) && !this._completionTimer) {
      this._completionTimer = setTimeout(() => {
        this._completionTimer = null;
        if (this._activeTurnId && (this._pendingIdle || this._sawTerminalAssistant)) {
          this._completeTurn("completed");
        }
      }, this._turnCompletionTimeoutMs);
      if (typeof this._completionTimer?.unref === "function") {
        this._completionTimer.unref();
      }
    }
  }

  _completeTurn(status, error = null) {
    const turnId = this._activeTurnId;
    if (!turnId) return;
    if (this._completionTimer) {
      clearTimeout(this._completionTimer);
      this._completionTimer = null;
    }
    this._activeTurnId = null;
    this._pendingIdle = false;
    this._sawTerminalAssistant = false;
    this.emit("event", {
      type: "turn.completed",
      provider: this.provider,
      turn_id: turnId,
      provider_turn_id: turnId,
      provider_turn_id_kind: "host_synthesized_turn_id",
      status,
      ...(error ? { error, display_text: error, text: error } : {}),
    });
    this._drainPendingMessages();
  }

  _emitRuntimeError(message) {
    this.emit("event", {
      type: "runtime.error",
      provider: this.provider,
      error: message,
    });
  }

  _onProcExit(code) {
    if (!this.alive) return;
    this.alive = false;
    if (this._completionTimer) {
      clearTimeout(this._completionTimer);
      this._completionTimer = null;
    }
    this.rpc.failAllPending(new Error(`droid exited (${code})`));
    if (this._activeTurnId && !this._terminatingIntentionally) {
      this._completeTurn(
        "failed",
        `droid process exited with code ${code}${
          this._stderrTail() ? ` | stderr: ${this._stderrTail()}` : ""
        }`
      );
    }
    this.emit("exit", code ?? 0);
  }
}
