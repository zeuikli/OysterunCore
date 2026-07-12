// Standalone replay test for DroidAdapter — no test framework, no npm deps.
// Injects a fake process (EventEmitter stdin/stdout/stderr) that replays droid
// stream-jsonrpc fixture lines, and asserts the Oysterun event sequence emitted
// by the adapter. Exit 0 iff every assertion passes.
//
// Run: node host-service/adapters/droid-adapter.replay-test.mjs

import { EventEmitter } from "events";
import { readFileSync } from "fs";
import {
  DroidAdapter,
  extractTextContent,
  pickDroidPermissionOption,
  normalizeDroidAskUserAnswers,
} from "./droid-adapter.mjs";

// ---------------------------------------------------------------------------
// tiny harness
// ---------------------------------------------------------------------------

let failures = 0;
let passes = 0;
const log = (...a) => console.log(...a);

function assert(cond, message) {
  if (cond) {
    passes += 1;
  } else {
    failures += 1;
    log(`  FAIL: ${message}`);
  }
}

function delay(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

async function waitFor(predicate, { timeout = 2000, label = "condition" } = {}) {
  const start = Date.now();
  while (!predicate()) {
    if (Date.now() - start > timeout) {
      throw new Error(`timeout waiting for ${label}`);
    }
    await delay(5);
  }
}

function loadFixture(name) {
  const url = new URL(`../fixtures/droid/${name}`, import.meta.url);
  return readFileSync(url, "utf8")
    .split("\n")
    .map((l) => l.trim())
    .filter((l) => l.length > 0);
}

// ---------------------------------------------------------------------------
// Fake process + driver
// ---------------------------------------------------------------------------

class FakeStdin {
  constructor(onWrite) {
    this.writable = true;
    this._onWrite = onWrite;
  }
  write(str) {
    if (this._onWrite) this._onWrite(str);
    return true;
  }
  end() {
    this.writable = false;
  }
}

class FakeProc extends EventEmitter {
  constructor(onStdin) {
    super();
    this.stdout = new EventEmitter();
    this.stderr = new EventEmitter();
    this.stdin = new FakeStdin(onStdin);
    this._exited = false;
  }
  emitStdout(line) {
    this.stdout.emit("data", Buffer.from(line, "utf8"));
  }
  emitStderr(text) {
    this.stderr.emit("data", Buffer.from(text, "utf8"));
  }
  kill(_signal) {
    this.simulateExit(null);
  }
  simulateExit(code) {
    if (this._exited) return;
    this._exited = true;
    this.emit("exit", code);
  }
}

// Builds a spawnFn that drives a FakeProc from fixture lines.
// Returns { spawnFn, getProc, capturedResponses } — capturedResponses records
// the type:"response" messages the adapter writes back to server requests.
function makeDriver(fixtureLines) {
  const initResponse = JSON.parse(
    fixtureLines.find((l) => {
      try {
        return JSON.parse(l).type === "response";
      } catch {
        return false;
      }
    })
  );
  const streamLines = fixtureLines.filter((l) => {
    const m = JSON.parse(l);
    return m.type === "notification" || m.type === "request";
  });

  const serverReqWaiters = new Map(); // server-request id -> resolve()
  const capturedResponses = [];
  let procRef = null;

  async function streamTurn(proc) {
    for (const line of streamLines) {
      const msg = JSON.parse(line);
      let waiter = null;
      if (msg.type === "request") {
        waiter = new Promise((resolve) =>
          serverReqWaiters.set(String(msg.id), resolve)
        );
      }
      proc.emitStdout(line + "\n");
      if (waiter) await waiter;
    }
  }

  function onStdin(str) {
    for (const raw of str.split("\n")) {
      const line = raw.trim();
      if (!line) continue;
      let msg;
      try {
        msg = JSON.parse(line);
      } catch {
        continue;
      }
      if (msg.type === "response") {
        // adapter answering a server->client request (permission / ask_user)
        capturedResponses.push({ id: String(msg.id), result: msg.result });
        const resolve = serverReqWaiters.get(String(msg.id));
        if (resolve) {
          serverReqWaiters.delete(String(msg.id));
          resolve();
        }
        continue;
      }
      if (msg.type !== "request") continue;
      const method = msg.method;
      if (method === "droid.initialize_session" || method === "droid.load_session") {
        const result = initResponse.result || {};
        setImmediate(() =>
          procRef.emitStdout(
            JSON.stringify({ jsonrpc: "2.0", type: "response", id: msg.id, result }) + "\n"
          )
        );
      } else if (method === "droid.add_user_message") {
        setImmediate(() => {
          procRef.emitStdout(
            JSON.stringify({ jsonrpc: "2.0", type: "response", id: msg.id, result: {} }) + "\n"
          );
          streamTurn(procRef);
        });
      } else if (
        method === "droid.interrupt_session" ||
        method === "droid.close_session"
      ) {
        setImmediate(() =>
          procRef.emitStdout(
            JSON.stringify({ jsonrpc: "2.0", type: "response", id: msg.id, result: {} }) + "\n"
          )
        );
      }
    }
  }

  const spawnFn = () => {
    procRef = new FakeProc(onStdin);
    return procRef;
  };

  return { spawnFn, getProc: () => procRef, capturedResponses };
}

// Collects session events; returns { session, events, exits, driver }.
function startFixtureSession(fixtureName, startOpts = {}) {
  const fixtureLines = loadFixture(fixtureName);
  const driver = makeDriver(fixtureLines);
  const adapter = new DroidAdapter({ spawnFn: driver.spawnFn });
  const session = adapter.startSession({
    sessionId: "host-sess-1",
    cwd: "/tmp/agent",
    agentId: "agent-1",
    ...startOpts,
  });
  const events = [];
  const exits = [];
  session.on("event", (e) => events.push(e));
  session.on("exit", (code) => exits.push(code));
  return { adapter, session, events, exits, driver };
}

const count = (events, type) => events.filter((e) => e.type === type).length;
const first = (events, type) => events.find((e) => e.type === type);
const indexOf = (events, type) => events.findIndex((e) => e.type === type);

// ---------------------------------------------------------------------------
// Scenarios
// ---------------------------------------------------------------------------

async function scenarioHappyTurn() {
  log("[1] happy turn — idle-before-final ordering");
  const { adapter, session, events } = startFixtureSession("success-turn.jsonl");
  await waitFor(() => events.some((e) => e.type === "session.ready"), {
    label: "session.ready",
  });
  assert(
    session.providerProtocolVersion === "1.66.0",
    `providerProtocolVersion recorded (got ${session.providerProtocolVersion})`
  );
  adapter.sendMessage(session, "please read the file");
  await waitFor(() => events.some((e) => e.type === "turn.completed"), {
    label: "turn.completed",
  });
  // let any stray extra events flush
  await delay(30);

  assert(count(events, "turn.completed") === 1, "exactly one turn.completed");
  const completed = first(events, "turn.completed");
  assert(completed.status === "completed", `status completed (got ${completed?.status})`);
  assert(
    completed.provider_turn_id_kind === "host_synthesized_turn_id",
    "provider_turn_id_kind is host_synthesized_turn_id"
  );

  const assistant = first(events, "message.assistant");
  assert(!!assistant && assistant.text === "Done reading the file.", "assistant final text merged");
  assert(assistant && assistant.delta === false, "assistant emitted as final (delta:false)");

  const call = first(events, "tool.call");
  assert(!!call && call.name === "Read", "tool.call Read emitted");
  const result = first(events, "tool.result");
  assert(!!result && result.name === "Read", "tool.result name backfilled from pending call");
  assert(result && result.content.success === true, "tool.result success true");

  // ordering: completion only after BOTH idle and terminal assistant message.
  assert(
    indexOf(events, "turn.completed") > indexOf(events, "message.assistant"),
    "turn.completed comes after terminal assistant message"
  );
  session.kill();
}

async function scenarioPermission(allow, expectedOption) {
  log(`[2] permission roundtrip — allow=${allow} -> ${expectedOption}`);
  const { adapter, session, events, driver } = startFixtureSession(
    "permission-roundtrip.jsonl"
  );
  session.on("event", (e) => {
    if (e.type === "control.request") {
      adapter.respondToControl(session, { request_id: e.request_id, allow });
    }
  });
  await waitFor(() => events.some((e) => e.type === "session.ready"), {
    label: "session.ready",
  });
  adapter.sendMessage(session, "run the command");
  await waitFor(() => events.some((e) => e.type === "turn.completed"), {
    label: "turn.completed (permission)",
    timeout: 3000,
  });
  await delay(30);

  const control = first(events, "control.request");
  assert(!!control, "control.request emitted");
  assert(control && control.subtype === "exec", `control subtype exec (got ${control?.subtype})`);

  const resp = driver.capturedResponses.find((r) => r.id === "p1");
  assert(!!resp, "adapter wrote a response for request p1");
  const opts = control.payload.options.map((o) => o.value);
  assert(
    resp && resp.result.selectedOption === expectedOption,
    `selectedOption ${expectedOption} (got ${resp?.result?.selectedOption})`
  );
  assert(
    resp && opts.includes(resp.result.selectedOption),
    "selectedOption exists in request options"
  );

  const completed = first(events, "turn.completed");
  assert(completed && completed.status === "completed", "permission turn completed");
  session.kill();
}

async function scenarioInterrupt() {
  log("[3] interrupt path -> turn.completed status interrupted");
  const { adapter, session, events } = startFixtureSession("interrupt.jsonl");
  await waitFor(() => events.some((e) => e.type === "session.ready"), {
    label: "session.ready",
  });
  adapter.sendMessage(session, "long task");
  await waitFor(
    () => events.some((e) => e.type === "session.notice" && e.subtype === "turn.started"),
    { label: "turn.started" }
  );
  await delay(20);
  await adapter.interruptSession(session);
  await waitFor(() => events.some((e) => e.type === "turn.completed"), {
    label: "turn.completed (interrupt)",
  });

  const completed = first(events, "turn.completed");
  assert(completed && completed.status === "interrupted", `status interrupted (got ${completed?.status})`);
  assert(count(events, "turn.completed") === 1, "exactly one turn.completed on interrupt");
  session.kill();
}

async function scenarioExitMidTurn() {
  log("[4] process exit mid-turn -> failed + exit event");
  const { adapter, session, events, exits, driver } = startFixtureSession("interrupt.jsonl");
  await waitFor(() => events.some((e) => e.type === "session.ready"), {
    label: "session.ready",
  });
  adapter.sendMessage(session, "work then die");
  await waitFor(
    () => events.some((e) => e.type === "session.notice" && e.subtype === "turn.started"),
    { label: "turn.started" }
  );
  await delay(20);
  driver.getProc().simulateExit(1);
  await waitFor(() => exits.length > 0, { label: "session exit" });

  const completed = first(events, "turn.completed");
  assert(completed && completed.status === "failed", `status failed (got ${completed?.status})`);
  assert(completed && /exited/.test(completed.error || ""), "failed error mentions exit");
  assert(exits.length === 1 && exits[0] === 1, `exit event code 1 (got ${exits[0]})`);
  assert(session.alive === false, "session marked not alive after exit");
}

async function scenarioUnknownNotification() {
  log("[5] unknown notification -> session.notice pass-through, no crash");
  const { adapter, session, events } = startFixtureSession("unknown-notification.jsonl");
  await waitFor(() => events.some((e) => e.type === "session.ready"), {
    label: "session.ready",
  });
  adapter.sendMessage(session, "hi");
  await waitFor(() => events.some((e) => e.type === "turn.completed"), {
    label: "turn.completed (unknown)",
  });
  await delay(20);

  const notice = events.find(
    (e) =>
      e.type === "session.notice" &&
      e.subtype === "droid.some_future_variant_not_in_schema"
  );
  assert(!!notice, "unknown variant forwarded as session.notice");
  assert(
    notice && notice.payload && notice.payload.count === 7,
    "unknown notification payload preserved"
  );
  const tokenNotice = events.find(
    (e) => e.type === "session.notice" && e.subtype === "droid.session_token_usage_changed"
  );
  assert(!!tokenNotice, "token usage forwarded as session.notice");
  const completed = first(events, "turn.completed");
  assert(completed && completed.status === "completed", "turn still completes after unknown variant");
  session.kill();
}

async function scenarioErrorNotification() {
  log("[6] error notification (ProcessExitError) -> runtime.error + failed turn");
  const { adapter, session, events } = startFixtureSession("error-exit.jsonl");
  await waitFor(() => events.some((e) => e.type === "session.ready"), {
    label: "session.ready",
  });
  adapter.sendMessage(session, "trigger error");
  await waitFor(() => events.some((e) => e.type === "turn.completed"), {
    label: "turn.completed (error)",
  });
  await delay(20);

  assert(!!first(events, "runtime.error"), "runtime.error emitted");
  const completed = first(events, "turn.completed");
  assert(completed && completed.status === "failed", `status failed (got ${completed?.status})`);
  session.kill();
}

function unitChecks() {
  log("[7] helper unit checks");
  assert(
    extractTextContent([
      { type: "text", text: "a" },
      { type: "image", url: "x" },
      { type: "text", text: "b" },
    ]) === "ab",
    "extractTextContent merges only text blocks"
  );
  assert(extractTextContent("plain") === "plain", "extractTextContent string passthrough");

  const opts = [
    { label: "Yes", value: "proceed_once" },
    { label: "Cancel", value: "cancel" },
  ];
  assert(pickDroidPermissionOption(opts, true) === "proceed_once", "pick allow -> proceed_once");
  assert(pickDroidPermissionOption(opts, false) === "cancel", "pick deny -> cancel");
  assert(
    pickDroidPermissionOption([{ value: "only_opt" }], true) === "only_opt",
    "pick allow fallback to first option when proceed_once absent"
  );
  assert(
    pickDroidPermissionOption([{ value: "a" }, { value: "b" }], false) === "b",
    "pick deny fallback to last option when cancel absent"
  );

  const answers = normalizeDroidAskUserAnswers(
    [{ index: 1, question: "Which env?" }],
    [{ index: 1, answer: "dev" }]
  );
  assert(
    answers.length === 1 && answers[0].answer === "dev" && answers[0].question === "Which env?",
    "normalizeDroidAskUserAnswers builds {index,question,answer}"
  );
}

async function scenarioIdleOnlyTimeout() {
  log("[8] idle-only turn (no assistant message) -> timeout guard completes");
  const { adapter, session, events } = startFixtureSession("idle-only.jsonl", {
    turnCompletionTimeoutMs: 60,
  });
  await waitFor(() => events.some((e) => e.type === "session.ready"), {
    label: "session.ready",
  });
  adapter.sendMessage(session, "silent tool-only turn");
  await waitFor(() => events.some((e) => e.type === "turn.completed"), {
    label: "turn.completed via idle-only timeout",
  });
  const completed = first(events, "turn.completed");
  assert(
    completed && completed.status === "completed",
    `idle-only turn completes via timeout (got ${completed?.status})`
  );
  assert(count(events, "message.assistant") === 0, "no assistant message emitted");
  assert(count(events, "turn.completed") === 1, "exactly one turn.completed");
  adapter.killSession(session);
}

// ---------------------------------------------------------------------------
// main
// ---------------------------------------------------------------------------

async function main() {
  await scenarioHappyTurn();
  await scenarioPermission(true, "proceed_once");
  await scenarioPermission(false, "cancel");
  await scenarioInterrupt();
  await scenarioExitMidTurn();
  await scenarioUnknownNotification();
  await scenarioErrorNotification();
  await scenarioIdleOnlyTimeout();
  unitChecks();

  log("");
  log(`Assertions: ${passes} passed, ${failures} failed`);
  if (failures > 0) {
    log("REPLAY TEST FAILED");
    process.exit(1);
  }
  log("REPLAY TEST PASSED");
  process.exit(0);
}

main().catch((err) => {
  log(`REPLAY TEST ERROR: ${err.stack || err.message}`);
  process.exit(1);
});
