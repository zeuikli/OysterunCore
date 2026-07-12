# Droid stream-jsonrpc 回放 fixtures

> **狀態：SYNTHETIC（合成資料）** — 這些 JSONL 由 Factory TS SDK 的 Zod schema 形狀
> （`droid-sdk-typescript` protocol `1.66.0`）推導而來，**不是**真實 `droid exec` 的錄製輸出。
> Phase 0（PLAN Part E）以真實 CLI 錄製後，這些檔案將被實錄取代並回填所有 ⚠️UNCONFIRMED 欄位。

JSONL 無法承載註解，故本說明置於此 README。

## 檔案格式（wire messages，server→client 視角）

每行是 droid CLI 在 `--output-format stream-jsonrpc` 下寫到 stdout 的一則 Factory envelope
JSON（見 PLAN Part A1）。回放測試 `droid-adapter.replay-test.mjs` 依下列約定驅動假 process：

- **第一行 `type:"response"`** = `initialize_session` / `load_session` 的結果。回放 harness 會在收到
  adapter 送出的 `initialize_session` 請求時，把此行的 `id` 重蓋為該請求實際 id 後回送。
- **`type:"notification"` 行** = `droid.session_notification` 事件流（turn 生命週期主體）。在 adapter
  送出 `add_user_message` 之後依序回放。
- **`type:"request"` 行**（如 `droid.request_permission` / `droid.ask_user`）= server→client 請求。
  回放到此行後 harness **暫停**，等 adapter 對該 id 寫回 response 才續放後續行——模擬真實 request/response 往返。

client→server 請求（`add_user_message`、`interrupt_session`、`close_session`）的 ack response
由 harness 即時合成（`{}`），不放進 fixture。

## Fixtures 清單

| 檔 | 對應測試場景 | 重點 |
|---|---|---|
| `success-turn.jsonl` | happy turn | **idle-before-final quirk**：`idle` 早於最後一則 assistant `create_message`。turn 只在兩者都到後完成一次。 |
| `permission-roundtrip.jsonl` | permission 往返 | 含 `droid.request_permission`（options: proceed_once/proceed_always/cancel）。測 allow=true→proceed_once、allow=false→cancel。 |
| `interrupt.jsonl` | interrupt / process exit mid-turn | 只串 thinking，無 terminal 訊息；測 `interrupt()`→interrupted 與 proc exit→failed。 |
| `error-exit.jsonl` | error notification | `error` variant（`errorType: ProcessExitError`）→ runtime.error + turn.completed(failed)。 |
| `unknown-notification.jsonl` | 未知 variant pass-through | 含 schema 外的 `some_future_variant_not_in_schema` 與 `session_token_usage_changed`；parser 不 crash，原樣轉包 session.notice。 |

## 待 Phase 0 回填的 ⚠️UNCONFIRMED

- `assistant_text_delta` 是否預設出現（V4）——目前 fixture 走 final-only。
- `add_user_message` 是否需 `sessionId` 欄位（V2）。
- `load_session` resume 是否需 CLI `-s`（V3）。
- `request_permission.options[]` 各 autonomy 級別的實際內容（V7）。
- 真實 `factoryProtocolVersion` 值（此處固定 `1.66.0` 為 schema 快照版本）。
