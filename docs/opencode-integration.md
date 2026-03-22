# OpenCode Provider Integration

Developer reference for the OpenCode provider in T3 Code. Covers architecture, data flow, event mapping, and common pitfalls.

## Architecture Overview

OpenCode is integrated as a first-class provider alongside Claude and Codex. T3 manages a single `opencode serve` subprocess per server process and communicates with it over HTTP + SSE.

```
 T3 Web UI
     |
     v
 T3 Server (ProviderService / OrchestrationEngine)
     |
     v
 OpenCodeAdapter  <--- ProviderAdapterShape
     |
     v
 OpenCodeServerManager  <--- owns one `opencode serve` child process
     |
     +-- HTTP requests (sessions, prompts, permissions, questions)
     +-- SSE stream (GET /global/event) for real-time events
     |
     v
 opencode serve   (127.0.0.1:<ephemeral-port>)
```

Key design decisions:

- T3 does **not** manage OpenCode provider credentials. Users configure providers/models inside OpenCode directly.
- One shared OpenCode process serves all T3 threads. The `directory=<cwd>` query parameter scopes each session to a project.
- Authentication uses Basic Auth with a random UUID password passed via `OPENCODE_SERVER_PASSWORD`.

## File Map

| Path                                                         | Role                                                         |
| ------------------------------------------------------------ | ------------------------------------------------------------ |
| `apps/server/src/provider/Services/OpenCodeServerManager.ts` | Service interface for the managed process                    |
| `apps/server/src/provider/Layers/OpenCodeServerManager.ts`   | Implementation: process lifecycle, HTTP client, SSE loop     |
| `apps/server/src/provider/Services/OpenCodeAdapter.ts`       | Adapter service interface                                    |
| `apps/server/src/provider/Layers/OpenCodeAdapter.ts`         | Implementation: event mapping, turn lifecycle, permissions   |
| `apps/server/src/provider/Layers/OpenCodeAdapter.test.ts`    | Unit tests with mock manager                                 |
| `apps/web/src/components/chat/OpenCodeTraitsPicker.tsx`      | Model variant picker component                               |
| `packages/contracts/src/orchestration.ts`                    | `ProviderKind` includes `"opencode"`                         |
| `packages/contracts/src/model.ts`                            | `OpenCodeModelOptions` schema (`{ variant?: string }`)       |
| `packages/shared/src/model.ts`                               | Model slug normalization (preserves `provider/model` format) |

## HTTP Endpoints (OpenCode Server)

### Process & Config

| Method | Path                | Purpose                         |
| ------ | ------------------- | ------------------------------- |
| GET    | `/config/providers` | Readiness probe + model catalog |
| GET    | `/global/config`    | Default model setting           |
| GET    | `/global/event`     | SSE event stream (all sessions) |

### Sessions

| Method | Path                    | Purpose                                 |
| ------ | ----------------------- | --------------------------------------- |
| POST   | `/session`              | Create session                          |
| GET    | `/session/{id}`         | Get session (for resume)                |
| GET    | `/session/status`       | All session statuses (reconnect resync) |
| POST   | `/session/{id}/message` | Send prompt                             |
| POST   | `/session/{id}/abort`   | Interrupt active turn                   |
| POST   | `/session/{id}/revert`  | Rollback to a message                   |
| GET    | `/session/{id}/diff`    | Get file diff for a message             |
| GET    | `/session/{id}/message` | List session messages                   |

### Permissions & Questions

| Method | Path                     | Purpose                            |
| ------ | ------------------------ | ---------------------------------- |
| POST   | `/permission/{id}/reply` | Reply `once` / `always` / `reject` |
| POST   | `/question/{id}/reply`   | Answer with selections             |
| POST   | `/question/{id}/reject`  | Reject question                    |

## SSE Event Mapping

The adapter subscribes to `GET /global/event` and translates OpenCode events into T3 `ProviderRuntimeEvent` types.

### Event Translation Table

| OpenCode Event         | T3 Runtime Event                                   | Notes                                               |
| ---------------------- | -------------------------------------------------- | --------------------------------------------------- |
| `session.created`      | `session.state.changed` (ready)                    |                                                     |
| `session.status`       | `session.state.changed`                            | busy->running, retry->waiting, idle->ready          |
| `session.idle`         | `session.state.changed` (ready) + `turn.completed` | Triggers diff fetch and turn completion             |
| `session.error`        | `runtime.error`                                    |                                                     |
| `session.diff`         | `turn.diff.updated`                                | Inline diff from event                              |
| `runtime.warning`      | `runtime.warning`                                  | Broadcast to all sessions                           |
| `message.updated`      | _(internal)_                                       | Records message role, usage, cost, error info       |
| `message.part.delta`   | `content.delta`                                    | `field=text` only; assistant_text or reasoning_text |
| `message.part.updated` | `content.delta`, `item.*`, `task.started`          | Depends on part type (see below)                    |
| `todo.updated`         | `turn.plan.updated`                                |                                                     |
| `permission.asked`     | `request.opened`                                   | Stored in `pendingApprovals`                        |
| `question.asked`       | `user-input.requested`                             | Stored in `pendingUserInputs`                       |

### Part Type Handling (`message.part.updated`)

| Part Type       | Behavior                                                                |
| --------------- | ----------------------------------------------------------------------- |
| `text`          | Emit accumulated delta as `content.delta` (assistant_text)              |
| `reasoning`     | Emit accumulated delta as `content.delta` (reasoning_text)              |
| `tool`          | Emit `item.started` / `item.updated` / `item.completed` based on status |
| `patch`, `file` | Emit `item.completed` with file-change details                          |
| `subtask`       | Emit `task.started`                                                     |

### Tool Type Classification

| OpenCode tool name                    | T3 item type        |
| ------------------------------------- | ------------------- |
| `bash`, `command`                     | `command_execution` |
| `edit`, `write`, `patch`, `multiedit` | `file_change`       |
| `search`, `web_search`, `web_fetch`   | `web_search`        |
| `mcp`                                 | `mcp_tool_call`     |
| `image`                               | `image_view`        |
| _(default)_                           | `tool_call`         |

### Permission Type Classification

| OpenCode permission                   | T3 request kind              |
| ------------------------------------- | ---------------------------- |
| `bash`                                | `command_execution_approval` |
| `edit`, `write`, `patch`, `multiedit` | `file_change_approval`       |
| `read`, `glob`, `grep`, `list`        | `file_read_approval`         |
| _(default)_                           | `tool_permission_approval`   |

## Turn Lifecycle

```
sendTurn(input)
  |
  +-- 1. Resolve model selection (fetch catalog, parse slug)
  +-- 2. Create OpenCodeTurnState (userMessageId starts undefined)
  +-- 3. Publish session.state.changed(running) + turn.started
  +-- 4. Fork: POST /session/{id}/message (runs in background via forkDetach)
  |        body: { model: {providerID, modelID}, agent, variant?, parts }
  +-- 5. Return { threadId, turnId, resumeCursor } immediately
  |
  --- SSE events flow in via handleManagerEvent ---
  |
  +-- message.updated (user) -> records userMessageId on activeTurn
  +-- message.updated (assistant) -> records assistantMessageId
  +-- message.part.delta -> content.delta events
  +-- session.idle -> completeActiveTurn()
       |
       +-- Fetch diff via GET /session/{id}/diff?messageID=...
       +-- Emit turn.diff.updated (if diff exists)
       +-- Emit task.completed for tracked tasks
       +-- Emit turn.completed (completed | failed)
       +-- Reset activeTurn to undefined
```

**Important**: The prompt HTTP call is `forkDetach`-ed so `sendTurn` returns immediately. This allows the SSE event handler to correlate events (using `activeTurn`) while the HTTP request is still in flight.

## Session & Resume

### Session Creation

```typescript
startSession(input) ->
  1. ensureReady (start opencode process if needed)
  2. Try to resume from resumeCursor.sessionId if provided
  3. If not found, createSession with title + permission ruleset
  4. registerSession(sessionId, cwd) -> starts SSE if not started
  5. Store context in sessions Map keyed by threadId
```

### Resume Cursor

Persisted as `ProviderSession.resumeCursor`:

```typescript
interface OpenCodeResumeCursor {
  sessionId: string;
  cwd: string;
  turnJournal?: Array<{
    turnId: string;
    userMessageId?: string;
    assistantMessageId?: string;
  }>;
}
```

On resume, the adapter rebuilds `turnJournal` from the cursor and attempts to re-attach to the existing OpenCode session.

### Rollback

```typescript
rollbackThread(threadId, numTurns) ->
  1. Compute targetIndex = turnJournal.length - numTurns
  2. Find the userMessageId at targetIndex
  3. POST /session/{id}/revert with that messageId
  4. Splice turnJournal
  5. Return readThread() snapshot
```

## Model Catalog

The OpenCode model catalog is dynamic and fetched at runtime:

1. `GET /config/providers` returns an array of providers, each with `models` map
2. `GET /global/config` returns the user's configured default model
3. Models are flattened to slugs: `{providerId}/{modelId}` (e.g. `google/gemini-3.1-pro-preview`)
4. Variants (e.g. model quality tiers) are exposed per-model
5. Default resolution order: `global.config.model` > `providers.default` > first model

The web UI queries this via `server.getProviderCatalogs` and builds the picker dynamically.

## Process Lifecycle

The `OpenCodeServerManager` manages a single child process:

1. **Startup**: Allocate ephemeral port -> spawn `opencode serve --hostname 127.0.0.1 --port N` -> poll `/config/providers` until ready (15s timeout)
2. **SSE**: Connect to `GET /global/event` after first session registers. Auto-reconnect with exponential backoff (1s-10s).
3. **Reconnect**: On SSE reconnect, sync session statuses via `GET /session/status` to recover any missed state.
4. **Shutdown**: SIGTERM -> 3s grace -> SIGKILL. Runs on scope finalization.

## Testing

### Unit Tests (`OpenCodeAdapter.test.ts`)

Uses a `FakeOpenCodeManager` that:

- Returns a fixed catalog with one model
- Emits mock SSE events synchronously from `prompt()`
- Does not start any real process

**Important**: `Effect.sleep` does not advance in the `it.effect` test runtime. Use `Stream.takeUntil` to collect events instead of polling.

### Integration Tests

The multi-turn integration test (`orchestrationEngine.integration.test.ts`) uses a real `opencode serve` binary:

- Requires `OPEN_CODE_BINARY_PATH` and `OPEN_CODE_LIVE_TEST_MODEL` env vars
- Sends two turns and validates both assistant responses
- 180s timeout per wait (real LLM API calls)

Run: `cd apps/server && bun run test integration/orchestrationEngine.integration.test.ts -t 'continues an opencode conversation across two turns'`

## Common Pitfalls

### SSE Endpoint Must Be `/global/event`

The SSE endpoint is `/global/event`, **not** `/event`. Using `/event` causes the first turn to appear to work (events arrive before the stream connects), but subsequent turns receive no events because the per-session event stream is never established.

### Don't Force `messageID` on Prompt Requests

OpenCode assigns its own message IDs. If T3 sends a custom `messageID` in the POST body, continuation breaks. The adapter learns the real user message ID from the first `message.updated` event with `role: "user"`.

### `Effect.sleep` in Tests

The `it.effect` test runner from `@effect/vitest` does not auto-advance timers. `Effect.sleep(N)` will hang indefinitely. Use stream-based collection (`Stream.takeUntil`) or `Fiber.join` instead of polling loops.

### `forkScoped` vs `forkDetach` in Adapter Methods

Methods on the adapter shape (`sendTurn`, etc.) are called outside the adapter's scope, so `forkScoped` introduces a `Scope` requirement that leaks into the return type. Use `forkDetach` for fire-and-forget fibers that should outlive the calling fiber.

### `exactOptionalPropertyTypes`

This project uses TypeScript's `exactOptionalPropertyTypes`. When an interface has `field?: string`, you cannot assign `undefined` to it directly. Use conditional spread: `...(value !== undefined ? { field: value } : {})`.

### `mapAdapterError` Must Propagate `R`

The `mapAdapterError` helper must be generic over the requirements channel `R` (not just `A, E`), otherwise effects with `Scope` or other requirements won't typecheck when wrapped.
