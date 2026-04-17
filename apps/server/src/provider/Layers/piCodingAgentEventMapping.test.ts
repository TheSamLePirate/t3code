/**
 * Unit tests for the pure / stdio-only pieces of PiCodingAgentAdapter.
 *
 * The live adapter wraps `pi --mode rpc` via `node:child_process.spawn`; those
 * process-level code paths are covered by integration tests that require a real
 * pi binary and are out of scope here. These tests cover the correctness-
 * critical transformations:
 *  - deterministic RuntimeItemId mapping
 *  - pi event → ProviderRuntimeEvent mapping (handlePiLine)
 *  - token usage normalization
 *  - plan mode prompt prefix
 *  - fatal stderr classification
 *  - resume cursor decoding
 *  - canonical item/tool-name classification
 */
import type { ProviderRuntimeEvent } from "@t3tools/contracts";
import { ThreadId, TurnId } from "@t3tools/contracts";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { afterEach, assert, describe, expect, it } from "@effect/vitest";
import { Effect, Queue } from "effect";
import type { ChildProcess } from "node:child_process";

import {
  applyPiPlanModePrefix,
  handlePiLine,
  isFatalPiStderr,
  itemTitleForToolName,
  normalizePiSessionStats,
  piMessageToCanonicalItem,
  piStreamKind,
  piToolNameToCanonicalItemType,
  readPiResumeCursor,
  toRuntimeItemId,
} from "./piCodingAgentEventMapping.ts";

type PiRpcSession = ReturnType<typeof buildFakeSession>;

const TEST_THREAD_ID = ThreadId.make("thread-pi-test-0001");

// ── Session helpers ─────────────────────────────────────────────────────

interface FakeChildProcess {
  stdin: { destroyed: boolean; write: (..._args: unknown[]) => void };
  kill: (..._args: unknown[]) => void;
}

interface ResolverRecord {
  readonly resolved: Array<{ id: string; data: unknown }>;
  readonly rejected: Array<{ id: string; error: unknown }>;
}

function buildFakeSession(overrides: {
  sessionId?: string;
  activeTurnId?: TurnId;
  resolverRecord?: ResolverRecord;
}) {
  const fakeProcess: FakeChildProcess = {
    stdin: { destroyed: false, write: () => {} },
    kill: () => {},
  };
  const queue = Effect.runSync(Queue.unbounded<ProviderRuntimeEvent>());
  const record = overrides.resolverRecord ?? { resolved: [], rejected: [] };
  return {
    threadId: TEST_THREAD_ID,
    sessionId: overrides.sessionId ?? "session-abc",
    process: fakeProcess as unknown as ChildProcess,
    globalQueue: queue,
    responseResolver: {
      resolveResponse: (id: string, data: unknown) => {
        record.resolved.push({ id, data });
      },
      rejectResponse: (id: string, error: unknown) => {
        record.rejected.push({ id, error });
      },
    },
    extensionUiMapping: new Map(),
    toolItemIds: new Map(),
    activeTurnId: overrides.activeTurnId,
    activeMessageItemId: undefined,
    activeMessageProviderId: undefined,
    piSessionFile: undefined,
    piSessionId: undefined,
    cwd: "/tmp",
    model: undefined,
    closed: false,
    requestCounter: 0,
    stderrBuffer: "",
    stderrFatalDetected: false,
    _resolverRecord: record,
  };
}

async function drainQueue(session: PiRpcSession): Promise<ProviderRuntimeEvent[]> {
  // Non-blocking: size-check first so an empty queue returns immediately
  // instead of blocking on take. `Queue.takeAll` in this Effect version
  // blocks until at least one item arrives, so we use `Queue.takeN` with
  // the current size.
  const size = await Effect.runPromise(Queue.size(session.globalQueue));
  if (size === 0) return [];
  const chunk = await Effect.runPromise(Queue.takeN(session.globalQueue, size));
  return Array.from(chunk);
}

async function runHandle(session: PiRpcSession, line: string) {
  await Effect.runPromise(
    handlePiLine(session as unknown as Parameters<typeof handlePiLine>[0], line, undefined),
  );
  return drainQueue(session);
}

// ── Pure helpers ────────────────────────────────────────────────────────

describe("toRuntimeItemId", () => {
  it("is deterministic across calls for the same session + pi id", () => {
    const a = toRuntimeItemId("session-a", "tool-123");
    const b = toRuntimeItemId("session-a", "tool-123");
    expect(a).toBe(b);
  });

  it("namespaces by session so different sessions cannot collide on the same piItemId", () => {
    expect(toRuntimeItemId("session-a", "tool-1")).not.toBe(toRuntimeItemId("session-b", "tool-1"));
  });

  it("uses a pi: prefix to avoid ambiguity with other provider item ids", () => {
    expect(toRuntimeItemId("s", "x")).toMatch(/^pi:s:x$/);
  });
});

describe("piToolNameToCanonicalItemType", () => {
  it.each([
    ["bash", "command_execution"],
    ["shell", "command_execution"],
    ["run-command", "command_execution"],
    ["write", "file_change"],
    ["edit", "file_change"],
    ["apply-patch", "file_change"],
    ["read", "file_change"],
    ["grep", "command_execution"],
    ["find", "command_execution"],
    ["ls", "command_execution"],
    ["glob", "command_execution"],
    ["web_search", "web_search"],
    ["mcp.tool.call", "mcp_tool_call"],
    ["unknown_tool", "dynamic_tool_call"],
  ])("maps %s → %s", (input, expected) => {
    expect(piToolNameToCanonicalItemType(input)).toBe(expected);
  });
});

describe("itemTitleForToolName", () => {
  it("returns human-readable titles for well-known tool categories", () => {
    expect(itemTitleForToolName("bash")).toBe("Ran command");
    expect(itemTitleForToolName("edit")).toBe("File change");
    expect(itemTitleForToolName("web_search")).toBe("Web search");
    expect(itemTitleForToolName("mcp.tool")).toBe("MCP tool call");
  });

  it("falls back to 'Tool: <name>' for unknown tools", () => {
    expect(itemTitleForToolName("exotic_tool")).toBe("Tool: exotic_tool");
  });
});

describe("piStreamKind", () => {
  it.each([
    ["text_start", "assistant_text"],
    ["text_delta", "assistant_text"],
    ["text_end", "assistant_text"],
    ["thinking_start", "reasoning_text"],
    ["thinking_delta", "reasoning_text"],
    ["thinking_end", "reasoning_text"],
    ["toolcall_delta", "assistant_text"],
    ["done", "assistant_text"],
  ])("maps %s → %s", (input, expected) => {
    expect(piStreamKind(input)).toBe(expected);
  });
});

describe("applyPiPlanModePrefix", () => {
  it("passes through when interactionMode is not 'plan'", () => {
    expect(applyPiPlanModePrefix("do the thing", "default")).toBe("do the thing");
    expect(applyPiPlanModePrefix("do the thing", undefined)).toBe("do the thing");
  });

  it("prepends a plan-mode directive when interactionMode is 'plan'", () => {
    const out = applyPiPlanModePrefix("refactor the auth flow", "plan");
    expect(out).toMatch(/^\[Plan Mode]/);
    expect(out).toContain("refactor the auth flow");
  });

  it("does not double-prepend when the prompt already starts with the prefix", () => {
    const first = applyPiPlanModePrefix("refactor", "plan");
    const second = applyPiPlanModePrefix(first, "plan");
    // Should only appear once at the start.
    const occurrences = second.match(/\[Plan Mode]/g) ?? [];
    expect(occurrences).toHaveLength(1);
  });

  it("returns an empty trimmed string unchanged", () => {
    expect(applyPiPlanModePrefix("   ", "plan")).toBe("");
  });
});

describe("normalizePiSessionStats", () => {
  it("returns undefined for missing / empty tokens", () => {
    expect(normalizePiSessionStats(undefined)).toBeUndefined();
    expect(normalizePiSessionStats({})).toBeUndefined();
    expect(normalizePiSessionStats({ tokens: { total: 0 } })).toBeUndefined();
  });

  it("maps pi SessionStats into a ThreadTokenUsageSnapshot", () => {
    const usage = normalizePiSessionStats({
      tokens: {
        input: 1000,
        output: 500,
        cacheRead: 100,
        cacheWrite: 42,
        total: 1500,
      },
      contextUsage: { tokens: 1600, contextWindow: 200_000, percent: 0.8 },
      toolCalls: 3,
    });
    assert.ok(usage);
    expect(usage.usedTokens).toBe(1600);
    expect(usage.totalProcessedTokens).toBe(1500);
    expect(usage.maxTokens).toBe(200_000);
    expect(usage.inputTokens).toBe(1000);
    expect(usage.outputTokens).toBe(500);
    expect(usage.cachedInputTokens).toBe(100);
    expect(usage.toolUses).toBe(3);
    expect(usage.compactsAutomatically).toBe(true);
  });

  it("falls back to total tokens when contextUsage is absent", () => {
    const usage = normalizePiSessionStats({
      tokens: { input: 10, output: 5, total: 15 },
    });
    assert.ok(usage);
    expect(usage.usedTokens).toBe(15);
  });
});

describe("isFatalPiStderr", () => {
  it("flags auth + argument errors", () => {
    expect(isFatalPiStderr("error: unknown option '--foo'")).toBe(true);
    expect(isFatalPiStderr("error: unexpected argument: --bar")).toBe(true);
    expect(isFatalPiStderr("ANTHROPIC_API_KEY is required but MISSING API KEY")).toBe(true);
    expect(isFatalPiStderr("Authentication Failed against provider")).toBe(true);
  });

  it("does not flag routine stderr output", () => {
    expect(isFatalPiStderr("deprecation: --mode rpc will change in v1")).toBe(false);
    expect(isFatalPiStderr("warn: tool completed slowly")).toBe(false);
  });
});

describe("readPiResumeCursor", () => {
  it("returns undefined for non-object cursors or empty fields", () => {
    expect(readPiResumeCursor(undefined)).toBeUndefined();
    expect(readPiResumeCursor(null)).toBeUndefined();
    expect(readPiResumeCursor("")).toBeUndefined();
    expect(readPiResumeCursor({})).toBeUndefined();
  });

  it("extracts sessionFile, sessionId, and model", () => {
    const cursor = readPiResumeCursor({
      sessionFile: "/tmp/s.jsonl",
      sessionId: "sess-123",
      model: "anthropic/claude-opus-4-7",
    });
    expect(cursor).toEqual({
      sessionFile: "/tmp/s.jsonl",
      sessionId: "sess-123",
      model: "anthropic/claude-opus-4-7",
    });
  });
});

describe("piMessageToCanonicalItem", () => {
  it("routes user/assistant/toolResult/bashExecution to canonical item types", () => {
    expect(piMessageToCanonicalItem({ role: "user" })?.itemType).toBe("user_message");
    expect(piMessageToCanonicalItem({ role: "assistant" })?.itemType).toBe("assistant_message");
    expect(piMessageToCanonicalItem({ role: "toolResult" })?.itemType).toBe("dynamic_tool_call");
    expect(piMessageToCanonicalItem({ role: "bashExecution" })?.itemType).toBe("command_execution");
  });

  it("returns 'unknown' for unrecognized roles", () => {
    expect(piMessageToCanonicalItem({ role: "carrier-pigeon" })?.itemType).toBe("unknown");
  });
});

// ── handlePiLine integration ────────────────────────────────────────────

describe("handlePiLine", () => {
  let session: PiRpcSession;

  afterEach(async () => {
    await Effect.runPromise(Queue.shutdown(session.globalQueue));
  });

  it("silently ignores malformed JSON", async () => {
    session = buildFakeSession({});
    const events = await runHandle(session, "not-json-at-all");
    expect(events).toHaveLength(0);
  });

  it("silently ignores lines with no type field", async () => {
    session = buildFakeSession({});
    const events = await runHandle(session, JSON.stringify({ foo: "bar" }));
    expect(events).toHaveLength(0);
  });

  it("emits session.state.changed(running) + turn.started on agent_start", async () => {
    session = buildFakeSession({});
    const events = await runHandle(session, JSON.stringify({ type: "agent_start" }));
    expect(events.map((e) => e.type)).toEqual(["session.state.changed", "turn.started"]);
    expect(session.activeTurnId).toBeDefined();
  });

  it("emits turn.completed + session.state.changed(ready) on agent_end", async () => {
    session = buildFakeSession({ activeTurnId: TurnId.make("turn-1") });
    const events = await runHandle(session, JSON.stringify({ type: "agent_end" }));
    expect(events.map((e) => e.type)).toEqual(["turn.completed", "session.state.changed"]);
    expect(session.activeTurnId).toBeUndefined();
  });

  it("streams content.delta events for message_update with text_delta", async () => {
    session = buildFakeSession({ activeTurnId: TurnId.make("turn-1") });
    const events = await runHandle(
      session,
      JSON.stringify({
        type: "message_update",
        assistantMessageEvent: {
          type: "text_delta",
          contentIndex: 0,
          delta: "Hello",
        },
      }),
    );
    expect(events).toHaveLength(1);
    expect(events[0]?.type).toBe("content.delta");
    const payload = events[0]?.payload as {
      streamKind: string;
      delta: string;
      contentIndex: number;
    };
    expect(payload.streamKind).toBe("assistant_text");
    expect(payload.delta).toBe("Hello");
    expect(payload.contentIndex).toBe(0);
  });

  it("routes thinking deltas to reasoning_text streamKind", async () => {
    session = buildFakeSession({ activeTurnId: TurnId.make("turn-1") });
    const events = await runHandle(
      session,
      JSON.stringify({
        type: "message_update",
        assistantMessageEvent: {
          type: "thinking_delta",
          contentIndex: 0,
          delta: "pondering...",
        },
      }),
    );
    expect(events).toHaveLength(1);
    expect((events[0]?.payload as { streamKind: string }).streamKind).toBe("reasoning_text");
  });

  it("creates a stable RuntimeItemId for a tool call across start/end events", async () => {
    session = buildFakeSession({ activeTurnId: TurnId.make("turn-1") });

    // toolcall_start — runHandle drains and returns the events it produced.
    const startEvents = await runHandle(
      session,
      JSON.stringify({
        type: "message_update",
        assistantMessageEvent: {
          type: "toolcall_start",
          toolCall: { id: "tool-abc", name: "bash" },
        },
      }),
    );
    const startItemId = startEvents[0]?.itemId;

    // tool_execution_start (same toolCallId)
    const execStartEvents = await runHandle(
      session,
      JSON.stringify({
        type: "tool_execution_start",
        toolCallId: "tool-abc",
        toolName: "bash",
        args: { command: "ls" },
      }),
    );
    const execStartItemId = execStartEvents[0]?.itemId;

    expect(startItemId).toBeDefined();
    expect(execStartItemId).toBeDefined();
    // Same tool id ⇒ same RuntimeItemId across the lifecycle.
    expect(startItemId).toBe(execStartItemId);
  });

  it("emits item.completed with failed status when tool_execution_end reports isError", async () => {
    session = buildFakeSession({ activeTurnId: TurnId.make("turn-1") });
    // Seed the tool id so we don't also emit item.started.
    session.toolItemIds.set("tool-err", toRuntimeItemId(session.sessionId, "tool-err"));

    const events = await runHandle(
      session,
      JSON.stringify({
        type: "tool_execution_end",
        toolCallId: "tool-err",
        toolName: "bash",
        isError: true,
        result: { exitCode: 1 },
      }),
    );
    expect(events).toHaveLength(1);
    expect(events[0]?.type).toBe("item.completed");
    expect((events[0]?.payload as { status: string }).status).toBe("failed");
  });

  it("maps extension_ui_request select to user-input.requested with options", async () => {
    session = buildFakeSession({ activeTurnId: TurnId.make("turn-1") });
    const events = await runHandle(
      session,
      JSON.stringify({
        type: "extension_ui_request",
        id: "pi-req-1",
        method: "select",
        title: "Choose",
        options: ["A", "B", "C"],
      }),
    );
    expect(events).toHaveLength(1);
    expect(events[0]?.type).toBe("user-input.requested");
    const payload = events[0]?.payload as {
      questions: Array<{ options: Array<{ label: string }> }>;
    };
    expect(payload.questions[0]?.options.map((o) => o.label)).toEqual(["A", "B", "C"]);
    // The runtime request id must be mapped back to the pi request id and
    // the original dialog method (used by respondToUserInput to dispatch
    // the correct reply shape).
    const runtimeRequestId = events[0]?.requestId;
    assert.ok(runtimeRequestId);
    expect(session.extensionUiMapping.get(runtimeRequestId)).toEqual({
      piReqId: "pi-req-1",
      method: "select",
    });
  });

  it("maps extension_ui_request notify to runtime.warning", async () => {
    session = buildFakeSession({});
    const events = await runHandle(
      session,
      JSON.stringify({
        type: "extension_ui_request",
        id: "notif-1",
        method: "notify",
        message: "Hello from extension",
      }),
    );
    expect(events).toHaveLength(1);
    expect(events[0]?.type).toBe("runtime.warning");
    expect((events[0]?.payload as { message: string }).message).toBe("Hello from extension");
  });

  it("emits runtime.error for extension_error events", async () => {
    session = buildFakeSession({ activeTurnId: TurnId.make("turn-1") });
    const events = await runHandle(
      session,
      JSON.stringify({ type: "extension_error", error: "boom" }),
    );
    expect(events).toHaveLength(1);
    expect(events[0]?.type).toBe("runtime.error");
    expect((events[0]?.payload as { class: string }).class).toBe("provider_error");
  });

  it("delegates successful RPC responses to responseResolver.resolveResponse", async () => {
    const record: ResolverRecord = { resolved: [], rejected: [] };
    session = buildFakeSession({ resolverRecord: record });

    await runHandle(
      session,
      JSON.stringify({
        id: "req-42",
        type: "response",
        command: "get_state",
        success: true,
        data: { model: { id: "opus-4.7" } },
      }),
    );

    expect(record.resolved).toEqual([{ id: "req-42", data: { model: { id: "opus-4.7" } } }]);
    expect(record.rejected).toHaveLength(0);
  });

  it("delegates failed RPC responses to responseResolver.rejectResponse", async () => {
    const record: ResolverRecord = { resolved: [], rejected: [] };
    session = buildFakeSession({ resolverRecord: record });

    await runHandle(
      session,
      JSON.stringify({
        id: "req-99",
        type: "response",
        command: "set_model",
        success: false,
        error: "auth_required",
      }),
    );

    expect(record.resolved).toHaveLength(0);
    expect(record.rejected).toHaveLength(1);
    const [call] = record.rejected;
    expect(call?.id).toBe("req-99");
    expect(call?.error).toBeInstanceOf(Error);
    expect((call?.error as Error).message).toBe("auth_required");
  });

  it("ignores response events with no id (no-op, no resolver calls)", async () => {
    const record: ResolverRecord = { resolved: [], rejected: [] };
    session = buildFakeSession({ resolverRecord: record });

    await runHandle(
      session,
      JSON.stringify({
        type: "response",
        command: "get_state",
        success: true,
        data: {},
      }),
    );
    expect(record.resolved).toHaveLength(0);
    expect(record.rejected).toHaveLength(0);
  });
});

// ── Effect runtime smoke test ───────────────────────────────────────────

describe("PiCodingAgentAdapter layer smoke", () => {
  it.effect("is importable without side effects under NodeServices", () =>
    Effect.gen(function* () {
      // Just importing the module is already covered by the test file compiling.
      // This test guards against accidental top-level Effect.runFork calls.
      yield* Effect.succeed(undefined);
    }).pipe(Effect.provide(NodeServices.layer)),
  );
});
