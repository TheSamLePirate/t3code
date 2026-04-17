/**
 * Pure event-mapping helpers for the Pi Coding Agent adapter.
 *
 * This module contains ONLY pure functions and data types. No I/O, no process
 * management, no Effect services. It is the correctness-critical boundary
 * between pi-coding-agent's RPC protocol and T3 Code's ProviderRuntimeEvent
 * algebra, and is fully unit-testable in isolation.
 *
 * The live adapter composes these helpers with a `PiRpcTransport` to drive
 * real sessions. Tests can import from this module directly without pulling
 * in Node child process dependencies.
 *
 * @module piCodingAgentEventMapping
 */
import type {
  CanonicalItemType,
  ProviderRuntimeEvent,
  RuntimeContentStreamKind,
  ThreadTokenUsageSnapshot,
} from "@t3tools/contracts";
import { EventId, RuntimeItemId, RuntimeRequestId, ThreadId, TurnId } from "@t3tools/contracts";
import { Effect, Queue } from "effect";

import { asArray, asNumber, asObject, asString } from "../unknownGuards.ts";
import { type EventNdjsonLogger } from "./EventNdjsonLogger.ts";

export const PI_PROVIDER_KIND = "piCodingAgent" as const;

// ── ID generation ────────────────────────────────────────────────────────

export function makeEventId(): EventId {
  return EventId.make(crypto.randomUUID());
}

export function makeTurnId(): TurnId {
  return TurnId.make(crypto.randomUUID());
}

export function makeRequestId(): RuntimeRequestId {
  return RuntimeRequestId.make(crypto.randomUUID());
}

export function nowIso(): string {
  return new Date().toISOString();
}

/**
 * Deterministic RuntimeItemId from a pi-scoped id. Stable across reconnects
 * and event replay so the same pi tool call always resolves to the same
 * canonical item id.
 */
export function toRuntimeItemId(sessionId: string, piItemId: string): RuntimeItemId {
  return RuntimeItemId.make(`pi:${sessionId}:${piItemId}`);
}

// ── Event base ───────────────────────────────────────────────────────────

export interface RuntimeEventBaseOptions {
  readonly turnId?: TurnId | undefined;
  readonly itemId?: RuntimeItemId | undefined;
  readonly requestId?: RuntimeRequestId | undefined;
  readonly providerRefs?:
    | {
        readonly providerItemId?: string | undefined;
        readonly providerTurnId?: string | undefined;
        readonly providerRequestId?: string | undefined;
      }
    | undefined;
}

export function runtimeEventBase(
  threadId: ThreadId,
  options: RuntimeEventBaseOptions = {},
): Omit<ProviderRuntimeEvent, "type" | "payload"> {
  const refs = options.providerRefs;
  const hasRefs =
    refs !== undefined &&
    (refs.providerItemId !== undefined ||
      refs.providerTurnId !== undefined ||
      refs.providerRequestId !== undefined);
  const base = {
    eventId: makeEventId(),
    provider: PI_PROVIDER_KIND,
    threadId,
    createdAt: nowIso(),
    ...(options.turnId ? { turnId: options.turnId } : {}),
    ...(options.itemId ? { itemId: options.itemId } : {}),
    ...(options.requestId ? { requestId: options.requestId } : {}),
    ...(hasRefs && refs
      ? {
          providerRefs: {
            ...(refs.providerTurnId ? { providerTurnId: refs.providerTurnId } : {}),
            ...(refs.providerItemId ? { providerItemId: refs.providerItemId } : {}),
            ...(refs.providerRequestId ? { providerRequestId: refs.providerRequestId } : {}),
          },
        }
      : {}),
  };
  return base as Omit<ProviderRuntimeEvent, "type" | "payload">;
}

// ── Tool-name classification ────────────────────────────────────────────

export function piToolNameToCanonicalItemType(toolName: string): CanonicalItemType {
  const lower = toolName.toLowerCase();
  if (lower === "bash" || lower.includes("command") || lower.includes("shell"))
    return "command_execution";
  if (lower === "write" || lower === "edit" || lower.includes("patch")) return "file_change";
  if (lower === "read" || lower === "cat" || lower === "head" || lower === "tail")
    return "file_change";
  if (lower === "grep" || lower === "find" || lower === "ls" || lower === "glob")
    return "command_execution";
  if (lower.includes("web") || lower.includes("search")) return "web_search";
  if (lower.includes("mcp")) return "mcp_tool_call";
  return "dynamic_tool_call";
}

export function itemTitleForToolName(toolName: string): string {
  const type = piToolNameToCanonicalItemType(toolName);
  switch (type) {
    case "command_execution":
      return "Ran command";
    case "file_change":
      return "File change";
    case "web_search":
      return "Web search";
    case "mcp_tool_call":
      return "MCP tool call";
    default:
      return `Tool: ${toolName}`;
  }
}

// ── Stream kind from pi's AssistantMessageEvent type ─────────────────────

export function piStreamKind(eventType: string): RuntimeContentStreamKind {
  switch (eventType) {
    case "text_start":
    case "text_delta":
    case "text_end":
      return "assistant_text";
    case "thinking_start":
    case "thinking_delta":
    case "thinking_end":
      return "reasoning_text";
    default:
      return "assistant_text";
  }
}

// ── Plan mode prompt prefix ──────────────────────────────────────────────

export const PI_PLAN_MODE_PREFIX = `[Plan Mode]
Outline a detailed, step-by-step plan before making any changes. Do NOT edit files, run destructive commands, or call write/edit tools. You may read files, search, and inspect. After presenting the plan, wait for the user to confirm before proceeding.

User request:`;

export function applyPiPlanModePrefix(text: string, interactionMode: string | undefined): string {
  if (interactionMode !== "plan") return text;
  const trimmed = text.trim();
  if (!trimmed) return trimmed;
  if (trimmed.startsWith("[Plan Mode]")) return trimmed;
  return `${PI_PLAN_MODE_PREFIX}\n${trimmed}`;
}

// ── Token usage mapping ──────────────────────────────────────────────────

export function normalizePiSessionStats(stats: unknown): ThreadTokenUsageSnapshot | undefined {
  const obj = asObject(stats);
  if (!obj) return undefined;
  const tokens = asObject(obj.tokens);
  const contextUsage = asObject(obj.contextUsage);
  const input = asNumber(tokens?.input) ?? 0;
  const output = asNumber(tokens?.output) ?? 0;
  const cacheRead = asNumber(tokens?.cacheRead);
  // Pi reports `cacheWrite` tokens separately but the canonical snapshot
  // has no matching field; intentionally dropped.
  const total = asNumber(tokens?.total) ?? input + output;
  if (total <= 0) return undefined;

  const contextTokens = asNumber(contextUsage?.tokens);
  const contextWindow = asNumber(contextUsage?.contextWindow);
  const usedTokens = contextTokens !== null && contextTokens !== undefined ? contextTokens : total;
  const toolUses = asNumber(obj.toolCalls);

  return {
    usedTokens,
    ...(total !== usedTokens ? { totalProcessedTokens: total } : {}),
    ...(contextWindow !== undefined && contextWindow > 0 ? { maxTokens: contextWindow } : {}),
    ...(input > 0 ? { inputTokens: input } : {}),
    ...(cacheRead !== undefined ? { cachedInputTokens: cacheRead } : {}),
    ...(output > 0 ? { outputTokens: output } : {}),
    ...(input > 0 ? { lastInputTokens: input } : {}),
    ...(cacheRead !== undefined ? { lastCachedInputTokens: cacheRead } : {}),
    ...(output > 0 ? { lastOutputTokens: output } : {}),
    ...(toolUses !== undefined && toolUses > 0 ? { toolUses } : {}),
    compactsAutomatically: true,
  };
}

// ── Resume cursor shape ──────────────────────────────────────────────────

export interface PiResumeCursor {
  readonly sessionFile?: string;
  readonly sessionId?: string;
  readonly model?: string;
}

export function readPiResumeCursor(cursor: unknown): PiResumeCursor | undefined {
  const obj = asObject(cursor);
  if (!obj) return undefined;
  const sessionFile = asString(obj.sessionFile);
  const sessionId = asString(obj.sessionId);
  const model = asString(obj.model);
  if (!sessionFile && !sessionId && !model) return undefined;
  return {
    ...(sessionFile ? { sessionFile } : {}),
    ...(sessionId ? { sessionId } : {}),
    ...(model ? { model } : {}),
  };
}

// ── Fatal stderr classification ─────────────────────────────────────────

const FATAL_PI_STDERR_SNIPPETS = [
  "error: unknown option",
  "error: unexpected argument",
  "missing api key",
  "authentication failed",
];

export function isFatalPiStderr(message: string): boolean {
  const lower = message.toLowerCase();
  return FATAL_PI_STDERR_SNIPPETS.some((snippet) => lower.includes(snippet));
}

// ── Thread snapshot decoding ─────────────────────────────────────────────

export function piMessageToCanonicalItem(msg: Record<string, unknown>):
  | {
      readonly itemType: CanonicalItemType;
      readonly data: Record<string, unknown>;
    }
  | undefined {
  const role = asString(msg.role);
  switch (role) {
    case "user":
      return { itemType: "user_message", data: msg };
    case "assistant":
      return { itemType: "assistant_message", data: msg };
    case "toolResult":
      return { itemType: "dynamic_tool_call", data: msg };
    case "bashExecution":
      return { itemType: "command_execution", data: msg };
    default:
      return { itemType: "unknown", data: msg };
  }
}

// ── Session state used by event mapping ─────────────────────────────────

export type PiExtensionDialogMethod = "select" | "confirm" | "input" | "editor";

export interface PendingExtensionUiRequest {
  readonly piReqId: string;
  readonly method: PiExtensionDialogMethod;
}

/**
 * Response-correlation surface used by `handlePiLine` when pi emits a
 * `response` event. The live transport owns the pending-request map; the
 * event mapper only needs to signal resolve / reject by request id. Both
 * methods are no-ops when the id has no matching pending request.
 */
export interface PiResponseResolver {
  readonly resolveResponse: (id: string, data: unknown) => void;
  readonly rejectResponse: (id: string, error: unknown) => void;
}

/**
 * State required by `handlePiLine`. The event mapper mutates the canonical
 * item-id maps and the active-turn / message pointers directly. Response
 * correlation goes through `responseResolver` so the event mapper never
 * touches the transport's pending-request map.
 */
export interface PiEventMappingSession {
  readonly threadId: ThreadId;
  readonly sessionId: string;
  readonly globalQueue: Queue.Queue<ProviderRuntimeEvent>;
  readonly responseResolver: PiResponseResolver;
  readonly extensionUiMapping: Map<string, PendingExtensionUiRequest>;
  readonly toolItemIds: Map<string, RuntimeItemId>;
  activeTurnId: TurnId | undefined;
  activeMessageItemId: RuntimeItemId | undefined;
  activeMessageProviderId: string | undefined;
  activeCompactionItemId: RuntimeItemId | undefined;
  requestCounter: number;
  /**
   * Optional hook fired when the agent completes a turn (pi `agent_end`).
   * The adapter sets this to its token-usage refresher; the pure event
   * module remains agnostic to what "end of turn" side effects are needed.
   * Invoked via `Effect.runFork` so it never blocks event processing.
   */
  readonly onTurnEnd?: () => Effect.Effect<void>;
}

export function emitEvent(
  session: PiEventMappingSession,
  event: ProviderRuntimeEvent,
): Effect.Effect<void> {
  return Queue.offer(session.globalQueue, event).pipe(Effect.asVoid);
}

export function getOrCreateToolItemId(session: PiEventMappingSession, piId: string): RuntimeItemId {
  const cached = session.toolItemIds.get(piId);
  if (cached) return cached;
  const created = toRuntimeItemId(session.sessionId, piId);
  session.toolItemIds.set(piId, created);
  return created;
}

export function getOrCreateMessageItemId(
  session: PiEventMappingSession,
  piMsgId?: string,
): RuntimeItemId {
  const key = piMsgId ?? session.activeMessageProviderId ?? `msg:${session.requestCounter}`;
  if (session.activeMessageItemId && session.activeMessageProviderId === key) {
    return session.activeMessageItemId;
  }
  const id = toRuntimeItemId(session.sessionId, key);
  session.activeMessageItemId = id;
  session.activeMessageProviderId = key;
  return id;
}

// ── The core event-mapping function ─────────────────────────────────────

/**
 * Translate a single pi JSONL event into ProviderRuntimeEvents and/or side
 * effects on the provided session. Pure with respect to I/O: writes only to
 * the session's globalQueue and the session's in-memory maps.
 *
 * `nativeLogger`, when provided, receives the raw parsed pi event for audit.
 */
export function handlePiLine(
  session: PiEventMappingSession,
  line: string,
  nativeLogger: EventNdjsonLogger | undefined,
): Effect.Effect<void, never, never> {
  return Effect.gen(function* () {
    const trimmed = line.replace(/\r$/, "");
    if (!trimmed) return;

    let parsed: Record<string, unknown>;
    try {
      parsed = JSON.parse(trimmed);
    } catch {
      return;
    }

    // Log every inbound Pi event for observability/replay
    if (nativeLogger) {
      yield* nativeLogger.write(parsed, session.threadId);
    }

    const type = asString(parsed.type);
    if (!type) return;

    // Handle responses to our RPC commands. Delegates resolution to the
    // transport via the session's responseResolver — the event mapper never
    // touches the pending-request map directly.
    if (type === "response") {
      const id = asString(parsed.id);
      if (id) {
        if (parsed.success === true) {
          session.responseResolver.resolveResponse(id, parsed.data ?? parsed);
        } else {
          session.responseResolver.rejectResponse(
            id,
            new Error(asString(parsed.error) ?? "command failed"),
          );
        }
      }
      return;
    }

    // Rich extension_ui_request handling
    if (type === "extension_ui_request") {
      const method = asString(parsed.method);
      const piReqId = asString(parsed.id);
      if (!method) return;

      // Dialog methods → user-input.requested
      if (
        piReqId &&
        (method === "select" || method === "confirm" || method === "input" || method === "editor")
      ) {
        const runtimeReqId = makeRequestId();
        session.extensionUiMapping.set(runtimeReqId, { piReqId, method });

        const title = asString(parsed.title) ?? method;
        const prompt =
          asString(parsed.message) ??
          asString(parsed.placeholder) ??
          asString(parsed.title) ??
          "Input";

        const options = (() => {
          if (method === "select") {
            return ((parsed.options as string[]) ?? []).map((opt: string) => ({
              label: opt,
              description: opt,
            }));
          }
          if (method === "confirm") {
            return [
              { label: "Confirm", description: "Accept and proceed" },
              { label: "Cancel", description: "Reject and cancel" },
            ];
          }
          // input/editor are free-form — provide a single "Submit" option placeholder;
          // the adapter reads the free-form answer via respondToUserInput.
          return [{ label: "Submit", description: "Submit your response" }];
        })();

        yield* emitEvent(session, {
          ...runtimeEventBase(session.threadId, {
            turnId: session.activeTurnId,
            requestId: runtimeReqId,
            providerRefs: { providerRequestId: piReqId },
          }),
          type: "user-input.requested",
          payload: {
            questions: [
              {
                id: method,
                header: title,
                question: prompt,
                options,
                multiSelect: false,
              },
            ],
          },
        });
        return;
      }

      // Fire-and-forget UI events → runtime.warning with context class
      switch (method) {
        case "notify": {
          yield* emitEvent(session, {
            ...runtimeEventBase(session.threadId, {
              turnId: session.activeTurnId,
            }),
            type: "runtime.warning",
            payload: {
              message: asString(parsed.message) ?? "",
            },
          });
          return;
        }
        case "setStatus":
        case "setWidget":
        case "setTitle":
        case "set_editor_text": {
          const summary =
            method === "setStatus"
              ? `status[${asString(parsed.statusKey) ?? ""}]: ${asString(parsed.statusText) ?? ""}`
              : method === "setWidget"
                ? `widget[${asString(parsed.widgetKey) ?? ""}]`
                : method === "setTitle"
                  ? `title: ${asString(parsed.title) ?? ""}`
                  : `editor_text: ${(asString(parsed.text) ?? "").slice(0, 120)}`;
          yield* emitEvent(session, {
            ...runtimeEventBase(session.threadId, {
              turnId: session.activeTurnId,
            }),
            type: "runtime.warning",
            payload: { message: summary },
          });
          return;
        }
        default:
          return;
      }
    }

    // Agent events
    const threadId = session.threadId;

    switch (type) {
      case "agent_start": {
        session.activeTurnId = session.activeTurnId ?? makeTurnId();
        yield* emitEvent(session, {
          ...runtimeEventBase(threadId, { turnId: session.activeTurnId }),
          type: "session.state.changed",
          payload: { state: "running" },
        });
        yield* emitEvent(session, {
          ...runtimeEventBase(threadId, { turnId: session.activeTurnId }),
          type: "turn.started",
          payload: {},
        });
        break;
      }

      case "agent_end": {
        yield* emitEvent(session, {
          ...runtimeEventBase(threadId, { turnId: session.activeTurnId }),
          type: "turn.completed",
          payload: { state: "completed" as const },
        });
        yield* emitEvent(session, {
          ...runtimeEventBase(threadId, { turnId: session.activeTurnId }),
          type: "session.state.changed",
          payload: { state: "ready" },
        });
        session.activeTurnId = undefined;
        session.activeMessageItemId = undefined;
        session.activeMessageProviderId = undefined;
        // Fire-and-forget: let the adapter refresh token usage (or whatever
        // turn-end side effect it wants) without blocking further event flow.
        if (session.onTurnEnd) {
          Effect.runFork(session.onTurnEnd());
        }
        break;
      }

      case "turn_start": {
        if (!session.activeTurnId) {
          session.activeTurnId = makeTurnId();
        }
        yield* emitEvent(session, {
          ...runtimeEventBase(threadId, { turnId: session.activeTurnId }),
          type: "turn.started",
          payload: {},
        });
        break;
      }

      case "turn_end": {
        yield* emitEvent(session, {
          ...runtimeEventBase(threadId, { turnId: session.activeTurnId }),
          type: "turn.completed",
          payload: { state: "completed" as const },
        });
        break;
      }

      case "message_start": {
        const msg = asObject(parsed.message);
        const piMsgId =
          asString(msg?.timestamp) ??
          asString(msg?.id) ??
          `assistant:${session.requestCounter}:${Date.now()}`;
        const itemId = getOrCreateMessageItemId(session, piMsgId);
        yield* emitEvent(session, {
          ...runtimeEventBase(threadId, {
            turnId: session.activeTurnId,
            itemId,
            providerRefs: { providerItemId: piMsgId },
          }),
          type: "item.started",
          payload: {
            itemType: "assistant_message" as CanonicalItemType,
            status: "inProgress",
            title: "Assistant message",
          },
        });
        break;
      }

      case "message_update": {
        const assistantEvent = asObject(parsed.assistantMessageEvent);
        if (!assistantEvent) break;
        const eventType = asString(assistantEvent.type);
        if (!eventType) break;

        const delta = asString(assistantEvent.delta);
        const contentIndex = asNumber(assistantEvent.contentIndex);

        if (eventType === "toolcall_start") {
          const toolCall = asObject(assistantEvent.toolCall);
          const toolId = asString(toolCall?.id) ?? `tool:${session.requestCounter}`;
          const toolName = asString(toolCall?.name) ?? "unknown";
          const itemId = getOrCreateToolItemId(session, toolId);
          yield* emitEvent(session, {
            ...runtimeEventBase(threadId, {
              turnId: session.activeTurnId,
              itemId,
              providerRefs: { providerItemId: toolId },
            }),
            type: "item.started",
            payload: {
              itemType: piToolNameToCanonicalItemType(toolName),
              status: "inProgress",
              title: itemTitleForToolName(toolName),
              detail: toolName,
            },
          });
        } else if (eventType === "toolcall_end") {
          const toolCall = asObject(assistantEvent.toolCall);
          const toolId = asString(toolCall?.id);
          if (toolId) {
            const itemId = getOrCreateToolItemId(session, toolId);
            yield* emitEvent(session, {
              ...runtimeEventBase(threadId, {
                turnId: session.activeTurnId,
                itemId,
                providerRefs: { providerItemId: toolId },
              }),
              type: "item.updated",
              payload: {
                itemType: piToolNameToCanonicalItemType(asString(toolCall?.name) ?? "unknown"),
                status: "inProgress",
                data: toolCall,
              },
            });
          }
        } else if (delta !== undefined) {
          const streamKind = piStreamKind(eventType);
          yield* emitEvent(session, {
            ...runtimeEventBase(threadId, {
              turnId: session.activeTurnId,
              itemId: getOrCreateMessageItemId(session),
            }),
            type: "content.delta",
            payload: {
              streamKind,
              delta,
              ...(contentIndex !== undefined ? { contentIndex } : {}),
            },
          });
        } else if (eventType === "done") {
          // Pi's AssistantMessageEvent `done` carries the final StopReason.
          // `message_end` usually follows, but not every stop reason guarantees
          // one (e.g. `length`/`toolUse` on some provider paths). Close the
          // active message item here so the UI never holds an open streaming
          // state when pi has actually stopped.
          if (session.activeMessageItemId) {
            yield* emitEvent(session, {
              ...runtimeEventBase(threadId, {
                turnId: session.activeTurnId,
                itemId: session.activeMessageItemId,
              }),
              type: "item.completed",
              payload: {
                itemType: "assistant_message" as CanonicalItemType,
                status: "completed",
              },
            });
            session.activeMessageItemId = undefined;
            session.activeMessageProviderId = undefined;
          }
        } else if (eventType === "error") {
          yield* emitEvent(session, {
            ...runtimeEventBase(threadId, { turnId: session.activeTurnId }),
            type: "runtime.error",
            payload: {
              message: asString(asObject(assistantEvent.error)?.errorMessage) ?? "Pi agent error",
              class: "provider_error" as const,
            },
          });
        }
        break;
      }

      case "message_end": {
        if (session.activeMessageItemId) {
          yield* emitEvent(session, {
            ...runtimeEventBase(threadId, {
              turnId: session.activeTurnId,
              itemId: session.activeMessageItemId,
            }),
            type: "item.completed",
            payload: {
              itemType: "assistant_message" as CanonicalItemType,
              status: "completed",
            },
          });
          session.activeMessageItemId = undefined;
          session.activeMessageProviderId = undefined;
        }
        break;
      }

      case "tool_execution_start": {
        const toolName = asString(parsed.toolName) ?? "unknown";
        const toolCallId = asString(parsed.toolCallId) ?? `exec:${session.requestCounter}`;
        const itemId = getOrCreateToolItemId(session, toolCallId);
        yield* emitEvent(session, {
          ...runtimeEventBase(threadId, {
            turnId: session.activeTurnId,
            itemId,
            providerRefs: { providerItemId: toolCallId },
          }),
          type: "item.started",
          payload: {
            itemType: piToolNameToCanonicalItemType(toolName),
            status: "inProgress",
            title: itemTitleForToolName(toolName),
            detail: toolName,
            data: parsed.args,
          },
        });
        break;
      }

      case "tool_execution_update": {
        const toolCallId = asString(parsed.toolCallId);
        if (!toolCallId) break;
        const itemId = getOrCreateToolItemId(session, toolCallId);
        const partialResult = asObject(parsed.partialResult);
        const content = partialResult?.content;
        const textParts = asArray(content)?.filter((c: unknown) => asObject(c)?.type === "text");
        const lastText =
          textParts && textParts.length > 0
            ? asString(asObject(textParts[textParts.length - 1])?.text)
            : undefined;

        if (lastText) {
          yield* emitEvent(session, {
            ...runtimeEventBase(threadId, {
              turnId: session.activeTurnId,
              itemId,
              providerRefs: { providerItemId: toolCallId },
            }),
            type: "content.delta",
            payload: {
              streamKind: "command_output" as RuntimeContentStreamKind,
              delta: lastText,
            },
          });
        }
        break;
      }

      case "tool_execution_end": {
        const toolCallId = asString(parsed.toolCallId);
        if (!toolCallId) break;
        const itemId = getOrCreateToolItemId(session, toolCallId);
        const toolName = asString(parsed.toolName) ?? "unknown";
        yield* emitEvent(session, {
          ...runtimeEventBase(threadId, {
            turnId: session.activeTurnId,
            itemId,
            providerRefs: { providerItemId: toolCallId },
          }),
          type: "item.completed",
          payload: {
            itemType: piToolNameToCanonicalItemType(toolName),
            status: parsed.isError ? "failed" : "completed",
            data: parsed.result,
          },
        });
        break;
      }

      case "compaction_start": {
        const itemId = toRuntimeItemId(
          session.sessionId,
          `compaction:${Date.now()}:${crypto.randomUUID()}`,
        );
        session.activeCompactionItemId = itemId;
        yield* emitEvent(session, {
          ...runtimeEventBase(threadId, {
            turnId: session.activeTurnId,
            itemId,
          }),
          type: "item.started",
          payload: {
            itemType: "context_compaction" as CanonicalItemType,
            status: "inProgress",
            title: "Context compaction",
          },
        });
        break;
      }

      case "compaction_end": {
        const itemId =
          session.activeCompactionItemId ??
          toRuntimeItemId(session.sessionId, `compaction:${Date.now()}:${crypto.randomUUID()}`);
        yield* emitEvent(session, {
          ...runtimeEventBase(threadId, {
            turnId: session.activeTurnId,
            itemId,
          }),
          type: "item.completed",
          payload: {
            itemType: "context_compaction" as CanonicalItemType,
            status: "completed",
          },
        });
        session.activeCompactionItemId = undefined;
        break;
      }

      case "auto_retry_start": {
        yield* emitEvent(session, {
          ...runtimeEventBase(threadId, { turnId: session.activeTurnId }),
          type: "runtime.warning",
          payload: {
            message: `Auto-retrying after error${asString(parsed.error) ? `: ${asString(parsed.error)}` : ""}`,
          },
        });
        break;
      }

      case "extension_error": {
        yield* emitEvent(session, {
          ...runtimeEventBase(threadId, { turnId: session.activeTurnId }),
          type: "runtime.error",
          payload: {
            message: asString(parsed.error) ?? "Extension error",
            class: "provider_error" as const,
          },
        });
        break;
      }

      default:
        break;
    }
  });
}
