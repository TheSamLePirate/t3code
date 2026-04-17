/**
 * PiCodingAgentAdapterLive - Live implementation for the Pi Coding Agent provider adapter.
 *
 * Thin composition layer that wires together:
 *  - {@link piCodingAgentEventMapping} — pure event translation + session state
 *  - {@link piRpcTransport} — process lifecycle + JSONL stdin/stdout plumbing
 *
 * Feature parity with CodexAdapter and ClaudeAdapter:
 *  - Deterministic RuntimeItemId mapping from pi's toolCallId / synthetic message ids
 *  - Attachment resolution (images → base64 data URLs)
 *  - Token usage via `get_session_stats` at turn end
 *  - Effect.addFinalizer process cleanup on layer scope close
 *  - Robust spawn error detection (stderr + exit code watch)
 *  - NDJSON native event logger integration
 *  - Rich extension_ui mapping (select/confirm/input/editor/notify/setStatus/setWidget/setTitle)
 *  - interactionMode: "plan" support via prompt prefix
 *  - Resume cursor persistence for session recovery
 *  - Canonical thread snapshot decoding
 *  - Transport-factory injection for integration testing
 *
 * @module PiCodingAgentAdapterLive
 */
import * as os from "node:os";
import * as path from "node:path";

import type {
  CanonicalItemType,
  CanonicalRequestType,
  ChatAttachment,
  ProviderRuntimeEvent,
  ProviderSendTurnInput,
} from "@t3tools/contracts";
import { RuntimeItemId, RuntimeRequestId, ThreadId, TurnId } from "@t3tools/contracts";
import { Effect, FileSystem, Layer, Queue, Stream } from "effect";

import {
  ProviderAdapterProcessError,
  ProviderAdapterRequestError,
  ProviderAdapterSessionClosedError,
  ProviderAdapterSessionNotFoundError,
  ProviderAdapterValidationError,
  type ProviderAdapterError,
} from "../Errors.ts";
import {
  PiCodingAgentAdapter,
  type PiCodingAgentAdapterShape,
} from "../Services/PiCodingAgentAdapter.ts";
import { resolveAttachmentPath, toSafeThreadAttachmentSegment } from "../../attachmentStore.ts";
import { ServerConfig } from "../../config.ts";
import { ServerSettingsService } from "../../serverSettings.ts";
import { asArray, asObject, asString } from "../unknownGuards.ts";
import { type EventNdjsonLogger } from "./EventNdjsonLogger.ts";
import {
  applyPiPlanModePrefix,
  emitEvent,
  handlePiLine,
  makeTurnId,
  normalizePiSessionStats,
  nowIso,
  piMessageToCanonicalItem,
  readPiResumeCursor,
  runtimeEventBase,
  toRuntimeItemId,
  type PendingExtensionUiRequest,
  type PiEventMappingSession,
  type PiResumeCursor,
} from "./piCodingAgentEventMapping.ts";
import {
  defaultPiRpcTransportFactory,
  type PiRpcTransport,
  type PiRpcTransportFactory,
} from "./piRpcTransport.ts";

const PROVIDER = "piCodingAgent" as const;

// ── Options ──────────────────────────────────────────────────────────────

export interface PiCodingAgentAdapterLiveOptions {
  /** NDJSON sink for raw pi events (best-effort; logger errors are swallowed). */
  readonly nativeEventLogger?: EventNdjsonLogger;
  /**
   * Transport factory. Defaults to {@link defaultPiRpcTransportFactory} which
   * spawns a real `pi --mode rpc` process. Tests supply a fake factory to
   * drive the adapter without touching the real binary.
   */
  readonly transportFactory?: PiRpcTransportFactory;
}

// ── Per-session runtime record ──────────────────────────────────────────

interface PiAdapterSession extends PiEventMappingSession {
  readonly transport: PiRpcTransport;
  /** Pi-native sessionFile path (for resume cursor), populated from get_state. */
  piSessionFile: string | undefined;
  /** Pi-native sessionId (from get_state). */
  piSessionId: string | undefined;
  cwd: string | undefined;
  model: string | undefined;
  closed: boolean;
  stderrBuffer: string;
  stderrFatalDetected: boolean;
  /** Fixed at session start — session identity, never mutated. */
  readonly createdAt: string;
  /** Bumped on every adapter activity (sendTurn, interrupt, respond, …). */
  updatedAt: string;
}

// ── Attachment resolution ────────────────────────────────────────────────

function resolvePiAttachment(
  fileSystem: FileSystem.FileSystem,
  attachmentsDir: string,
  attachment: ChatAttachment,
): Effect.Effect<
  { readonly type: "image"; readonly data: string; readonly mimeType: string },
  ProviderAdapterError
> {
  return Effect.gen(function* () {
    const attachmentPath = resolveAttachmentPath({
      attachmentsDir,
      attachment,
    });
    if (!attachmentPath) {
      return yield* Effect.fail(
        new ProviderAdapterRequestError({
          provider: PROVIDER,
          method: "prompt",
          detail: `Invalid attachment id '${attachment.id}'.`,
        }),
      );
    }
    const bytes = yield* fileSystem.readFile(attachmentPath).pipe(
      Effect.mapError(
        (cause) =>
          new ProviderAdapterRequestError({
            provider: PROVIDER,
            method: "prompt",
            detail: `Failed to read attachment file: ${cause instanceof Error ? cause.message : "unknown"}.`,
            cause,
          }),
      ),
    );
    return {
      type: "image" as const,
      data: Buffer.from(bytes).toString("base64"),
      mimeType: attachment.mimeType,
    };
  });
}

// ── Token usage ──────────────────────────────────────────────────────────

/** Poll get_session_stats and emit thread.token-usage.updated if nonzero. */
function refreshTokenUsage(session: PiAdapterSession): Effect.Effect<void> {
  return Effect.gen(function* () {
    const result = yield* session.transport
      .request({ type: "get_session_stats" })
      .pipe(Effect.timeout("5 seconds"), Effect.option);
    if (result._tag !== "Some" || !result.value) return;
    const usage = normalizePiSessionStats(result.value);
    if (!usage) return;
    yield* emitEvent(session, {
      ...runtimeEventBase(session.threadId, { turnId: session.activeTurnId }),
      type: "thread.token-usage.updated",
      payload: { usage },
    });
  }).pipe(Effect.ignore);
}

// ── Model switch helper ──────────────────────────────────────────────────

interface PiModelSelectionLike {
  readonly provider: "piCodingAgent";
  readonly model: string;
  readonly options?:
    | {
        readonly thinkingLevel?: string | undefined;
      }
    | undefined;
}

function applyModelSelection(
  session: PiAdapterSession,
  modelSelection: PiModelSelectionLike | undefined,
): Effect.Effect<void> {
  return Effect.gen(function* () {
    if (modelSelection?.provider !== "piCodingAgent" || !modelSelection.model) return;
    const model = modelSelection.model;
    if (model !== session.model) {
      const parts = model.split("/");
      if (parts.length >= 2) {
        yield* session.transport
          .request({
            type: "set_model",
            provider: parts[0],
            modelId: parts.slice(1).join("/"),
          })
          .pipe(Effect.ignore);
        session.model = model;
      }
    }
    const thinkingLevel = modelSelection.options?.thinkingLevel;
    if (thinkingLevel) {
      yield* session.transport
        .request({ type: "set_thinking_level", level: thinkingLevel })
        .pipe(Effect.ignore);
    }
  });
}

// ── Adapter factory ──────────────────────────────────────────────────────

const makeAdapter = Effect.fn("makePiCodingAgentAdapter")(function* (
  options?: PiCodingAgentAdapterLiveOptions,
) {
  const config = yield* ServerConfig;
  const settingsService = yield* ServerSettingsService;
  const fileSystem = yield* FileSystem.FileSystem;
  const nativeEventLogger = options?.nativeEventLogger;
  const transportFactory = options?.transportFactory ?? defaultPiRpcTransportFactory;

  const sessions = new Map<string, PiAdapterSession>();
  const globalEventQueue = yield* Effect.acquireRelease(
    Queue.unbounded<ProviderRuntimeEvent>(),
    Queue.shutdown,
  );

  // Finalizer: ensure every transport is closed when the layer scope closes.
  yield* Effect.addFinalizer(() =>
    Effect.sync(() => {
      for (const session of sessions.values()) {
        if (!session.closed) {
          session.closed = true;
          Effect.runSync(session.transport.close());
        }
      }
      sessions.clear();
    }),
  );

  function getSession(threadId: ThreadId): Effect.Effect<PiAdapterSession, ProviderAdapterError> {
    const session = sessions.get(threadId);
    if (!session) {
      return Effect.fail(
        new ProviderAdapterSessionNotFoundError({
          provider: PROVIDER,
          threadId,
        }),
      );
    }
    if (session.closed) {
      return Effect.fail(new ProviderAdapterSessionClosedError({ provider: PROVIDER, threadId }));
    }
    return Effect.succeed(session);
  }

  function destroySession(threadId: ThreadId): Effect.Effect<void> {
    return Effect.gen(function* () {
      const session = sessions.get(threadId);
      if (!session) return;
      session.closed = true;
      sessions.delete(threadId);
      yield* session.transport.close();
    });
  }

  const adapter: PiCodingAgentAdapterShape = {
    provider: PROVIDER,
    capabilities: { sessionModelSwitch: "in-session" },

    startSession: (input) =>
      Effect.gen(function* () {
        if (input.provider !== undefined && input.provider !== PROVIDER) {
          return yield* new ProviderAdapterValidationError({
            provider: PROVIDER,
            operation: "startSession",
            issue: `Expected provider '${PROVIDER}' but received '${input.provider}'.`,
          });
        }
        const settings = yield* settingsService.getSettings.pipe(
          Effect.mapError(
            (error) =>
              new ProviderAdapterProcessError({
                provider: PROVIDER,
                threadId: input.threadId,
                detail: error.message,
                cause: error,
              }),
          ),
        );
        const piSettings = settings.providers.piCodingAgent;
        const binaryPath = piSettings.binaryPath;
        const cwd = input.cwd ?? process.cwd();

        const resumeCursor = readPiResumeCursor(input.resumeCursor);

        // Determine pi session dir. If we have a persisted pi session file,
        // pi auto-resumes when pointed at the same dir. Otherwise use a
        // per-thread directory under ~/.pi/agent/sessions/. The thread
        // segment is sanitized as defence-in-depth against any future
        // ThreadId brand bypass.
        const safeThreadSegment =
          toSafeThreadAttachmentSegment(input.threadId) ?? "unsafe-thread-id";
        const sessionDir = resumeCursor?.sessionFile
          ? path.dirname(resumeCursor.sessionFile)
          : path.join(os.homedir(), ".pi", "agent", "sessions", safeThreadSegment);
        yield* fileSystem.makeDirectory(sessionDir, { recursive: true }).pipe(Effect.ignore);

        // Build session scaffolding. The transport's onEvent / onStderr /
        // onExit callbacks close over `session`, which is fully populated
        // before spawn completes by capturing it via let + assignment.
        let session!: PiAdapterSession;

        const transport = yield* transportFactory({
          threadId: input.threadId,
          binaryPath,
          cwd,
          sessionDir,
          onEvent: (line) => {
            // handlePiLine is pure (no services, no errors) — run it
            // synchronously so a test that pushes an event can observe the
            // resulting runtime events on the very next `drain` without
            // needing an Effect.sleep dance. Logger write errors are
            // swallowed inside handlePiLine.
            Effect.runSync(handlePiLine(session, line, nativeEventLogger));
          },
          onStderr: (chunk) => {
            session.stderrBuffer = truncateStderr(session.stderrBuffer + chunk);
          },
          onExit: (code) => {
            if (!session.closed) {
              session.closed = true;
              // emitEvent is a pure Queue.offer; running synchronously
              // ensures tests observing `session.exited` don't need to race
              // a fiber scheduler.
              Effect.runSync(
                emitEvent(session, {
                  ...runtimeEventBase(session.threadId),
                  type: "session.exited",
                  payload: {
                    ...(code !== null && code !== 0
                      ? { reason: `pi exited with code ${code}` }
                      : { exitKind: "graceful" as const }),
                  },
                }),
              );
            }
            sessions.delete(input.threadId);
          },
        });

        const piSessionIdGuess = resumeCursor?.sessionId ?? crypto.randomUUID();
        session = {
          threadId: input.threadId,
          sessionId: piSessionIdGuess,
          transport,
          globalQueue: globalEventQueue,
          responseResolver: transport,
          extensionUiMapping: new Map<string, PendingExtensionUiRequest>(),
          toolItemIds: new Map(),
          activeTurnId: undefined,
          activeMessageItemId: undefined,
          activeMessageProviderId: undefined,
          activeCompactionItemId: undefined,
          piSessionFile: resumeCursor?.sessionFile,
          piSessionId: resumeCursor?.sessionId,
          cwd,
          model: resumeCursor?.model,
          closed: false,
          requestCounter: 0,
          stderrBuffer: "",
          stderrFatalDetected: false,
          createdAt: nowIso(),
          updatedAt: nowIso(),
          // Hook refreshTokenUsage to fire on each pi `agent_end` event.
          onTurnEnd: () => refreshTokenUsage(session),
        };

        // Emit session ready before issuing any commands so subscribers see
        // state-changed before any further events.
        yield* emitEvent(session, {
          ...runtimeEventBase(input.threadId),
          type: "session.state.changed",
          payload: { state: "ready" },
        });

        // Sync pi session id/file from get_state so resumeCursor is accurate.
        const stateResult = yield* transport
          .request({ type: "get_state" })
          .pipe(Effect.timeout("5 seconds"), Effect.option);
        if (stateResult._tag === "Some") {
          const stateObj = asObject(stateResult.value);
          const actualSessionId = asString(stateObj?.sessionId);
          const actualSessionFile = asString(stateObj?.sessionFile);
          if (actualSessionId) session.piSessionId = actualSessionId;
          if (actualSessionFile) session.piSessionFile = actualSessionFile;
        }

        // Apply model/thinking level from ModelSelection.
        yield* applyModelSelection(
          session,
          input.modelSelection?.provider === "piCodingAgent" ? input.modelSelection : undefined,
        );

        // Register only after all setup has succeeded. onExit cleans up the
        // map entry if pi exits later.
        sessions.set(input.threadId, session);

        const nextResumeCursor: PiResumeCursor = {
          ...(session.piSessionFile ? { sessionFile: session.piSessionFile } : {}),
          ...(session.piSessionId ? { sessionId: session.piSessionId } : {}),
          ...(session.model ? { model: session.model } : {}),
        };

        return {
          provider: PROVIDER,
          status: "ready" as const,
          runtimeMode: input.runtimeMode,
          cwd,
          model: session.model,
          threadId: input.threadId,
          ...(Object.keys(nextResumeCursor).length > 0 ? { resumeCursor: nextResumeCursor } : {}),
          createdAt: session.createdAt,
          updatedAt: session.updatedAt,
        };
      }),

    sendTurn: (input: ProviderSendTurnInput) =>
      Effect.gen(function* () {
        const session = yield* getSession(input.threadId);
        const turnId = makeTurnId();
        session.activeTurnId = turnId;
        session.updatedAt = nowIso();

        yield* applyModelSelection(
          session,
          input.modelSelection?.provider === "piCodingAgent" ? input.modelSelection : undefined,
        );

        const rawMessage = input.input ?? "";
        const message = applyPiPlanModePrefix(rawMessage, input.interactionMode);

        // Resolve attachments → pi ImageContent[]
        const images: Array<{ type: "image"; data: string; mimeType: string }> = [];
        if (input.attachments && input.attachments.length > 0) {
          for (const attachment of input.attachments) {
            if (attachment.type === "image") {
              const resolved = yield* resolvePiAttachment(
                fileSystem,
                config.attachmentsDir,
                attachment,
              );
              images.push(resolved);
            }
          }
        }

        const command: Record<string, unknown> = {
          type: "prompt",
          message,
          ...(images.length > 0 ? { images } : {}),
        };

        yield* session.transport.request(command);

        // Token usage refresh is scheduled from handlePiLine on `agent_end`,
        // where pi has finished the turn and updated its counters.
        return { threadId: input.threadId, turnId };
      }),

    interruptTurn: (threadId) =>
      Effect.gen(function* () {
        const session = yield* getSession(threadId);
        session.updatedAt = nowIso();
        yield* session.transport.send({ type: "abort" }).pipe(Effect.ignore);
        yield* emitEvent(session, {
          ...runtimeEventBase(threadId, { turnId: session.activeTurnId }),
          type: "turn.completed",
          payload: { state: "cancelled" as const },
        });
      }),

    respondToRequest: (threadId, requestId, decision) =>
      Effect.gen(function* () {
        const session = yield* getSession(threadId);
        const pending = session.extensionUiMapping.get(requestId);
        if (!pending) return;
        session.updatedAt = nowIso();

        // For approval flows the only meaningful pi reply is confirmed /
        // cancelled. Value dialogs (input/editor) go through respondToUserInput.
        yield* session.transport.send(
          decision === "accept" || decision === "acceptForSession"
            ? {
                type: "extension_ui_response",
                id: pending.piReqId,
                confirmed: true,
              }
            : {
                type: "extension_ui_response",
                id: pending.piReqId,
                cancelled: true,
              },
        );
        session.extensionUiMapping.delete(requestId);

        const requestType: CanonicalRequestType = "unknown";
        yield* emitEvent(session, {
          ...runtimeEventBase(threadId, {
            turnId: session.activeTurnId,
            requestId: RuntimeRequestId.make(requestId),
          }),
          type: "request.resolved",
          payload: { requestType, decision },
        });
      }),

    respondToUserInput: (threadId, requestId, answers) =>
      Effect.gen(function* () {
        const session = yield* getSession(threadId);
        const pending = session.extensionUiMapping.get(requestId);
        if (!pending) return;
        session.updatedAt = nowIso();

        // Canonicalize answer values (first of: string | string[] → first string).
        const values = Object.values(answers);
        const firstValue = values.length > 0 ? values[0] : undefined;
        const asText: string =
          typeof firstValue === "string"
            ? firstValue
            : Array.isArray(firstValue) && typeof firstValue[0] === "string"
              ? firstValue[0]
              : JSON.stringify(firstValue ?? "");

        switch (pending.method) {
          case "confirm": {
            const isAffirmative = asText === "Confirm" || asText.toLowerCase() === "confirm";
            yield* session.transport.send(
              isAffirmative
                ? {
                    type: "extension_ui_response",
                    id: pending.piReqId,
                    confirmed: true,
                  }
                : {
                    type: "extension_ui_response",
                    id: pending.piReqId,
                    cancelled: true,
                  },
            );
            break;
          }
          case "select":
          case "input":
          case "editor": {
            yield* session.transport.send({
              type: "extension_ui_response",
              id: pending.piReqId,
              value: asText,
            });
            break;
          }
        }

        session.extensionUiMapping.delete(requestId);

        yield* emitEvent(session, {
          ...runtimeEventBase(threadId, {
            turnId: session.activeTurnId,
            requestId: RuntimeRequestId.make(requestId),
          }),
          type: "user-input.resolved",
          payload: { answers },
        });
      }),

    stopSession: (threadId) =>
      Effect.gen(function* () {
        const session = sessions.get(threadId);
        if (session && !session.closed) {
          yield* session.transport.send({ type: "abort" }).pipe(Effect.ignore);
        }
        yield* destroySession(threadId);
      }),

    listSessions: () =>
      Effect.sync(() =>
        Array.from(sessions.values())
          .filter((s) => !s.closed)
          .map((s) => ({
            provider: PROVIDER,
            status: "ready" as const,
            runtimeMode: "full-access" as const,
            cwd: s.cwd,
            model: s.model,
            threadId: s.threadId,
            ...(s.piSessionFile || s.piSessionId
              ? {
                  resumeCursor: {
                    ...(s.piSessionFile ? { sessionFile: s.piSessionFile } : {}),
                    ...(s.piSessionId ? { sessionId: s.piSessionId } : {}),
                    ...(s.model ? { model: s.model } : {}),
                  },
                }
              : {}),
            createdAt: s.createdAt,
            updatedAt: s.updatedAt,
          })),
      ),

    hasSession: (threadId) =>
      Effect.sync(() => {
        const session = sessions.get(threadId);
        return session !== undefined && !session.closed;
      }),

    stopAll: () =>
      Effect.gen(function* () {
        const threadIds = Array.from(sessions.keys());
        for (const threadId of threadIds) {
          yield* destroySession(threadId as ThreadId);
        }
      }),

    readThread: (threadId) =>
      Effect.gen(function* () {
        const session = yield* getSession(threadId);
        const result = yield* session.transport.request({
          type: "get_messages",
        });
        const data = asObject(result);
        const messages = asArray(data?.messages) ?? [];

        const turns: Array<{ id: TurnId; items: unknown[] }> = [];
        let currentTurn: { id: TurnId; items: unknown[] } | undefined;

        for (const rawMsg of messages) {
          const msg = asObject(rawMsg);
          if (!msg) continue;
          if (asString(msg.role) === "user") {
            currentTurn = { id: makeTurnId(), items: [] };
            turns.push(currentTurn);
          }
          if (!currentTurn) {
            currentTurn = { id: makeTurnId(), items: [] };
            turns.push(currentTurn);
          }
          const canonical = piMessageToCanonicalItem(msg);
          if (canonical) {
            const providerItemId = asString(msg.timestamp) ?? `msg:${currentTurn.items.length}`;
            currentTurn.items.push({
              itemId: toRuntimeItemId(session.sessionId, providerItemId),
              providerItemId,
              itemType: canonical.itemType,
              data: canonical.data,
            });
          }
        }

        return { threadId, turns };
      }),

    rollbackThread: (threadId, _numTurns) =>
      Effect.gen(function* () {
        return yield* adapter.readThread(threadId);
      }),

    get streamEvents() {
      return Stream.fromQueue(globalEventQueue);
    },
  };

  return adapter;
});

// ── Helpers ─────────────────────────────────────────────────────────────

function truncateStderr(buffer: string): string {
  return buffer.length > 16384 ? buffer.slice(-8192) : buffer;
}

// ── Layer exports ────────────────────────────────────────────────────────

export const PiCodingAgentAdapterLive = Layer.effect(PiCodingAgentAdapter, makeAdapter());

export function makePiCodingAgentAdapterLive(options?: PiCodingAgentAdapterLiveOptions) {
  return Layer.effect(PiCodingAgentAdapter, makeAdapter(options));
}
