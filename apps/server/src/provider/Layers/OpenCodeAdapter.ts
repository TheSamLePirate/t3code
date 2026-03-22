import { randomUUID } from "node:crypto";

import {
  type CanonicalItemType,
  type CanonicalRequestType,
  EventId,
  type ProviderApprovalDecision,
  DEFAULT_MODEL_BY_PROVIDER,
  type ProviderRuntimeEvent,
  type ProviderSendTurnInput,
  type ProviderSession,
  type ProviderStartOptions,
  RuntimeItemId,
  RuntimeRequestId,
  RuntimeTaskId,
  ThreadId,
  TurnId,
  type UserInputQuestion,
} from "@t3tools/contracts";
import { Effect, FileSystem, Layer, Queue, Stream } from "effect";

import { resolveAttachmentPath } from "../../attachmentStore.ts";
import { ServerConfig } from "../../config.ts";
import {
  ProviderAdapterRequestError,
  ProviderAdapterSessionNotFoundError,
  ProviderAdapterValidationError,
  type ProviderAdapterError,
} from "../Errors.ts";
import { OpenCodeAdapter, type OpenCodeAdapterShape } from "../Services/OpenCodeAdapter.ts";
import { flattenOpenCodeDiff } from "./OpenCodeServerManager.ts";
import type { EventNdjsonLogger } from "./EventNdjsonLogger.ts";
import {
  OpenCodeServerManager,
  type OpenCodeFileDiffRecord,
} from "../Services/OpenCodeServerManager.ts";

const PROVIDER = "opencode" as const;

interface OpenCodeTurnJournalEntry {
  readonly turnId: TurnId;
  userMessageId?: string;
  assistantMessageId?: string;
}

interface OpenCodeResumeCursor {
  readonly sessionId: string;
  readonly cwd: string;
  readonly turnJournal?: ReadonlyArray<{
    readonly turnId: string;
    readonly userMessageId?: string;
    readonly assistantMessageId?: string;
  }>;
}

interface OpenCodeTurnState {
  readonly turnId: TurnId;
  userMessageId: string | undefined;
  readonly startedAt: string;
  readonly model: string;
  readonly variant?: string;
  assistantMessageId: string | undefined;
  assistantUsage: Record<string, unknown> | undefined;
  totalCostUsd: number | undefined;
  errorMessage: string | undefined;
  diffEmitted: boolean;
  readonly taskIds: Set<string>;
}

interface OpenCodePendingApproval {
  readonly permission: string;
  readonly requestType: CanonicalRequestType;
  readonly detail?: string;
}

interface OpenCodePendingUserInput {
  readonly questions: ReadonlyArray<UserInputQuestion>;
}

interface OpenCodePartState {
  readonly partId: string;
  itemId: string | undefined;
  taskId: string | undefined;
  kind: string | undefined;
  emittedTextLength: number;
  lastToolStatus: string | undefined;
}

interface OpenCodeSessionContext {
  session: ProviderSession;
  readonly sessionId: string;
  readonly threadId: ThreadId;
  readonly cwd: string;
  readonly providerOptions: ProviderStartOptions | undefined;
  pendingApprovals: Map<string, OpenCodePendingApproval>;
  pendingUserInputs: Map<string, OpenCodePendingUserInput>;
  partStateById: Map<string, OpenCodePartState>;
  messageRoleById: Map<string, string>;
  turnJournal: Array<OpenCodeTurnJournalEntry>;
  activeTurn: OpenCodeTurnState | undefined;
}

export interface OpenCodeAdapterLiveOptions {
  readonly nativeEventLogPath?: string;
  readonly nativeEventLogger?: EventNdjsonLogger;
}

function toMessage(cause: unknown, fallback: string): string {
  return cause instanceof Error && cause.message.length > 0 ? cause.message : fallback;
}

function asRecord(value: unknown): Record<string, unknown> | undefined {
  if (!value || typeof value !== "object" || Array.isArray(value)) {
    return undefined;
  }
  return value as Record<string, unknown>;
}

function asString(value: unknown): string | undefined {
  return typeof value === "string" && value.trim().length > 0 ? value : undefined;
}

function asNumber(value: unknown): number | undefined {
  return typeof value === "number" && Number.isFinite(value) ? value : undefined;
}

function normalizeOpenCodeEvent(rawEvent: Record<string, unknown>): {
  readonly rawEvent: Record<string, unknown>;
  readonly event: Record<string, unknown>;
  readonly type: string | undefined;
  readonly properties: Record<string, unknown> | undefined;
} {
  const payload = asRecord(rawEvent.payload);
  const event = payload && asString(payload.type) ? payload : rawEvent;
  return {
    rawEvent,
    event,
    type: asString(event.type),
    properties: asRecord(event.properties),
  };
}

function sessionIdFromEvent(
  eventType: string,
  properties: Record<string, unknown> | undefined,
): string | undefined {
  const info = asRecord(properties?.info);
  const part = asRecord(properties?.part);
  return (
    asString(properties?.sessionID) ??
    asString(info?.sessionID) ??
    asString(part?.sessionID) ??
    (eventType.startsWith("session.") ? asString(info?.id) : undefined)
  );
}

function isTaggedError(cause: unknown, tag: string): boolean {
  return asRecord(cause)?._tag === tag;
}

function isProviderAdapterError(cause: unknown): cause is ProviderAdapterError {
  return (
    isTaggedError(cause, "ProviderAdapterValidationError") ||
    isTaggedError(cause, "ProviderAdapterSessionNotFoundError") ||
    isTaggedError(cause, "ProviderAdapterSessionClosedError") ||
    isTaggedError(cause, "ProviderAdapterRequestError") ||
    isTaggedError(cause, "ProviderAdapterProcessError")
  );
}

function toProviderRequestError(
  method: string,
  fallback: string,
  cause: unknown,
): ProviderAdapterRequestError {
  return new ProviderAdapterRequestError({
    provider: PROVIDER,
    method,
    detail: toMessage(cause, fallback),
    cause,
  });
}

function makeEventBase(
  context: OpenCodeSessionContext,
  input: {
    readonly type: ProviderRuntimeEvent["type"];
    readonly createdAt?: string | undefined;
    readonly turnId?: TurnId | undefined;
    readonly itemId?: string | undefined;
    readonly requestId?: string | undefined;
    readonly raw?: Record<string, unknown> | undefined;
    readonly providerRefs?: Record<string, string | undefined> | undefined;
    readonly payload: Record<string, unknown>;
  },
): ProviderRuntimeEvent {
  return {
    eventId: EventId.makeUnsafe(randomUUID()),
    provider: PROVIDER,
    threadId: context.threadId,
    type: input.type,
    createdAt: input.createdAt ?? new Date().toISOString(),
    ...(input.turnId ? { turnId: input.turnId } : {}),
    ...(input.itemId ? { itemId: RuntimeItemId.makeUnsafe(input.itemId) } : {}),
    ...(input.requestId ? { requestId: RuntimeRequestId.makeUnsafe(input.requestId) } : {}),
    ...(input.providerRefs ? { providerRefs: input.providerRefs } : {}),
    ...(input.raw
      ? {
          raw: {
            source: "opencode.http.event",
            payload: input.raw,
          },
        }
      : {}),
    payload: input.payload as any,
  } as ProviderRuntimeEvent;
}

function readResumeCursor(value: unknown): OpenCodeResumeCursor | undefined {
  const record = asRecord(value);
  const sessionId = asString(record?.sessionId);
  const cwd = asString(record?.cwd);
  if (!sessionId || !cwd) {
    return undefined;
  }
  const rawTurnJournal = record?.turnJournal;
  const turnJournal = Array.isArray(rawTurnJournal)
    ? rawTurnJournal
        .map((entry) => {
          const turn = asRecord(entry);
          const turnId = asString(turn?.turnId);
          const userMessageId = asString(turn?.userMessageId);
          const assistantMessageId = asString(turn?.assistantMessageId);
          if (!turnId) {
            return null;
          }
          const resumeEntry: {
            turnId: string;
            userMessageId?: string;
            assistantMessageId?: string;
          } = { turnId };
          if (userMessageId) {
            resumeEntry.userMessageId = userMessageId;
          }
          if (assistantMessageId) {
            resumeEntry.assistantMessageId = assistantMessageId;
          }
          return resumeEntry;
        })
        .filter((entry): entry is NonNullable<typeof entry> => entry !== null)
    : undefined;
  return {
    sessionId,
    cwd,
    ...(turnJournal ? { turnJournal } : {}),
  };
}

function withProviderOptions(providerOptions: ProviderStartOptions | undefined): {
  readonly providerOptions?: ProviderStartOptions;
} {
  return providerOptions ? { providerOptions } : {};
}

function detailFromPermissionRequest(
  request: Record<string, unknown> | undefined,
): string | undefined {
  const permission = asString(request?.permission);
  const patterns = Array.isArray(request?.patterns)
    ? request.patterns.filter((entry): entry is string => typeof entry === "string")
    : [];
  if (!permission && patterns.length === 0) {
    return undefined;
  }
  return [
    permission ? `Permission: ${permission}` : null,
    patterns.length ? patterns.join(", ") : null,
  ]
    .filter((value): value is string => value !== null)
    .join(" | ");
}

function serializeResumeCursor(context: OpenCodeSessionContext): OpenCodeResumeCursor {
  return {
    sessionId: context.sessionId,
    cwd: context.cwd,
    turnJournal: context.turnJournal.map((entry) => {
      const journalEntry: {
        turnId: string;
        userMessageId?: string;
        assistantMessageId?: string;
      } = { turnId: entry.turnId };
      if (entry.userMessageId) {
        journalEntry.userMessageId = entry.userMessageId;
      }
      if (entry.assistantMessageId) {
        journalEntry.assistantMessageId = entry.assistantMessageId;
      }
      return journalEntry;
    }),
  };
}

function rememberAssistantMessageId(context: OpenCodeSessionContext, messageId: string): void {
  const activeTurn = context.activeTurn;
  if (!activeTurn) {
    return;
  }
  activeTurn.assistantMessageId = messageId;
  const journalEntry = context.turnJournal.find((entry) => entry.turnId === activeTurn.turnId);
  if (journalEntry) {
    journalEntry.assistantMessageId = messageId;
  }
}

function isAssistantMessageForActiveTurn(
  context: OpenCodeSessionContext,
  messageId: string | undefined,
): boolean {
  const activeTurn = context.activeTurn;
  if (!activeTurn || !messageId) {
    return false;
  }
  if (activeTurn.userMessageId && messageId === activeTurn.userMessageId) {
    return false;
  }
  const knownRole = context.messageRoleById.get(messageId);
  if (knownRole === "user") {
    return false;
  }
  if (knownRole === "assistant") {
    rememberAssistantMessageId(context, messageId);
    return true;
  }
  if (activeTurn.assistantMessageId && activeTurn.assistantMessageId !== messageId) {
    return false;
  }
  rememberAssistantMessageId(context, messageId);
  return true;
}

function mapOpenCodeSessionStatus(
  rawStatus: unknown,
): "starting" | "running" | "waiting" | "ready" | "stopped" | "error" {
  const status = asRecord(rawStatus);
  switch (status?.type) {
    case "busy":
      return "running";
    case "retry":
      return "waiting";
    case "idle":
      return "ready";
    default:
      return "ready";
  }
}

function toolItemType(toolName: string | undefined): CanonicalItemType {
  const normalized = toolName?.toLowerCase() ?? "";
  if (normalized.includes("bash") || normalized.includes("command")) {
    return "command_execution";
  }
  if (
    normalized.includes("edit") ||
    normalized.includes("write") ||
    normalized.includes("patch") ||
    normalized.includes("multiedit")
  ) {
    return "file_change";
  }
  if (
    normalized.includes("search") ||
    normalized.includes("webfetch") ||
    normalized.includes("web")
  ) {
    return "web_search";
  }
  if (normalized.includes("mcp")) {
    return "mcp_tool_call";
  }
  if (normalized.includes("image")) {
    return "image_view";
  }
  return "dynamic_tool_call";
}

function requestTypeFromPermission(permission: string | undefined): CanonicalRequestType {
  switch (permission) {
    case "bash":
      return "command_execution_approval";
    case "edit":
    case "write":
    case "patch":
    case "multiedit":
      return "file_change_approval";
    case "read":
    case "glob":
    case "grep":
    case "list":
      return "file_read_approval";
    default:
      return "tool_permission_approval";
  }
}

function mapTodoStatus(value: unknown): "pending" | "inProgress" | "completed" {
  switch (value) {
    case "completed":
      return "completed";
    case "in_progress":
      return "inProgress";
    default:
      return "pending";
  }
}

function parseModelSlug(slug: string): { providerId: string; modelId: string } | null {
  const separatorIndex = slug.indexOf("/");
  if (separatorIndex <= 0 || separatorIndex >= slug.length - 1) {
    return null;
  }
  return {
    providerId: slug.slice(0, separatorIndex),
    modelId: slug.slice(separatorIndex + 1),
  };
}

function approvalReplyForDecision(
  decision: ProviderApprovalDecision,
): "once" | "always" | "reject" {
  switch (decision) {
    case "accept":
      return "once";
    case "acceptForSession":
      return "always";
    case "decline":
    case "cancel":
    default:
      return "reject";
  }
}

function makePermissionRuleset(): ReadonlyArray<Record<string, unknown>> {
  const allow = ["read", "glob", "grep", "list", "todoread", "question"];
  const ask = [
    "edit",
    "bash",
    "task",
    "external_directory",
    "todowrite",
    "webfetch",
    "websearch",
    "codesearch",
    "lsp",
    "skill",
    "doom_loop",
  ];
  return [
    ...allow.map((permission) => ({
      permission,
      pattern: "*",
      action: "allow",
    })),
    ...ask.map((permission) => ({
      permission,
      pattern: "*",
      action: "ask",
    })),
  ];
}

const makeOpenCodeAdapter = (_options?: OpenCodeAdapterLiveOptions) =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const serverConfig = yield* ServerConfig;
    const manager = yield* OpenCodeServerManager;
    const runtimeEventQueue = yield* Queue.unbounded<ProviderRuntimeEvent>();
    const sessions = new Map<ThreadId, OpenCodeSessionContext>();

    const publish = (event: ProviderRuntimeEvent) =>
      Queue.offer(runtimeEventQueue, event).pipe(Effect.asVoid);

    const mapAdapterError = <A, E, R>(
      effect: Effect.Effect<A, E, R>,
      method: string,
      fallback: string,
    ): Effect.Effect<A, ProviderAdapterError, R> =>
      effect.pipe(
        Effect.mapError((cause) =>
          isProviderAdapterError(cause) ? cause : toProviderRequestError(method, fallback, cause),
        ),
      );

    const getContext = (
      threadId: ThreadId,
    ): Effect.Effect<OpenCodeSessionContext, ProviderAdapterError> =>
      Effect.sync(() => sessions.get(threadId)).pipe(
        Effect.flatMap((context) =>
          context
            ? Effect.succeed(context)
            : Effect.fail(
                new ProviderAdapterSessionNotFoundError({
                  provider: PROVIDER,
                  threadId,
                }),
              ),
        ),
      );

    const readAttachmentAsFilePart = (
      threadId: ThreadId,
      attachment: NonNullable<ProviderSendTurnInput["attachments"]>[number],
    ) =>
      Effect.gen(function* () {
        if (attachment.type !== "image") {
          return undefined;
        }
        const path = resolveAttachmentPath({
          attachmentsDir: serverConfig.attachmentsDir,
          attachment,
        });
        if (!path) {
          return yield* new ProviderAdapterValidationError({
            provider: PROVIDER,
            operation: "OpenCodeAdapter.sendTurn",
            issue: `Could not resolve attachment '${attachment.name}'.`,
          });
        }
        const bytes = yield* fileSystem.readFile(path);
        const dataUrl = `data:${attachment.mimeType};base64,${Buffer.from(bytes).toString("base64")}`;
        return {
          type: "file",
          mime: attachment.mimeType,
          filename: attachment.name,
          url: dataUrl,
          source: {
            path,
          },
        };
      });

    const resolveModelSelection = Effect.fn(function* (input: {
      readonly model: string | undefined;
      readonly providerOptions?: ProviderStartOptions | undefined;
    }) {
      const catalog = yield* mapAdapterError(
        manager.getCatalog({
          ...withProviderOptions(input.providerOptions),
        }),
        "server.getProviderCatalogs",
        "Failed to fetch OpenCode catalog.",
      );
      const requestedModel = asString(input.model);
      const selectedModel =
        requestedModel && catalog.models.some((model) => model.slug === requestedModel)
          ? requestedModel
          : (catalog.defaultModel ?? catalog.models[0]?.slug);
      if (!selectedModel) {
        return yield* new ProviderAdapterValidationError({
          provider: PROVIDER,
          operation: "OpenCodeAdapter.sendTurn",
          issue: "No OpenCode models are configured.",
        });
      }
      const parsed = parseModelSlug(selectedModel);
      if (!parsed) {
        return yield* new ProviderAdapterValidationError({
          provider: PROVIDER,
          operation: "OpenCodeAdapter.sendTurn",
          issue: `Invalid OpenCode model slug '${selectedModel}'.`,
        });
      }
      return {
        selectedModel,
        ...parsed,
        modelCatalogEntry: catalog.models.find((model) => model.slug === selectedModel),
      };
    });

    const emitSessionStarted = (
      context: OpenCodeSessionContext,
      resumeCursor: OpenCodeResumeCursor | undefined,
    ) =>
      Effect.all(
        [
          publish(
            makeEventBase(context, {
              type: "session.started",
              payload: resumeCursor ? { resume: resumeCursor } : {},
              providerRefs: {
                providerThreadId: context.sessionId,
              },
            }),
          ),
          publish(
            makeEventBase(context, {
              type: "thread.started",
              payload: {
                providerThreadId: context.sessionId,
              },
              providerRefs: {
                providerThreadId: context.sessionId,
              },
            }),
          ),
          publish(
            makeEventBase(context, {
              type: "session.state.changed",
              payload: {
                state: "ready",
              },
              providerRefs: {
                providerThreadId: context.sessionId,
              },
            }),
          ),
        ],
        { discard: true },
      );

    const completeActiveTurn = (context: OpenCodeSessionContext, createdAt: string) =>
      Effect.gen(function* () {
        const activeTurn = context.activeTurn;
        if (!activeTurn) {
          return;
        }
        if (!activeTurn.diffEmitted) {
          const diff = activeTurn.userMessageId
            ? yield* manager
                .getDiff({
                  sessionId: context.sessionId,
                  cwd: context.cwd,
                  messageId: activeTurn.userMessageId,
                  ...withProviderOptions(context.providerOptions),
                })
                .pipe(Effect.orElseSucceed(() => []))
            : [];
          if (diff.length > 0) {
            activeTurn.diffEmitted = true;
            yield* publish(
              makeEventBase(context, {
                type: "turn.diff.updated",
                turnId: activeTurn.turnId,
                createdAt,
                payload: {
                  unifiedDiff: flattenOpenCodeDiff(diff),
                },
                raw: {
                  type: "session.diff",
                  properties: {
                    sessionID: context.sessionId,
                    diff,
                  },
                },
                providerRefs: activeTurn.userMessageId
                  ? {
                      providerTurnId: activeTurn.userMessageId,
                    }
                  : undefined,
              }),
            );
          }
        }
        for (const taskId of activeTurn.taskIds) {
          yield* publish(
            makeEventBase(context, {
              type: "task.completed",
              turnId: activeTurn.turnId,
              createdAt,
              payload: {
                taskId: RuntimeTaskId.makeUnsafe(taskId),
                status: activeTurn.errorMessage ? "failed" : "completed",
                ...(activeTurn.errorMessage ? { summary: activeTurn.errorMessage } : {}),
              },
              providerRefs: activeTurn.userMessageId
                ? {
                    providerTurnId: activeTurn.userMessageId,
                  }
                : undefined,
            }),
          );
        }
        yield* publish(
          makeEventBase(context, {
            type: "turn.completed",
            turnId: activeTurn.turnId,
            createdAt,
            payload: {
              state: activeTurn.errorMessage ? "failed" : "completed",
              ...(activeTurn.assistantUsage ? { usage: activeTurn.assistantUsage } : {}),
              ...(activeTurn.totalCostUsd !== undefined
                ? { totalCostUsd: activeTurn.totalCostUsd }
                : {}),
              ...(activeTurn.errorMessage ? { errorMessage: activeTurn.errorMessage } : {}),
            },
            providerRefs: activeTurn.userMessageId
              ? {
                  providerTurnId: activeTurn.userMessageId,
                }
              : undefined,
          }),
        );
        const { activeTurnId: _activeTurnId, ...sessionWithoutActiveTurn } = context.session;
        context.session = {
          ...sessionWithoutActiveTurn,
          status: "ready",
          updatedAt: createdAt,
        };
        context.activeTurn = undefined;
      });

    const handleManagerEvent = (envelope: { receivedAt: string; event: Record<string, unknown> }) =>
      Effect.gen(function* () {
        const normalizedEvent = normalizeOpenCodeEvent(envelope.event);
        const rawEvent = normalizedEvent.rawEvent;
        const event = normalizedEvent.event;
        const eventType = normalizedEvent.type;
        if (!eventType) {
          return;
        }

        if (eventType === "runtime.warning") {
          yield* Effect.forEach(
            sessions.values(),
            (context) =>
              publish(
                makeEventBase(context, {
                  type: "runtime.warning",
                  createdAt: envelope.receivedAt,
                  payload: {
                    message: asString(asRecord(rawEvent.properties)?.message) ?? "OpenCode warning",
                    ...(asRecord(rawEvent.properties)?.detail !== undefined
                      ? { detail: asRecord(rawEvent.properties)?.detail }
                      : {}),
                  },
                  raw: rawEvent,
                }),
              ),
            { discard: true },
          );
          return;
        }

        const properties = normalizedEvent.properties;
        const sessionId = sessionIdFromEvent(eventType, properties);
        if (!sessionId) {
          return;
        }
        const context = [...sessions.values()].find((entry) => entry.sessionId === sessionId);
        if (!context) {
          return;
        }

        switch (eventType) {
          case "session.created":
            yield* publish(
              makeEventBase(context, {
                type: "session.state.changed",
                createdAt: envelope.receivedAt,
                payload: {
                  state: "ready",
                },
                raw: event,
                providerRefs: {
                  providerTurnId: sessionId,
                },
              }),
            );
            return;

          case "session.status": {
            const state = mapOpenCodeSessionStatus(properties?.status);
            context.session = {
              ...context.session,
              status: state === "ready" ? "ready" : "running",
              updatedAt: envelope.receivedAt,
            };
            yield* publish(
              makeEventBase(context, {
                type: "session.state.changed",
                createdAt: envelope.receivedAt,
                payload: {
                  state,
                  ...(state === "waiting" ? { reason: "OpenCode retrying" } : {}),
                  ...(properties?.status ? { detail: properties.status } : {}),
                },
                raw: event,
              }),
            );
            return;
          }

          case "session.idle":
            yield* publish(
              makeEventBase(context, {
                type: "session.state.changed",
                createdAt: envelope.receivedAt,
                payload: {
                  state: "ready",
                },
                raw: event,
              }),
            );
            yield* completeActiveTurn(context, envelope.receivedAt);
            return;

          case "session.error": {
            const errorRecord = asRecord(properties?.error);
            const message =
              asString(errorRecord?.message) ??
              asString(errorRecord?.title) ??
              "OpenCode session error";
            if (context.activeTurn) {
              context.activeTurn.errorMessage = message;
            }
            yield* publish(
              makeEventBase(context, {
                type: "runtime.error",
                createdAt: envelope.receivedAt,
                turnId: context.activeTurn?.turnId,
                payload: {
                  message,
                  class: "provider_error",
                  detail: errorRecord ?? properties?.error,
                },
                raw: event,
              }),
            );
            return;
          }

          case "session.diff": {
            const diff = Array.isArray(properties?.diff)
              ? properties.diff
                  .map((entry) => asRecord(entry))
                  .filter((entry): entry is Record<string, unknown> => entry !== undefined)
                  .map<OpenCodeFileDiffRecord>((entry) => {
                    const status = asString(entry.status);
                    const diff: {
                      file: string;
                      before: string;
                      after: string;
                      additions: number;
                      deletions: number;
                      status?: string;
                    } = {
                      file: asString(entry.file) ?? "",
                      before: typeof entry.before === "string" ? entry.before : "",
                      after: typeof entry.after === "string" ? entry.after : "",
                      additions: asNumber(entry.additions) ?? 0,
                      deletions: asNumber(entry.deletions) ?? 0,
                    };
                    if (status) {
                      diff.status = status;
                    }
                    return diff;
                  })
              : [];
            if (context.activeTurn && diff.length > 0) {
              context.activeTurn.diffEmitted = true;
              yield* publish(
                makeEventBase(context, {
                  type: "turn.diff.updated",
                  turnId: context.activeTurn.turnId,
                  createdAt: envelope.receivedAt,
                  payload: {
                    unifiedDiff: flattenOpenCodeDiff(diff),
                  },
                  raw: event,
                  providerRefs: {
                    providerTurnId: context.activeTurn.userMessageId,
                  },
                }),
              );
            }
            return;
          }

          case "todo.updated": {
            if (!context.activeTurn) {
              return;
            }
            const todos = Array.isArray(properties?.todos)
              ? properties.todos
                  .map((todo) => asRecord(todo))
                  .filter((todo): todo is Record<string, unknown> => todo !== undefined)
                  .map((todo) => ({
                    step: asString(todo.content) ?? "Untitled task",
                    status: mapTodoStatus(todo.status),
                  }))
              : [];
            yield* publish(
              makeEventBase(context, {
                type: "turn.plan.updated",
                turnId: context.activeTurn.turnId,
                createdAt: envelope.receivedAt,
                payload: {
                  plan: todos,
                },
                raw: event,
              }),
            );
            return;
          }

          case "permission.asked": {
            const requestId = asString(properties?.id);
            if (!requestId) {
              return;
            }
            const permission = asString(properties?.permission) ?? "tool";
            const requestType = requestTypeFromPermission(permission);
            const detail = detailFromPermissionRequest(properties);
            context.pendingApprovals.set(requestId, {
              permission,
              requestType,
              ...(detail ? { detail } : {}),
            });
            yield* publish(
              makeEventBase(context, {
                type: "request.opened",
                turnId: context.activeTurn?.turnId,
                requestId,
                createdAt: envelope.receivedAt,
                payload: {
                  requestType,
                  ...(detail ? { detail } : {}),
                  ...(properties ? { args: properties } : {}),
                },
                raw: event,
                providerRefs: {
                  providerTurnId: context.activeTurn?.userMessageId,
                  providerRequestId: requestId,
                },
              }),
            );
            return;
          }

          case "question.asked": {
            const requestId = asString(properties?.id);
            const rawQuestions = Array.isArray(properties?.questions) ? properties.questions : [];
            if (!requestId || rawQuestions.length === 0) {
              return;
            }
            const questions = rawQuestions
              .map((entry, index) => {
                const question = asRecord(entry);
                const header = asString(question?.header);
                const prompt = asString(question?.question);
                const options = Array.isArray(question?.options)
                  ? question.options
                      .map((option) => {
                        const optionRecord = asRecord(option);
                        const label = asString(optionRecord?.label);
                        if (!label) {
                          return null;
                        }
                        return {
                          label,
                          description: asString(optionRecord?.description) ?? "Select this option.",
                        };
                      })
                      .filter((option): option is NonNullable<typeof option> => option !== null)
                  : [];
                if (!header || !prompt || options.length === 0) {
                  return null;
                }
                return {
                  id: `${requestId}:${index}`,
                  header,
                  question: prompt,
                  options,
                  multiSelect: question?.multiple === true,
                };
              })
              .filter((entry): entry is NonNullable<typeof entry> => entry !== null);
            if (questions.length === 0) {
              return;
            }
            context.pendingUserInputs.set(requestId, { questions });
            yield* publish(
              makeEventBase(context, {
                type: "user-input.requested",
                turnId: context.activeTurn?.turnId,
                requestId,
                createdAt: envelope.receivedAt,
                payload: {
                  questions,
                },
                raw: event,
                providerRefs: {
                  providerTurnId: context.activeTurn?.userMessageId,
                  providerRequestId: requestId,
                },
              }),
            );
            return;
          }

          case "message.updated": {
            const info = asRecord(properties?.info);
            if (!info) {
              return;
            }
            const role = asString(info.role);
            const messageId = asString(info.id);
            if (messageId && role) {
              context.messageRoleById.set(messageId, role);
            }
            if (
              role === "user" &&
              messageId &&
              context.activeTurn &&
              !context.activeTurn.userMessageId
            ) {
              context.activeTurn.userMessageId = messageId;
              const journalEntry = context.turnJournal.find(
                (entry) => entry.turnId === context.activeTurn?.turnId,
              );
              if (journalEntry) {
                journalEntry.userMessageId = messageId;
              }
            }
            if (role === "assistant" && messageId && context.activeTurn) {
              const parentId = asString(info.parentID);
              if (
                !context.activeTurn.userMessageId ||
                parentId === context.activeTurn.userMessageId
              ) {
                rememberAssistantMessageId(context, messageId);
                context.activeTurn.assistantUsage =
                  asRecord(info.tokens) ?? context.activeTurn.assistantUsage;
                context.activeTurn.totalCostUsd =
                  asNumber(info.cost) ?? context.activeTurn.totalCostUsd;
                const errorRecord = asRecord(info.error);
                if (errorRecord) {
                  context.activeTurn.errorMessage =
                    asString(errorRecord.message) ??
                    asString(errorRecord.title) ??
                    context.activeTurn.errorMessage;
                }
              }
            }
            return;
          }

          case "message.part.delta": {
            const partId = asString(properties?.partID);
            const messageId = asString(properties?.messageID);
            const delta = asString(properties?.delta);
            const field = asString(properties?.field);
            if (
              !context.activeTurn ||
              !partId ||
              !delta ||
              field !== "text" ||
              !isAssistantMessageForActiveTurn(context, messageId)
            ) {
              return;
            }
            const state = context.partStateById.get(partId);
            const streamKind = state?.kind === "reasoning" ? "reasoning_text" : "assistant_text";
            yield* publish(
              makeEventBase(context, {
                type: "content.delta",
                turnId: context.activeTurn.turnId,
                itemId: state?.itemId,
                createdAt: envelope.receivedAt,
                payload: {
                  streamKind,
                  delta,
                },
                raw: event,
                providerRefs: {
                  providerTurnId: context.activeTurn.userMessageId,
                  ...(partId ? { providerItemId: partId } : {}),
                },
              }),
            );
            if (state) {
              state.emittedTextLength += delta.length;
            }
            return;
          }

          case "message.part.updated": {
            if (!context.activeTurn) {
              return;
            }
            const part = asRecord(properties?.part);
            const partId = asString(part?.id);
            const partType = asString(part?.type);
            const messageId = asString(part?.messageID);
            if (!partId || !partType || !isAssistantMessageForActiveTurn(context, messageId)) {
              return;
            }
            const partState = context.partStateById.get(partId) ?? {
              partId,
              itemId: undefined,
              taskId: undefined,
              kind: undefined,
              emittedTextLength: 0,
              lastToolStatus: undefined,
            };
            partState.kind = partType;
            context.partStateById.set(partId, partState);

            if (!part) {
              return;
            }

            if (partType === "text" || partType === "reasoning") {
              const text = typeof part.text === "string" ? part.text : "";
              if (text.length > partState.emittedTextLength) {
                const delta = text.slice(partState.emittedTextLength);
                partState.emittedTextLength = text.length;
                yield* publish(
                  makeEventBase(context, {
                    type: "content.delta",
                    turnId: context.activeTurn.turnId,
                    itemId: partState.itemId,
                    createdAt: envelope.receivedAt,
                    payload: {
                      streamKind: partType === "reasoning" ? "reasoning_text" : "assistant_text",
                      delta,
                    },
                    raw: rawEvent,
                    providerRefs: {
                      providerTurnId: context.activeTurn.userMessageId,
                      providerItemId: partId,
                    },
                  }),
                );
              }
              return;
            }

            if (partType === "tool") {
              const state = asRecord(part.state);
              const status = asString(state?.status) ?? "pending";
              const toolName = asString(part.tool);
              const itemType = toolItemType(toolName);
              const itemId = partState.itemId ?? `opencode-item:${partId}`;
              partState.itemId = itemId;
              if (!partState.lastToolStatus) {
                yield* publish(
                  makeEventBase(context, {
                    type: "item.started",
                    turnId: context.activeTurn.turnId,
                    itemId,
                    createdAt: envelope.receivedAt,
                    payload: {
                      itemType,
                      title: toolName ?? "Tool call",
                      ...(asString(state?.title) ? { detail: asString(state?.title) } : {}),
                      data: part,
                    },
                    raw: event,
                    providerRefs: {
                      providerTurnId: context.activeTurn.userMessageId,
                      providerItemId: partId,
                    },
                  }),
                );
              } else if (partState.lastToolStatus !== status) {
                yield* publish(
                  makeEventBase(context, {
                    type: "item.updated",
                    turnId: context.activeTurn.turnId,
                    itemId,
                    createdAt: envelope.receivedAt,
                    payload: {
                      itemType,
                      status: status === "error" ? "failed" : "inProgress",
                      title: toolName ?? "Tool call",
                      ...(asString(state?.title) ? { detail: asString(state?.title) } : {}),
                      data: part,
                    },
                    raw: event,
                    providerRefs: {
                      providerTurnId: context.activeTurn.userMessageId,
                      providerItemId: partId,
                    },
                  }),
                );
              }
              partState.lastToolStatus = status;
              if (status === "completed" || status === "error") {
                yield* publish(
                  makeEventBase(context, {
                    type: "item.completed",
                    turnId: context.activeTurn.turnId,
                    itemId,
                    createdAt: envelope.receivedAt,
                    payload: {
                      itemType,
                      status: status === "error" ? "failed" : "completed",
                      title: toolName ?? "Tool call",
                      ...(asString(state?.output) ? { detail: asString(state?.output) } : {}),
                      data: part,
                    },
                    raw: event,
                    providerRefs: {
                      providerTurnId: context.activeTurn.userMessageId,
                      providerItemId: partId,
                    },
                  }),
                );
              }
              return;
            }

            if (partType === "patch" || partType === "file") {
              const itemId = partState.itemId ?? `opencode-item:${partId}`;
              partState.itemId = itemId;
              yield* publish(
                makeEventBase(context, {
                  type: "item.completed",
                  turnId: context.activeTurn.turnId,
                  itemId,
                  createdAt: envelope.receivedAt,
                  payload: {
                    itemType: "file_change",
                    status: "completed",
                    title: partType === "patch" ? "Patch" : "File",
                    ...(partType === "patch" && Array.isArray(part.files)
                      ? {
                          detail: part.files
                            .filter((entry): entry is string => typeof entry === "string")
                            .join(", "),
                        }
                      : {}),
                    data: part,
                  },
                  raw: event,
                  providerRefs: {
                    providerTurnId: context.activeTurn.userMessageId,
                    providerItemId: partId,
                  },
                }),
              );
              return;
            }

            if (partType === "subtask") {
              const taskId = partState.taskId ?? `opencode-task:${partId}`;
              partState.taskId = taskId;
              context.activeTurn.taskIds.add(taskId);
              yield* publish(
                makeEventBase(context, {
                  type: "task.started",
                  turnId: context.activeTurn.turnId,
                  createdAt: envelope.receivedAt,
                  payload: {
                    taskId: RuntimeTaskId.makeUnsafe(taskId),
                    description: asString(part.description),
                    taskType: asString(part.agent),
                  },
                  raw: event,
                  providerRefs: {
                    providerTurnId: context.activeTurn.userMessageId,
                    providerItemId: partId,
                  },
                }),
              );
            }
            return;
          }
        }
      });

    yield* Stream.runForEach(manager.streamEvents, (event) => handleManagerEvent(event)).pipe(
      Effect.forkScoped,
    );

    const getCatalog: OpenCodeAdapterShape["getCatalog"] = (input) =>
      mapAdapterError(
        manager.getCatalog(input),
        "server.getProviderCatalogs",
        "Failed to fetch OpenCode catalog.",
      );

    const startSession: OpenCodeAdapterShape["startSession"] = (input) =>
      Effect.gen(function* () {
        const now = new Date().toISOString();
        const cwd = asString(input.cwd) ?? serverConfig.cwd;
        const providerOptions = input.providerOptions;
        const resumeCursor = readResumeCursor(input.resumeCursor);
        const resumedSession =
          resumeCursor?.sessionId && resumeCursor.cwd
            ? yield* mapAdapterError(
                manager.getSession({
                  sessionId: resumeCursor.sessionId,
                  cwd: resumeCursor.cwd,
                  ...withProviderOptions(providerOptions),
                }),
                "session.get",
                "Failed to resume OpenCode session.",
              )
            : null;
        const sessionRecord =
          resumedSession ??
          (yield* mapAdapterError(
            manager.createSession({
              cwd,
              title: `T3 Code ${input.threadId}`,
              ...withProviderOptions(providerOptions),
              ...(input.runtimeMode === "approval-required"
                ? { permission: makePermissionRuleset() }
                : {}),
            }),
            "session.create",
            "Failed to create OpenCode session.",
          ));
        if (!sessionRecord.id) {
          return yield* new ProviderAdapterRequestError({
            provider: PROVIDER,
            method: "session.create",
            detail: "OpenCode did not return a session id.",
          });
        }
        const sessionCwd = sessionRecord.directory ?? resumeCursor?.cwd ?? cwd;
        yield* manager.registerSession(sessionRecord.id, sessionCwd);
        const context: OpenCodeSessionContext = {
          threadId: input.threadId,
          sessionId: sessionRecord.id,
          cwd: sessionCwd,
          providerOptions,
          session: {
            provider: PROVIDER,
            status: "ready",
            runtimeMode: input.runtimeMode,
            cwd: sessionCwd,
            model: input.model ?? DEFAULT_MODEL_BY_PROVIDER.opencode,
            threadId: input.threadId,
            resumeCursor: {
              sessionId: sessionRecord.id,
              cwd: sessionCwd,
            },
            createdAt: now,
            updatedAt: now,
          },
          pendingApprovals: new Map(),
          pendingUserInputs: new Map(),
          partStateById: new Map(),
          messageRoleById: new Map(),
          activeTurn: undefined,
          turnJournal: (resumeCursor?.turnJournal ?? []).map((entry) => {
            const journalEntry: OpenCodeTurnJournalEntry = {
              turnId: TurnId.makeUnsafe(entry.turnId),
              ...(entry.userMessageId !== undefined ? { userMessageId: entry.userMessageId } : {}),
            };
            if (entry.assistantMessageId) {
              journalEntry.assistantMessageId = entry.assistantMessageId;
            }
            return journalEntry;
          }),
        };
        sessions.set(input.threadId, context);
        yield* emitSessionStarted(context, resumeCursor);
        if (resumeCursor && !resumedSession) {
          yield* publish(
            makeEventBase(context, {
              type: "runtime.warning",
              createdAt: now,
              payload: {
                message: "Saved OpenCode session could not be resumed. A new session was created.",
              },
            }),
          );
        }
        context.session = {
          ...context.session,
          resumeCursor: serializeResumeCursor(context),
        };
        return context.session;
      }).pipe((effect) =>
        mapAdapterError(effect, "session.start", "Failed to start OpenCode session."),
      );

    const sendTurn: OpenCodeAdapterShape["sendTurn"] = (input) =>
      Effect.gen(function* () {
        const context = yield* getContext(input.threadId);
        const now = new Date().toISOString();
        const turnId = TurnId.makeUnsafe(randomUUID());
        const selectedVariant = asString(input.modelOptions?.opencode?.variant);
        const modelSelection = yield* resolveModelSelection({
          model: asString(input.model),
          providerOptions: context.providerOptions,
        });
        const allowedVariant =
          selectedVariant && modelSelection.modelCatalogEntry?.variants?.includes(selectedVariant)
            ? selectedVariant
            : undefined;
        const attachmentParts = yield* Effect.forEach(input.attachments ?? [], (attachment) =>
          readAttachmentAsFilePart(input.threadId, attachment),
        );
        const parts = [
          ...(typeof input.input === "string" && input.input.trim().length > 0
            ? [
                {
                  type: "text",
                  text: input.input,
                },
              ]
            : []),
          ...attachmentParts.filter((part): part is NonNullable<typeof part> => part !== undefined),
        ];
        const activeTurn: OpenCodeTurnState = {
          turnId,
          userMessageId: undefined,
          startedAt: now,
          model: modelSelection.selectedModel,
          ...(allowedVariant ? { variant: allowedVariant } : {}),
          assistantMessageId: undefined,
          assistantUsage: undefined,
          totalCostUsd: undefined,
          errorMessage: undefined,
          diffEmitted: false,
          taskIds: new Set(),
        };
        context.activeTurn = activeTurn;
        context.partStateById.clear();
        context.turnJournal.push({
          turnId,
        });
        context.session = {
          ...context.session,
          status: "running",
          model: modelSelection.selectedModel,
          activeTurnId: turnId,
          updatedAt: now,
          resumeCursor: serializeResumeCursor(context),
        };
        yield* publish(
          makeEventBase(context, {
            type: "session.state.changed",
            createdAt: now,
            turnId,
            payload: {
              state: "running",
            },
          }),
        );
        yield* publish(
          makeEventBase(context, {
            type: "turn.started",
            createdAt: now,
            turnId,
            payload: {
              model: modelSelection.selectedModel,
              ...(allowedVariant ? { effort: allowedVariant } : {}),
            },
          }),
        );
        yield* manager
          .prompt({
            sessionId: context.sessionId,
            cwd: context.cwd,
            ...withProviderOptions(context.providerOptions),
            body: {
              model: {
                providerID: modelSelection.providerId,
                modelID: modelSelection.modelId,
              },
              agent: input.interactionMode === "plan" ? "plan" : "build",
              ...(allowedVariant ? { variant: allowedVariant } : {}),
              parts,
            },
          })
          .pipe(
            Effect.matchEffect({
              onSuccess: () => Effect.void,
              onFailure: (error) =>
                Effect.gen(function* () {
                  if (!context.activeTurn || context.activeTurn.turnId !== turnId) {
                    return;
                  }
                  context.activeTurn.errorMessage = error.message;
                  yield* publish(
                    makeEventBase(context, {
                      type: "runtime.error",
                      createdAt: new Date().toISOString(),
                      turnId,
                      payload: {
                        message: error.message,
                        class: "provider_error",
                      },
                    }),
                  );
                  yield* completeActiveTurn(context, new Date().toISOString());
                }),
            }),
            Effect.forkDetach,
          );
        return {
          threadId: input.threadId,
          turnId,
          resumeCursor: serializeResumeCursor(context),
        };
      }).pipe((effect) => mapAdapterError(effect, "turn.start", "Failed to send OpenCode turn."));

    const interruptTurn: OpenCodeAdapterShape["interruptTurn"] = (threadId) =>
      Effect.gen(function* () {
        const context = yield* getContext(threadId);
        yield* manager.abortSession({
          sessionId: context.sessionId,
          cwd: context.cwd,
          ...withProviderOptions(context.providerOptions),
        });
        if (context.activeTurn) {
          yield* publish(
            makeEventBase(context, {
              type: "turn.aborted",
              turnId: context.activeTurn.turnId,
              payload: {
                reason: "Interrupted by user.",
              },
            }),
          );
          const { activeTurnId: _activeTurnId, ...sessionWithoutActiveTurn } = context.session;
          context.session = {
            ...sessionWithoutActiveTurn,
            status: "ready",
            updatedAt: new Date().toISOString(),
            resumeCursor: serializeResumeCursor(context),
          };
          context.activeTurn = undefined;
        }
      }).pipe((effect) =>
        mapAdapterError(effect, "session.abort", "Failed to interrupt OpenCode turn."),
      );

    const respondToRequest: OpenCodeAdapterShape["respondToRequest"] = (
      threadId,
      requestId,
      decision,
    ) =>
      Effect.gen(function* () {
        const context = yield* getContext(threadId);
        const pending = context.pendingApprovals.get(requestId);
        if (!pending) {
          return yield* new ProviderAdapterValidationError({
            provider: PROVIDER,
            operation: "OpenCodeAdapter.respondToRequest",
            issue: `Unknown pending OpenCode approval request '${requestId}'.`,
          });
        }
        const reply = approvalReplyForDecision(decision);
        yield* manager.replyPermission({
          requestId,
          reply,
          ...withProviderOptions(context.providerOptions),
        });
        context.pendingApprovals.delete(requestId);
        yield* publish(
          makeEventBase(context, {
            type: "request.resolved",
            turnId: context.activeTurn?.turnId,
            requestId,
            payload: {
              requestType: pending.requestType,
              decision,
            },
            providerRefs: {
              providerTurnId: context.activeTurn?.userMessageId,
              providerRequestId: requestId,
            },
          }),
        );
      }).pipe((effect) =>
        mapAdapterError(
          effect,
          "permission.reply",
          "Failed to reply to OpenCode permission request.",
        ),
      );

    const respondToUserInput: OpenCodeAdapterShape["respondToUserInput"] = (
      threadId,
      requestId,
      answers,
    ) =>
      Effect.gen(function* () {
        const context = yield* getContext(threadId);
        const pending = context.pendingUserInputs.get(requestId);
        if (!pending) {
          return yield* new ProviderAdapterValidationError({
            provider: PROVIDER,
            operation: "OpenCodeAdapter.respondToUserInput",
            issue: `Unknown pending OpenCode user-input request '${requestId}'.`,
          });
        }
        const orderedAnswers = pending.questions.map((question) => {
          const rawAnswer = answers[question.id];
          if (Array.isArray(rawAnswer)) {
            return rawAnswer.filter((entry): entry is string => typeof entry === "string");
          }
          if (typeof rawAnswer === "string") {
            return [rawAnswer];
          }
          return [];
        });
        yield* manager.replyQuestion({
          requestId,
          answers: orderedAnswers,
          ...withProviderOptions(context.providerOptions),
        });
        context.pendingUserInputs.delete(requestId);
        yield* publish(
          makeEventBase(context, {
            type: "user-input.resolved",
            turnId: context.activeTurn?.turnId,
            requestId,
            payload: {
              answers,
            },
            providerRefs: {
              providerTurnId: context.activeTurn?.userMessageId,
              providerRequestId: requestId,
            },
          }),
        );
      }).pipe((effect) =>
        mapAdapterError(effect, "question.reply", "Failed to reply to OpenCode question request."),
      );

    const stopSession: OpenCodeAdapterShape["stopSession"] = (threadId) =>
      Effect.gen(function* () {
        const context = yield* getContext(threadId);
        yield* manager.unregisterSession(context.sessionId);
        sessions.delete(threadId);
      });

    const listSessions: OpenCodeAdapterShape["listSessions"] = () =>
      Effect.sync(() => Array.from(sessions.values(), (context) => context.session));

    const hasSession: OpenCodeAdapterShape["hasSession"] = (threadId) =>
      Effect.sync(() => sessions.has(threadId));

    const readThread: OpenCodeAdapterShape["readThread"] = (threadId) =>
      Effect.gen(function* () {
        const context = yield* getContext(threadId);
        const messages = yield* manager.listMessages({
          sessionId: context.sessionId,
          cwd: context.cwd,
          ...withProviderOptions(context.providerOptions),
        });
        const turns = context.turnJournal.map((entry) => {
          const user = entry.userMessageId
            ? messages.find((message) => asString(message.info.id) === entry.userMessageId)
            : undefined;
          const assistant = entry.assistantMessageId
            ? messages.find((message) => asString(message.info.id) === entry.assistantMessageId)
            : messages.find(
                (message) =>
                  asString(message.info.role) === "assistant" &&
                  entry.userMessageId !== undefined &&
                  asString(message.info.parentID) === entry.userMessageId,
              );
          return {
            id: entry.turnId,
            items: [user, assistant].filter(
              (item): item is NonNullable<typeof item> => item != null,
            ),
          };
        });
        return {
          threadId,
          turns,
        };
      }).pipe((effect) =>
        mapAdapterError(effect, "thread.read", "Failed to read OpenCode thread."),
      );

    const rollbackThread: OpenCodeAdapterShape["rollbackThread"] = (threadId, numTurns) =>
      Effect.gen(function* () {
        const context = yield* getContext(threadId);
        if (numTurns <= 0 || context.turnJournal.length === 0) {
          return yield* readThread(threadId);
        }
        const targetIndex = Math.max(context.turnJournal.length - numTurns, 0);
        const targetEntry = context.turnJournal[targetIndex];
        if (!targetEntry || !targetEntry.userMessageId) {
          return yield* readThread(threadId);
        }
        yield* manager.revertSession({
          sessionId: context.sessionId,
          cwd: context.cwd,
          messageId: targetEntry.userMessageId,
          ...withProviderOptions(context.providerOptions),
        });
        context.turnJournal.splice(targetIndex);
        context.session = {
          ...context.session,
          resumeCursor: serializeResumeCursor(context),
        };
        return yield* readThread(threadId);
      }).pipe((effect) =>
        mapAdapterError(effect, "session.revert", "Failed to roll back OpenCode thread."),
      );

    const stopAll: OpenCodeAdapterShape["stopAll"] = () =>
      Effect.gen(function* () {
        for (const context of sessions.values()) {
          yield* manager.unregisterSession(context.sessionId);
        }
        sessions.clear();
        yield* manager.stop();
      });

    return {
      provider: PROVIDER,
      capabilities: {
        sessionModelSwitch: "in-session",
      },
      getCatalog,
      startSession,
      sendTurn,
      interruptTurn,
      respondToRequest,
      respondToUserInput,
      stopSession,
      listSessions,
      hasSession,
      readThread,
      rollbackThread,
      stopAll,
      streamEvents: Stream.fromQueue(runtimeEventQueue),
    } satisfies OpenCodeAdapterShape;
  });

export const OpenCodeAdapterLive = Layer.effect(OpenCodeAdapter, makeOpenCodeAdapter());

export function makeOpenCodeAdapterLive(options?: OpenCodeAdapterLiveOptions) {
  return Layer.effect(OpenCodeAdapter, makeOpenCodeAdapter(options));
}
