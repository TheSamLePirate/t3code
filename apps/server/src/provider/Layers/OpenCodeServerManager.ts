import { randomUUID } from "node:crypto";
import { spawn, type ChildProcessWithoutNullStreams } from "node:child_process";
import { request as httpRequest } from "node:http";
import { createServer } from "node:net";

import type { ProviderStartOptions, ServerProviderCatalog } from "@t3tools/contracts";
import { Effect, Layer, Queue, Stream } from "effect";

import { type EventNdjsonLogger, makeEventNdjsonLogger } from "./EventNdjsonLogger.ts";
import {
  OpenCodeServerManager,
  type OpenCodeFileDiffRecord,
  type OpenCodeServerEventEnvelope,
  type OpenCodeServerManagerShape,
} from "../Services/OpenCodeServerManager.ts";

const OPENCODE_PROVIDER = "opencode" as const;
const DEFAULT_HOST = "127.0.0.1";
const DEFAULT_START_TIMEOUT_MS = 15_000;
const DEFAULT_FETCH_TIMEOUT_MS = 30_000;
const DEFAULT_RECONNECT_DELAY_MS = 1_000;
const MAX_RECONNECT_DELAY_MS = 10_000;

type HttpMethod = "GET" | "POST";

interface OpenCodeProcessState {
  readonly baseUrl: string;
  readonly password: string;
  readonly binaryPath: string;
  readonly child: ChildProcessWithoutNullStreams;
  readonly sseAbortController: AbortController;
  readonly sseReadyPromise: Promise<void>;
  readonly resolveSseReady: () => void;
  sseStarted: boolean;
  sseConnected: boolean;
  reconnectDelayMs: number;
  stopped: boolean;
}

interface OpenCodeConfigProvidersResponse {
  readonly providers?: ReadonlyArray<Record<string, unknown>>;
  readonly default?: Record<string, unknown>;
}

interface OpenCodeGlobalConfigResponse {
  readonly model?: string;
}

export interface OpenCodeServerManagerLiveOptions {
  readonly nativeEventLogPath?: string;
  readonly nativeEventLogger?: EventNdjsonLogger;
}

function resolveOpenCodeBinaryPath(providerOptions?: ProviderStartOptions): string {
  const configured = providerOptions?.opencode?.binaryPath?.trim();
  return configured && configured.length > 0 ? configured : "opencode";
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

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function allocatePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const server = createServer();
    server.unref();
    server.once("error", reject);
    server.listen(0, DEFAULT_HOST, () => {
      const address = server.address();
      if (!address || typeof address === "string") {
        server.close(() => reject(new Error("Failed to allocate an OpenCode server port.")));
        return;
      }
      server.close((error) => {
        if (error) {
          reject(error);
          return;
        }
        resolve(address.port);
      });
    });
  });
}

function buildBasicAuthHeader(password: string): string {
  return `Basic ${Buffer.from(`opencode:${password}`, "utf8").toString("base64")}`;
}

function createHeaders(password: string, extra?: Record<string, string>): Headers {
  const headers = new Headers(extra);
  headers.set("authorization", buildBasicAuthHeader(password));
  return headers;
}

function appendDirectoryQuery(url: URL, directory: string | undefined): void {
  const trimmed = directory?.trim();
  if (trimmed) {
    url.searchParams.set("directory", trimmed);
  }
}

function toError(cause: unknown, fallback: string): Error {
  return cause instanceof Error ? cause : new Error(fallback);
}

function makeRequestError(method: HttpMethod, path: string, detail: string): Error {
  return new Error(`OpenCode ${method} ${path} failed: ${detail}`);
}

function makeRuntimeWarning(message: string, detail?: unknown): Record<string, unknown> {
  return {
    type: "runtime.warning",
    properties: {
      message,
      ...(detail !== undefined ? { detail } : {}),
    },
  };
}

function withProviderOptions(providerOptions: ProviderStartOptions | undefined): {
  readonly providerOptions?: ProviderStartOptions;
} {
  return providerOptions ? { providerOptions } : {};
}

function providerOptionsForBinary(binaryPath: string): ProviderStartOptions {
  return {
    opencode: {
      binaryPath,
    },
  };
}

function toSessionRecord(
  session: Record<string, unknown> | null | undefined,
  fallbackId?: string,
): {
  readonly id: string;
  readonly raw: Record<string, unknown>;
  readonly directory?: string;
  readonly title?: string;
} {
  const raw = session ?? {};
  const directory = asString(raw.directory);
  const title = asString(raw.title);
  return {
    id: asString(raw.id) ?? fallbackId ?? "",
    ...(directory ? { directory } : {}),
    ...(title ? { title } : {}),
    raw,
  };
}

function fileDiffToUnifiedDiff(diff: OpenCodeFileDiffRecord): string {
  const beforeLines = diff.before.length > 0 ? diff.before.split("\n") : [];
  const afterLines = diff.after.length > 0 ? diff.after.split("\n") : [];
  const beforePath = diff.status === "added" ? "/dev/null" : `a/${diff.file}`;
  const afterPath = diff.status === "deleted" ? "/dev/null" : `b/${diff.file}`;
  const hunkHeader = `@@ -1,${beforeLines.length} +1,${afterLines.length} @@`;
  const removed = beforeLines.map((line) => `-${line}`);
  const added = afterLines.map((line) => `+${line}`);
  return [
    `diff --git a/${diff.file} b/${diff.file}`,
    `--- ${beforePath}`,
    `+++ ${afterPath}`,
    hunkHeader,
    ...removed,
    ...added,
  ].join("\n");
}

function flattenOpenCodeDiff(diff: ReadonlyArray<OpenCodeFileDiffRecord>): string {
  return diff.map(fileDiffToUnifiedDiff).join("\n");
}

const makeOpenCodeServerManager = (options?: OpenCodeServerManagerLiveOptions) =>
  Effect.gen(function* () {
    const nativeEventLogger =
      options?.nativeEventLogger ??
      (options?.nativeEventLogPath !== undefined
        ? yield* makeEventNdjsonLogger(options.nativeEventLogPath, { stream: "native" })
        : undefined);
    const eventQueue = yield* Queue.unbounded<OpenCodeServerEventEnvelope>();

    let processState: OpenCodeProcessState | null = null;
    const registeredSessions = new Map<string, string>();

    const writeNativeLog = (payload: unknown) =>
      nativeEventLogger ? nativeEventLogger.write(payload, null) : Effect.void;

    const emitEvent = (event: Record<string, unknown>) =>
      Queue.offer(eventQueue, {
        receivedAt: new Date().toISOString(),
        event,
      }).pipe(Effect.asVoid);

    const runBackground = (effect: Effect.Effect<void>) => {
      void Effect.runPromise(effect.pipe(Effect.orElseSucceed(() => undefined)));
    };

    const handleSseReconnect = (state: OpenCodeProcessState) => {
      if (state.stopped || processState !== state) {
        return;
      }
      state.sseConnected = false;
      const delayMs = state.reconnectDelayMs;
      state.reconnectDelayMs = Math.min(delayMs * 2, MAX_RECONNECT_DELAY_MS);
      runBackground(
        writeNativeLog({
          source: "opencode.process.lifecycle",
          phase: "sse.reconnect.scheduled",
          delayMs,
        }),
      );
      setTimeout(() => {
        if (processState === state && !state.stopped) {
          runSseLoop(state);
        }
      }, delayMs);
    };

    const fetchJson = <T>(input: {
      readonly providerOptions?: ProviderStartOptions;
      readonly method: HttpMethod;
      readonly path: string;
      readonly directory?: string;
      readonly body?: unknown;
      readonly query?: Record<string, string | undefined>;
      readonly expectNoContent?: boolean;
      readonly allowNotFound?: boolean;
    }) =>
      Effect.tryPromise(async () => {
        const state = await Effect.runPromise(ensureReadyInternal(input.providerOptions));
        const url = new URL(input.path, state.baseUrl);
        appendDirectoryQuery(url, input.directory);
        for (const [key, value] of Object.entries(input.query ?? {})) {
          if (value !== undefined) {
            url.searchParams.set(key, value);
          }
        }
        const bodyText = input.body === undefined ? undefined : JSON.stringify(input.body);
        await Effect.runPromise(
          writeNativeLog({
            source: "opencode.http.request",
            method: input.method,
            path: input.path,
            url: url.toString(),
            ...(input.directory ? { directory: input.directory } : {}),
            ...(input.body !== undefined ? { body: input.body } : {}),
          }),
        );
        const controller = new AbortController();
        const timeout = setTimeout(() => controller.abort(), DEFAULT_FETCH_TIMEOUT_MS);
        try {
          const response = await fetch(url, {
            method: input.method,
            headers: createHeaders(state.password, {
              Accept: "application/json",
              ...(bodyText ? { "Content-Type": "application/json" } : {}),
            }),
            body: bodyText,
            signal: controller.signal,
          });
          const responseText = await response.text();
          await Effect.runPromise(
            writeNativeLog({
              source: "opencode.http.response",
              method: input.method,
              path: input.path,
              status: response.status,
              ...(responseText ? { body: responseText } : {}),
            }),
          );
          if (input.allowNotFound && response.status === 404) {
            return null as T | null;
          }
          if (!response.ok) {
            throw makeRequestError(
              input.method,
              input.path,
              responseText || `HTTP ${response.status}`,
            );
          }
          if (input.expectNoContent || response.status === 204 || responseText.length === 0) {
            return undefined as T;
          }
          return JSON.parse(responseText) as T;
        } finally {
          clearTimeout(timeout);
        }
      }).pipe(
        Effect.mapError((cause) =>
          toError(cause, `OpenCode ${input.method} ${input.path} request failed.`),
        ),
      );

    const syncSessionStatuses = (state: OpenCodeProcessState) =>
      fetchJson<Record<string, unknown>>({
        method: "GET",
        path: "/session/status",
        providerOptions: providerOptionsForBinary(state.binaryPath),
      }).pipe(
        Effect.flatMap((statuses) =>
          Effect.forEach(
            registeredSessions.keys(),
            (sessionId) => {
              const rawStatus = statuses?.[sessionId];
              if (!rawStatus) {
                return Effect.void;
              }
              return emitEvent({
                type: "session.status",
                properties: {
                  sessionID: sessionId,
                  status: rawStatus,
                },
              });
            },
            { discard: true },
          ),
        ),
        Effect.tap(() =>
          writeNativeLog({
            source: "opencode.process.lifecycle",
            phase: "sse.reconnect.resynced",
            registeredSessions: registeredSessions.size,
          }),
        ),
        Effect.matchEffect({
          onFailure: (error) =>
            emitEvent(
              makeRuntimeWarning("OpenCode event stream reconnected without session resync.", {
                error: error.message,
              }),
            ),
          onSuccess: () => Effect.void,
        }),
      );

    const runSseLoop = (state: OpenCodeProcessState) => {
      const pump = async () => {
        try {
          const response = await fetch(new URL("/global/event", state.baseUrl), {
            method: "GET",
            headers: createHeaders(state.password, { Accept: "text/event-stream" }),
            signal: state.sseAbortController.signal,
          });
          if (!response.ok || !response.body) {
            throw makeRequestError("GET", "/global/event", `HTTP ${response.status}`);
          }

          state.reconnectDelayMs = DEFAULT_RECONNECT_DELAY_MS;
          state.sseConnected = true;
          state.resolveSseReady();
          await Effect.runPromise(
            writeNativeLog({
              source: "opencode.process.lifecycle",
              phase: "sse.connected",
            }),
          );
          await Effect.runPromise(syncSessionStatuses(state));

          const reader = response.body.getReader();
          const decoder = new TextDecoder();
          let buffer = "";
          let eventData: string[] = [];

          while (!state.stopped) {
            const { done, value } = await reader.read();
            if (done) {
              break;
            }
            buffer += decoder.decode(value, { stream: true });
            while (true) {
              const newlineIndex = buffer.indexOf("\n");
              if (newlineIndex === -1) {
                break;
              }
              const rawLine = buffer.slice(0, newlineIndex);
              buffer = buffer.slice(newlineIndex + 1);
              const line = rawLine.endsWith("\r") ? rawLine.slice(0, -1) : rawLine;
              if (line.length === 0) {
                if (eventData.length > 0) {
                  const data = eventData.join("\n");
                  eventData = [];
                  try {
                    const parsed = JSON.parse(data) as Record<string, unknown>;
                    await Effect.runPromise(
                      writeNativeLog({
                        source: "opencode.http.event",
                        payload: parsed,
                      }),
                    );
                    await Effect.runPromise(emitEvent(parsed));
                  } catch (error) {
                    await Effect.runPromise(
                      emitEvent(
                        makeRuntimeWarning("OpenCode emitted an invalid SSE payload.", {
                          error: toError(error, "Failed to parse OpenCode SSE payload").message,
                          payload: data,
                        }),
                      ),
                    );
                  }
                }
                continue;
              }
              if (line.startsWith(":")) {
                continue;
              }
              if (line.startsWith("data:")) {
                eventData.push(line.slice(5).trimStart());
              }
            }
          }
        } catch (error) {
          if (state.sseAbortController.signal.aborted || state.stopped || processState !== state) {
            return;
          }
          await Effect.runPromise(
            emitEvent(
              makeRuntimeWarning("OpenCode event stream disconnected.", {
                error: toError(error, "OpenCode SSE stream failed").message,
              }),
            ),
          );
        } finally {
          if (!state.stopped && processState === state) {
            handleSseReconnect(state);
          }
        }
      };

      void pump();
    };

    const stopProcess = (state: OpenCodeProcessState) =>
      Effect.tryPromise(async () => {
        state.stopped = true;
        state.sseAbortController.abort();
        if (!state.child.killed) {
          state.child.kill("SIGTERM");
          await Promise.race([
            new Promise<void>((resolve) => state.child.once("exit", () => resolve())),
            sleep(3_000).then(() => {
              if (!state.child.killed) {
                state.child.kill("SIGKILL");
              }
            }),
          ]);
        }
      }).pipe(
        Effect.mapError((cause) => toError(cause, "Failed to stop OpenCode server process.")),
        Effect.tap(() =>
          writeNativeLog({
            source: "opencode.process.lifecycle",
            phase: "stopped",
            binaryPath: state.binaryPath,
          }),
        ),
        Effect.orElseSucceed(() => undefined),
      );

    const ensureReadyInternal = (providerOptions?: ProviderStartOptions) =>
      Effect.tryPromise(async () => {
        const binaryPath = resolveOpenCodeBinaryPath(providerOptions);
        if (
          processState &&
          !processState.stopped &&
          processState.binaryPath === binaryPath &&
          processState.child.exitCode === null &&
          !processState.child.killed
        ) {
          return processState;
        }

        if (processState) {
          await Effect.runPromise(stopProcess(processState));
          processState = null;
        }

        const password = randomUUID();
        const port = await allocatePort();
        const baseUrl = `http://${DEFAULT_HOST}:${port}`;
        let resolveSseReady: () => void = () => undefined;
        const child = spawn(
          binaryPath,
          ["serve", "--hostname", DEFAULT_HOST, "--port", String(port)],
          {
            env: {
              ...process.env,
              OPENCODE_SERVER_PASSWORD: password,
            },
            stdio: "pipe",
          },
        );
        const state: OpenCodeProcessState = {
          baseUrl,
          password,
          binaryPath,
          child,
          sseAbortController: new AbortController(),
          sseReadyPromise: new Promise<void>((resolve) => {
            resolveSseReady = resolve;
          }),
          resolveSseReady,
          sseStarted: false,
          sseConnected: false,
          reconnectDelayMs: DEFAULT_RECONNECT_DELAY_MS,
          stopped: false,
        };
        processState = state;
        let startupError: Error | null = null;

        const attachLogStream = (stream: NodeJS.ReadableStream, channel: "stdout" | "stderr") => {
          let pending = "";
          stream.on("data", (chunk) => {
            pending += chunk.toString();
            while (true) {
              const lineBreak = pending.indexOf("\n");
              if (lineBreak === -1) {
                break;
              }
              const line = pending.slice(0, lineBreak).replace(/\r$/, "");
              pending = pending.slice(lineBreak + 1);
              runBackground(
                writeNativeLog({
                  source: "opencode.process.lifecycle",
                  phase: "stdio",
                  channel,
                  line,
                }),
              );
            }
          });
        };

        attachLogStream(child.stdout, "stdout");
        attachLogStream(child.stderr, "stderr");
        child.once("error", (error) => {
          startupError = error instanceof Error ? error : new Error(String(error));
          runBackground(
            writeNativeLog({
              source: "opencode.process.lifecycle",
              phase: "error",
              error: startupError.message,
            }),
          );
        });
        child.once("exit", (code, signal) => {
          const wasActive = processState === state;
          state.stopped = true;
          if (wasActive) {
            processState = null;
          }
          runBackground(
            emitEvent(
              makeRuntimeWarning("OpenCode server process exited.", {
                code,
                signal,
              }),
            ),
          );
          runBackground(
            writeNativeLog({
              source: "opencode.process.lifecycle",
              phase: "exit",
              code,
              signal,
            }),
          );
        });

        const deadline = Date.now() + DEFAULT_START_TIMEOUT_MS;
        while (Date.now() < deadline) {
          if (startupError) {
            throw startupError;
          }
          if (state.child.exitCode !== null) {
            throw new Error(`OpenCode process exited early with code ${state.child.exitCode}.`);
          }
          try {
            const response = await fetch(new URL("/config/providers", baseUrl), {
              method: "GET",
              headers: createHeaders(password, { Accept: "application/json" }),
            });
            await response.text().catch(() => "");
            if (response.ok) {
              await Effect.runPromise(
                writeNativeLog({
                  source: "opencode.process.lifecycle",
                  phase: "ready",
                  baseUrl,
                  binaryPath,
                }),
              );
              return state;
            }
          } catch {
            // Continue polling until timeout.
          }
          await sleep(150);
        }

        throw new Error("Timed out while waiting for OpenCode server to become ready.");
      }).pipe(Effect.mapError((cause) => toError(cause, "Failed to start OpenCode server.")));

    const getCatalog: OpenCodeServerManagerShape["getCatalog"] = (input) =>
      Effect.gen(function* () {
        yield* ensureReadyInternal(input?.providerOptions);
        const [providersResponse, globalConfig] = yield* Effect.all([
          fetchJson<OpenCodeConfigProvidersResponse>({
            method: "GET",
            path: "/config/providers",
            ...withProviderOptions(input?.providerOptions),
          }),
          fetchJson<OpenCodeGlobalConfigResponse>({
            method: "GET",
            path: "/global/config",
            ...withProviderOptions(input?.providerOptions),
          }).pipe(Effect.orElseSucceed(() => ({}))),
        ]);

        const providersConfig = providersResponse ?? {};
        const globalConfigRecord = asRecord(globalConfig) ?? {};
        const models = (providersConfig.providers ?? []).flatMap((providerEntry) => {
          const providerId = asString(providerEntry.id);
          const providerName = asString(providerEntry.name) ?? providerId;
          const modelsRecord = asRecord(providerEntry.models);
          if (!providerId || !modelsRecord) {
            return [];
          }
          return Object.values(modelsRecord)
            .map((rawModel) => {
              const modelRecord = asRecord(rawModel);
              if (!modelRecord) {
                return null;
              }
              const modelId = asString(modelRecord.id);
              const modelName = asString(modelRecord.name) ?? modelId;
              if (!modelId || !modelName) {
                return null;
              }
              const variantsRecord = asRecord(modelRecord.variants);
              const variants = variantsRecord ? Object.keys(variantsRecord) : [];
              const model: {
                slug: string;
                name: string;
                variants?: string[];
              } = {
                slug: `${providerId}/${modelId}`,
                name: providerName ? `${providerName} / ${modelName}` : modelName,
              };
              if (variants.length > 0) {
                model.variants = variants;
              }
              return model;
            })
            .filter((entry): entry is NonNullable<typeof entry> => entry !== null);
        });

        const configuredDefaultModel = asString(globalConfigRecord.model);
        const defaultMap = asRecord(providersConfig.default);
        const providerDefaultSlug =
          defaultMap === undefined
            ? undefined
            : Object.entries(defaultMap)
                .map(([providerId, modelId]) =>
                  typeof modelId === "string" ? `${providerId}/${modelId}` : undefined,
                )
                .find((slug): slug is string => typeof slug === "string");
        const resolvedDefaultModel = [configuredDefaultModel, providerDefaultSlug].find((slug) =>
          models.some((model) => model.slug === slug),
        );

        const catalog: ServerProviderCatalog = {
          provider: OPENCODE_PROVIDER,
          ...(resolvedDefaultModel ? { defaultModel: resolvedDefaultModel } : {}),
          models,
          ...(models.length === 0
            ? {
                message:
                  "OpenCode is installed but no configured models were discovered. Configure providers inside OpenCode first.",
              }
            : {}),
        };
        return catalog;
      });

    const createSession: OpenCodeServerManagerShape["createSession"] = (input) =>
      fetchJson<Record<string, unknown>>({
        method: "POST",
        path: "/session",
        directory: input.cwd,
        ...withProviderOptions(input.providerOptions),
        body: {
          ...(input.title ? { title: input.title } : {}),
          ...(input.permission ? { permission: input.permission } : {}),
        },
      }).pipe(Effect.map((session) => toSessionRecord(session)));

    const getSession: OpenCodeServerManagerShape["getSession"] = (input) =>
      fetchJson<Record<string, unknown>>({
        method: "GET",
        path: `/session/${input.sessionId}`,
        directory: input.cwd,
        ...withProviderOptions(input.providerOptions),
        allowNotFound: true,
      }).pipe(
        Effect.map((session) => (session ? toSessionRecord(session, input.sessionId) : null)),
      );

    const prompt: OpenCodeServerManagerShape["prompt"] = (input) =>
      Effect.tryPromise(async () => {
        const state = await Effect.runPromise(ensureReadyInternal(input.providerOptions));
        const path = `/session/${input.sessionId}/message`;
        const url = new URL(path, state.baseUrl);
        appendDirectoryQuery(url, input.cwd);
        const bodyText = JSON.stringify(input.body);
        await Effect.runPromise(
          writeNativeLog({
            source: "opencode.http.request",
            method: "POST",
            path,
            url: url.toString(),
            directory: input.cwd,
            body: input.body,
          }),
        );

        await new Promise<void>((resolve, reject) => {
          const request = httpRequest(
            url,
            {
              method: "POST",
              headers: {
                authorization: buildBasicAuthHeader(state.password),
                "content-type": "application/json",
                "content-length": Buffer.byteLength(bodyText),
              },
            },
            (response) => {
              void Effect.runPromise(
                writeNativeLog({
                  source: "opencode.http.response",
                  method: "POST",
                  path,
                  status: response.statusCode ?? 0,
                  phase: "accepted",
                }),
              );
              if ((response.statusCode ?? 500) >= 400) {
                let responseText = "";
                response.setEncoding("utf8");
                response.on("data", (chunk) => {
                  responseText += chunk;
                });
                response.once("end", () => {
                  reject(
                    makeRequestError(
                      "POST",
                      path,
                      responseText || `HTTP ${response.statusCode ?? 500}`,
                    ),
                  );
                });
                return;
              }
              response.destroy();
              resolve();
            },
          );

          const timeout = setTimeout(() => {
            request.destroy(new Error("OpenCode POST /message timed out before response."));
          }, DEFAULT_FETCH_TIMEOUT_MS);

          request.once("error", (error) => {
            clearTimeout(timeout);
            reject(error);
          });
          request.once("close", () => {
            clearTimeout(timeout);
          });
          request.write(bodyText);
          request.end();
        });
      }).pipe(Effect.mapError((cause) => toError(cause, "OpenCode POST /message request failed.")));

    const abortSession: OpenCodeServerManagerShape["abortSession"] = (input) =>
      fetchJson<void>({
        method: "POST",
        path: `/session/${input.sessionId}/abort`,
        directory: input.cwd,
        ...withProviderOptions(input.providerOptions),
        expectNoContent: true,
      }).pipe(Effect.asVoid);

    const revertSession: OpenCodeServerManagerShape["revertSession"] = (input) =>
      fetchJson<Record<string, unknown>>({
        method: "POST",
        path: `/session/${input.sessionId}/revert`,
        directory: input.cwd,
        ...withProviderOptions(input.providerOptions),
        body: {
          messageID: input.messageId,
          ...(input.partId ? { partID: input.partId } : {}),
        },
      }).pipe(Effect.map((session) => toSessionRecord(session, input.sessionId)));

    const getDiff: OpenCodeServerManagerShape["getDiff"] = (input) =>
      fetchJson<ReadonlyArray<Record<string, unknown>>>({
        method: "GET",
        path: `/session/${input.sessionId}/diff`,
        directory: input.cwd,
        ...withProviderOptions(input.providerOptions),
        query: {
          messageID: input.messageId,
        },
      }).pipe(
        Effect.map((response) =>
          (response ?? []).map((entry) => {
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
              additions:
                typeof entry.additions === "number" && Number.isFinite(entry.additions)
                  ? entry.additions
                  : 0,
              deletions:
                typeof entry.deletions === "number" && Number.isFinite(entry.deletions)
                  ? entry.deletions
                  : 0,
            };
            if (status) {
              diff.status = status;
            }
            return diff;
          }),
        ),
      );

    const listMessages: OpenCodeServerManagerShape["listMessages"] = (input) =>
      fetchJson<ReadonlyArray<Record<string, unknown>>>({
        method: "GET",
        path: `/session/${input.sessionId}/message`,
        directory: input.cwd,
        ...withProviderOptions(input.providerOptions),
      }).pipe(
        Effect.map((messages) =>
          (messages ?? []).map((entry) => ({
            info: asRecord(entry.info) ?? {},
            parts: Array.isArray(entry.parts)
              ? entry.parts
                  .map((part) => asRecord(part))
                  .filter((part): part is Record<string, unknown> => part !== undefined)
              : [],
          })),
        ),
      );

    const replyPermission: OpenCodeServerManagerShape["replyPermission"] = (input) =>
      fetchJson<void>({
        method: "POST",
        path: `/permission/${input.requestId}/reply`,
        ...withProviderOptions(input.providerOptions),
        body: {
          reply: input.reply,
          ...(input.message ? { message: input.message } : {}),
        },
        expectNoContent: true,
      }).pipe(Effect.asVoid);

    const replyQuestion: OpenCodeServerManagerShape["replyQuestion"] = (input) =>
      fetchJson<void>({
        method: "POST",
        path: `/question/${input.requestId}/reply`,
        ...withProviderOptions(input.providerOptions),
        body: {
          answers: input.answers,
        },
        expectNoContent: true,
      }).pipe(Effect.asVoid);

    const rejectQuestion: OpenCodeServerManagerShape["rejectQuestion"] = (input) =>
      fetchJson<void>({
        method: "POST",
        path: `/question/${input.requestId}/reject`,
        ...withProviderOptions(input.providerOptions),
        expectNoContent: true,
      }).pipe(Effect.asVoid);

    const stop: OpenCodeServerManagerShape["stop"] = () =>
      Effect.sync(() => {
        const current = processState;
        processState = null;
        registeredSessions.clear();
        return current;
      }).pipe(
        Effect.flatMap((current) => (current ? stopProcess(current) : Effect.void)),
        Effect.orElseSucceed(() => undefined),
      );

    yield* Effect.addFinalizer(() => stop());

    return {
      ensureReady: (input) => ensureReadyInternal(input?.providerOptions).pipe(Effect.asVoid),
      registerSession: (sessionId, cwd) =>
        Effect.sync(() => {
          registeredSessions.set(sessionId, cwd);
          if (processState && !processState.stopped && !processState.sseStarted) {
            processState.sseStarted = true;
            runSseLoop(processState);
          }
          return processState;
        }).pipe(
          Effect.flatMap((state) =>
            state && !state.sseConnected
              ? Effect.tryPromise(async () => {
                  await Promise.race([
                    state.sseReadyPromise,
                    sleep(DEFAULT_FETCH_TIMEOUT_MS).then(() => {
                      throw new Error("Timed out while waiting for OpenCode event stream.");
                    }),
                  ]);
                }).pipe(
                  Effect.mapError((cause) =>
                    toError(cause, "Failed to connect to the OpenCode event stream."),
                  ),
                )
              : Effect.void,
          ),
          Effect.orDie,
        ),
      unregisterSession: (sessionId) =>
        Effect.sync(() => {
          registeredSessions.delete(sessionId);
        }),
      getCatalog,
      createSession,
      getSession,
      prompt,
      abortSession,
      revertSession,
      getDiff,
      listMessages,
      replyPermission,
      replyQuestion,
      rejectQuestion,
      stop,
      streamEvents: Stream.fromQueue(eventQueue),
    } satisfies OpenCodeServerManagerShape;
  });

export const OpenCodeServerManagerLive = Layer.effect(
  OpenCodeServerManager,
  makeOpenCodeServerManager(),
);

export function makeOpenCodeServerManagerLive(options?: OpenCodeServerManagerLiveOptions) {
  return Layer.effect(OpenCodeServerManager, makeOpenCodeServerManager(options));
}

export { flattenOpenCodeDiff };
