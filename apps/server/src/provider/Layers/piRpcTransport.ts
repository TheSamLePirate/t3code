/**
 * PiRpcTransport — I/O boundary for talking to a `pi --mode rpc` subprocess.
 *
 * The transport owns the child process, its stdin/stdout/stderr plumbing, and
 * the correlation map between request ids and pending responses. It exposes a
 * small Effect-friendly interface that the adapter composes against, and it
 * has a factory pattern so tests can inject a fake implementation without
 * spawning any real process.
 *
 * @module piRpcTransport
 */
import * as nodeChildProcess from "node:child_process";

import type { ThreadId } from "@t3tools/contracts";
import { Deferred, Effect } from "effect";

import {
  ProviderAdapterProcessError,
  ProviderAdapterRequestError,
  type ProviderAdapterError,
} from "../Errors.ts";
import { asString } from "../unknownGuards.ts";
import { isFatalPiStderr } from "./piCodingAgentEventMapping.ts";

/**
 * Response-correlation surface shared between the transport and the event
 * mapper. The transport owns the request id → pending promise map; the event
 * mapper calls `resolveResponse` / `rejectResponse` when pi emits a response
 * event for the corresponding request id. Both methods are no-ops when the
 * id has no matching pending request (late or duplicate deliveries).
 */
export interface PiResponseResolver {
  readonly resolveResponse: (id: string, data: unknown) => void;
  readonly rejectResponse: (id: string, error: unknown) => void;
}

export interface PiRpcTransport extends PiResponseResolver {
  /**
   * Send a request (with a synthesised `id`) and wait for pi's correlated
   * response. Used for `get_state`, `get_session_stats`, `get_messages`, etc.
   */
  readonly request: (
    command: Record<string, unknown>,
  ) => Effect.Effect<unknown, ProviderAdapterError>;

  /** Fire-and-forget: write a single JSON line to stdin. */
  readonly send: (command: Record<string, unknown>) => Effect.Effect<void, ProviderAdapterError>;

  /** Kill the underlying resource (if any) and reject pending requests. */
  readonly close: () => Effect.Effect<void>;

  /** True once close() has completed or the underlying process has exited. */
  readonly isClosed: () => boolean;
}

export interface PiRpcTransportSpawnInput {
  readonly threadId: ThreadId;
  readonly binaryPath: string;
  readonly cwd: string;
  readonly sessionDir: string;
  /** Receives each parsed JSON event line from pi's stdout. */
  readonly onEvent: (line: string) => void;
  /** Receives stderr chunks (raw utf-8). */
  readonly onStderr: (chunk: string) => void;
  /** Fires once when the pi process exits. */
  readonly onExit: (code: number | null) => void;
}

/**
 * Factory that returns a live transport once pi has spawned and passed its
 * startup stability check. Fails with `ProviderAdapterProcessError` if the
 * process can't start, exits immediately, or prints a fatal stderr message
 * within the startup window.
 */
export type PiRpcTransportFactory = (
  input: PiRpcTransportSpawnInput,
) => Effect.Effect<PiRpcTransport, ProviderAdapterProcessError>;

// ── Live implementation ─────────────────────────────────────────────────

const STARTUP_STABILITY_MS = 800;

/** Default factory: spawns `pi --mode rpc --session-dir <dir>` via node:child_process. */
export const defaultPiRpcTransportFactory: PiRpcTransportFactory = (input) =>
  Effect.gen(function* () {
    const proc = nodeChildProcess.spawn(
      input.binaryPath,
      ["--mode", "rpc", "--session-dir", input.sessionDir],
      {
        cwd: input.cwd,
        env: { ...process.env },
        stdio: ["pipe", "pipe", "pipe"],
      },
    );

    // Robust startup error detection: wait for EITHER spawn error, early exit,
    // fatal stderr, or a stability window (no error within 800ms) → success.
    const startupDeferred = yield* Deferred.make<void, ProviderAdapterProcessError>();
    let startupSettled = false;

    proc.once("error", (err) => {
      if (startupSettled) return;
      startupSettled = true;
      Effect.runFork(
        Deferred.fail(
          startupDeferred,
          new ProviderAdapterProcessError({
            provider: "piCodingAgent",
            threadId: input.threadId,
            detail: `Failed to spawn pi: ${err.message}`,
            cause: err,
          }),
        ),
      );
    });

    proc.once("exit", (code) => {
      if (startupSettled) return;
      startupSettled = true;
      Effect.runFork(
        Deferred.fail(
          startupDeferred,
          new ProviderAdapterProcessError({
            provider: "piCodingAgent",
            threadId: input.threadId,
            detail: `pi exited immediately with code ${code ?? "unknown"}`,
          }),
        ),
      );
    });

    // Single phased stderr listener (startup + session). Startup fatal → fail
    // the deferred; later chunks flow to the owner via onStderr.
    proc.stderr?.on("data", (chunk: Buffer) => {
      const s = chunk.toString("utf-8");
      input.onStderr(s);
      if (!startupSettled && isFatalPiStderr(s)) {
        startupSettled = true;
        Effect.runFork(
          Deferred.fail(
            startupDeferred,
            new ProviderAdapterProcessError({
              provider: "piCodingAgent",
              threadId: input.threadId,
              detail: `pi startup failed: ${s.trim()}`,
            }),
          ),
        );
      }
    });

    // Stability timer — if nothing bad happens within the window, succeed.
    const stabilityTimer = setTimeout(() => {
      if (!startupSettled) {
        startupSettled = true;
        Effect.runFork(Deferred.succeed(startupDeferred, undefined));
      }
    }, STARTUP_STABILITY_MS);

    yield* Deferred.await(startupDeferred).pipe(
      Effect.onError(() =>
        Effect.sync(() => {
          clearTimeout(stabilityTimer);
          try {
            proc.kill("SIGTERM");
          } catch {
            // already dead
          }
        }),
      ),
    );
    clearTimeout(stabilityTimer);

    // Now wire the ongoing stdout / exit handlers.
    const pendingRequests = new Map<
      string,
      { resolve: (value: unknown) => void; reject: (reason: unknown) => void }
    >();
    let closed = false;
    let requestCounter = 0;

    if (proc.stdout) {
      let buffer = "";
      proc.stdout.on("data", (chunk: Buffer) => {
        buffer += chunk.toString("utf-8");
        const lines = buffer.split("\n");
        buffer = lines.pop() ?? "";
        for (const line of lines) {
          const trimmed = line.replace(/\r$/, "");
          if (trimmed) input.onEvent(trimmed);
        }
      });
    }

    proc.on("exit", (code) => {
      if (!closed) {
        closed = true;
        for (const [, pending] of pendingRequests) {
          try {
            pending.reject(new Error("pi process exited"));
          } catch {
            // ignore
          }
        }
        pendingRequests.clear();
      }
      input.onExit(code);
    });

    const request = (command: Record<string, unknown>) =>
      Effect.tryPromise({
        try: () =>
          new Promise<unknown>((resolve, reject) => {
            if (closed) {
              reject(new Error("transport is closed"));
              return;
            }
            const id = `req-${++requestCounter}`;
            const withId = { ...command, id };
            pendingRequests.set(id, { resolve, reject });
            const line = JSON.stringify(withId) + "\n";
            const stdin = proc.stdin;
            if (!stdin || stdin.destroyed) {
              pendingRequests.delete(id);
              reject(new Error("transport is closed"));
              return;
            }
            stdin.write(line, "utf-8", (err) => {
              if (err) {
                pendingRequests.delete(id);
                reject(err);
              }
            });
          }),
        catch: (cause) =>
          new ProviderAdapterRequestError({
            provider: "piCodingAgent",
            method: asString(command.type) ?? "unknown",
            detail: cause instanceof Error ? cause.message : "command failed",
            cause,
          }),
      });

    const send = (command: Record<string, unknown>) =>
      Effect.try({
        try: () => {
          if (closed) return;
          const line = JSON.stringify(command) + "\n";
          const stdin = proc.stdin;
          if (!stdin || stdin.destroyed) return;
          stdin.write(line, "utf-8");
        },
        catch: (cause) =>
          new ProviderAdapterRequestError({
            provider: "piCodingAgent",
            method: asString(command.type) ?? "unknown",
            detail: cause instanceof Error ? cause.message : "fire-and-forget failed",
            cause,
          }),
      });

    const close = () =>
      Effect.sync(() => {
        if (closed) return;
        closed = true;
        for (const [, pending] of pendingRequests) {
          try {
            pending.reject(new Error("transport closed"));
          } catch {
            // ignore
          }
        }
        pendingRequests.clear();
        try {
          proc.kill("SIGTERM");
        } catch {
          // already dead
        }
      });

    const isClosed = () => closed;

    // Response-correlation surface. The event mapper calls these when pi
    // emits a response event — they look up the pending promise by request
    // id and resolve/reject it. Safe on unknown ids (no-op).
    const resolveResponse = (id: string, data: unknown) => {
      const pending = pendingRequests.get(id);
      if (!pending) return;
      pendingRequests.delete(id);
      pending.resolve(data);
    };
    const rejectResponse = (id: string, error: unknown) => {
      const pending = pendingRequests.get(id);
      if (!pending) return;
      pendingRequests.delete(id);
      pending.reject(error);
    };

    return {
      request,
      send,
      close,
      isClosed,
      resolveResponse,
      rejectResponse,
    } satisfies PiRpcTransport;
  });
