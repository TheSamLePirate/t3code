/**
 * Integration tests for PiCodingAgentAdapter via a fake PiRpcTransport.
 *
 * Covers the adapter wiring — validation, command dispatch, model switching,
 * session lifecycle, resume cursor — without spawning a real pi process.
 *
 * Event translation is covered by 50+ unit tests in
 * `piCodingAgentEventMapping.test.ts`. Integration tests focus on what the
 * adapter SENDS to the transport, not what it emits to downstream
 * subscribers (fiber-based stream observation under TestClock is covered
 * there).
 */
import type { ProviderSessionStartInput } from "@t3tools/contracts";
import { ThreadId } from "@t3tools/contracts";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import { Effect, Fiber, Layer } from "effect";

import { ProviderAdapterRequestError, ProviderAdapterValidationError } from "../Errors.ts";
import { PiCodingAgentAdapter } from "../Services/PiCodingAgentAdapter.ts";
import { ServerConfig } from "../../config.ts";
import { ServerSettingsService } from "../../serverSettings.ts";
import { makePiCodingAgentAdapterLive } from "./PiCodingAgentAdapter.ts";
import type { PiRpcTransport, PiRpcTransportFactory } from "./piRpcTransport.ts";

// ── Fake transport ──────────────────────────────────────────────────────

interface FakeTransportHandle {
  readonly sent: Array<Record<string, unknown>>;
  /**
   * Queue a canned reply for the next `request({ type: commandType })`. The
   * fake transport mirrors the real pi protocol: it stores a pending promise
   * and, on next microtask, emits a `response` event through `onEvent`. The
   * event travels through `handlePiLine` → `transport.resolveResponse`,
   * exercising the real correlation path.
   */
  readonly queueResponse: (commandType: string, data: unknown) => void;
  /** Mark a command type to leave requests hanging for the test to resolve manually. */
  readonly leavePending: (commandType: string) => void;
  /** Most recently synthesised request id (for manually pushed response events). */
  readonly lastRequestId: () => string | undefined;
  /** Push a raw JSONL event line as if pi had emitted it. */
  readonly pushEvent: (line: string) => void;
  /** Simulate the pi process exiting. */
  readonly pushExit: (code: number | null) => void;
  readonly spawnInput: {
    threadId: string;
    cwd: string;
    sessionDir: string;
    binaryPath: string;
  };
  readonly transport: PiRpcTransport;
}

const handleBox: { current: FakeTransportHandle | undefined } = {
  current: undefined,
};

const fakeTransportFactory: PiRpcTransportFactory = (input) =>
  Effect.sync(() => {
    const sent: Array<Record<string, unknown>> = [];
    const cannedResponses = new Map<string, unknown[]>();
    const hangTypes = new Set<string>();
    const pendingRequests = new Map<
      string,
      { resolve: (value: unknown) => void; reject: (reason: unknown) => void }
    >();
    let closed = false;
    let requestCounter = 0;
    let lastRequestId: string | undefined;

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

    const transport: PiRpcTransport = {
      resolveResponse,
      rejectResponse,
      isClosed: () => closed,
      request: (command) => {
        sent.push(command);
        const type = typeof command.type === "string" ? command.type : "";
        const queue = cannedResponses.get(type);
        if (queue && queue.length > 0) {
          // Canned path: synthesise a response event and route it through
          // the real onEvent → handlePiLine → transport.resolveResponse
          // flow. The request Promise is resolved via the resolver surface,
          // NOT directly by the fake — exercising the real correlation.
          const data = queue.shift();
          return Effect.tryPromise({
            try: () =>
              new Promise<unknown>((resolve, reject) => {
                const id = `fake-req-${++requestCounter}`;
                lastRequestId = id;
                pendingRequests.set(id, { resolve, reject });
                queueMicrotask(() => {
                  if (closed) return;
                  input.onEvent(
                    JSON.stringify({
                      id,
                      type: "response",
                      command: type,
                      success: true,
                      data,
                    }),
                  );
                });
              }),
            catch: (cause) =>
              new ProviderAdapterRequestError({
                provider: "piCodingAgent",
                method: type,
                detail: cause instanceof Error ? cause.message : "request failed",
                cause,
              }),
          });
        }
        if (hangTypes.has(type)) {
          // Hang-and-wait path: register a pending promise and let the test
          // push a response event manually via handle.pushEvent.
          return Effect.tryPromise({
            try: () =>
              new Promise<unknown>((resolve, reject) => {
                const id = `fake-req-${++requestCounter}`;
                lastRequestId = id;
                pendingRequests.set(id, { resolve, reject });
              }),
            catch: (cause) =>
              new ProviderAdapterRequestError({
                provider: "piCodingAgent",
                method: type,
                detail: cause instanceof Error ? cause.message : "request failed",
                cause,
              }),
          });
        }
        // Fast-default: resolve undefined immediately. Keeps tests that don't
        // care about the reply (e.g. `prompt`, `abort`) snappy.
        return Effect.succeed(undefined);
      },
      send: (command) =>
        Effect.sync(() => {
          sent.push(command);
        }),
      close: () =>
        Effect.sync(() => {
          closed = true;
          for (const [, pending] of pendingRequests) {
            try {
              pending.reject(new Error("transport closed"));
            } catch {
              // ignore
            }
          }
          pendingRequests.clear();
        }),
    };

    handleBox.current = {
      sent,
      queueResponse: (commandType, data) => {
        const q = cannedResponses.get(commandType) ?? [];
        q.push(data);
        cannedResponses.set(commandType, q);
      },
      leavePending: (commandType) => {
        hangTypes.add(commandType);
      },
      lastRequestId: () => lastRequestId,
      pushEvent: (line) => input.onEvent(line),
      pushExit: (code) => {
        closed = true;
        input.onExit(code);
      },
      spawnInput: {
        threadId: input.threadId,
        cwd: input.cwd,
        sessionDir: input.sessionDir,
        binaryPath: input.binaryPath,
      },
      transport,
    };
    return transport;
  });

function currentHandle(): FakeTransportHandle {
  const h = handleBox.current;
  if (!h) throw new Error("transport was never spawned");
  return h;
}

function resetHandle(): void {
  handleBox.current = undefined;
}

// ── Shared test layer ───────────────────────────────────────────────────

const adapterTestLayer = it.layer(
  makePiCodingAgentAdapterLive({ transportFactory: fakeTransportFactory }).pipe(
    Layer.provideMerge(ServerConfig.layerTest(process.cwd(), process.cwd())),
    Layer.provideMerge(
      ServerSettingsService.layerTest({
        providers: {
          piCodingAgent: { enabled: true, binaryPath: "pi", customModels: [] },
        },
      }),
    ),
    Layer.provideMerge(NodeServices.layer),
  ),
);

// ── Helpers ─────────────────────────────────────────────────────────────

const THREAD = ThreadId.make("thread-pi-int-0001");

function startInput(threadId: ThreadId = THREAD): ProviderSessionStartInput {
  return {
    threadId,
    runtimeMode: "full-access",
  } as ProviderSessionStartInput;
}

// ── Tests ───────────────────────────────────────────────────────────────

adapterTestLayer("PiCodingAgentAdapter validation", (it) => {
  it.effect("rejects startSession when provider is not 'piCodingAgent'", () =>
    Effect.gen(function* () {
      resetHandle();
      const adapter = yield* PiCodingAgentAdapter;
      const result = yield* adapter
        .startSession({
          provider: "codex",
          threadId: THREAD,
          runtimeMode: "full-access",
        } as ProviderSessionStartInput)
        .pipe(Effect.result);
      assert.equal(result._tag, "Failure");
      if (result._tag === "Failure") {
        assert.instanceOf(result.failure as unknown as Error, ProviderAdapterValidationError);
      }
    }),
  );
});

adapterTestLayer("PiCodingAgentAdapter startSession", (it) => {
  it.effect("spawns transport with correct args and registers the session", () =>
    Effect.gen(function* () {
      resetHandle();
      const adapter = yield* PiCodingAgentAdapter;

      const started = yield* adapter.startSession(startInput());
      assert.equal(started.provider, "piCodingAgent");
      assert.equal(started.status, "ready");
      assert.equal(started.threadId, THREAD);

      assert.equal(yield* adapter.hasSession(THREAD), true);

      const spawn = currentHandle().spawnInput;
      assert.equal(spawn.binaryPath, "pi");
      assert.equal(spawn.threadId, THREAD);
      assert.ok(spawn.sessionDir.length > 0);

      yield* adapter.stopSession(THREAD);
    }),
  );

  it.effect("round-trips resume cursor fields supplied on input", () =>
    Effect.gen(function* () {
      resetHandle();
      const adapter = yield* PiCodingAgentAdapter;

      // Pass a resume cursor in the input; the adapter should adopt its
      // sessionFile/sessionId/model and surface them back on the returned
      // ProviderSession's resumeCursor.
      const input = {
        ...startInput(),
        resumeCursor: {
          sessionFile: "/tmp/pi/sessions/abc/session.jsonl",
          sessionId: "pi-session-xyz",
          model: "anthropic/claude-opus-4-7",
        },
      } as ProviderSessionStartInput;
      const started = yield* adapter.startSession(input);
      assert.ok(started.resumeCursor);
      assert.deepEqual(started.resumeCursor, {
        sessionFile: "/tmp/pi/sessions/abc/session.jsonl",
        sessionId: "pi-session-xyz",
        model: "anthropic/claude-opus-4-7",
      });
      // The transport was pointed at the dirname of the supplied sessionFile.
      const spawn = currentHandle().spawnInput;
      assert.equal(spawn.sessionDir, "/tmp/pi/sessions/abc");

      yield* adapter.stopSession(THREAD);
    }),
  );
});

adapterTestLayer("PiCodingAgentAdapter sendTurn", (it) => {
  it.effect("dispatches a prompt command with the message", () =>
    Effect.gen(function* () {
      resetHandle();
      const adapter = yield* PiCodingAgentAdapter;

      yield* adapter.startSession(startInput());
      yield* adapter.sendTurn({ threadId: THREAD, input: "Hello pi" });
      const prompt = currentHandle().sent.find((c) => c.type === "prompt");
      assert.ok(prompt);
      assert.equal(prompt.message, "Hello pi");
      yield* adapter.stopSession(THREAD);
    }),
  );

  it.effect("applies plan-mode prefix when interactionMode is 'plan'", () =>
    Effect.gen(function* () {
      resetHandle();
      const adapter = yield* PiCodingAgentAdapter;

      yield* adapter.startSession(startInput());
      yield* adapter.sendTurn({
        threadId: THREAD,
        input: "refactor auth",
        interactionMode: "plan",
      });
      const prompt = currentHandle().sent.find((c) => c.type === "prompt");
      assert.ok(prompt);
      const message = prompt.message as string;
      assert.match(message, /^\[Plan Mode]/);
      assert.ok(message.includes("refactor auth"));
      yield* adapter.stopSession(THREAD);
    }),
  );

  it.effect("applies set_model + set_thinking_level for piCodingAgent selection", () =>
    Effect.gen(function* () {
      resetHandle();
      const adapter = yield* PiCodingAgentAdapter;

      yield* adapter.startSession(startInput());
      yield* adapter.sendTurn({
        threadId: THREAD,
        input: "go",
        modelSelection: {
          provider: "piCodingAgent",
          model: "anthropic/claude-opus-4-7",
          options: { thinkingLevel: "xhigh" },
        },
      });
      const setModel = currentHandle().sent.find((c) => c.type === "set_model");
      const setThinking = currentHandle().sent.find((c) => c.type === "set_thinking_level");
      assert.ok(setModel);
      assert.equal(setModel.provider, "anthropic");
      assert.equal(setModel.modelId, "claude-opus-4-7");
      assert.ok(setThinking);
      assert.equal(setThinking.level, "xhigh");
      yield* adapter.stopSession(THREAD);
    }),
  );
});

adapterTestLayer("PiCodingAgentAdapter interrupt/stop", (it) => {
  it.effect("interruptTurn sends an abort command to the transport", () =>
    Effect.gen(function* () {
      resetHandle();
      const adapter = yield* PiCodingAgentAdapter;

      yield* adapter.startSession(startInput());
      yield* adapter.interruptTurn(THREAD);
      const abort = currentHandle().sent.find((c) => c.type === "abort");
      assert.ok(abort);
      yield* adapter.stopSession(THREAD);
    }),
  );

  it.effect("stopSession closes the transport and removes the session", () =>
    Effect.gen(function* () {
      resetHandle();
      const adapter = yield* PiCodingAgentAdapter;

      yield* adapter.startSession(startInput());
      assert.equal((yield* adapter.listSessions()).length, 1);
      yield* adapter.stopSession(THREAD);
      assert.equal((yield* adapter.listSessions()).length, 0);
      assert.equal(currentHandle().transport.isClosed(), true);
    }),
  );

  it.effect("stopAll closes every active session", () =>
    Effect.gen(function* () {
      resetHandle();
      const adapter = yield* PiCodingAgentAdapter;

      yield* adapter.startSession(startInput());
      yield* adapter.startSession(startInput(ThreadId.make("thread-pi-int-0002")));
      assert.equal((yield* adapter.listSessions()).length, 2);
      yield* adapter.stopAll();
      assert.equal((yield* adapter.listSessions()).length, 0);
    }),
  );
});

adapterTestLayer("PiCodingAgentAdapter transport exit", (it) => {
  it.effect("pushExit removes the session from the map", () =>
    Effect.gen(function* () {
      resetHandle();
      const adapter = yield* PiCodingAgentAdapter;

      yield* adapter.startSession(startInput());
      assert.equal(yield* adapter.hasSession(THREAD), true);
      currentHandle().pushExit(2);
      // onExit synchronously deletes the session from the map (see
      // PiCodingAgentAdapter.ts onExit handler).
      assert.equal(yield* adapter.hasSession(THREAD), false);
    }),
  );
});

adapterTestLayer("PiCodingAgentAdapter respondToRequest/respondToUserInput", (it) => {
  it.effect("respondToRequest with unknown request id is a no-op (does not throw)", () =>
    Effect.gen(function* () {
      resetHandle();
      const adapter = yield* PiCodingAgentAdapter;

      yield* adapter.startSession(startInput());
      // No extension_ui_request was ever pushed, so this requestId has no
      // mapping — adapter should return without sending anything.
      yield* adapter.respondToRequest(
        THREAD,
        "unknown-request-id" as unknown as Parameters<typeof adapter.respondToRequest>[1],
        "accept",
      );
      const reply = currentHandle().sent.find((c) => c.type === "extension_ui_response");
      assert.equal(reply, undefined);
      yield* adapter.stopSession(THREAD);
    }),
  );

  it.effect("respondToUserInput with unknown request id is a no-op", () =>
    Effect.gen(function* () {
      resetHandle();
      const adapter = yield* PiCodingAgentAdapter;

      yield* adapter.startSession(startInput());
      yield* adapter.respondToUserInput(
        THREAD,
        "unknown-request-id" as unknown as Parameters<typeof adapter.respondToUserInput>[1],
        { field: "value" },
      );
      const reply = currentHandle().sent.find((c) => c.type === "extension_ui_response");
      assert.equal(reply, undefined);
      yield* adapter.stopSession(THREAD);
    }),
  );
});

adapterTestLayer("PiCodingAgentAdapter readThread", (it) => {
  // Uses queueResponse, which in the fake transport synthesises a response
  // event that travels through onEvent → handlePiLine → transport.resolveResponse.
  // Every canned-response test therefore exercises the real correlation path.
  it.effect("decodes get_messages into canonical items", () =>
    Effect.gen(function* () {
      resetHandle();
      const adapter = yield* PiCodingAgentAdapter;

      yield* adapter.startSession(startInput());
      currentHandle().queueResponse("get_messages", {
        messages: [
          { role: "user", content: "Hi", timestamp: 1 },
          { role: "assistant", content: "Hello", timestamp: 2 },
          { role: "bashExecution", command: "ls", output: "a b", timestamp: 3 },
        ],
      });

      const snapshot = yield* adapter.readThread(THREAD);
      assert.equal(snapshot.threadId, THREAD);
      assert.equal(snapshot.turns.length, 1);
      const items = snapshot.turns[0]?.items ?? [];
      assert.equal(items.length, 3);
      const itemTypes = items.map((i) => (i as { itemType: string }).itemType);
      assert.deepEqual(itemTypes, ["user_message", "assistant_message", "command_execution"]);
      yield* adapter.stopSession(THREAD);
    }),
  );
});

// The next suite proves the response-correlation contract end-to-end:
//   adapter.request(...)   →   transport (pending promise)
//   test.pushEvent({response…})   →   onEvent   →   handlePiLine
//                                 →   transport.resolveResponse   →   promise resolves
// Unlike `queueResponse` (which auto-synthesises the response event), these
// tests manually push the response JSONL so reviewers can see the full path.
adapterTestLayer("PiCodingAgentAdapter response correlation via event stream", (it) => {
  it.effect(
    "routes a pushed response event through handlePiLine and resolves the pending request promise",
    () =>
      Effect.gen(function* () {
        resetHandle();
        const adapter = yield* PiCodingAgentAdapter;

        yield* adapter.startSession(startInput());
        const h = currentHandle();

        // Instruct the fake transport to leave `get_messages` requests
        // hanging so the test can resolve them manually via pushEvent.
        h.leavePending("get_messages");

        // Fork readThread: it issues a `get_messages` request which will
        // suspend on the pending promise inside the fake transport.
        const readFiber = yield* adapter.readThread(THREAD).pipe(Effect.forkScoped);

        // Yield once so the forked fiber gets to issue the request.
        yield* Effect.yieldNow;
        const reqId = h.lastRequestId();
        assert.ok(reqId, "fake transport should have synthesised a request id");

        // Emit the correlated response JSONL as if pi had replied. This
        // flows through onEvent → handlePiLine → transport.resolveResponse.
        h.pushEvent(
          JSON.stringify({
            id: reqId,
            type: "response",
            command: "get_messages",
            success: true,
            data: {
              messages: [{ role: "user", content: "Hi", timestamp: 1 }],
            },
          }),
        );

        // The forked fiber should now complete with the decoded snapshot.
        const snapshot = yield* Fiber.join(readFiber);
        assert.equal(snapshot.threadId, THREAD);
        assert.equal(snapshot.turns.length, 1);
        const items = snapshot.turns[0]?.items ?? [];
        assert.equal(items.length, 1);
        assert.equal((items[0] as { itemType: string }).itemType, "user_message");

        yield* adapter.stopSession(THREAD);
      }),
  );

  it.effect(
    "routes a failed response event through handlePiLine and rejects the pending request promise",
    () =>
      Effect.gen(function* () {
        resetHandle();
        const adapter = yield* PiCodingAgentAdapter;

        yield* adapter.startSession(startInput());
        const h = currentHandle();
        h.leavePending("get_messages");

        const readFiber = yield* adapter.readThread(THREAD).pipe(Effect.result, Effect.forkScoped);
        yield* Effect.yieldNow;
        const reqId = h.lastRequestId();
        assert.ok(reqId);

        h.pushEvent(
          JSON.stringify({
            id: reqId,
            type: "response",
            command: "get_messages",
            success: false,
            error: "boom",
          }),
        );

        const outcome = yield* Fiber.join(readFiber);
        assert.equal(outcome._tag, "Failure");

        yield* adapter.stopSession(THREAD);
      }),
  );
});
