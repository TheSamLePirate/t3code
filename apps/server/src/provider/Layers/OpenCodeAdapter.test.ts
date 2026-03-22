import assert from "node:assert/strict";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { ThreadId, type ServerProviderCatalog } from "@t3tools/contracts";
import { describe, it } from "@effect/vitest";
import { Effect, Fiber, Layer, Queue, Stream } from "effect";

import { ServerConfig } from "../../config.ts";
import { OpenCodeAdapter } from "../Services/OpenCodeAdapter.ts";
import {
  OpenCodeServerManager,
  type OpenCodeServerEventEnvelope,
  type OpenCodeServerManagerShape,
  type OpenCodeSessionRecord,
} from "../Services/OpenCodeServerManager.ts";
import { makeOpenCodeAdapterLive } from "./OpenCodeAdapter.ts";

const THREAD_ID = ThreadId.makeUnsafe("thread-opencode-1");
const SESSION_ID = "ses-opencode-test";
const WORKSPACE_DIR = "/tmp/opencode-adapter-test";
const OPEN_CODE_MODEL = "google/gemini-3.1-pro-preview";

class FakeOpenCodeManager implements OpenCodeServerManagerShape {
  private readonly eventQueue = Effect.runSync(Queue.unbounded<OpenCodeServerEventEnvelope>());
  public readonly promptCalls: Array<{
    readonly sessionId: string;
    readonly cwd: string;
    readonly body: Record<string, unknown>;
  }> = [];

  private readonly catalog: ServerProviderCatalog = {
    provider: "opencode",
    defaultModel: OPEN_CODE_MODEL,
    models: [
      {
        slug: OPEN_CODE_MODEL,
        name: "Gemini 3.1 Pro Preview",
      },
    ],
  };

  readonly streamEvents = Stream.fromQueue(this.eventQueue);

  emit(event: Record<string, unknown>, receivedAt = new Date().toISOString()): void {
    Effect.runSync(Queue.offer(this.eventQueue, { receivedAt, event }));
  }

  ensureReady(): Effect.Effect<void, Error> {
    return Effect.void;
  }

  registerSession(): Effect.Effect<void> {
    return Effect.void;
  }

  unregisterSession(): Effect.Effect<void> {
    return Effect.void;
  }

  getCatalog(): Effect.Effect<ServerProviderCatalog, Error> {
    return Effect.succeed(this.catalog);
  }

  createSession(input: {
    readonly cwd: string;
    readonly title?: string;
  }): Effect.Effect<OpenCodeSessionRecord, Error> {
    return Effect.succeed({
      id: SESSION_ID,
      directory: input.cwd,
      ...(input.title ? { title: input.title } : {}),
      raw: {
        id: SESSION_ID,
        directory: input.cwd,
        ...(input.title ? { title: input.title } : {}),
      },
    });
  }

  getSession(): Effect.Effect<OpenCodeSessionRecord | null, Error> {
    return Effect.succeed(null);
  }

  prompt(input: {
    readonly sessionId: string;
    readonly cwd: string;
    readonly body: Record<string, unknown>;
  }): Effect.Effect<void, Error> {
    return Effect.sync(() => {
      this.promptCalls.push(input);
      const userMessageId =
        typeof input.body.messageID === "string" ? input.body.messageID : "msg-user";
      const assistantMessageId = "msg-opencode-assistant-hello";
      this.emit({
        directory: WORKSPACE_DIR,
        payload: {
          type: "message.updated",
          properties: {
            info: {
              id: userMessageId,
              sessionID: SESSION_ID,
              role: "user",
              time: { created: 1 },
            },
          },
        },
      });
      this.emit({
        directory: WORKSPACE_DIR,
        payload: {
          type: "message.part.updated",
          properties: {
            part: {
              id: "prt-user-text",
              sessionID: SESSION_ID,
              messageID: userMessageId,
              type: "text",
              text: 'just tell me "hello" just reply "hello"',
            },
          },
        },
      });
      this.emit({
        directory: WORKSPACE_DIR,
        payload: {
          type: "message.updated",
          properties: {
            info: {
              id: assistantMessageId,
              sessionID: SESSION_ID,
              role: "assistant",
              parentID: userMessageId,
              time: { created: 2 },
            },
          },
        },
      });
      this.emit({
        directory: WORKSPACE_DIR,
        payload: {
          type: "message.part.delta",
          properties: {
            sessionID: SESSION_ID,
            messageID: assistantMessageId,
            partID: "prt-assistant-text",
            field: "text",
            delta: "hello",
          },
        },
      });
      this.emit({
        directory: WORKSPACE_DIR,
        payload: {
          type: "session.idle",
          properties: {
            sessionID: SESSION_ID,
          },
        },
      });
    });
  }

  abortSession(): Effect.Effect<void, Error> {
    return Effect.void;
  }

  revertSession(): Effect.Effect<OpenCodeSessionRecord, Error> {
    return Effect.succeed({
      id: SESSION_ID,
      directory: WORKSPACE_DIR,
      raw: {
        id: SESSION_ID,
        directory: WORKSPACE_DIR,
      },
    });
  }

  getDiff(): Effect.Effect<readonly [], Error> {
    return Effect.succeed([]);
  }

  listMessages() {
    return Effect.succeed([]);
  }

  replyPermission(): Effect.Effect<void, Error> {
    return Effect.void;
  }

  replyQuestion(): Effect.Effect<void, Error> {
    return Effect.void;
  }

  rejectQuestion(): Effect.Effect<void, Error> {
    return Effect.void;
  }

  stop(): Effect.Effect<void> {
    return Effect.void;
  }
}

function makeHarness() {
  const manager = new FakeOpenCodeManager();
  const layer = makeOpenCodeAdapterLive().pipe(
    Layer.provideMerge(Layer.succeed(OpenCodeServerManager, manager)),
    Layer.provideMerge(ServerConfig.layerTest(WORKSPACE_DIR, "/tmp")),
    Layer.provideMerge(NodeServices.layer),
  );
  return { manager, layer };
}

describe("OpenCodeAdapterLive", () => {
  it.effect("ignores user text parts and only emits assistant hello deltas", () => {
    const harness = makeHarness();
    return Effect.gen(function* () {
      const adapter = yield* OpenCodeAdapter;

      yield* adapter.startSession({
        threadId: THREAD_ID,
        provider: "opencode",
        cwd: WORKSPACE_DIR,
        runtimeMode: "approval-required",
      });

      // Collect events until turn.completed arrives, using the stream directly.
      // We fork the event stream collector first, then send the turn.
      const collectedEvents: Array<{ readonly type: string; readonly payload?: unknown }> = [];
      const collectorFiber = yield* adapter.streamEvents.pipe(
        Stream.tap((event) =>
          Effect.sync(() => {
            collectedEvents.push(event);
          }),
        ),
        Stream.takeUntil((event) => event.type === "turn.completed"),
        Stream.runDrain,
        Effect.forkChild,
      );

      yield* adapter.sendTurn({
        threadId: THREAD_ID,
        input: 'just tell me "hello" just reply "hello"',
        attachments: [],
        model: OPEN_CODE_MODEL,
      });

      // Wait for the collector to finish (it stops after turn.completed).
      yield* Fiber.join(collectorFiber);

      const runtimeEvents = collectedEvents.filter(
        (event) =>
          event.type === "session.state.changed" ||
          event.type === "turn.started" ||
          event.type === "content.delta" ||
          event.type === "turn.completed",
      );
      assert.deepEqual(
        runtimeEvents.map((event) => event.type),
        [
          "session.state.changed",
          "session.state.changed",
          "turn.started",
          "content.delta",
          "session.state.changed",
          "turn.completed",
        ],
      );

      const deltaEvent = runtimeEvents[3];
      assert.equal(deltaEvent?.type, "content.delta");
      if (deltaEvent?.type !== "content.delta") {
        return;
      }
      const deltaPayload = deltaEvent.payload as Record<string, unknown>;
      assert.equal(deltaPayload.streamKind, "assistant_text");
      assert.equal(deltaPayload.delta, "hello");
      assert.equal(
        runtimeEvents.some(
          (event) =>
            event.type === "content.delta" &&
            (event.payload as Record<string, unknown>).streamKind === "assistant_text" &&
            String((event.payload as Record<string, unknown>).delta).includes("just tell me"),
        ),
        false,
      );
    }).pipe(Effect.provide(harness.layer));
  });
});
