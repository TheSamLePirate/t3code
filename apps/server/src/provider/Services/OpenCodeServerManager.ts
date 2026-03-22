import type { ProviderStartOptions, ServerProviderCatalog } from "@t3tools/contracts";
import { ServiceMap } from "effect";
import type { Effect, Stream } from "effect";

export interface OpenCodeServerEventEnvelope {
  readonly receivedAt: string;
  readonly event: Record<string, unknown>;
}

export interface OpenCodeSessionRecord {
  readonly id: string;
  readonly directory?: string;
  readonly title?: string;
  readonly raw: Record<string, unknown>;
}

export interface OpenCodeSessionMessageRecord {
  readonly info: Record<string, unknown>;
  readonly parts: ReadonlyArray<Record<string, unknown>>;
}

export interface OpenCodeFileDiffRecord {
  readonly file: string;
  readonly before: string;
  readonly after: string;
  readonly additions: number;
  readonly deletions: number;
  readonly status?: string;
}

export interface OpenCodeServerManagerShape {
  readonly ensureReady: (input?: {
    readonly providerOptions?: ProviderStartOptions;
  }) => Effect.Effect<void, Error>;
  readonly registerSession: (sessionId: string, cwd: string) => Effect.Effect<void>;
  readonly unregisterSession: (sessionId: string) => Effect.Effect<void>;
  readonly getCatalog: (input?: {
    readonly providerOptions?: ProviderStartOptions;
  }) => Effect.Effect<ServerProviderCatalog, Error>;
  readonly createSession: (input: {
    readonly cwd: string;
    readonly title?: string;
    readonly permission?: ReadonlyArray<Record<string, unknown>>;
    readonly providerOptions?: ProviderStartOptions;
  }) => Effect.Effect<OpenCodeSessionRecord, Error>;
  readonly getSession: (input: {
    readonly sessionId: string;
    readonly cwd: string;
    readonly providerOptions?: ProviderStartOptions;
  }) => Effect.Effect<OpenCodeSessionRecord | null, Error>;
  readonly prompt: (input: {
    readonly sessionId: string;
    readonly cwd: string;
    readonly body: Record<string, unknown>;
    readonly providerOptions?: ProviderStartOptions;
  }) => Effect.Effect<void, Error>;
  readonly abortSession: (input: {
    readonly sessionId: string;
    readonly cwd: string;
    readonly providerOptions?: ProviderStartOptions;
  }) => Effect.Effect<void, Error>;
  readonly revertSession: (input: {
    readonly sessionId: string;
    readonly cwd: string;
    readonly messageId: string;
    readonly partId?: string;
    readonly providerOptions?: ProviderStartOptions;
  }) => Effect.Effect<OpenCodeSessionRecord, Error>;
  readonly getDiff: (input: {
    readonly sessionId: string;
    readonly cwd: string;
    readonly messageId?: string;
    readonly providerOptions?: ProviderStartOptions;
  }) => Effect.Effect<ReadonlyArray<OpenCodeFileDiffRecord>, Error>;
  readonly listMessages: (input: {
    readonly sessionId: string;
    readonly cwd: string;
    readonly providerOptions?: ProviderStartOptions;
  }) => Effect.Effect<ReadonlyArray<OpenCodeSessionMessageRecord>, Error>;
  readonly replyPermission: (input: {
    readonly requestId: string;
    readonly reply: "once" | "always" | "reject";
    readonly message?: string;
    readonly providerOptions?: ProviderStartOptions;
  }) => Effect.Effect<void, Error>;
  readonly replyQuestion: (input: {
    readonly requestId: string;
    readonly answers: ReadonlyArray<ReadonlyArray<string>>;
    readonly providerOptions?: ProviderStartOptions;
  }) => Effect.Effect<void, Error>;
  readonly rejectQuestion: (input: {
    readonly requestId: string;
    readonly providerOptions?: ProviderStartOptions;
  }) => Effect.Effect<void, Error>;
  readonly stop: () => Effect.Effect<void>;
  readonly streamEvents: Stream.Stream<OpenCodeServerEventEnvelope>;
}

export class OpenCodeServerManager extends ServiceMap.Service<
  OpenCodeServerManager,
  OpenCodeServerManagerShape
>()("t3/provider/Services/OpenCodeServerManager") {}
