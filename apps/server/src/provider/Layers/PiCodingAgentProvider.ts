import * as nodeChildProcess from "node:child_process";

import type {
  ModelCapabilities,
  PiCodingAgentSettings,
  ServerProvider,
  ServerProviderModel,
  ServerProviderAuth,
  ServerProviderSkill,
  ServerProviderSlashCommand,
  ServerProviderState,
} from "@t3tools/contracts";
import { Effect, Equal, Layer, Option, Result, Stream } from "effect";
import { ChildProcess, ChildProcessSpawner } from "effect/unstable/process";

import {
  buildServerProvider,
  DEFAULT_TIMEOUT_MS,
  detailFromResult,
  isCommandMissingCause,
  parseGenericCliVersion,
  providerModelsFromSettings,
  spawnAndCollect,
  type CommandResult,
} from "../providerSnapshot";
import { makeManagedServerProvider } from "../makeManagedServerProvider";
import { PiCodingAgentProvider } from "../Services/PiCodingAgentProvider";
import { ServerSettingsService } from "../../serverSettings";
import { asObject } from "../unknownGuards";

// ── Capabilities ─────────────────────────────────────────────────────────

const REASONING_CAPABILITIES: ModelCapabilities = {
  reasoningEffortLevels: [
    { value: "xhigh", label: "Extra High" },
    { value: "high", label: "High", isDefault: true },
    { value: "medium", label: "Medium" },
    { value: "low", label: "Low" },
    { value: "minimal", label: "Minimal" },
    { value: "off", label: "Off" },
  ],
  supportsFastMode: false,
  supportsThinkingToggle: false,
  contextWindowOptions: [],
  promptInjectedEffortLevels: [],
};

const NON_REASONING_CAPABILITIES: ModelCapabilities = {
  reasoningEffortLevels: [],
  supportsFastMode: false,
  supportsThinkingToggle: false,
  contextWindowOptions: [],
  promptInjectedEffortLevels: [],
};

const DEFAULT_PI_CODING_AGENT_MODEL_CAPABILITIES: ModelCapabilities = REASONING_CAPABILITIES;

const PROVIDER = "piCodingAgent" as const;

// ── Built-in model list (fallback when RPC probe fails) ──────────────────
// Mirrors `pi --mode rpc` + `get_available_models` as of pi-coding-agent 0.67.5.
// Slug format is `<provider>/<id>` — matches pi's `set_model { provider, modelId }`.

const model = (slug: string, name: string, reasoning: boolean): ServerProviderModel => ({
  slug,
  name,
  isCustom: false,
  capabilities: reasoning ? REASONING_CAPABILITIES : NON_REASONING_CAPABILITIES,
});

const BUILT_IN_MODELS: ReadonlyArray<ServerProviderModel> = [
  // Anthropic — flagship models first
  model("anthropic/claude-opus-4-7", "Claude Opus 4.7", true),
  model("anthropic/claude-opus-4-6", "Claude Opus 4.6", true),
  model("anthropic/claude-opus-4-5", "Claude Opus 4.5", true),
  model("anthropic/claude-opus-4-1", "Claude Opus 4.1", true),
  model("anthropic/claude-opus-4-0", "Claude Opus 4", true),
  model("anthropic/claude-sonnet-4-6", "Claude Sonnet 4.6", true),
  model("anthropic/claude-sonnet-4-5", "Claude Sonnet 4.5", true),
  model("anthropic/claude-sonnet-4-0", "Claude Sonnet 4", true),
  model("anthropic/claude-haiku-4-5", "Claude Haiku 4.5", true),
  model("anthropic/claude-3-7-sonnet-20250219", "Claude Sonnet 3.7", true),
  model("anthropic/claude-3-5-haiku-latest", "Claude Haiku 3.5", false),

  // OpenAI (ChatGPT / Codex subscription — no API key needed)
  model("openai-codex/gpt-5.4", "GPT-5.4", true),
  model("openai-codex/gpt-5.4-mini", "GPT-5.4 Mini", true),
  model("openai-codex/gpt-5.3-codex", "GPT-5.3 Codex", true),
  model("openai-codex/gpt-5.3-codex-spark", "GPT-5.3 Codex Spark", true),
  model("openai-codex/gpt-5.2-codex", "GPT-5.2 Codex", true),
  model("openai-codex/gpt-5.2", "GPT-5.2", true),
  model("openai-codex/gpt-5.1-codex-max", "GPT-5.1 Codex Max", true),
  model("openai-codex/gpt-5.1-codex-mini", "GPT-5.1 Codex Mini", true),
  model("openai-codex/gpt-5.1", "GPT-5.1", true),

  // Google Antigravity (uses Antigravity subscription at daily-cloudcode-pa.sandbox.googleapis.com — no API key)
  model(
    "google-antigravity/claude-opus-4-6-thinking",
    "Claude Opus 4.6 Thinking (Antigravity)",
    true,
  ),
  model(
    "google-antigravity/claude-opus-4-5-thinking",
    "Claude Opus 4.5 Thinking (Antigravity)",
    true,
  ),
  model("google-antigravity/claude-sonnet-4-6", "Claude Sonnet 4.6 (Antigravity)", true),
  model(
    "google-antigravity/claude-sonnet-4-5-thinking",
    "Claude Sonnet 4.5 Thinking (Antigravity)",
    true,
  ),
  model("google-antigravity/claude-sonnet-4-5", "Claude Sonnet 4.5 (Antigravity)", false),
  model("google-antigravity/gemini-3.1-pro-high", "Gemini 3.1 Pro High (Antigravity)", true),
  model("google-antigravity/gemini-3.1-pro-low", "Gemini 3.1 Pro Low (Antigravity)", true),
  model("google-antigravity/gemini-3-flash", "Gemini 3 Flash (Antigravity)", true),
  model("google-antigravity/gpt-oss-120b-medium", "GPT-OSS 120B Medium (Antigravity)", false),
];

export function getPiCodingAgentModelCapabilities(
  modelSlug: string | null | undefined,
): ModelCapabilities {
  const slug = modelSlug?.trim();
  return (
    BUILT_IN_MODELS.find((candidate) => candidate.slug === slug)?.capabilities ??
    DEFAULT_PI_CODING_AGENT_MODEL_CAPABILITIES
  );
}

// ── Auth detection ───────────────────────────────────────────────────────

function parseAuthStatusFromPiOutput(result: CommandResult): {
  readonly status: Exclude<ServerProviderState, "disabled">;
  readonly auth: Pick<ServerProviderAuth, "status">;
  readonly message?: string;
} {
  const lowerOutput = `${result.stdout}\n${result.stderr}`.toLowerCase();

  if (
    lowerOutput.includes("no api key") ||
    lowerOutput.includes("not authenticated") ||
    lowerOutput.includes("authentication required") ||
    lowerOutput.includes("missing api key")
  ) {
    return {
      status: "error",
      auth: { status: "unauthenticated" },
      message:
        "Pi Coding Agent has no active provider auth. Run `pi` once interactively to log in to Anthropic, OpenAI ChatGPT, or another provider.",
    };
  }

  if (result.code === 0) {
    return { status: "ready", auth: { status: "authenticated" } };
  }

  const detail = detailFromResult(result);
  return {
    status: "warning",
    auth: { status: "unknown" },
    message: detail
      ? `Could not verify Pi Coding Agent authentication status. ${detail}`
      : "Could not verify Pi Coding Agent authentication status.",
  };
}

// ── RPC-driven model discovery ───────────────────────────────────────────

interface PiRpcModelInfo {
  readonly id: string;
  readonly name?: string;
  readonly provider?: string;
  readonly reasoning?: boolean;
}

// ── RPC-driven command / skill discovery ────────────────────────────────

interface PiRpcCommand {
  readonly name: string;
  readonly description?: string;
  readonly source?: "extension" | "prompt" | "skill";
  readonly sourceInfo?: {
    readonly path?: string;
    readonly scope?: string;
  };
}

interface PiRpcDiscoveryResult {
  readonly models: ReadonlyArray<PiRpcModelInfo>;
  readonly commands: ReadonlyArray<PiRpcCommand>;
}

const DISCOVERY_TIMEOUT_MS = 10_000;

/**
 * Probe models and commands in a single pi process.
 *
 * Cost of spawning `pi --mode rpc` is ~300ms; batching both RPCs together halves
 * the provider refresh latency and keeps system load down. Resolves with empty
 * arrays on any failure (missing binary, timeout, malformed output).
 */
function probeModelsAndCommandsViaRpc(binaryPath: string): Effect.Effect<PiRpcDiscoveryResult> {
  return Effect.tryPromise({
    try: () =>
      new Promise<PiRpcDiscoveryResult>((resolve) => {
        let settled = false;
        let gotModels = false;
        let gotCommands = false;
        let models: ReadonlyArray<PiRpcModelInfo> = [];
        let commands: ReadonlyArray<PiRpcCommand> = [];

        const settle = () => {
          if (settled) return;
          settled = true;
          try {
            proc.kill("SIGTERM");
          } catch {
            // ignore
          }
          resolve({ models, commands });
        };
        const maybeSettle = () => {
          if (gotModels && gotCommands) settle();
        };

        let proc: nodeChildProcess.ChildProcess;
        try {
          proc = nodeChildProcess.spawn(binaryPath, ["--mode", "rpc", "--no-session"], {
            stdio: ["pipe", "pipe", "pipe"],
            env: process.env,
          });
        } catch {
          resolve({ models: [], commands: [] });
          return;
        }

        const timer = setTimeout(settle, DISCOVERY_TIMEOUT_MS);
        proc.on("error", () => {
          clearTimeout(timer);
          settle();
        });
        proc.on("exit", () => {
          clearTimeout(timer);
          settle();
        });

        let buffer = "";
        proc.stdout?.on("data", (chunk: Buffer) => {
          buffer += chunk.toString("utf-8");
          const lines = buffer.split("\n");
          buffer = lines.pop() ?? "";
          for (const rawLine of lines) {
            const line = rawLine.replace(/\r$/, "");
            if (!line) continue;
            let parsed: unknown;
            try {
              parsed = JSON.parse(line);
            } catch {
              continue;
            }
            const obj = asObject(parsed);
            if (obj?.type !== "response" || obj.success !== true) continue;
            if (
              obj.command === "get_available_models" &&
              Array.isArray(asObject(obj.data)?.models)
            ) {
              models = (asObject(obj.data)?.models as ReadonlyArray<PiRpcModelInfo>) ?? [];
              gotModels = true;
              maybeSettle();
            } else if (
              obj.command === "get_commands" &&
              Array.isArray(asObject(obj.data)?.commands)
            ) {
              commands = (asObject(obj.data)?.commands as ReadonlyArray<PiRpcCommand>) ?? [];
              gotCommands = true;
              maybeSettle();
            }
          }
          if (gotModels && gotCommands) {
            clearTimeout(timer);
            settle();
          }
        });

        try {
          proc.stdin?.write(
            JSON.stringify({
              id: "probe-models",
              type: "get_available_models",
            }) +
              "\n" +
              JSON.stringify({ id: "probe-commands", type: "get_commands" }) +
              "\n",
          );
        } catch {
          clearTimeout(timer);
          settle();
        }
      }),
    catch: () => ({ models: [], commands: [] }) as PiRpcDiscoveryResult,
  }).pipe(Effect.orElseSucceed(() => ({ models: [], commands: [] }) as PiRpcDiscoveryResult));
}

function rpcCommandsToSlashCommands(
  commands: ReadonlyArray<PiRpcCommand>,
): ReadonlyArray<ServerProviderSlashCommand> {
  const out: ServerProviderSlashCommand[] = [];
  for (const cmd of commands) {
    if (!cmd.name) continue;
    if (cmd.source === "skill") continue;
    const description = cmd.description?.trim();
    out.push({
      name: cmd.name,
      ...(description ? { description } : {}),
    });
  }
  return out;
}

function rpcCommandsToSkills(
  commands: ReadonlyArray<PiRpcCommand>,
): ReadonlyArray<ServerProviderSkill> {
  const out: ServerProviderSkill[] = [];
  for (const cmd of commands) {
    if (cmd.source !== "skill") continue;
    if (!cmd.name) continue;
    const description = cmd.description?.trim();
    const sourcePath = cmd.sourceInfo?.path;
    const scope = cmd.sourceInfo?.scope;
    // name: "skill:foo" → displayName "foo"
    const displayName = cmd.name.startsWith("skill:") ? cmd.name.slice("skill:".length) : cmd.name;
    out.push({
      name: cmd.name,
      ...(description ? { description } : {}),
      path: sourcePath ?? cmd.name,
      ...(scope ? { scope } : {}),
      enabled: true,
      displayName,
    });
  }
  return out;
}

function rpcModelsToServerModels(
  rpcModels: ReadonlyArray<PiRpcModelInfo>,
): ReadonlyArray<ServerProviderModel> {
  const seen = new Set<string>();
  const result: ServerProviderModel[] = [];
  for (const m of rpcModels) {
    if (!m.id || !m.provider) continue;
    const slug = `${m.provider}/${m.id}`;
    if (seen.has(slug)) continue;
    seen.add(slug);
    result.push({
      slug,
      name: m.name ?? m.id,
      isCustom: false,
      capabilities: m.reasoning === true ? REASONING_CAPABILITIES : NON_REASONING_CAPABILITIES,
    });
  }
  return result;
}

// ── Provider probe ───────────────────────────────────────────────────────

const probeProvider = Effect.fn("probeProvider")(function* (settings: PiCodingAgentSettings) {
  const binaryPath = settings.binaryPath;

  const command = ChildProcess.make(binaryPath, ["--version"], {
    shell: process.platform === "win32",
  });
  const versionProbe = yield* spawnAndCollect(binaryPath, command).pipe(
    Effect.timeoutOption(DEFAULT_TIMEOUT_MS),
    Effect.result,
  );

  if (Result.isFailure(versionProbe)) {
    const error = versionProbe.failure;
    return {
      installed: !isCommandMissingCause(error),
      version: null,
      status: "error" as const,
      auth: { status: "unknown" as const },
      message: isCommandMissingCause(error)
        ? `Pi Coding Agent CLI (\`${binaryPath}\`) is not installed or not in PATH.`
        : `Failed to execute Pi Coding Agent CLI health check: ${error instanceof Error ? error.message : String(error)}.`,
    };
  }

  if (Option.isNone(versionProbe.success)) {
    return {
      installed: true,
      version: null,
      status: "error" as const,
      auth: { status: "unknown" as const },
      message:
        "Pi Coding Agent CLI is installed but failed to run. Timed out while running command.",
    };
  }

  const versionResult = versionProbe.success.value;
  const version = parseGenericCliVersion(`${versionResult.stdout}\n${versionResult.stderr}`);
  const installed = versionResult.code === 0 || version !== null;

  if (!installed) {
    return {
      installed: false,
      version: null,
      status: "error" as const,
      auth: { status: "unknown" as const },
      message: `Pi Coding Agent CLI (\`${binaryPath}\`) is not installed or not in PATH.`,
    };
  }

  const authInfo = parseAuthStatusFromPiOutput(versionResult);

  return {
    installed,
    version,
    ...authInfo,
  };
});

// ── Check provider (full snapshot) ───────────────────────────────────────

const checkProvider = Effect.fn("checkProvider")(function* () {
  const settingsService = yield* ServerSettingsService;
  const settings = yield* settingsService.getSettings;
  const piSettings = settings.providers.piCodingAgent;

  const probe = yield* probeProvider(piSettings);

  // Dynamically discover models and commands via a single pi RPC process.
  // Falls back to built-ins on timeout / auth-not-configured / missing binary.
  const discovery =
    probe.installed && probe.status !== "error"
      ? yield* probeModelsAndCommandsViaRpc(piSettings.binaryPath)
      : ({ models: [], commands: [] } as PiRpcDiscoveryResult);

  const rpcModels = rpcModelsToServerModels(discovery.models);
  const baseModels = rpcModels.length > 0 ? rpcModels : BUILT_IN_MODELS;

  const models = providerModelsFromSettings(
    baseModels,
    PROVIDER,
    piSettings.customModels,
    DEFAULT_PI_CODING_AGENT_MODEL_CAPABILITIES,
  );

  const slashCommands = rpcCommandsToSlashCommands(discovery.commands);
  const skills = rpcCommandsToSkills(discovery.commands);

  return buildServerProvider({
    provider: PROVIDER,
    enabled: piSettings.enabled,
    checkedAt: new Date().toISOString(),
    models,
    slashCommands,
    skills,
    probe,
  });
});

// ── Initial snapshot (pre-probe) ─────────────────────────────────────────

const makePendingPiProvider = (piSettings: PiCodingAgentSettings): ServerProvider => {
  const checkedAt = new Date().toISOString();
  const models = providerModelsFromSettings(
    BUILT_IN_MODELS,
    PROVIDER,
    piSettings.customModels,
    DEFAULT_PI_CODING_AGENT_MODEL_CAPABILITIES,
  );

  if (!piSettings.enabled) {
    return buildServerProvider({
      provider: PROVIDER,
      enabled: false,
      checkedAt,
      models,
      probe: {
        installed: false,
        version: null,
        status: "warning",
        auth: { status: "unknown" },
        message: "Pi Coding Agent is disabled in T3 Code settings.",
      },
    });
  }

  return buildServerProvider({
    provider: PROVIDER,
    enabled: true,
    checkedAt,
    models,
    probe: {
      installed: false,
      version: null,
      status: "warning",
      auth: { status: "unknown" },
      message: "Pi Coding Agent status check pending...",
    },
  });
};

// ── Layer ────────────────────────────────────────────────────────────────

export const PiCodingAgentProviderLive = Layer.effect(
  PiCodingAgentProvider,
  Effect.gen(function* () {
    const settingsService = yield* ServerSettingsService;
    const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;

    const resolvedCheckProvider = checkProvider().pipe(
      Effect.provideService(ServerSettingsService, settingsService),
      Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner),
    );

    return yield* makeManagedServerProvider<PiCodingAgentSettings>({
      getSettings: settingsService.getSettings.pipe(
        Effect.map((settings) => settings.providers.piCodingAgent),
        Effect.orDie,
      ),
      streamSettings: settingsService.streamChanges.pipe(
        Stream.map((settings) => settings.providers.piCodingAgent),
      ),
      haveSettingsChanged: (previous, next) => !Equal.equals(previous, next),
      initialSnapshot: makePendingPiProvider,
      checkProvider: resolvedCheckProvider,
    });
  }),
);
