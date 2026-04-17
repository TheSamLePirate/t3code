/**
 * Unknown-value narrowing helpers shared by provider adapters.
 *
 * All adapters parse raw JSON-like data from provider stdio streams and need
 * the same `unknown` → narrow-type guards. Centralizing them avoids duplicate
 * logic across CodexAdapter, PiCodingAgentAdapter, and any future adapter.
 *
 * @module provider/unknownGuards
 */

/**
 * Narrow an unknown to an object-typed value. Matches the legacy permissive
 * behavior used across adapters: arrays pass this guard because
 * `typeof [] === "object"`. Prefer `asArray` when you specifically want arrays.
 */
export function asObject(value: unknown): Record<string, unknown> | undefined {
  if (!value || typeof value !== "object") {
    return undefined;
  }
  return value as Record<string, unknown>;
}

/** Narrow an unknown to a string, returning undefined for non-strings. */
export function asString(value: unknown): string | undefined {
  return typeof value === "string" ? value : undefined;
}

/** Narrow an unknown to a finite number, returning undefined otherwise. */
export function asNumber(value: unknown): number | undefined {
  return typeof value === "number" && Number.isFinite(value) ? value : undefined;
}

/** Narrow an unknown to an array, returning undefined otherwise. */
export function asArray(value: unknown): unknown[] | undefined {
  return Array.isArray(value) ? value : undefined;
}
