import { Context } from "effect";

import type { ProviderAdapterError } from "../Errors.ts";
import type { ProviderAdapterShape } from "./ProviderAdapter.ts";

export interface PiCodingAgentAdapterShape extends ProviderAdapterShape<ProviderAdapterError> {
  readonly provider: "piCodingAgent";
}

export class PiCodingAgentAdapter extends Context.Service<
  PiCodingAgentAdapter,
  PiCodingAgentAdapterShape
>()("t3/provider/Services/PiCodingAgentAdapter") {}
