import { Context } from "effect";

import type { ServerProviderShape } from "./ServerProvider";

export interface PiCodingAgentProviderShape extends ServerProviderShape {}

export class PiCodingAgentProvider extends Context.Service<
  PiCodingAgentProvider,
  PiCodingAgentProviderShape
>()("t3/provider/Services/PiCodingAgentProvider") {}
