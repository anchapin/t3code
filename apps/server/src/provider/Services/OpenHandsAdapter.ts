/**
 * OpenHandsAdapter - OpenHands implementation of the generic provider adapter contract.
 *
 * This service owns OpenHands CLI process / JSONL streaming semantics and emits
 * OpenHands provider events. It does not perform cross-provider routing, shared
 * event fan-out, or checkpoint orchestration.
 *
 * Uses Effect `ServiceMap.Service` for dependency injection and returns the
 * shared provider-adapter error channel with `provider: "openhands"` context.
 *
 * @module OpenHandsAdapter
 */
import { ServiceMap } from "effect";

import type { ProviderAdapterError } from "../Errors.ts";
import type { ProviderAdapterShape } from "./ProviderAdapter.ts";

/**
 * OpenHandsAdapterShape - Service API for the OpenHands provider adapter.
 */
export interface OpenHandsAdapterShape extends ProviderAdapterShape<ProviderAdapterError> {
  readonly provider: "openhands";
}

/**
 * OpenHandsAdapter - Service tag for OpenHands provider adapter operations.
 */
export class OpenHandsAdapter extends ServiceMap.Service<OpenHandsAdapter, OpenHandsAdapterShape>()(
  "t3/provider/Services/OpenHandsAdapter",
) {}
