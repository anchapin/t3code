/**
 * OpenHandsAdapterLive - Scoped live implementation for the OpenHands provider adapter.
 *
 * Wraps `OpenHandsAppServerManager` behind the `OpenHandsAdapter` service contract and
 * maps manager failures into the shared `ProviderAdapterError` algebra.
 *
 * @module OpenHandsAdapterLive
 */
import {
  type CanonicalItemType,
  type CanonicalRequestType,
  type ProviderEvent,
  type ProviderRuntimeEvent,
  type ProviderUserInputAnswers,
  EventId,
  RuntimeItemId,
  RuntimeRequestId,
  RuntimeTaskId,
  ProviderApprovalDecision,
  ProviderItemId,
  ThreadId,
  TurnId,
} from "@t3tools/contracts";
import { Effect, FileSystem, Layer, Queue, Schema, ServiceMap, Stream } from "effect";

import {
  ProviderAdapterProcessError,
  ProviderAdapterRequestError,
  ProviderAdapterSessionClosedError,
  ProviderAdapterSessionNotFoundError,
  ProviderAdapterValidationError,
  type ProviderAdapterError,
} from "../Errors.ts";
import { OpenHandsAdapter, type OpenHandsAdapterShape } from "../Services/OpenHandsAdapter.ts";
import {
  OpenHandsAppServerManager,
  type OpenHandsAppServerStartSessionInput,
} from "../../openHandsAppServerManager.ts";
import { resolveAttachmentPath } from "../../attachmentStore.ts";
import { ServerConfig } from "../../config.ts";
import { type EventNdjsonLogger, makeEventNdjsonLogger } from "./EventNdjsonLogger.ts";

const PROVIDER = "openhands" as const;

export interface OpenHandsAdapterLiveOptions {
  readonly manager?: OpenHandsAppServerManager;
  readonly makeManager?: (services?: ServiceMap.ServiceMap<never>) => OpenHandsAppServerManager;
  readonly nativeEventLogPath?: string;
  readonly nativeEventLogger?: EventNdjsonLogger;
}

function toMessage(cause: unknown, fallback: string): string {
  if (cause instanceof Error && cause.message.length > 0) {
    return cause.message;
  }
  return fallback;
}

function toSessionError(
  threadId: ThreadId,
  cause: unknown,
): ProviderAdapterSessionNotFoundError | ProviderAdapterSessionClosedError | undefined {
  const normalized = toMessage(cause, "").toLowerCase();
  if (normalized.includes("unknown session") || normalized.includes("unknown provider session")) {
    return new ProviderAdapterSessionNotFoundError({
      provider: PROVIDER,
      threadId,
      cause,
    });
  }
  if (normalized.includes("session is closed")) {
    return new ProviderAdapterSessionClosedError({
      provider: PROVIDER,
      threadId,
      cause,
    });
  }
  return undefined;
}

function toRequestError(threadId: ThreadId, method: string, cause: unknown): ProviderAdapterError {
  const sessionError = toSessionError(threadId, cause);
  if (sessionError) {
    return sessionError;
  }
  return new ProviderAdapterRequestError({
    provider: PROVIDER,
    method,
    detail: toMessage(cause, `${method} failed`),
    cause,
  });
}

function asObject(value: unknown): Record<string, unknown> | undefined {
  if (!value || typeof value !== "object") {
    return undefined;
  }
  return value as Record<string, unknown>;
}

function asString(value: unknown): string | undefined {
  if (typeof value === "string") {
    return value;
  }
  return undefined;
}

function asArray(value: unknown): unknown[] | undefined {
  if (Array.isArray(value)) {
    return value;
  }
  return undefined;
}

// Event mapping: OpenHands event -> ProviderRuntimeEvent
function mapOpenHandsEventToProviderEvent(
  event: Record<string, unknown>,
): ProviderRuntimeEvent | undefined {
  const eventType = asString(event["type"]);
  if (!eventType) return undefined;

  const timestamp = new Date().toISOString();
  const makeId = () => RuntimeItemId.makeUnsafe(crypto.randomUUID());

  switch (eventType) {
    case "message": {
      const content = asString(event["content"]);
      const role = asString(event["role"]) ?? "assistant";
      if (!content) return undefined;

      return {
        type: "runtime.error",
        provider: PROVIDER,
        eventId: EventId.makeUnsafe(crypto.randomUUID()),
        createdAt: timestamp,
        itemId: makeId(),
        turnId: undefined,
        requestId: undefined,
        providerRefs: undefined,
        raw: { source: "openhands.event", data: event },
        payload: {
          message: content,
          class: "provider_message",
          role,
        },
      };
    }

    case "tool_use": {
      const name = asString(event["name"]);
      const input = asObject(event["input"]);
      if (!name) return undefined;

      return {
        type: "item.started",
        provider: PROVIDER,
        eventId: EventId.makeUnsafe(crypto.randomUUID()),
        createdAt: timestamp,
        itemId: makeId(),
        turnId: undefined,
        requestId: undefined,
        providerRefs: undefined,
        raw: { source: "openhands.event", data: event },
        payload: {
          itemType: "dynamic_tool_call",
          name,
          input: input ?? {},
        },
      };
    }

    case "tool_result": {
      const toolName = asString(event["tool_name"]);
      const result = event["result"];
      const isError = event["is_error"] === true;

      return {
        type: "item.completed",
        provider: PROVIDER,
        eventId: EventId.makeUnsafe(crypto.randomUUID()),
        createdAt: timestamp,
        itemId: makeId(),
        turnId: undefined,
        requestId: undefined,
        providerRefs: undefined,
        raw: { source: "openhands.event", data: event },
        payload: {
          itemType: "dynamic_tool_call",
          result: isError ? String(result) : result,
          isError,
        },
      };
    }

    case "error": {
      const errorMessage = asString(event["message"]) ?? "Unknown error";

      return {
        type: "runtime.error",
        provider: PROVIDER,
        eventId: EventId.makeUnsafe(crypto.randomUUID()),
        createdAt: timestamp,
        itemId: undefined,
        turnId: undefined,
        requestId: undefined,
        providerRefs: undefined,
        raw: { source: "openhands.event", data: event },
        payload: {
          message: errorMessage,
          class: "provider_error",
        },
      };
    }

    case "approval_request": {
      const requestId = asString(event["request_id"]);
      const request = asObject(event["request"]);
      if (!requestId) return undefined;

      const reqId = RuntimeRequestId.makeUnsafe(requestId);
      return {
        type: "user-input.requested",
        provider: PROVIDER,
        eventId: EventId.makeUnsafe(crypto.randomUUID()),
        createdAt: timestamp,
        itemId: undefined,
        turnId: undefined,
        requestId: reqId,
        providerRefs: undefined,
        raw: { source: "openhands.event", data: event },
        payload: {
          questions: [
            {
              questionId: reqId,
              type: "approval",
              description: "Approval request",
              payload: request ?? {},
            },
          ],
        },
      };
    }

    default:
      // Unknown event type - log but don't fail
      return {
        type: "runtime.warning",
        provider: PROVIDER,
        eventId: EventId.makeUnsafe(crypto.randomUUID()),
        createdAt: timestamp,
        itemId: undefined,
        turnId: undefined,
        requestId: undefined,
        providerRefs: undefined,
        raw: { source: "openhands.event", data: event },
        payload: {
          message: `Unknown OpenHands event type: ${eventType}`,
        },
      };
  }
}

function makeOpenHandsAdapterLive(
  options: OpenHandsAdapterLiveOptions,
): OpenHandsAdapterShape {
  let manager: OpenHandsAppServerManager;
  let eventQueue: Queue.Queue<ProviderRuntimeEvent>;
  let logger: EventNdjsonLogger;

  const ensureManager = (): OpenHandsAppServerManager => {
    if (!manager) {
      if (options.makeManager) {
        manager = options.makeManager();
      } else if (options.manager) {
        manager = options.manager;
      } else {
        manager = new OpenHandsAppServerManager();
      }
    }
    return manager;
  };

  const ensureLogger = (): EventNdjsonLogger => {
    if (!logger) {
      if (options.nativeEventLogger) {
        logger = options.nativeEventLogger;
      } else if (options.nativeEventLogPath) {
        logger = makeEventNdjsonLogger({ path: options.nativeEventLogPath });
      } else {
        logger = makeEventNdjsonLogger({ path: `/tmp/openhands-events-${Date.now()}.jsonl` });
      }
    }
    return logger;
  };

  const ensureQueue = (): Queue.Queue<ProviderRuntimeEvent> => {
    if (!eventQueue) {
      eventQueue = Queue.unbounded<ProviderRuntimeEvent>();
    }
    return eventQueue;
  };

  return {
    get provider() {
      return PROVIDER;
    },

    get capabilities() {
      return {
        sessionModelSwitch: "in-session",
      };
    },

    startSession: (input) =>
      Effect.tryPromise({
        try: async () => {
          const mgr = ensureManager();
          const sessionInput: OpenHandsAppServerStartSessionInput = {
            threadId: input.threadId,
            cwd: input.cwd,
            model: input.model,
            modelOptions: input.modelOptions,
            providerOptions: input.providerOptions,
            runtimeMode: input.runtimeMode,
            approvalPolicy: input.approvalPolicy,
          };
          const session = await mgr.startSession(sessionInput);

          // Start streaming events from the manager
          const queue = ensureQueue();
          const eventLogger = ensureLogger();

          // Start background task to stream events from the manager
          (async () => {
            try {
              for await (const event of mgr.streamEvents(input.threadId)) {
                const providerEvent = mapOpenHandsEventToProviderEvent(event);
                if (providerEvent) {
                  Queue.offer(queue, providerEvent);
                  eventLogger.log(providerEvent).catch(console.error);
                }
              }
            } catch (error) {
              console.error("Error streaming events:", error);
            }
          })();

          return session;
        },
        catch: (cause) =>
          new ProviderAdapterProcessError({
            provider: PROVIDER,
            detail: toMessage(cause, "Failed to start OpenHands session"),
            cause,
          }),
      }),

    sendTurn: (input) =>
      Effect.tryPromise({
        try: async () => {
          const mgr = ensureManager();
          return await mgr.sendTurn({
            threadId: input.threadId,
            input: input.input,
            attachments: input.attachments,
            model: input.model,
            modelOptions: input.modelOptions,
            interactionMode: input.interactionMode,
          });
        },
        catch: (cause) => toRequestError(input.threadId, "sendTurn", cause),
      }),

    interruptTurn: (threadId, turnId) =>
      Effect.tryPromise({
        try: async () => {
          const mgr = ensureManager();
          await mgr.interruptTurn(threadId, turnId);
        },
        catch: (cause) => toRequestError(threadId, "interruptTurn", cause),
      }),

    respondToRequest: (threadId, requestId, decision) =>
      Effect.tryPromise({
        try: async () => {
          const mgr = ensureManager();
          await mgr.respondToApprovalRequest(threadId, requestId, decision);
        },
        catch: (cause) => toRequestError(threadId, "respondToRequest", cause),
      }),

    respondToUserInput: (threadId, requestId, answers) =>
      Effect.tryPromise({
        try: async () => {
          const mgr = ensureManager();
          await mgr.respondToUserInput(threadId, requestId, answers);
        },
        catch: (cause) => toRequestError(threadId, "respondToUserInput", cause),
      }),

    stopSession: (threadId) =>
      Effect.tryPromise({
        try: async () => {
          const mgr = ensureManager();
          mgr.stopSession(threadId);
        },
        catch: (cause) => toRequestError(threadId, "stopSession", cause),
      }),

    listSessions: () =>
      Effect.sync(() => {
        const mgr = ensureManager();
        return mgr.listSessions();
      }),

    hasSession: (threadId) =>
      Effect.sync(() => {
        const mgr = ensureManager();
        return mgr.hasSession(threadId);
      }),

    readThread: (threadId) =>
      Effect.tryPromise({
        try: async () => {
          const mgr = ensureManager();
          return await mgr.readThread(threadId);
        },
        catch: (cause) => toRequestError(threadId, "readThread", cause),
      }),

    rollbackThread: (threadId, numTurns) =>
      Effect.tryPromise({
        try: async () => {
          const mgr = ensureManager();
          return await mgr.rollbackThread(threadId, numTurns);
        },
        catch: (cause) => toRequestError(threadId, "rollbackThread", cause),
      }),

    stopAll: () =>
      Effect.sync(() => {
        const mgr = ensureManager();
        mgr.stopAll();
      }),

    get streamEvents() {
      const queue = ensureQueue();
      return Stream.fromQueue(queue, { capacity: 1000 });
    },
  };
}

export function makeOpenHandsAdapterLive(options?: OpenHandsAdapterLiveOptions) {
  // Build the service implementation - use a single queue instance
  const eventQueueRef: {
    current?: Queue.Queue<{
      readonly provider: "openhands";
      readonly payload: unknown;
      readonly eventId: string & Brand<"EventId">;
      readonly threadId: string & Brand<"ThreadId">;
      readonly timestamp: number;
      readonly runId?: string & Brand<"RunId">;
      readonly _tag: string;
      readonly raw?: unknown;
    }>;
  } = { current: undefined };

  const ensureQueue = () => {
    if (!eventQueueRef.current) {
      eventQueueRef.current = Queue.unbounded();
    }
    return eventQueueRef.current;
  };

  return {
    provide: () => {
      const queue = ensureQueue();
      return {
        queue,
        streamEvents: Stream.fromQueue(queue, { capacity: 1000 }),
      };
    },
    get streamEvents() {
      const queue = ensureQueue();
      return Stream.fromQueue(queue, { capacity: 1000 });
    },
  };
}

export const OpenHandsAdapterLive = Layer.effect(
  OpenHandsAdapter,
  Effect.gen(function* () {
    const config = yield* ServerConfig;
    const logPath = `${config.logging.eventLogDir}/openhands-events-${Date.now()}.jsonl`;

    return makeOpenHandsAdapterLive({
      nativeEventLogPath: logPath,
    });
  }),
);
