/**
 * OpenHandsAppServerManager - Manages OpenHands CLI subprocess sessions.
 *
 * This manager handles spawning the OpenHands CLI, managing sessions, and
 * processing JSONL event streams from the CLI.
 *
 * @module OpenHandsAppServerManager
 */
import { type ChildProcessWithoutNullStreams, spawn, spawnSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { EventEmitter } from "node:events";
import readline from "node:readline";

import {
  ApprovalRequestId,
  EventId,
  ProviderItemId,
  ProviderRequestKind,
  type ProviderUserInputAnswers,
  ThreadId,
  TurnId,
  type ProviderApprovalDecision,
  type ProviderEvent,
  type ProviderSession,
  type ProviderSessionStartInput,
  type ProviderTurnStartResult,
  RuntimeMode,
  ProviderInteractionMode,
  type OpenHandsModelOptions,
  type OpenHandsProviderStartOptions,
  type ProviderApprovalPolicy,
  ProviderKind,
} from "@t3tools/contracts";
import { Effect, ServiceMap } from "effect";

type PendingApprovalRequest = {
  requestId: ApprovalRequestId;
  threadId: ThreadId;
  turnId?: TurnId;
  itemId?: ProviderItemId;
  action: string;
  details: Record<string, unknown>;
};

type PendingUserInputRequest = {
  requestId: ApprovalRequestId;
  threadId: ThreadId;
  turnId?: TurnId;
  itemId?: ProviderItemId;
  question: string;
  options?: string[];
};

interface OpenHandsSessionContext {
  session: ProviderSession;
  child: ChildProcessWithoutNullStreams;
  output: readline.Interface;
  pendingApprovalRequests: Map<ApprovalRequestId, PendingApprovalRequest>;
  pendingUserInputRequests: Map<ApprovalRequestId, PendingUserInputRequest>;
  conversationId: string;
  eventEmitter: EventEmitter;
  stopping: boolean;
}

export interface OpenHandsAppServerStartSessionInput {
  threadId: ThreadId;
  cwd?: string;
  model?: string;
  modelOptions?: OpenHandsModelOptions;
  providerOptions?: OpenHandsProviderStartOptions;
  runtimeMode: RuntimeMode;
  approvalPolicy?: ProviderApprovalPolicy;
}

interface OpenHandsEvent {
  type: string;
  [key: string]: unknown;
}

export class OpenHandsAppServerManager {
  private sessions: Map<ThreadId, OpenHandsSessionContext> = new Map();
  private binaryPath: string = "openhands";

  constructor(binaryPath?: string) {
    if (binaryPath) {
      this.binaryPath = binaryPath;
    }
  }

  async startSession(input: OpenHandsAppServerStartSessionInput): Promise<ProviderSession> {
    const threadId = input.threadId;
    const conversationId = randomUUID();

    // Build CLI arguments
    const args = [
      "acp",
      "--headless",
      input.runtimeMode === "full-access" ? "--always-approve" : "--llm-approve",
    ];

    // Add model options if provided
    if (input.modelOptions?.model) {
      args.push("--override-with-envs");
    }

    // Start the OpenHands CLI process
    const child = spawn(this.binaryPath, args, {
      cwd: input.cwd ?? process.cwd(),
      stdio: ["pipe", "pipe", "pipe"],
      env: {
        ...process.env,
        ...(input.modelOptions?.apiKey ? { LLM_API_KEY: input.modelOptions.apiKey } : {}),
        ...(input.modelOptions?.baseUrl ? { LLM_BASE_URL: input.modelOptions.baseUrl } : {}),
        ...(input.modelOptions?.model ? { LLM_MODEL: input.modelOptions.model } : {}),
      },
    });

    // Create readline interface for parsing JSONL output
    const output = readline.createInterface({
      input: child.stdout,
      crlfDelay: Infinity,
    });

    const eventEmitter = new EventEmitter();

    // Parse JSONL events from OpenHands CLI
    output.on("line", (line) => {
      try {
        const event = JSON.parse(line) as OpenHandsEvent;
        this.handleEvent(threadId, event, eventEmitter);
      } catch {
        // Ignore non-JSON lines
      }
    });

    // Handle stderr
    child.stderr.on("data", (data) => {
      console.error("[OpenHands stderr]:", data.toString());
    });

    // Handle process exit
    child.on("exit", (code, signal) => {
      const context = this.sessions.get(threadId);
      if (context) {
        this.updateSession(threadId, { status: "closed" });
        eventEmitter.emit("sessionClosed", { code, signal });
      }
    });

    // Create the session object
    const session: ProviderSession = {
      provider: "openhands",
      status: "running",
      runtimeMode: input.runtimeMode,
      cwd: input.cwd,
      model: input.model,
      threadId,
      createdAt: new Date().toISOString(),
      updatedAt: new Date().toISOString(),
    };

    // Store session context
    const context: OpenHandsSessionContext = {
      session,
      child,
      output,
      pendingApprovalRequests: new Map(),
      pendingUserInputRequests: new Map(),
      conversationId,
      eventEmitter,
      stopping: false,
    };

    this.sessions.set(threadId, context);

    return session;
  }

  private handleEvent(
    threadId: ThreadId,
    event: OpenHandsEvent,
    emitter: EventEmitter,
  ): void {
    switch (event.type) {
      case "message":
        emitter.emit("message", event);
        break;
      case "tool_use":
        emitter.emit("toolUse", event);
        break;
      case "tool_result":
        emitter.emit("toolResult", event);
        break;
      case "error":
        emitter.emit("error", event);
        break;
      case "approval_request":
        emitter.emit("approvalRequest", event);
        break;
      case "user_input_request":
        emitter.emit("userInputRequest", event);
        break;
      default:
        emitter.emit("unknown", event);
    }
  }

  async sendTurn(input: {
    threadId: ThreadId;
    input?: string;
    attachments?: Array<{ type: string; url: string }>;
    model?: string;
    modelOptions?: OpenHandsModelOptions;
    interactionMode?: ProviderInteractionMode;
  }): Promise<ProviderTurnStartResult> {
    const context = this.requireSession(input.threadId);

    // Send the input to the OpenHands CLI via stdin
    if (input.input) {
      context.child.stdin.write(input.input + "\n");
    }

    // Create a turn ID
    const turnId = TurnId.makeUnsafe(randomUUID());

    // Update session state
    this.updateSession(input.threadId, {
      status: "running",
      activeTurnId: turnId,
    });

    return {
      threadId: input.threadId,
      turnId,
    };
  }

  async interruptTurn(threadId: ThreadId, turnId?: TurnId): Promise<void> {
    const context = this.requireSession(threadId);

    // Send interrupt signal to OpenHands CLI
    // OpenHands doesn't have a direct interrupt, but we can send a signal
    context.child.kill("SIGINT");

    this.updateSession(threadId, {
      status: "running", // Still running, but interrupted
    });
  }

  async respondToApprovalRequest(
    threadId: ThreadId,
    requestId: ApprovalRequestId,
    decision: ProviderApprovalDecision,
  ): Promise<void> {
    const context = this.requireSession(threadId);
    const approvalRequest = context.pendingApprovalRequests.get(requestId);

    if (!approvalRequest) {
      throw new Error(`Unknown approval request: ${requestId}`);
    }

    // Send response based on decision
    const response = decision === "accept" ? "y" : "n";
    context.child.stdin.write(response + "\n");

    context.pendingApprovalRequests.delete(requestId);
  }

  async respondToUserInput(
    threadId: ThreadId,
    requestId: ApprovalRequestId,
    answers: ProviderUserInputAnswers,
  ): Promise<void> {
    const context = this.requireSession(threadId);
    const userInputRequest = context.pendingUserInputRequests.get(requestId);

    if (!userInputRequest) {
      throw new Error(`Unknown user input request: ${requestId}`);
    }

    // Send the answer to OpenHands CLI
    const answer = Object.values(answers).join("\n");
    context.child.stdin.write(answer + "\n");

    context.pendingUserInputRequests.delete(requestId);
  }

  async readThread(threadId: ThreadId): Promise<{
    threadId: ThreadId;
    turns: Array<{ id: TurnId; items: unknown[] }>;
  }> {
    // OpenHands maintains conversation state internally
    // For now, return basic structure
    return {
      threadId,
      turns: [],
    };
  }

  async rollbackThread(
    threadId: ThreadId,
    numTurns: number,
  ): Promise<{
    threadId: ThreadId;
    turns: Array<{ id: TurnId; items: unknown[] }>;
  }> {
    const context = this.requireSession(threadId);

    // OpenHands doesn't support rollback natively
    // Would need to restart session with conversation resume
    throw new Error("Rollback not yet implemented for OpenHands");
  }

  stopSession(threadId: ThreadId): void {
    const context = this.sessions.get(threadId);
    if (!context) {
      return;
    }

    context.stopping = true;
    context.child.kill("SIGTERM");

    // Give it a moment to terminate gracefully
    setTimeout(() => {
      if (!context.child.killed) {
        context.child.kill("SIGKILL");
      }
    }, 5000);

    this.updateSession(threadId, { status: "closed" });
    this.sessions.delete(threadId);
  }

  listSessions(): ReadonlyArray<ProviderSession> {
    return Array.from(this.sessions.values()).map((ctx) => ctx.session);
  }

  hasSession(threadId: ThreadId): boolean {
    return this.sessions.has(threadId);
  }

  stopAll(): void {
    for (const threadId of this.sessions.keys()) {
      this.stopSession(threadId);
    }
  }

  // Event streaming - returns async iterator for a specific session
  async *streamEvents(threadId: ThreadId): AsyncGenerator<Record<string, unknown>> {
    const context = this.sessions.get(threadId);
    if (!context) {
      throw new Error(`Unknown session: ${threadId}`);
    }

    // Create a queue-based approach for event streaming
    const eventQueue: Array<Record<string, unknown>> = [];

    const handleEvent = (event: Record<string, unknown>) => {
      eventQueue.push(event);
    };

    // Listen to all event types
    context.eventEmitter.on("message", handleEvent);
    context.eventEmitter.on("toolUse", handleEvent);
    context.eventEmitter.on("toolResult", handleEvent);
    context.eventEmitter.on("error", handleEvent);
    context.eventEmitter.on("approvalRequest", handleEvent);
    context.eventEmitter.on("userInputRequest", handleEvent);

    try {
      // Yield events as they become available
      while (context.session.status !== "closed") {
        while (eventQueue.length > 0) {
          const event = eventQueue.shift()!;
          yield event;
        }
        // Small delay to prevent tight loop
        await new Promise((resolve) => setTimeout(resolve, 50));
      }
      // Yield any remaining events
      while (eventQueue.length > 0) {
        const event = eventQueue.shift()!;
        yield event;
      }
    } finally {
      // Clean up listeners
      context.eventEmitter.off("message", handleEvent);
      context.eventEmitter.off("toolUse", handleEvent);
      context.eventEmitter.off("toolResult", handleEvent);
      context.eventEmitter.off("error", handleEvent);
      context.eventEmitter.off("approvalRequest", handleEvent);
      context.eventEmitter.off("userInputRequest", handleEvent);
    }
  }

  private requireSession(threadId: ThreadId): OpenHandsSessionContext {
    const context = this.sessions.get(threadId);
    if (!context) {
      throw new Error(`Unknown session: ${threadId}`);
    }
    if (context.session.status === "closed") {
      throw new Error(`Session is closed: ${threadId}`);
    }
    return context;
  }

  private updateSession(threadId: ThreadId, updates: Partial<ProviderSession>): void {
    const context = this.sessions.get(threadId);
    if (context) {
      context.session = {
        ...context.session,
        ...updates,
        updatedAt: new Date().toISOString(),
      };
    }
  }
}
