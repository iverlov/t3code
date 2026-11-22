import type { MessageId, OrchestrationV2ConversationMessage, ThreadId } from "@t3tools/contracts";
import * as Cause from "effect/Cause";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Queue from "effect/Queue";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";
import * as Digest from "effect/crypto/Digest";
import * as DateTime from "effect/DateTime";
import * as ResponseReviewReceipt from "./ResponseReviewReceipt.ts";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import { ProviderAdapterTurnStartError } from "@t3tools/provider-core/server/ProviderAdapter";
import { resumeTurnInput } from "@t3tools/provider-core/server/ProviderAdapter";
import { makeProviderFailure } from "@t3tools/provider-core/server/failure";

type Event = ProviderAdapter.ProviderAdapterV2Event;
type Turn = ProviderAdapter.ProviderAdapterV2TurnInput;
type Terminal = Extract<Event, { type: "turn.terminal" }>;

export interface ReviewInput {
  readonly turn: Turn;
  readonly messages: ReadonlyArray<OrchestrationV2ConversationMessage>;
  readonly phase?: "progress" | "final";
}

export class AssistantResponseReviewError extends Schema.TaggedError<AssistantResponseReviewError>()(
  "AssistantResponseReviewError",
  { cause: Schema.optional(Schema.Defect()) },
) {}

export class AssistantResponseReviewSuperseded extends Schema.TaggedError<AssistantResponseReviewSuperseded>()(
  "AssistantResponseReviewSuperseded",
  {},
) {}
const isSuperseded = Schema.is(AssistantResponseReviewSuperseded);

export type Review = (
  input: ReviewInput,
) => Effect.Effect<
  ReadonlyArray<{ readonly id: MessageId; readonly text: string; readonly inputsHash?: string }>,
  AssistantResponseReviewError | AssistantResponseReviewSuperseded
>;

interface Batch {
  readonly turn: Turn;
  readonly events: Map<string, Event>;
  readonly progressFibers: Map<MessageId, Fiber.Fiber<void>>;
  readonly progressChecked: Map<MessageId, string>;
  readonly publishedNodes: Set<string>;
  readonly publishedTexts: Map<MessageId, string>;
  readonly inputMessages: Set<MessageId>;
  readonly drafts: Set<MessageId>;
  readonly reviewPermit: Semaphore.Semaphore;
  readonly providerTurnIds: Set<string>;
  readonly pendingSnapshots: Set<string>;
  readonly backgroundEnds: Map<string, Event>;
  terminalPublished: boolean;
  revision: number;
  reviewing: boolean;
  invalidated: boolean;
  overflow: boolean;
  settled: boolean;
  characters: number;
  terminal?: Terminal;
  terminalKeys?: ReadonlySet<string>;
}

const MAX_BUFFER_CHARACTERS = 2_000_000;
const eventCharacters = (event: Event) =>
  event.type === "message.updated"
    ? event.message.text.length
    : event.type === "turn_item.updated" && event.turnItem.type === "assistant_message"
      ? event.turnItem.text.length
      : 0;

export const wrap = Effect.fn("AssistantResponseGate.wrap")(function* (
  runtime: ProviderAdapter.ProviderAdapterV2SessionRuntime,
  review: Review,
  publishedContext: (threadId: ThreadId) => Effect.Effect<string, AssistantResponseReviewError>,
) {
  const digests = yield* Digest.Digest.pipe(Effect.provide(Digest.layerWebCrypto));
  const output = yield* Queue.unbounded<
    Event,
    ProviderAdapter.ProviderAdapterV2Error | Cause.Done
  >();
  const permit = yield* Semaphore.make(1);
  const batches = new Map<string, Batch>();
  const reviews = new Set<Fiber.Fiber<void>>();
  const pendingTurns = new Set<string>();
  const pendingWork = (batch: Batch) =>
    batch.pendingSnapshots.size > 0 ||
    [...batch.providerTurnIds].some((id) => pendingTurns.has(id));
  const byThread = (threadId: ThreadId) =>
    [...batches.values()].filter((batch) => batch.turn.threadId === threadId);
  const withhold = Effect.fnUntraced(function* (batch: Batch) {
    if (batch.drafts.size === 0) return;
    const turnItem = ResponseReviewReceipt.withheld({
      driver: runtime.driver,
      threadId: batch.turn.threadId,
      runId: batch.turn.runId,
      nodeId: batch.turn.rootNodeId,
      providerThreadId: batch.turn.providerThread.id,
      providerTurnId: batch.terminal?.providerTurnId ?? null,
      messageIds: [...batch.drafts],
      at: yield* DateTime.now,
    });
    batch.drafts.clear();
    yield* Queue.offer(output, { type: "turn_item.updated", driver: runtime.driver, turnItem });
  });
  const cancelled = (terminal: Terminal): Terminal => ({
    type: "turn.terminal",
    driver: terminal.driver,
    providerThreadId: terminal.providerThreadId,
    providerTurnId: terminal.providerTurnId,
    runOrdinal: terminal.runOrdinal,
    status: "cancelled",
    failure: null,
    threadDisposition: terminal.threadDisposition,
  });
  const failed = (terminal: Terminal): Terminal => ({
    type: "turn.terminal",
    driver: terminal.driver,
    providerThreadId: terminal.providerThreadId,
    providerTurnId: terminal.providerTurnId,
    runOrdinal: terminal.runOrdinal,
    failureItemOrdinal: 1,
    status: "failed",
    threadDisposition: terminal.threadDisposition,
    failure: makeProviderFailure({
      code: "response_review_blocked",
      retryable: false,
      message:
        "The current assistant draft was withheld because response review did not approve it.",
    }),
  });
  // Per-event operations share the enclosing stream span.
  const publish = Effect.fnUntraced(function* (batch: Batch): Effect.fn.Return<void> {
    yield* Effect.forEach([...batch.progressFibers.values()], Fiber.join);
    const terminal = batch.terminal!;
    while (batch.events.size > 0 || batch.overflow || batch.invalidated) {
      const buffered = new Map(
        [...batch.events].filter(
          ([key]) => batch.terminalPublished || batch.terminalKeys?.has(key),
        ),
      );
      const ready =
        pendingWork(batch) && !batch.overflow && !batch.invalidated
          ? [...buffered.values()].flatMap((event) =>
              event.type === "message.updated"
                ? (messageSnapshot(batch, event.message.id)?.entries ?? [])
                : [],
            )
          : [...buffered.entries()];
      if (ready.length === 0 && !batch.overflow && !batch.invalidated) break;
      const events = new Map(ready);
      const messages = [...events.values()].flatMap((event) =>
        event.type === "message.updated" ? [event.message] : [],
      );
      const items = [...events.values()].flatMap((event) =>
        event.type === "turn_item.updated" && event.turnItem.type === "assistant_message"
          ? [event.turnItem]
          : [],
      );
      const coherent =
        !batch.overflow &&
        messages.length > 0 &&
        messages.every(
          (message) =>
            !message.streaming &&
            message.attachments.length === 0 &&
            items.some(
              (item) =>
                item.messageId === message.id && !item.streaming && item.text === message.text,
            ),
        ) &&
        items.every((item) =>
          messages.some((message) => message.id === item.messageId && message.text === item.text),
        );
      const result = yield* Effect.gen(function* () {
        if (!coherent || batch.invalidated) {
          yield* Effect.logWarning("conversation-response-review.incomplete", {
            messageCount: messages.length,
            itemCount: items.length,
            overflow: batch.overflow,
            invalidated: batch.invalidated,
          });
          return yield* new AssistantResponseReviewError();
        }
        return yield* review({ turn: batch.turn, messages, phase: "final" });
      }).pipe(Effect.timeout("2 minutes"), Effect.exit);
      const approved = yield* Effect.gen(function* () {
        if (Exit.isFailure(result)) {
          if (Option.exists(Cause.findErrorOption(result.cause), isSuperseded))
            batch.invalidated = true;
          return undefined;
        }
        const replacements = new Map(result.value.map((message) => [message.id, message.text]));
        const inputsHashes = new Map(
          result.value.map((message) => [message.id, message.inputsHash]),
        );
        if (
          replacements.size !== messages.length ||
          result.value.length !== messages.length ||
          !messages.every((message) => typeof replacements.get(message.id) === "string")
        ) {
          return undefined;
        }
        const receipts = new Map(
          yield* Effect.forEach(messages, (message) =>
            Effect.gen(function* () {
              const originalTextHash = yield* digests.digestHex(
                Digest.sha256,
                new TextEncoder().encode(message.text),
              );
              const publishedTextHash = yield* digests.digestHex(
                Digest.sha256,
                new TextEncoder().encode(replacements.get(message.id)!),
              );
              const inputsHash = inputsHashes.get(message.id);
              return [
                message.id,
                {
                  originalTextHash,
                  publishedTextHash,
                  ...(inputsHash === undefined ? {} : { inputsHash }),
                },
              ] as const;
            }),
          ),
        );
        return [...events.values()].map((event): Event => {
          if (event.type === "message.updated") {
            const text = replacements.get(event.message.id)!;
            return {
              ...event,
              message: {
                ...event.message,
                text,
                streaming: false,
                responseReview: receipts.get(event.message.id)!,
              },
            };
          }
          if (event.type === "turn_item.updated" && event.turnItem.type === "assistant_message")
            return {
              ...event,
              turnItem: {
                ...event.turnItem,
                text: replacements.get(event.turnItem.messageId)!,
                streaming: false,
                responseReview: receipts.get(event.turnItem.messageId)!,
              },
            };
          return event;
        });
      });
      yield* Effect.gen(function* () {
        if (batch.settled) return;
        if ([...events].some(([key, event]) => batch.events.get(key) !== event)) return;
        if (batch.invalidated || approved === undefined) {
          batch.settled = true;
          yield* withhold(batch);
          if (!batch.terminalPublished) {
            yield* Queue.offer(output, batch.invalidated ? cancelled(terminal) : failed(terminal));
            batch.terminalPublished = true;
          }
          batch.events.clear();
        } else {
          yield* Queue.offerAll(output, approved);
          for (const event of approved) {
            if (event.type === "message.updated") {
              batch.publishedTexts.set(event.message.id, event.message.text);
              batch.drafts.delete(event.message.id);
              if (event.message.nodeId !== null) batch.publishedNodes.add(event.message.nodeId);
            }
          }
          for (const [key, event] of events) {
            batch.events.delete(key);
            batch.characters -= eventCharacters(event);
          }
        }
      }).pipe(permit.withPermits(1));
      if (batch.settled) break;
    }
    if (!batch.terminalPublished) {
      yield* Queue.offer(output, terminal);
      batch.terminalPublished = true;
    }
    if (
      !batch.settled &&
      batch.events.size > 0 &&
      (!pendingWork(batch) ||
        [...batch.events.values()].some(
          (event) =>
            event.type === "message.updated" &&
            messageSnapshot(batch, event.message.id) !== undefined,
        ))
    ) {
      return yield* publish(batch);
    }
    batch.reviewing = false;
    if (!pendingWork(batch)) {
      yield* Queue.offerAll(output, [...batch.backgroundEnds.values()]);
      batch.settled = true;
      if (batches.get(batch.turn.runId) === batch) batches.delete(batch.turn.runId);
    }
  });
  const flush = Effect.fnUntraced(function* (batch: Batch) {
    if (batch.reviewing) return;
    batch.reviewing = true;
    const fiber = yield* publish(batch).pipe(Effect.forkScoped);
    reviews.add(fiber);
    fiber.addObserver(() => reviews.delete(fiber));
  });
  const messageSnapshot = (batch: Batch, messageId: MessageId) => {
    const message = [...batch.events.values()].find(
      (event) => event.type === "message.updated" && event.message.id === messageId,
    );
    if (
      message?.type !== "message.updated" ||
      message.message.streaming ||
      message.message.attachments.length > 0
    )
      return;
    const items = [...batch.events.values()].filter(
      (event) =>
        event.type === "turn_item.updated" &&
        event.turnItem.type === "assistant_message" &&
        event.turnItem.messageId === messageId,
    );
    if (
      items.length === 0 ||
      items.some(
        (event) =>
          event.type !== "turn_item.updated" ||
          event.turnItem.type !== "assistant_message" ||
          event.turnItem.streaming ||
          event.turnItem.text !== message.message.text,
      )
    )
      return;
    const entries = [...batch.events.entries()].filter(
      ([, event]) =>
        event === message ||
        items.includes(event) ||
        (event.type === "node.updated" && event.node.id === message.message.nodeId),
    );
    return { message, entries };
  };
  const startProgress = Effect.fnUntraced(function* (batch: Batch, messageId: MessageId) {
    if (batch.reviewing || batch.invalidated || batch.progressFibers.has(messageId)) return;
    const snapshot = messageSnapshot(batch, messageId);
    if (batch.terminalPublished && snapshot !== undefined) {
      yield* flush(batch);
      return;
    }
    if (
      snapshot === undefined ||
      batch.progressChecked.get(messageId) === snapshot.message.message.text
    )
      return;
    const work = Effect.gen(function* () {
      while (!batch.reviewing && !batch.invalidated) {
        const current = messageSnapshot(batch, messageId);
        if (
          current === undefined ||
          batch.progressChecked.get(messageId) === current.message.message.text
        )
          return;
        const text = current.message.message.text;
        const revision = batch.revision;
        batch.progressChecked.set(messageId, text);
        const result = yield* review({
          turn: batch.turn,
          messages: [current.message.message],
          phase: "progress",
        }).pipe(Effect.timeout("2 minutes"), Effect.exit);
        if (revision !== batch.revision) return;
        const latest = messageSnapshot(batch, messageId);
        if (latest?.message.message.text !== text) continue;
        if (Exit.isFailure(result)) {
          if (Option.exists(Cause.findErrorOption(result.cause), isSuperseded))
            batch.invalidated = true;
          return;
        }
        if (
          result.value.length !== 1 ||
          result.value[0]?.id !== messageId ||
          result.value[0].text !== text
        )
          return;
        const hash = yield* digests.digestHex(Digest.sha256, new TextEncoder().encode(text));
        const inputsHash = result.value[0].inputsHash;
        const responseReview = {
          originalTextHash: hash,
          publishedTextHash: hash,
          ...(inputsHash === undefined ? {} : { inputsHash }),
        };
        yield* Effect.gen(function* () {
          const ready = messageSnapshot(batch, messageId);
          if (
            batch.invalidated ||
            batch.settled ||
            revision !== batch.revision ||
            ready?.message.message.text !== text
          )
            return;
          const approved = ready.entries.map(([, event]): Event =>
            event.type === "message.updated"
              ? {
                  ...event,
                  message: {
                    ...event.message,
                    responseReview,
                  },
                }
              : event.type === "turn_item.updated" && event.turnItem.type === "assistant_message"
                ? { ...event, turnItem: { ...event.turnItem, responseReview } }
                : event,
          );
          for (const [key, event] of ready.entries) {
            batch.events.delete(key);
            batch.characters -= eventCharacters(event);
          }
          batch.publishedTexts.set(messageId, text);
          batch.drafts.delete(messageId);
          if (ready.message.message.nodeId !== null)
            batch.publishedNodes.add(ready.message.message.nodeId);
          yield* Queue.offerAll(output, approved);
        }).pipe(permit.withPermits(1));
        return;
      }
    }).pipe(batch.reviewPermit.withPermits(1));
    const fiber = yield* work.pipe(Effect.forkScoped);
    batch.progressFibers.set(messageId, fiber);
    reviews.add(fiber);
    fiber.addObserver(() => {
      batch.progressFibers.delete(messageId);
      reviews.delete(fiber);
    });
  });
  const invalidate = Effect.fn("AssistantResponseGate.invalidate")(function* (
    threadId: ThreadId,
    messageId?: MessageId,
  ) {
    yield* Effect.gen(function* () {
      for (const batch of byThread(threadId)) {
        if (messageId !== undefined && batch.inputMessages.has(messageId)) continue;
        if (messageId !== undefined) batch.inputMessages.add(messageId);
        yield* withhold(batch);
        if (batch.reviewing && !batch.settled) {
          batch.invalidated = true;
          batch.settled = true;
          if (batch.terminal !== undefined && !batch.terminalPublished) {
            yield* Queue.offer(output, cancelled(batch.terminal));
            batch.terminalPublished = true;
          }
        } else if (!batch.settled) {
          batch.revision++;
          batch.events.clear();
          batch.characters = 0;
        }
      }
    }).pipe(permit.withPermits(1));
  });
  // Buffer whole snapshots once; token-by-token updates must not grow the retained queue.
  const handle = Effect.fnUntraced(function* (event: Event) {
    let batch: Batch | undefined;
    let key: string | undefined;
    if (event.type === "background_work.updated") {
      if (event.pending) pendingTurns.add(event.providerTurnId);
      else pendingTurns.delete(event.providerTurnId);
      const owner = [...batches.values()].find((entry) =>
        entry.providerTurnIds.has(event.providerTurnId),
      );
      if (!event.pending && owner !== undefined) {
        owner.backgroundEnds.set(`turn:${event.providerTurnId}`, event);
        if (owner.terminal !== undefined) yield* flush(owner);
        return;
      }
    } else if (event.type === "provider_thread.updated") {
      for (const owner of [...batches.values()].filter(
        (entry) => entry.turn.providerThread.id === event.providerThread.id,
      )) {
        const key = `thread:${event.providerThread.id}`;
        const pending =
          event.pendingBackgroundWork === true ||
          (event.providerThread.pendingBackgroundTasks?.length ?? 0) > 0;
        if (pending) owner.pendingSnapshots.add(key);
        else if (owner.pendingSnapshots.has(key)) {
          owner.pendingSnapshots.delete(key);
          owner.backgroundEnds.set(key, event);
          if (owner.terminal !== undefined) yield* flush(owner);
          return;
        }
      }
    } else if (event.type === "provider_turn.updated") {
      for (const owner of batches.values()) {
        if (
          owner.turn.providerThread.id === event.providerTurn.providerThreadId &&
          owner.turn.attemptId === event.providerTurn.runAttemptId
        )
          owner.providerTurnIds.add(event.providerTurn.id);
      }
    } else if (event.type === "message.updated" && event.message.role === "assistant") {
      batch = event.message.runId === null ? undefined : batches.get(event.message.runId);
      if (batch?.publishedTexts.get(event.message.id) === event.message.text) return;
      key = `message:${event.message.id}`;
    } else if (event.type === "turn_item.updated" && event.turnItem.type === "assistant_message") {
      batch = event.turnItem.runId === null ? undefined : batches.get(event.turnItem.runId);
      if (event.turnItem.providerTurnId !== null)
        batch?.providerTurnIds.add(event.turnItem.providerTurnId);
      if (batch?.publishedTexts.get(event.turnItem.messageId) === event.turnItem.text) return;
      key = `item:${event.turnItem.id}`;
    } else if (event.type === "node.updated" && event.node.kind === "assistant_message") {
      batch = event.node.runId === null ? undefined : batches.get(event.node.runId);
      if (batch?.publishedNodes.has(event.node.id)) {
        yield* Queue.offer(output, event);
        return;
      }
      key = `node:${event.node.id}`;
    } else if (event.type === "turn.terminal") {
      batch = [...batches.values()].find(
        (candidate) =>
          candidate.turn.providerThread.id === event.providerThreadId &&
          candidate.turn.runOrdinal === event.runOrdinal,
      );
      if (batch !== undefined) {
        if (batch.reviewing) return;
        batch.terminal = event;
        batch.terminalKeys = new Set(batch.events.keys());
        batch.providerTurnIds.add(event.providerTurnId);
        if (event.status !== "completed") {
          yield* withhold(batch);
          batch.events.clear();
          batch.settled = true;
          yield* Queue.offer(output, event);
          batches.delete(batch.turn.runId);
          return;
        }
        yield* flush(batch);
        return;
      }
    } else if (event.type === "message.updated" && event.message.role === "user") {
      yield* invalidate(event.message.threadId, event.message.id);
    } else if (event.type === "prompt_suggestion.updated") {
      return;
    }
    if (key !== undefined) {
      // Unowned and post-terminal assistant snapshots cannot bypass review.
      if (batch === undefined || batch.settled || batch.overflow) return;
      if (event.type === "message.updated") batch.drafts.add(event.message.id);
      else if (event.type === "turn_item.updated" && event.turnItem.type === "assistant_message")
        batch.drafts.add(event.turnItem.messageId);
      const size = eventCharacters(event);
      const previous = batch.events.get(key);
      batch.characters += size - (previous === undefined ? 0 : eventCharacters(previous));
      if (batch.characters > MAX_BUFFER_CHARACTERS || batch.events.size > 4096) {
        batch.overflow = true;
        batch.events.clear();
      } else {
        batch.events.set(key, event);
        if (event.type === "message.updated") yield* startProgress(batch, event.message.id);
        else if (event.type === "turn_item.updated" && event.turnItem.type === "assistant_message")
          yield* startProgress(batch, event.turnItem.messageId);
      }
      return;
    }
    yield* Queue.offer(output, event);
  });
  yield* runtime.events.pipe(
    Stream.runForEach(handle),
    Effect.exit,
    Effect.flatMap((exit) =>
      Effect.forEach([...reviews], Fiber.join).pipe(
        Effect.andThen(
          Exit.isFailure(exit) ? Queue.failCause(output, exit.cause) : Queue.end(output),
        ),
      ),
    ),
    Effect.forkScoped,
  );
  const prepareTurn = Effect.fn("AssistantResponseGate.prepareTurn")(function* (input: Turn) {
    yield* invalidate(input.threadId);
    const context = yield* publishedContext(input.threadId).pipe(
      Effect.mapError(
        (cause) =>
          new ProviderAdapterTurnStartError({
            driver: runtime.driver,
            threadId: input.threadId,
            providerThreadId: input.providerThread.id,
            runId: input.runId,
            cause,
          }),
      ),
    );
    batches.set(input.runId, {
      turn: input,
      events: new Map(),
      progressFibers: new Map(),
      progressChecked: new Map(),
      publishedNodes: new Set(),
      publishedTexts: new Map(),
      inputMessages: new Set([input.message.messageId]),
      drafts: new Set(),
      reviewPermit: yield* Semaphore.make(1),
      providerTurnIds: new Set(),
      pendingSnapshots: new Set(),
      backgroundEnds: new Map(),
      terminalPublished: false,
      revision: 0,
      reviewing: false,
      invalidated: false,
      overflow: false,
      settled: false,
      characters: 0,
    });
    return {
      ...input,
      appContext: [
        ...(input.appContext ?? []),
        ...(context === ""
          ? []
          : [{ key: "conversation-review:published-history", text: context }]),
      ],
    };
  });
  return {
    ...runtime,
    get providerSession() {
      return runtime.providerSession;
    },
    events: Stream.fromQueue(output),
    startTurn: (input) => prepareTurn(input).pipe(Effect.flatMap(runtime.startTurn)),
    ...(runtime.resumeTurn === undefined
      ? {}
      : {
          resumeTurn: (input: ProviderAdapter.ProviderAdapterV2ResumeTurnInput) =>
            prepareTurn(resumeTurnInput(input)).pipe(
              Effect.flatMap((prepared) =>
                runtime.resumeTurn!({ ...input, appContext: prepared.appContext }),
              ),
            ),
        }),
    ...(runtime.compactThread === undefined
      ? {}
      : {
          compactThread: (input: Turn) =>
            prepareTurn(input).pipe(Effect.flatMap(runtime.compactThread!)),
        }),
    steerTurn: (input) =>
      invalidate(input.threadId, input.message.messageId).pipe(
        Effect.andThen(runtime.steerTurn(input)),
      ),
    interruptTurn: (input) =>
      Effect.forEach(
        [...batches.values()].filter(
          (batch) => batch.turn.providerThread.id === input.providerThread.id,
        ),
        (batch) => invalidate(batch.turn.threadId),
      ).pipe(Effect.andThen(runtime.interruptTurn(input))),
  } satisfies ProviderAdapter.ProviderAdapterV2SessionRuntime;
});
