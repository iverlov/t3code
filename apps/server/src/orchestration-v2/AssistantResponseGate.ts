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
  ReadonlyArray<{ readonly id: MessageId; readonly text: string }>,
  AssistantResponseReviewError | AssistantResponseReviewSuperseded
>;

interface Batch {
  readonly turn: Turn;
  readonly events: Map<string, Event>;
  reviewing: boolean;
  invalidated: boolean;
  overflow: boolean;
  settled: boolean;
  characters: number;
  terminal?: Terminal;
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
  const byThread = (threadId: ThreadId) =>
    [...batches.values()].filter((batch) => batch.turn.threadId === threadId);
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
        "The response was withheld because review did not approve the current draft. No draft text was displayed.",
    }),
  });
  // Per-event operations share the enclosing stream span.
  const publish = Effect.fnUntraced(function* (batch: Batch) {
    const terminal = batch.terminal!;
    const messages = [...batch.events.values()].flatMap((event) =>
      event.type === "message.updated" ? [event.message] : [],
    );
    const items = [...batch.events.values()].flatMap((event) =>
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
      return yield* review({ turn: batch.turn, messages });
    }).pipe(Effect.timeout("2 minutes"), Effect.exit);
    const approved = yield* Effect.gen(function* () {
      if (Exit.isFailure(result)) {
        if (Option.exists(Cause.findErrorOption(result.cause), isSuperseded))
          batch.invalidated = true;
        return undefined;
      }
      const replacements = new Map(result.value.map((message) => [message.id, message.text]));
      if (
        replacements.size !== messages.length ||
        result.value.length !== messages.length ||
        !messages.every((message) => typeof replacements.get(message.id) === "string")
      ) {
        return undefined;
      }
      return yield* Effect.forEach([...batch.events.values()], (event) =>
        Effect.gen(function* (): Effect.fn.Return<Event> {
          if (event.type === "message.updated") {
            const text = replacements.get(event.message.id)!;
            const originalTextHash = yield* digests.digestHex(
              Digest.sha256,
              new TextEncoder().encode(event.message.text),
            );
            const publishedTextHash = yield* digests.digestHex(
              Digest.sha256,
              new TextEncoder().encode(text),
            );
            return {
              ...event,
              message: {
                ...event.message,
                text,
                streaming: false,
                responseReview: { originalTextHash, publishedTextHash },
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
              },
            };
          return event;
        }),
      );
    });
    yield* Effect.gen(function* () {
      if (batch.settled) return;
      batch.settled = true;
      if (batch.invalidated) yield* Queue.offer(output, cancelled(terminal));
      else if (approved === undefined) yield* Queue.offer(output, failed(terminal));
      else yield* Queue.offerAll(output, [...approved, terminal]);
    }).pipe(permit.withPermits(1));
    batch.events.clear();
    if (batches.get(batch.turn.runId) === batch) batches.delete(batch.turn.runId);
  });
  const invalidate = Effect.fn("AssistantResponseGate.invalidate")(function* (threadId: ThreadId) {
    yield* Effect.gen(function* () {
      for (const batch of byThread(threadId))
        if (batch.reviewing && !batch.settled) {
          batch.invalidated = true;
          batch.settled = true;
          if (batch.terminal !== undefined) yield* Queue.offer(output, cancelled(batch.terminal));
        }
    }).pipe(permit.withPermits(1));
  });
  // Buffer whole snapshots once; token-by-token updates must not grow the retained queue.
  const handle = Effect.fnUntraced(function* (event: Event) {
    let batch: Batch | undefined;
    let key: string | undefined;
    if (event.type === "message.updated" && event.message.role === "assistant") {
      batch = event.message.runId === null ? undefined : batches.get(event.message.runId);
      key = `message:${event.message.id}`;
    } else if (event.type === "turn_item.updated" && event.turnItem.type === "assistant_message") {
      batch = event.turnItem.runId === null ? undefined : batches.get(event.turnItem.runId);
      key = `item:${event.turnItem.id}`;
    } else if (event.type === "node.updated" && event.node.kind === "assistant_message") {
      batch = event.node.runId === null ? undefined : batches.get(event.node.runId);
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
        batch.reviewing = true;
        if (event.status !== "completed" || (batch.events.size === 0 && !batch.overflow)) {
          batch.events.clear();
          batch.settled = true;
          yield* Queue.offer(output, event);
          batches.delete(batch.turn.runId);
          return;
        }
        const fiber = yield* publish(batch).pipe(Effect.forkScoped);
        reviews.add(fiber);
        fiber.addObserver(() => reviews.delete(fiber));
        return;
      }
    } else if (event.type === "message.updated" && event.message.role === "user") {
      yield* invalidate(event.message.threadId);
    } else if (event.type === "prompt_suggestion.updated") {
      return;
    }
    if (key !== undefined) {
      // Unowned and post-terminal assistant snapshots cannot bypass review.
      if (batch === undefined || batch.reviewing || batch.overflow) return;
      const size = eventCharacters(event);
      const previous = batch.events.get(key);
      batch.characters += size - (previous === undefined ? 0 : eventCharacters(previous));
      if (batch.characters > MAX_BUFFER_CHARACTERS || batch.events.size > 4096) {
        batch.overflow = true;
        batch.events.clear();
      } else batch.events.set(key, event);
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
    steerTurn: (input) => invalidate(input.threadId).pipe(Effect.andThen(runtime.steerTurn(input))),
    interruptTurn: (input) =>
      Effect.forEach(
        [...batches.values()].filter(
          (batch) => batch.turn.providerThread.id === input.providerThread.id,
        ),
        (batch) => invalidate(batch.turn.threadId),
      ).pipe(Effect.andThen(runtime.interruptTurn(input))),
  } satisfies ProviderAdapter.ProviderAdapterV2SessionRuntime;
});
