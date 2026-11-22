import { ModelSelection, type MessageId, isOrchestrationV2WorkActive } from "@t3tools/contracts";
import * as Config from "effect/Config";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as Digest from "effect/crypto/Digest";
import * as ProviderInstanceRegistry from "../provider/ProviderInstanceRegistry.ts";
import * as ProviderInstallationGate from "../provider/ProviderInstallationGate.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as AssistantResponseGate from "./AssistantResponseGate.ts";
import * as ConversationReviewInputs from "./ConversationReviewInputs.ts";

export class ConversationResponseReview extends Context.Service<
  ConversationResponseReview,
  {
    readonly review: AssistantResponseGate.Review | undefined;
  }
>()("t3/orchestration-v2/ConversationResponseReview") {}

const encode = Schema.encodeEffect(Schema.fromJsonString(Schema.Unknown));
const decodeSelection = Schema.decodeEffect(Schema.fromJsonString(ModelSelection));
const isReviewError = Schema.is(AssistantResponseGate.AssistantResponseReviewError);
const isSuperseded = Schema.is(AssistantResponseGate.AssistantResponseReviewSuperseded);

const make = Effect.gen(function* () {
  const registry = yield* ProviderInstanceRegistry.ProviderInstanceRegistry;
  const installation = yield* ProviderInstallationGate.ProviderInstallationGate;
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const digests = yield* Digest.Digest.pipe(Effect.provide(Digest.layerWebCrypto));
  const configuration = yield* Config.String("T3CODE_CONVERSATION_REVIEW_MODEL").pipe(
    Config.withDefault(""),
    Effect.orElseSucceed(() => "{invalid}"),
  );
  if (configuration === "") return ConversationResponseReview.of({ review: undefined });
  const selection = yield* decodeSelection(configuration).pipe(Effect.exit);
  const review: AssistantResponseGate.Review = Effect.fn("ConversationResponseReview.review")(
    function* (input) {
      if (Exit.isFailure(selection))
        return yield* new AssistantResponseGate.AssistantResponseReviewError();
      const instance = yield* registry.getInstance(selection.value.instanceId);
      const generate = instance?.textGeneration.generateConversationReview;
      if (
        generate === undefined ||
        instance?.driverKind !== "codex" ||
        input.turn.runtimePolicy.cwd === null
      )
        return yield* new AssistantResponseGate.AssistantResponseReviewError();
      const readSources = Effect.fn("ConversationResponseReview.readSources")(function* () {
        const projection = yield* projections.getThreadProjection(input.turn.threadId);
        const laterRuns = new Set(
          projection.runs.filter((run) => run.ordinal > input.turn.runOrdinal).map((run) => run.id),
        );
        if (
          projection.messages.some(
            (message) =>
              message.role === "user" && message.runId !== null && laterRuns.has(message.runId),
          )
        )
          return yield* new AssistantResponseGate.AssistantResponseReviewSuperseded();
        const messages = projection.messages.filter(
          (message) =>
            !input.messages.some((candidate) => candidate.id === message.id) &&
            (message.runId !== input.turn.runId ||
              message.role !== "assistant" ||
              message.responseReview !== undefined),
        );
        if (messages.some((message) => message.streaming || message.attachments.length > 0))
          return yield* new AssistantResponseGate.AssistantResponseReviewError();
        const conversation = messages.map((message) => ({
          id: String(message.id),
          role: message.role,
          createdBy: message.createdBy,
          creationSource: message.creationSource,
          senderThreadId: message.senderThreadId ?? null,
          text: message.text,
          transient: false,
        }));
        const evidence = yield* Effect.forEach(
          projection.turnItems.filter((item) => item.type !== "assistant_message"),
          (item) =>
            encode(item).pipe(
              Effect.map((text) => ({
                id: `item:${item.id}`,
                role: "tool",
                createdBy: "agent" as const,
                senderThreadId: null,
                text,
                transient: isOrchestrationV2WorkActive(item.status),
              })),
            ),
        );
        return [...conversation, ...evidence];
      });
      const initialProjection = yield* projections.getThreadProjection(input.turn.threadId);
      const inputState = yield* ConversationReviewInputs.encodeInputs(initialProjection.messages);
      const inputsHash = yield* digests.digestHex(
        Digest.sha256,
        new TextEncoder().encode(inputState),
      );
      const sources = yield* readSources();
      if (!sources.some((source) => source.id === input.turn.message.messageId))
        return yield* new AssistantResponseGate.AssistantResponseReviewError();
      const inputsText = yield* encode(
        sources.filter((source) => source.role === "user" || source.role === "system"),
      );
      let candidate = input.messages.map((message) => ({ id: message.id, text: message.text }));
      const quotedSources = [
        ...sources,
        ...(input.turn.appContext ?? []).map((entry) => ({
          id: `app:${entry.key}`,
          text: entry.text,
        })),
      ];
      const invoke = Effect.fn("ConversationResponseReview.invoke")(function* (
        mode: "review" | "revise",
        findings: unknown = [],
      ) {
        const packet = yield* encode({
          sources: quotedSources,
          candidate,
          findings,
          phase: input.phase ?? "final",
        });
        if (packet.length > 2_000_000)
          return yield* new AssistantResponseGate.AssistantResponseReviewError();
        const packetHash = yield* digests.digestHex(
          Digest.sha256,
          new TextEncoder().encode(packet),
        );
        const result = yield* installation.execute(
          selection.value.instanceId,
          generate({
            cwd: input.turn.runtimePolicy.cwd!,
            packet,
            packetHash,
            mode,
            modelSelection: selection.value,
          }),
        );
        if (
          result.packetHash !== packetHash ||
          result.findings.some(
            (finding) =>
              finding.quote.length === 0 ||
              !quotedSources.some(
                (source) => source.id === finding.sourceId && source.text.includes(finding.quote),
              ),
          )
        )
          return yield* new AssistantResponseGate.AssistantResponseReviewError();
        return result;
      });
      for (let revision = 0; revision <= 2; revision++) {
        const result = yield* invoke("review");
        if (
          result.verdict === "approve" &&
          result.findings.length === 0 &&
          result.messages.length === 0
        ) {
          const latest = yield* readSources();
          if (
            (yield* encode(
              latest.filter((source) => source.role === "user" || source.role === "system"),
            )) !== inputsText ||
            sources.some(
              (source) =>
                !source.transient &&
                !latest.some((current) => current.id === source.id && current.text === source.text),
            )
          )
            return yield* new AssistantResponseGate.AssistantResponseReviewSuperseded();
          const currentProjection = yield* projections.getThreadProjection(input.turn.threadId);
          if (
            (yield* ConversationReviewInputs.encodeInputs(currentProjection.messages)) !==
            inputState
          )
            return yield* new AssistantResponseGate.AssistantResponseReviewSuperseded();
          return candidate.map((message) => ({ ...message, inputsHash }));
        }
        if (result.verdict !== "revise" || result.findings.length === 0 || revision === 2)
          return yield* new AssistantResponseGate.AssistantResponseReviewError();
        if (input.phase === "progress")
          return yield* new AssistantResponseGate.AssistantResponseReviewError();
        if (!["codex", "claudeAgent"].includes(input.turn.providerThread.driver))
          return yield* new AssistantResponseGate.AssistantResponseReviewError();
        const corrected = yield* invoke("revise", result.findings);
        if (
          corrected.verdict !== "revise" ||
          corrected.messages.length !== candidate.length ||
          new Set(corrected.messages.map((message) => message.id)).size !== candidate.length ||
          !candidate.every((message) =>
            corrected.messages.some((replacement) => replacement.id === message.id),
          )
        )
          return yield* new AssistantResponseGate.AssistantResponseReviewError();
        candidate = corrected.messages.map((message) => ({
          ...message,
          id: message.id as MessageId,
        }));
      }
      return yield* new AssistantResponseGate.AssistantResponseReviewError();
    },
    Effect.mapError((cause) =>
      isReviewError(cause) || isSuperseded(cause)
        ? cause
        : new AssistantResponseGate.AssistantResponseReviewError({ cause }),
    ),
  );
  return ConversationResponseReview.of({ review });
});

export const layer = Layer.effect(ConversationResponseReview, make);
