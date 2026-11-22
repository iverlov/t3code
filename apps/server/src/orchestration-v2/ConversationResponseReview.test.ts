import { assert, it } from "@effect/vitest";
import {
  MessageId,
  ProviderDriverKind,
  ProviderInstanceId,
  RunId,
  ThreadId,
  type OrchestrationV2ThreadProjection,
} from "@t3tools/contracts";
import type { ProviderInstance } from "@t3tools/provider-core/server/driver";
import * as TextGenerationOperations from "@t3tools/provider-core/server/textGenerationOperations";
import type { ProviderAdapterV2TurnInput } from "@t3tools/provider-core/server/ProviderAdapter";
import * as ConfigProvider from "effect/ConfigProvider";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Ref from "effect/Ref";
import * as ProviderInstanceRegistry from "../provider/ProviderInstanceRegistry.ts";
import * as ProviderInstallationGate from "../provider/ProviderInstallationGate.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ConversationResponseReview from "./ConversationResponseReview.ts";

const modelSelection = { instanceId: ProviderInstanceId.make("codex"), model: "fixture-reviewer" };
const configuration = { T3CODE_CONVERSATION_REVIEW_MODEL: JSON.stringify(modelSelection) };

it.effect.each([
  "approve",
  "correct",
  "bad-quote",
  "wrong-hash",
  "changed-source",
  "limit",
  "progress-reject",
  "new-evidence",
  "queued-before-review",
] as const)("conversation review validates evidence and fresh revisions (%s)", (outcome) =>
  Effect.gen(function* () {
    const calls = yield* Ref.make<ReadonlyArray<string>>([]);
    const sourceText = yield* Ref.make("Use the approved source.");
    const evidenceReady = yield* Ref.make(false);
    const authorMessageId = MessageId.make("draft");
    const instance = {
      instanceId: modelSelection.instanceId,
      driverKind: ProviderDriverKind.make("codex"),
      continuationIdentity: {
        driverKind: ProviderDriverKind.make("codex"),
        continuationKey: "fixture",
      },
      displayName: undefined,
      enabled: true,
      snapshot: {} as ProviderInstance["snapshot"],
      orchestrationAdapter: {} as ProviderInstance["orchestrationAdapter"],
      textGeneration: {
        ...TextGenerationOperations.fromRunner("Fixture", () =>
          Effect.die("Unexpected fixture operation"),
        ),
        generateConversationReview: (input) =>
          Effect.gen(function* () {
            yield* Ref.update(calls, (values) => [...values, input.mode]);
            const count = (yield* Ref.get(calls)).length;
            if (outcome === "changed-source") yield* Ref.set(sourceText, "The source was edited.");
            if (outcome === "new-evidence") yield* Ref.set(evidenceReady, true);
            const revise =
              (outcome === "correct" && count === 1) ||
              outcome === "limit" ||
              outcome === "bad-quote";
            const rejectProgress = outcome === "progress-reject";
            return {
              packetHash: outcome === "wrong-hash" ? "different" : input.packetHash,
              verdict:
                input.mode === "revise" || revise || rejectProgress
                  ? ("revise" as const)
                  : ("approve" as const),
              messages:
                input.mode === "revise"
                  ? [{ id: authorMessageId, text: "Corrected response" }]
                  : [],
              findings:
                (revise || rejectProgress) && input.mode === "review"
                  ? [
                      {
                        sourceId: "source",
                        quote: outcome === "bad-quote" ? "invented" : "approved source",
                        problem: "The draft contradicts the source.",
                      },
                    ]
                  : [],
            };
          }),
      },
    } satisfies ProviderInstance;
    const layer = ConversationResponseReview.layer.pipe(
      Layer.provide(
        Layer.mergeAll(
          Layer.mock(ProviderInstanceRegistry.ProviderInstanceRegistry)({
            getInstance: () => Effect.succeed(instance),
          }),
          Layer.mock(ProviderInstallationGate.ProviderInstallationGate)({
            execute: (_instanceId, effect) => effect,
          }),
          Layer.mock(ProjectionStore.ProjectionStoreV2)({
            getThreadProjection: () =>
              Effect.all([Ref.get(sourceText), Ref.get(evidenceReady)]).pipe(
                Effect.map(
                  ([text, ready]) =>
                    ({
                      runs: [
                        { id: RunId.make("current-run"), ordinal: 1 },
                        ...(outcome === "queued-before-review"
                          ? [{ id: RunId.make("next-run"), ordinal: 2 }]
                          : []),
                      ],
                      messages: [
                        {
                          id: MessageId.make("source"),
                          role: "user",
                          text,
                          runId: RunId.make("current-run"),
                          createdBy: "user",
                          streaming: false,
                          attachments: [],
                        },
                        ...(outcome === "queued-before-review"
                          ? [
                              {
                                id: MessageId.make("next-source"),
                                role: "user",
                                text: "New direction",
                                runId: RunId.make("next-run"),
                                createdBy: "user",
                                streaming: false,
                                attachments: [],
                              },
                            ]
                          : []),
                      ],
                      turnItems: ready
                        ? [
                            {
                              id: "completed-tool",
                              type: "command_execution",
                              status: "completed",
                              output: "New evidence",
                            },
                          ]
                        : [],
                    }) as unknown as OrchestrationV2ThreadProjection,
                ),
              ),
          }),
        ),
      ),
    );
    const result = yield* Effect.gen(function* () {
      const review = (yield* ConversationResponseReview.ConversationResponseReview).review!;
      return yield* review({
        turn: {
          threadId: ThreadId.make("thread"),
          runId: RunId.make("current-run"),
          runOrdinal: 1,
          providerThread: { driver: ProviderDriverKind.make("claudeAgent") },
          runtimePolicy: { cwd: process.cwd() },
          message: { messageId: MessageId.make("source") },
        } as ProviderAdapterV2TurnInput,
        messages: [
          {
            id: authorMessageId,
            text: "Draft response",
          } as OrchestrationV2ThreadProjection["messages"][number],
        ],
        ...(outcome === "progress-reject" || outcome === "new-evidence"
          ? { phase: "progress" as const }
          : {}),
      });
    }).pipe(
      Effect.provide(layer),
      Effect.provideService(
        ConfigProvider.ConfigProvider,
        ConfigProvider.fromUnknown(configuration),
      ),
      Effect.exit,
    );
    assert.equal(
      Exit.isSuccess(result),
      outcome === "approve" || outcome === "correct" || outcome === "new-evidence",
    );
    if (Exit.isSuccess(result))
      assert.equal(
        result.value[0]?.text,
        outcome === "correct" ? "Corrected response" : "Draft response",
      );
    assert.deepEqual(
      yield* Ref.get(calls),
      outcome === "correct"
        ? ["review", "revise", "review"]
        : outcome === "limit"
          ? ["review", "revise", "review", "revise", "review"]
          : outcome === "queued-before-review"
            ? []
            : ["review"],
    );
  }),
);
