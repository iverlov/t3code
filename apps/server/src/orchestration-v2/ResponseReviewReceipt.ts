import type {
  MessageId,
  OrchestrationV2TurnItem,
  RunId,
  ThreadId,
  NodeId,
  ProviderThreadId,
  ProviderTurnId,
  ProviderDriverKind,
} from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import { makeProviderFailure } from "@t3tools/provider-core/server/failure";
import type * as DateTime from "effect/DateTime";

export const withheld = (input: {
  readonly driver: ProviderDriverKind;
  readonly threadId: ThreadId;
  readonly runId: RunId;
  readonly nodeId: NodeId;
  readonly providerThreadId: ProviderThreadId;
  readonly providerTurnId: ProviderTurnId | null;
  readonly messageIds: ReadonlyArray<MessageId>;
  readonly at: DateTime.Utc;
}): Extract<OrchestrationV2TurnItem, { type: "error" }> => ({
  type: "error",
  id: IdAllocator.derive.turnItemFromProviderItem({
    driver: input.driver,
    nativeItemId: `response-review-withheld:${input.runId}:${[...input.messageIds].sort().join(",")}`,
  }),
  threadId: input.threadId,
  runId: input.runId,
  nodeId: input.nodeId,
  providerThreadId: input.providerThreadId,
  providerTurnId: input.providerTurnId,
  nativeItemRef: null,
  parentItemId: null,
  ordinal: 1,
  status: "failed",
  title: "Response withheld",
  startedAt: input.at,
  completedAt: input.at,
  updatedAt: input.at,
  failure: makeProviderFailure({
    code: "response_review_withheld",
    retryable: false,
    message:
      "An assistant draft was withheld by response review. Earlier published replies remain in the conversation.",
  }),
  responseReviewWithheld: input.messageIds,
});
