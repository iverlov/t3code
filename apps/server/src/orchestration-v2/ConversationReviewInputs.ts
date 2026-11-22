import type { OrchestrationV2ConversationMessage } from "@t3tools/contracts";
import * as Schema from "effect/Schema";

const encode = Schema.encodeEffect(Schema.fromJsonString(Schema.Unknown));

export const encodeInputs = (messages: ReadonlyArray<OrchestrationV2ConversationMessage>) =>
  encode(
    messages
      .filter((message) => message.role === "user" || message.role === "system")
      .map((message) => ({
        id: message.id,
        role: message.role,
        text: message.text,
        createdBy: message.createdBy,
        creationSource: message.creationSource,
        senderThreadId: message.senderThreadId ?? null,
        attachments: message.attachments,
      })),
  );
