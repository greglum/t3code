import {
  forkSession,
  getSessionMessages,
  getSubagentMessages,
} from "@anthropic-ai/claude-agent-sdk";
import * as Schema from "effect/Schema";

// Bundled import.meta.main is always true; imports must have no side effects.
const decodeHistoryOptions = Schema.decodeSync(
  Schema.fromJsonString(
    Schema.Struct({
      dir: Schema.optionalKey(Schema.String),
      includeSystemMessages: Schema.optionalKey(Schema.Boolean),
      upToMessageId: Schema.optionalKey(Schema.String),
      title: Schema.optionalKey(Schema.String),
      agentId: Schema.optionalKey(Schema.String),
      limit: Schema.optionalKey(Schema.Number),
      readHead: Schema.optionalKey(Schema.Boolean),
    }),
  ),
);

// Resuming reads only row shapes, ids and short markers. Whole screenshots and tool output
// would cost the server gigabytes.
const MAX_HISTORY_TEXT_LENGTH = 256;
const trimHistoryText = (key: string, value: unknown) =>
  typeof value === "string" && value.length > MAX_HISTORY_TEXT_LENGTH && key !== "uuid"
    ? value.slice(0, MAX_HISTORY_TEXT_LENGTH)
    : value;

function encodeTrimmedHistory(messages: unknown): string {
  try {
    return JSON.stringify(messages, trimHistoryText);
  } catch {
    // The replacer runs out of stack on nesting that plain JSON.stringify can write.
    return JSON.stringify(messages);
  }
}

export async function runClaudeHistoryWorker(
  method: string | undefined,
  sessionId: string | undefined,
  rawOptions: string | undefined,
): Promise<void> {
  const { agentId, readHead = true, ...options } = decodeHistoryOptions(rawOptions ?? "{}");
  if (!sessionId) throw new Error("Claude history session id is required.");
  const result =
    method === "getSessionMessages"
      ? await getSessionMessages(sessionId, options)
      : method === "forkSession"
        ? await forkSession(sessionId, options).then(async (forked) => {
            if (!readHead) return forked;
            const headMessageId = await getSessionMessages(forked.sessionId, options)
              .then((messages) => messages.at(-1)?.uuid)
              .catch(() => undefined);
            return headMessageId === undefined ? forked : { ...forked, headMessageId };
          })
        : method === "getSubagentMessages" && agentId !== undefined
          ? await getSubagentMessages(sessionId, agentId, options)
          : (() => {
              throw new Error("Unknown Claude history operation.");
            })();
  process.stdout.write(
    method === "getSessionMessages" ? encodeTrimmedHistory(result) : JSON.stringify(result),
  );
}
