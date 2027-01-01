import { useAtomValue } from "@effect/atom-react";
import type { ScopedThreadRef } from "@t3tools/contracts/environment";
import { useGT } from "gt-react-native";
import { View } from "react-native";

import { Button } from "../../components/ui/Button";
import { appAtomRegistry } from "../../state/atom-registry";
import { threadFamilies } from "../../state/threads";

type Target = Pick<ScopedThreadRef, "environmentId" | "threadId">;

/** Reads the next page of a thread's older subagents, while there are any left to read. */
export const loadOlderSubagents = ({ environmentId, threadId }: Target) =>
  threadFamilies.loadOlderSubagents(appAtomRegistry, environmentId, threadId);

export const useOlderSubagents = ({ environmentId, threadId }: Target) =>
  useAtomValue(threadFamilies.olderSubagentsAtom(environmentId, threadId));

/** The list loads the next page itself, unless a page failed or added no rows. */
export function LoadOlderSubagents({ environmentId, threadId }: Target) {
  const gt = useGT();
  const older = useOlderSubagents({ environmentId, threadId });
  if (older.next === undefined) return null;
  return (
    <View className="items-center py-4">
      <Button
        label={
          older.status === "pending"
            ? gt`Loading…`
            : older.status === "failed"
              ? gt`Retry`
              : gt`Load more`
        }
        disabled={older.status === "pending"}
        onPress={() => loadOlderSubagents({ environmentId, threadId })}
      />
    </View>
  );
}
