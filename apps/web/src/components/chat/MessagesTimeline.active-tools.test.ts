import { MessageId, RunId } from "@t3tools/contracts";
import { describe, expect, it } from "vite-plus/test";
import type { TimelineEntry } from "../../session-logic";
import {
  computeStableMessagesTimelineRows,
  deriveMessagesTimelineRows,
  deriveMessagesTimelineRowsWithState,
  liveWorkEntryLabel,
  type MessagesTimelineRowsInput,
} from "./MessagesTimeline.logic";

describe("long active tool groups", () => {
  it.each([false, true])(
    "preserves chronological order and the latest activity, expanded=%s",
    (expanded) => {
      const runId = RunId.make("long-active-run");
      const createdAt = "2026-10-12T00:00:00Z";
      const timelineEntries = Array.from({ length: 1_000 }, (_, index) => ({
        id: `work-entry-${index}`,
        kind: "work" as const,
        createdAt,
        entry: {
          id: `work-${index}`,
          createdAt,
          runId,
          label: `Tool ${index}`,
          tone: index % 2 === 0 ? ("thinking" as const) : ("tool" as const),
          itemType: index % 2 === 0 ? ("reasoning" as const) : ("command_execution" as const),
          ...(index % 2 === 0 ? { detail: `Thought ${index}` } : {}),
          toolLifecycleStatus: index === 999 ? ("inProgress" as const) : ("completed" as const),
        },
      }));
      const rows = deriveMessagesTimelineRows({
        timelineEntries,
        isWorking: true,
        runningRunId: runId,
        activeTurnStartedAt: createdAt,
        turnDiffSummaries: [],
        supportsConversationRollback: false,
        expandedWorkGroupIds: new Set(expanded ? ["work-group:work-entry-0"] : []),
      });
      const live = rows.find((row) => row.kind === "work-live");
      expect(live).toBeDefined();
      expect(live?.entry.id).toBe("work-999");
      expect(live && liveWorkEntryLabel(live.entry, undefined, live.active)).toContain("999");
      expect(live?.thought?.id).toBe("work-998");
      expect(live?.groupedEntries.map(({ id }) => id)).toEqual(
        timelineEntries.map(({ entry }) => entry.id),
      );
      expect(live?.groupId).toBe("work-group:work-entry-0");
      const details = rows.filter((row) => row.kind === "work");
      expect(details).toHaveLength(expanded ? 1 : 0);
      if (expanded) {
        expect(details[0]?.groupedEntries).toEqual(live?.groupedEntries);
      }
    },
  );

  it("matches full derivation and preserves settled prefix rows across active-turn tool updates and appends", () => {
    const createdAt = "2026-10-12T00:00:00Z";
    const settledRunId = RunId.make("settled-run");
    const activeRunId = RunId.make("active-run");
    const settledEntries: TimelineEntry[] = [
      {
        id: "user-0",
        kind: "message",
        createdAt,
        message: {
          id: MessageId.make("user-0"),
          role: "user",
          text: "First prompt",
          createdAt,
          updatedAt: createdAt,
          streaming: false,
          runId: settledRunId,
          inputIntent: "turn_start",
        },
      },
      {
        id: "work-0",
        kind: "work",
        createdAt,
        entry: {
          id: "work-0",
          createdAt,
          runId: settledRunId,
          label: "Read file",
          tone: "tool",
          itemType: "command_execution",
          toolLifecycleStatus: "completed",
        },
      },
      {
        id: "assistant-0",
        kind: "message",
        createdAt,
        message: {
          id: MessageId.make("assistant-0"),
          role: "assistant",
          text: "First answer",
          createdAt,
          updatedAt: createdAt,
          streaming: false,
          runId: settledRunId,
        },
      },
    ];
    const activeUser: TimelineEntry = {
      id: "user-1",
      kind: "message",
      createdAt,
      message: {
        id: MessageId.make("user-1"),
        role: "user",
        text: "Second prompt",
        createdAt,
        updatedAt: createdAt,
        streaming: false,
        runId: activeRunId,
        inputIntent: "turn_start",
      },
    };
    const activeTool = (label: string, status: "inProgress" | "completed"): TimelineEntry => ({
      id: "work-1",
      kind: "work",
      createdAt,
      entry: {
        id: "work-1",
        createdAt,
        runId: activeRunId,
        label,
        tone: "tool",
        itemType: "command_execution",
        toolLifecycleStatus: status,
      },
    });
    const baseInput = (
      timelineEntries: ReadonlyArray<TimelineEntry>,
    ): MessagesTimelineRowsInput => ({
      timelineEntries,
      isWorking: true,
      latestRun: { runId: activeRunId, status: "running", startedAt: createdAt, completedAt: null },
      runningRunId: activeRunId,
      activeTurnStartedAt: createdAt,
      turnDiffSummaries: [],
      supportsConversationRollback: true,
      availableRevertTurnCounts: new Map([
        [settledRunId, 0],
        [activeRunId, 1],
      ]),
    });

    const initialEntries = [
      ...settledEntries,
      activeUser,
      activeTool("Running check", "inProgress"),
    ];
    const proj0 = deriveMessagesTimelineRowsWithState(baseInput(initialEntries));
    const stable0 = computeStableMessagesTimelineRows(proj0.rows, { byId: new Map(), result: [] });

    // Tool update in active turn
    const updatedEntries = [...settledEntries, activeUser, activeTool("Ran check", "completed")];
    const proj1 = deriveMessagesTimelineRowsWithState(baseInput(updatedEntries), proj0);
    const stable1 = computeStableMessagesTimelineRows(proj1.rows, stable0);
    expect(proj1.rows).toEqual(deriveMessagesTimelineRows(baseInput(updatedEntries)));
    expect(stable1.result).toEqual(proj1.rows);
    expect(proj1.rows[0]).toBe(proj0.rows[0]);
    expect(stable1.result[0]).toBe(stable0.result[0]);
    const boundaryIndex = proj0.rows.findIndex((row) => row.id === "user-1");
    expect(boundaryIndex).toBeGreaterThan(0);
    expect(proj1.rows[boundaryIndex]).toBe(proj0.rows[boundaryIndex]);

    // Tool + streaming assistant append in active turn
    const appendedEntries: TimelineEntry[] = [
      ...updatedEntries,
      {
        id: "work-2",
        kind: "work",
        createdAt,
        entry: {
          id: "work-2",
          createdAt,
          runId: activeRunId,
          label: "Second tool",
          tone: "tool",
          itemType: "command_execution",
          toolLifecycleStatus: "completed",
        },
      },
      {
        id: "assistant-1",
        kind: "message",
        createdAt,
        message: {
          id: MessageId.make("assistant-1"),
          role: "assistant",
          text: "Streaming answer",
          createdAt,
          updatedAt: createdAt,
          streaming: true,
          runId: activeRunId,
        },
      },
    ];
    const proj2 = deriveMessagesTimelineRowsWithState(baseInput(appendedEntries), proj1);
    const stable2 = computeStableMessagesTimelineRows(proj2.rows, stable1);
    expect(proj2.rows).toEqual(deriveMessagesTimelineRows(baseInput(appendedEntries)));
    expect(stable2.result).toEqual(proj2.rows);
    expect(proj2.rows[0]).toBe(proj0.rows[0]);
    expect(stable2.result[0]).toBe(stable0.result[0]);

    // Steer user message inside active turn falls back cleanly and matches full derivation
    const steeredEntries: TimelineEntry[] = [
      ...appendedEntries,
      {
        id: "user-steer",
        kind: "message",
        createdAt,
        message: {
          id: MessageId.make("user-steer"),
          role: "user",
          text: "Change direction",
          createdAt,
          updatedAt: createdAt,
          streaming: false,
          runId: activeRunId,
          inputIntent: "steer",
        },
      },
    ];
    const proj3 = deriveMessagesTimelineRowsWithState(baseInput(steeredEntries), proj2);
    expect(proj3.rows).toEqual(deriveMessagesTimelineRows(baseInput(steeredEntries)));
  });
});
