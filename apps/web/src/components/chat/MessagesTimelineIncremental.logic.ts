import { shallow } from "zustand/vanilla/shallow";
import { claudeResumeCompactionAge } from "@t3tools/shared/claudeCompaction";
import { isCompactionCommandMessage, type RunId } from "@t3tools/contracts";
import {
  isStreamingMessageTextUpdate,
  isStreamingTurnItemTextUpdate,
  type TimelineEntry,
  type WorkLogEntry,
} from "../../session-logic";
import type { ChatMessage, ProposedPlan, TurnDiffSummary } from "../../types";
import type { MessageResolver } from "../../i18n/messages";
import type {
  MessagesTimelineRow,
  MessagesTimelineRowsInput,
  StableMessagesTimelineRowsState,
} from "./MessagesTimeline.logic";

interface ActiveTurnTailSplit {
  readonly runId: RunId;
  readonly entryIndex: number;
  readonly rowIndex: number;
}

export interface MessagesTimelineRowsProjection {
  readonly input: MessagesTimelineRowsInput;
  readonly rows: MessagesTimelineRow[];
  readonly activeTurnSplit?: ActiveTurnTailSplit | null;
}

export interface IncrementalTimelineRowDeps {
  readonly deriveRows: (
    input: MessagesTimelineRowsInput,
    resolve: MessageResolver,
  ) => MessagesTimelineRow[];
  readonly deriveUnsettledRunId: (
    latestRun: Exclude<MessagesTimelineRowsInput["latestRun"], undefined>,
    runningRunId: RunId | null,
  ) => RunId | null;
  readonly lastResponseBoundaryIndex: (entries: ReadonlyArray<TimelineEntry>) => number;
  readonly timelineEntryRunId: (entry: TimelineEntry) => RunId | null;
  readonly timelineEntryStartsResponse: (entry: TimelineEntry) => boolean;
  readonly timelineEntryIsCompaction: (entry: TimelineEntry) => boolean;
}

interface RowsPrefixHint {
  readonly previous: MessagesTimelineRow[];
  readonly prefixLength: number;
}

const rowsPrefixHint = new WeakMap<MessagesTimelineRow[], RowsPrefixHint>();
const stableByRawSource = new WeakMap<MessagesTimelineRow[], StableMessagesTimelineRowsState>();
const EMPTY_TURN_DIFF_SUMMARIES: ReadonlyArray<TurnDiffSummary> = [];

function sameCheckpointSummaries(
  previous: MessagesTimelineRowsInput["turnDiffSummaries"],
  next: MessagesTimelineRowsInput["turnDiffSummaries"],
): boolean {
  if (previous === next) return true;
  if (previous.length !== next.length) return false;
  for (const [index, summary] of previous.entries()) {
    if (!shallow(summary, next[index])) return false;
  }
  return true;
}

function sameNonEntryRowsInput(
  previous: MessagesTimelineRowsInput,
  next: MessagesTimelineRowsInput,
): boolean {
  const {
    timelineEntries: _previousEntries,
    latestRun: previousRun,
    turnDiffSummaries: previousCheckpoints,
    expandedRunIds: previousExpandedRuns,
    expandedAttemptIds: previousExpandedAttempts,
    expandedWorkGroupIds: previousExpandedGroups,
    pendingApprovalRequestIds: previousPendingApprovalRequestIds,
    availableRevertTurnCounts: previousAvailableRevertTurnCounts,
    ...previousContext
  } = previous;
  const {
    timelineEntries: _nextEntries,
    latestRun,
    turnDiffSummaries,
    expandedRunIds,
    expandedAttemptIds,
    expandedWorkGroupIds,
    pendingApprovalRequestIds,
    availableRevertTurnCounts,
    ...context
  } = next;
  // Shell/checkpoint selectors rebuild summaries per event; compare contents.
  return (
    shallow(previousContext, context) &&
    shallow(previousRun, latestRun) &&
    shallow(previousExpandedRuns, expandedRunIds) &&
    shallow(previousExpandedAttempts, expandedAttemptIds) &&
    shallow(previousExpandedGroups, expandedWorkGroupIds) &&
    shallow(previousPendingApprovalRequestIds, pendingApprovalRequestIds) &&
    shallow(previousAvailableRevertTurnCounts, availableRevertTurnCounts) &&
    sameCheckpointSummaries(previousCheckpoints, turnDiffSummaries)
  );
}

/**
 * Rows read a thought's text only through its blankness (visibility, the live
 * thought line) and through labels that live rows do not store.
 */
function isStreamingThoughtUpdate(previous: WorkLogEntry, next: WorkLogEntry): boolean {
  if (
    previous.itemType !== "reasoning" ||
    previous.projectedItem === undefined ||
    next.projectedItem === undefined ||
    !isStreamingTurnItemTextUpdate(previous.projectedItem, next.projectedItem) ||
    Boolean(previous.detail?.trim()) !== Boolean(next.detail?.trim())
  ) {
    return false;
  }
  const {
    detail: _before,
    structuredPayload: _beforeItem,
    projectedItem: _beforeRow,
    ...rest
  } = previous;
  const {
    detail: _after,
    structuredPayload: _afterItem,
    projectedItem: _afterRow,
    ...nextRest
  } = next;
  return shallow(rest, nextRest);
}

function replaceStreamingMessageRows(
  input: MessagesTimelineRowsInput,
  previous: MessagesTimelineRowsProjection,
): MessagesTimelineRow[] | null {
  const { timelineEntries: previousEntries } = previous.input;
  const { timelineEntries } = input;
  if (timelineEntries.length !== previousEntries.length) {
    return null;
  }
  const replacements = new Map<ChatMessage, Extract<TimelineEntry, { kind: "message" }>>();
  const thoughts = new Map<string, WorkLogEntry>();
  const plans = new Map<string, ProposedPlan>();
  for (let index = 0; index < timelineEntries.length; index += 1) {
    const entry = timelineEntries[index]!;
    const previousEntry = previousEntries[index]!;
    if (entry === previousEntry) continue;
    if (
      entry.kind !== previousEntry.kind ||
      entry.id !== previousEntry.id ||
      entry.createdAt !== previousEntry.createdAt ||
      entry.attempt !== previousEntry.attempt
    ) {
      return null;
    }
    if (entry.kind === "work" && previousEntry.kind === "work") {
      if (!isStreamingThoughtUpdate(previousEntry.entry, entry.entry)) return null;
      thoughts.set(entry.id, entry.entry);
      continue;
    }
    if (entry.kind === "proposed-plan" && previousEntry.kind === "proposed-plan") {
      const { planMarkdown: _before, updatedAt: _beforeAt, ...before } = previousEntry.proposedPlan;
      const { planMarkdown: _after, updatedAt: _afterAt, ...after } = entry.proposedPlan;
      if (!shallow(before, after)) return null;
      plans.set(entry.id, entry.proposedPlan);
      continue;
    }
    if (entry.kind !== "message" || previousEntry.kind !== "message") return null;
    if (
      entry.projectedItem !== previousEntry.projectedItem &&
      (entry.projectedItem === undefined ||
        previousEntry.projectedItem === undefined ||
        !isStreamingTurnItemTextUpdate(previousEntry.projectedItem, entry.projectedItem))
    ) {
      return null;
    }
    if (
      entry.message === previousEntry.message &&
      entry.projectedItem === previousEntry.projectedItem
    ) {
      continue;
    }
    if (!isStreamingMessageTextUpdate(previousEntry.message, entry.message)) return null;
    replacements.set(previousEntry.message, entry);
  }
  if (replacements.size === 0 && thoughts.size === 0 && plans.size === 0) return previous.rows;
  // Rows settle superseded thinking after tool visibility filtering, which these entries
  // have not seen; the fast path keeps item status, so the row's settled status still holds.
  const patchedThoughts = new Map<WorkLogEntry, WorkLogEntry>();
  const patchThought = (entry: WorkLogEntry) => {
    const thought = thoughts.get(entry.id);
    if (!thought) return entry;
    let patched = patchedThoughts.get(entry);
    if (!patched) {
      patched =
        entry.toolLifecycleStatus === thought.toolLifecycleStatus ||
        entry.toolLifecycleStatus === undefined
          ? thought
          : { ...thought, toolLifecycleStatus: entry.toolLifecycleStatus };
      patchedThoughts.set(entry, patched);
    }
    return patched;
  };
  const patchedGroups = new Map<WorkLogEntry[], WorkLogEntry[]>();
  const patchGroup = (group: WorkLogEntry[]) => {
    if (!group.some((entry) => thoughts.has(entry.id))) return group;
    const patched = patchedGroups.get(group) ?? group.map(patchThought);
    patchedGroups.set(group, patched);
    return patched;
  };
  const patchedLiveThoughtIds = new Set<string>();
  let firstChangedIndex = previous.rows.length;
  const rows = previous.rows.map((row, index): MessagesTimelineRow => {
    let nextRow: MessagesTimelineRow = row;
    if (row.kind === "proposed-plan") {
      const proposedPlan = plans.get(row.id);
      if (proposedPlan) nextRow = { ...row, proposedPlan };
    } else if (row.kind === "work-live") {
      const groupedEntries = patchGroup(row.groupedEntries);
      if (groupedEntries !== row.groupedEntries) {
        for (const entry of groupedEntries) {
          if (thoughts.has(entry.id)) patchedLiveThoughtIds.add(entry.id);
        }
        nextRow = {
          ...row,
          entry: patchThought(row.entry),
          groupedEntries,
          ...(row.thought ? { thought: patchThought(row.thought) } : {}),
        };
      }
    } else if (row.kind === "work") {
      const groupedEntries = patchGroup(row.groupedEntries);
      if (groupedEntries !== row.groupedEntries) nextRow = { ...row, groupedEntries };
    } else if (row.kind === "message" || row.kind === "assistant-meta") {
      const entry = replacements.get(row.message);
      if (entry) {
        nextRow = {
          ...row,
          message: entry.message,
          ...(entry.projectedItem === undefined ? {} : { projectedItem: entry.projectedItem }),
        };
      }
    }
    if (nextRow !== row && index < firstChangedIndex) firstChangedIndex = index;
    return nextRow;
  });
  // Only a live row holds thinking without deriving a label from its text. Settled
  // groups, folded turns, and work toggles summarize it, so they need the full rebuild.
  for (const id of thoughts.keys()) if (!patchedLiveThoughtIds.has(id)) return null;
  rowsPrefixHint.set(rows, { previous: previous.rows, prefixLength: firstChangedIndex });
  return rows;
}

function entryOwningRunId(
  entry: TimelineEntry,
  timelineEntryRunId: IncrementalTimelineRowDeps["timelineEntryRunId"],
): RunId | null {
  if (entry.kind === "message") return entry.message.runId ?? null;
  if (entry.kind === "event") return entry.projectedItem.item.runId ?? null;
  return timelineEntryRunId(entry);
}

function isIsolatedActiveTailEntry(
  entry: TimelineEntry,
  runId: RunId,
  deps: IncrementalTimelineRowDeps,
): boolean {
  if (
    deps.timelineEntryStartsResponse(entry) ||
    entryOwningRunId(entry, deps.timelineEntryRunId) !== runId
  ) {
    return false;
  }
  if (deps.timelineEntryIsCompaction(entry)) return false;
  if (
    entry.kind === "work" &&
    entry.entry.questionAnswer !== undefined &&
    claudeResumeCompactionAge(entry.entry.questionAnswer) !== null
  ) {
    return false;
  }
  if (entry.kind === "event" && entry.projectedItem.item.type === "thread_created") return false;
  return true;
}

function resolveActiveTurnTailSplit(
  previous: MessagesTimelineRowsProjection,
  runId: RunId,
  deps: IncrementalTimelineRowDeps,
): ActiveTurnTailSplit | null {
  if (previous.activeTurnSplit !== undefined) {
    return previous.activeTurnSplit?.runId === runId ? previous.activeTurnSplit : null;
  }
  const previousEntries = previous.input.timelineEntries;
  const entryIndex = deps.lastResponseBoundaryIndex(previousEntries);
  if (entryIndex <= 0) return null;
  const boundaryEntry = previousEntries[entryIndex]!;
  if (
    boundaryEntry.kind !== "message" ||
    boundaryEntry.message.role !== "user" ||
    boundaryEntry.message.runId !== runId ||
    isCompactionCommandMessage(boundaryEntry.message)
  ) {
    return null;
  }
  for (let index = 0; index < entryIndex; index += 1) {
    if (entryOwningRunId(previousEntries[index]!, deps.timelineEntryRunId) === runId) return null;
  }
  for (let index = entryIndex + 1; index < previousEntries.length; index += 1) {
    if (!isIsolatedActiveTailEntry(previousEntries[index]!, runId, deps)) return null;
  }
  let rowIndex = -1;
  for (let index = previous.rows.length - 1; index >= 0; index -= 1) {
    const row = previous.rows[index]!;
    if (row.kind === "message" && row.id === boundaryEntry.id) {
      rowIndex = index;
      break;
    }
  }
  return rowIndex <= 0 ? null : { runId, entryIndex, rowIndex };
}

function replaceActiveTurnTailRows(
  input: MessagesTimelineRowsInput,
  previous: MessagesTimelineRowsProjection,
  resolve: MessageResolver,
  deps: IncrementalTimelineRowDeps,
): { readonly rows: MessagesTimelineRow[]; readonly split: ActiveTurnTailSplit } | null {
  if (
    !input.isWorking ||
    input.runlessWorkActive === true ||
    input.toolCallVisibility === "zen" ||
    input.worktreeSetup != null
  ) {
    return null;
  }
  const unsettledRunId = deps.deriveUnsettledRunId(
    input.latestRun ?? null,
    input.runningRunId ?? null,
  );
  if (unsettledRunId === null) return null;
  const split = resolveActiveTurnTailSplit(previous, unsettledRunId, deps);
  if (split === null) return null;

  const previousEntries = previous.input.timelineEntries;
  const nextEntries = input.timelineEntries;
  if (nextEntries.length <= split.entryIndex) return null;
  for (let index = 0; index <= split.entryIndex; index += 1) {
    if (nextEntries[index] !== previousEntries[index]) return null;
  }
  for (let index = split.entryIndex + 1; index < nextEntries.length; index += 1) {
    if (!isIsolatedActiveTailEntry(nextEntries[index]!, unsettledRunId, deps)) return null;
  }

  const tailRows = deps.deriveRows(
    {
      ...input,
      timelineEntries: nextEntries.slice(split.entryIndex),
      supportsConversationRollback: false,
      turnDiffSummaries: EMPTY_TURN_DIFF_SUMMARIES,
      historyGaps: undefined,
      availableRevertTurnCounts: undefined,
    },
    resolve,
  );
  const previousBoundary = previous.rows[split.rowIndex];
  const nextBoundary = tailRows[0];
  if (
    previousBoundary?.kind !== "message" ||
    nextBoundary?.kind !== "message" ||
    nextBoundary.id !== previousBoundary.id
  ) {
    return null;
  }
  const nextGroupedWithNext = Boolean(nextBoundary.groupedWithNext);
  const prevGroupedWithNext = Boolean(previousBoundary.groupedWithNext);
  const prevGroupedWithPrevious = Boolean(previousBoundary.groupedWithPrevious);
  let boundaryRow = previousBoundary;
  if (nextGroupedWithNext !== prevGroupedWithNext) {
    if (!nextGroupedWithNext && !prevGroupedWithPrevious) {
      const {
        groupedWithNext: _gwn,
        groupedWithPrevious: _gwp,
        continuesSteer: _cs,
        ...rest
      } = previousBoundary;
      boundaryRow = rest;
    } else {
      boundaryRow = {
        ...previousBoundary,
        groupedWithNext: nextGroupedWithNext,
        groupedWithPrevious: prevGroupedWithPrevious,
        continuesSteer: Boolean(previousBoundary.continuesSteer),
      };
    }
  }
  const rows = previous.rows.slice(0, split.rowIndex);
  rows.push(boundaryRow);
  for (let index = 1; index < tailRows.length; index += 1) {
    rows.push(tailRows[index]!);
  }
  rowsPrefixHint.set(rows, {
    previous: previous.rows,
    prefixLength: boundaryRow === previousBoundary ? split.rowIndex + 1 : split.rowIndex,
  });
  return { rows, split };
}

export function deriveIncrementalMessagesTimelineRows(
  input: MessagesTimelineRowsInput,
  previous: MessagesTimelineRowsProjection | null,
  resolve: MessageResolver,
  deps: IncrementalTimelineRowDeps,
): MessagesTimelineRowsProjection {
  if (previous !== null && sameNonEntryRowsInput(previous.input, input)) {
    const streamed = replaceStreamingMessageRows(input, previous);
    if (streamed !== null) {
      return {
        input,
        rows: streamed,
        ...(previous.activeTurnSplit === undefined
          ? {}
          : { activeTurnSplit: previous.activeTurnSplit }),
      };
    }
    const patchedTail = replaceActiveTurnTailRows(input, previous, resolve, deps);
    if (patchedTail !== null) {
      return { input, rows: patchedTail.rows, activeTurnSplit: patchedTail.split };
    }
  }
  return {
    input,
    rows: deps.deriveRows(input, resolve),
  };
}

export function computeStableTimelineRowsWithPrefix(
  rows: MessagesTimelineRow[],
  previous: StableMessagesTimelineRowsState,
  isRowUnchanged: (a: MessagesTimelineRow, b: MessagesTimelineRow) => boolean,
): StableMessagesTimelineRowsState {
  const hint = rowsPrefixHint.get(rows);
  if (
    hint !== undefined &&
    stableByRawSource.get(hint.previous) === previous &&
    hint.prefixLength <= previous.result.length &&
    hint.prefixLength <= rows.length
  ) {
    const prefixLength = hint.prefixLength;
    let anyChanged = rows.length !== previous.result.length;
    const tail: MessagesTimelineRow[] = [];
    for (let index = prefixLength; index < rows.length; index += 1) {
      const row = rows[index]!;
      const prevRow = previous.byId.get(row.id);
      const nextRow = prevRow && isRowUnchanged(prevRow, row) ? prevRow : row;
      tail.push(nextRow);
      if (!anyChanged && previous.result[index] !== nextRow) {
        anyChanged = true;
      }
    }
    if (!anyChanged) {
      stableByRawSource.set(rows, previous);
      return previous;
    }
    const next = new Map(previous.byId);
    for (let index = prefixLength; index < previous.result.length; index += 1) {
      next.delete(previous.result[index]!.id);
    }
    const result = previous.result.slice(0, prefixLength);
    for (const row of tail) {
      next.set(row.id, row);
      result.push(row);
    }
    const state: StableMessagesTimelineRowsState = { byId: next, result };
    stableByRawSource.set(rows, state);
    return state;
  }

  const next = new Map<string, MessagesTimelineRow>();
  let anyChanged = rows.length !== previous.byId.size;

  const result = rows.map((row, index) => {
    const prevRow = previous.byId.get(row.id);
    const nextRow = prevRow && isRowUnchanged(prevRow, row) ? prevRow : row;
    next.set(row.id, nextRow);
    if (!anyChanged && previous.result[index] !== nextRow) {
      anyChanged = true;
    }
    return nextRow;
  });

  const state = anyChanged ? { byId: next, result } : previous;
  stableByRawSource.set(rows, state);
  return state;
}
