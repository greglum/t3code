import { msg } from "gt-i18n";
import { translatableMessage } from "../errors/translatable.ts";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { ScopedThreadRef } from "@t3tools/contracts/environment";
import {
  ORCHESTRATION_V2_WS_METHODS,
  type OrchestrationV2GetThreadFamilyInput,
  type OrchestrationV2ShellSnapshot,
  type OrchestrationV2ThreadFamily,
  type OrchestrationV2ThreadShell,
  THREAD_FAMILY_REQUEST_LIMIT,
} from "@t3tools/contracts/orchestrationV2";
import * as Arr from "effect/Array";
import * as Cause from "effect/Cause";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Option from "effect/Option";
import * as SubscriptionRef from "effect/SubscriptionRef";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as Atom from "effect/reactivity/Atom";
import type * as AtomRegistry from "effect/reactivity/AtomRegistry";

import * as EnvironmentSupervisor from "../connection/supervisor.ts";
import type * as EnvironmentRegistry from "../connection/registry.ts";
import { EnvironmentRpcUnavailableError, request } from "../rpc/client.ts";
import type { ThreadStructure } from "./models.ts";
import { arrayElementsEqual, parseThreadKey, setElementsEqual, threadKey } from "./entities.ts";
import { createEnvironmentQueryAtomFamily, selectEnvironmentQueryData } from "./runtime.ts";
import type { EnvironmentShellState } from "./shell.ts";
import { getShellArrayReplacementIndex, replaceShellArrayAt } from "./shellReducer.ts";
import { deriveThreadSubagentsOverview } from "./threadSubagents.ts";

const EMPTY_FAMILY: OrchestrationV2ThreadFamily = { snapshotSequence: 0, threads: [] };
const EMPTY_READS: ReadonlyArray<OrchestrationV2ThreadFamily> = [];
// A page stays under half a second on a 1.6 Mbps link.
const FAMILY_PAGE_SIZE = 100;

interface FamilyPages {
  readonly first: ThreadFamilyRead;
  readonly reads: ReadonlyArray<OrchestrationV2ThreadFamily> | null;
  /** Where the subagents no page has read yet start, and how the next page's read is going. */
  readonly next: OrchestrationV2GetThreadFamilyInput["before"];
  readonly status: "ready" | "pending" | "failed";
  /** The reads before a reconnect, shown until as many pages are read again. */
  readonly held: ReadonlyArray<OrchestrationV2ThreadFamily>;
}

interface MountedRows {
  readonly rows: Atom.Atom<ReadonlyArray<OrchestrationV2ThreadFamily> | null>;
  readonly count: number;
}
type OlderSubagents = Pick<FamilyPages, "next" | "status"> & Pick<ChildReads, "failedLookups">;
const ALL_SUBAGENTS_READ: OlderSubagents = {
  next: undefined,
  status: "ready",
  failedLookups: new Set(),
};
const NO_OLDER_SUBAGENTS = Atom.make(false);
const EMPTY_MOUNTS: ReadonlyMap<string, MountedRows> = new Map();
// Generation 0 is the cached shell from before this session's first authoritative snapshot. A read
// for it would be thrown away once that snapshot lands, so it waits instead.
const AWAITING_AUTHORITATIVE_SHELL = AsyncResult.initial<never, never>(true);

// A cache resume retains removal history. A full snapshot clears it and invalidates old reads.
const retainsFamilies = (state: EnvironmentShellState) =>
  state.generation === 0 || state.resumedFromCache === true;

/** Whether a family read can decide anything yet. Only a settled read can prove a thread is gone. */
export type ThreadFamilyRead = "pending" | "failed" | "settled";

export function threadFamilyRead(
  result: AsyncResult.AsyncResult<OrchestrationV2ThreadFamily, unknown>,
): ThreadFamilyRead {
  // A failure whose retry is in flight is pending, so callers do not restart that retry.
  if (result.waiting) return "pending";
  // Replacing the session can interrupt the old read before the new one starts.
  if (AsyncResult.isFailure(result))
    return Cause.hasInterruptsOnly(result.cause) ? "pending" : "failed";
  return AsyncResult.isSuccess(result) ? "settled" : "pending";
}

interface ChildReads {
  /**
   * Whether the pages are in for these `subagents`. They come together because a reader of two
   * atoms can meet new children beside the answer for the old ones.
   */
  readonly status: ThreadFamilyRead;
  readonly subagents: ThreadStructure["subagents"];
  /** Children whose lookup is out or failed, so their absence proves nothing. */
  readonly unanswered: ReadonlySet<ThreadId>;
  /** The lookups that failed, for the next retry. */
  readonly failed: ReadonlyArray<ReadonlyArray<ThreadId>>;
  /** The children of a failed lookup that nothing has answered for since, even while it is retried. */
  readonly failedLookups: ReadonlySet<ThreadId>;
  readonly reads: ReadonlyArray<OrchestrationV2ThreadFamily>;
}

/** How many agents run in a thread, whichever turn or agent started them, as the Agents sheet counts. */
export function createThreadActiveAgentCountAtom(input: {
  readonly subagentsSourceAtom: (
    ref: ScopedThreadRef,
  ) => Atom.Atom<Parameters<typeof deriveThreadSubagentsOverview>[0]["projection"]>;
  readonly descendantSubagentsAtom: (
    ref: ScopedThreadRef,
  ) => Atom.Atom<ReadonlyArray<OrchestrationV2ThreadShell>>;
  readonly excludedSubagentIdsAtom: (
    ref: ScopedThreadRef,
  ) => Atom.Atom<ReadonlySet<ThreadId> | null>;
}) {
  const family = Atom.family((key: string) => {
    const ref = parseThreadKey(key);
    return Atom.make(
      (get) =>
        deriveThreadSubagentsOverview({
          currentThreadId: ref.threadId,
          projection: get(input.subagentsSourceAtom(ref)),
          shells: get(input.descendantSubagentsAtom(ref)),
          excludedChildIds: get(input.excludedSubagentIdsAtom(ref)),
        }).liveCount,
    ).pipe(Atom.withLabel(`environment-thread-active-agents:${key}`));
  });
  const none = Atom.make(0);
  return (ref: ScopedThreadRef | null) => (ref === null ? none : family(threadKey(ref)));
}

/**
 * Family rows the shell does not have. A shell row is at least as new as any family copy, since
 * shell deltas carry every change; a family copy read before the shell removed that thread is
 * stale.
 */
function threadFamilyRowsMissingFromShell(input: {
  readonly shellThreads: ReadonlyArray<OrchestrationV2ThreadShell>;
  readonly families: ReadonlyArray<OrchestrationV2ThreadFamily>;
  readonly removedAt: ReadonlyMap<ThreadId, number>;
}): ReadonlyArray<OrchestrationV2ThreadShell> {
  const present = new Set<ThreadId>(input.shellThreads.map((thread) => thread.id));
  const missing: OrchestrationV2ThreadShell[] = [];
  for (const family of input.families) {
    for (const thread of family.threads) {
      if (present.has(thread.id)) continue;
      if ((input.removedAt.get(thread.id) ?? -1) > family.snapshotSequence) continue;
      present.add(thread.id);
      missing.push(thread);
    }
  }
  return missing;
}

/**
 * Shells with `omitIdleSubagents` or `omitOlderSettled` leave rows to on-demand reads: a family is
 * every active thread sharing a `lineage.rootThreadId`, read once per shell generation. Shelf pages
 * and search rows mount through `mountRows`. All merge behind shell rows, which win (deltas carry
 * every change), and are never persisted.
 */
export function createThreadFamilyAtoms<R, ER, E>(
  runtime: Atom.AtomRuntime<EnvironmentRegistry.EnvironmentRegistry | R, ER>,
  shellStateAtom: (
    environmentId: EnvironmentId,
  ) => Atom.Atom<AsyncResult.AsyncResult<EnvironmentShellState, E>>,
  subagentsSourceAtom?: (
    ref: ScopedThreadRef,
  ) => Atom.Atom<Pick<ThreadStructure, "subagents"> | null>,
) {
  const shellStateValue = (state: AsyncResult.AsyncResult<EnvironmentShellState, E>) =>
    AsyncResult.getOrElse(state, () => null);
  // One atom, because a reader of two can meet the new generation beside the old `retained`.
  const sessionAtom = Atom.family((environmentId: EnvironmentId) =>
    Atom.make((get) => {
      const state = shellStateValue(get(shellStateAtom(environmentId)));
      const generation = state?.generation ?? 0;
      return { generation, retained: state !== null && retainsFamilies(state) };
    }).pipe(
      // The shell state changes with every event.
      Atom.withEquality<{ generation: number; retained: boolean }>(
        (a, b) => a.generation === b.generation && a.retained === b.retained,
      ),
      Atom.withLabel(`environment-shell-session:${environmentId}`),
    ),
  );

  // Read again after both a full snapshot and a cache resume.
  const familyQueryAtom = createEnvironmentQueryAtomFamily(runtime, {
    label: "environment-data:orchestration:thread-family",
    staleTimeMs: Number.POSITIVE_INFINITY,
    idleTtlMs: 60_000,
    execute: Effect.fn("ThreadFamilies.read")(function* ({
      generation: _generation,
      ...input
    }: OrchestrationV2GetThreadFamilyInput & { readonly generation: number }) {
      const supervisor = yield* EnvironmentSupervisor.EnvironmentSupervisor;
      const session = yield* SubscriptionRef.get(supervisor.session);
      if (Option.isNone(session)) {
        return yield* new EnvironmentRpcUnavailableError({
          environmentId: supervisor.target.environmentId,
          ...translatableMessage(msg("The environment has no session.")),
        });
      }
      // A config failure fails the read: an empty family would read as "the thread is gone".
      const config = yield* session.value.initialConfig;
      // Servers without families send every child in the shell, so absent means gone.
      if (config.shellThreadFamilies !== true) return EMPTY_FAMILY;
      return yield* request(ORCHESTRATION_V2_WS_METHODS.getThreadFamily, {
        ...input,
        compactShell: true,
        compactIds: true,
      });
    }),
  });
  const readAtom = Atom.family((key: string) => {
    const [environmentId, input] = JSON.parse(key) as [
      EnvironmentId,
      OrchestrationV2GetThreadFamilyInput,
    ];
    return Atom.make((get) => {
      const { generation } = get(sessionAtom(environmentId));
      return generation === 0
        ? AWAITING_AUTHORITATIVE_SHELL
        : get(familyQueryAtom({ environmentId, input: { ...input, generation } }));
    }).pipe(Atom.withLabel(`environment-thread-family:${key}`));
  });
  const readFor = (environmentId: EnvironmentId, input: OrchestrationV2GetThreadFamilyInput) =>
    readAtom(JSON.stringify([environmentId, input]));
  const familyKey = (environmentId: EnvironmentId, threadId: ThreadId) =>
    JSON.stringify([environmentId, threadId]);
  const parseFamilyKey = (key: string) => JSON.parse(key) as [EnvironmentId, ThreadId];
  const firstPage = (threadId: ThreadId): OrchestrationV2GetThreadFamilyInput => ({
    threadId,
    subagentLimit: FAMILY_PAGE_SIZE,
  });
  const familyAtom = (key: string) => {
    const [environmentId, threadId] = parseFamilyKey(key);
    return readFor(environmentId, firstPage(threadId));
  };

  const refreshRead = (
    registry: AtomRegistry.AtomRegistry,
    environmentId: EnvironmentId,
    input: OrchestrationV2GetThreadFamilyInput,
  ) => {
    const { generation } = registry.get(sessionAtom(environmentId));
    if (generation !== 0) {
      registry.refresh(familyQueryAtom({ environmentId, input: { ...input, generation } }));
    }
  };
  /** Reads the current generation's family again, so a failed read does not last the session. */
  const refresh = (
    registry: AtomRegistry.AtomRegistry,
    environmentId: EnvironmentId,
    threadId: ThreadId,
  ) => {
    refreshRead(registry, environmentId, firstPage(threadId));
    retryChildReads(registry, environmentId, threadId);
  };

  // Mounts can precede the first list subscriber. A debug label on this long-lived
  // atom can retain the last merged snapshot through its captured stack.
  const mountsAtom = Atom.family((_environmentId: EnvironmentId) =>
    Atom.make(EMPTY_MOUNTS).pipe(Atom.keepAlive),
  );

  const olderPagesAtom = Atom.family((_key: string) => Atom.make(0));
  const familyPagesAtom = Atom.family((key: string) => {
    const [environmentId, threadId] = parseFamilyKey(key);
    return Atom.make((get): FamilyPages => {
      const previous = get(sessionAtom(environmentId)).retained
        ? Option.getOrNull(get.self<FamilyPages>())
        : null;
      const held = previous?.held ?? EMPTY_READS;
      const wanted = get(olderPagesAtom(key));
      const result = get(familyAtom(key));
      const first = threadFamilyRead(result);
      const page = selectEnvironmentQueryData(result);
      if (page === null) {
        // The held rows stay on screen, so what is known to come after them stays too.
        const status = first === "failed" ? "failed" : "pending";
        return { first, reads: null, held, status, next: previous?.next };
      }
      const reads = [page];
      let older = page.olderSubagents;
      let status: FamilyPages["status"] = "ready";
      for (let index = 0; index < wanted && older !== undefined; index += 1) {
        const result = get(readFor(environmentId, { ...firstPage(threadId), before: older }));
        const page = selectEnvironmentQueryData(result);
        if (page === null) {
          status = threadFamilyRead(result) === "failed" ? "failed" : "pending";
          break;
        }
        reads.push(page);
        const next = page.olderSubagents;
        // A cursor that did not move would read the same page again, so it ends the paging.
        older =
          next?.threadId === older.threadId && next.updatedAt === older.updatedAt
            ? undefined
            : next;
      }
      const shown = status === "pending" && held.length > reads.length ? held : reads;
      return { first, reads: shown, held: shown, status, next: older };
    }).pipe(Atom.withLabel(`environment-thread-family-pages:${key}`));
  });
  const olderSubagentsAtom = Atom.family((key: string) =>
    Atom.make((get): OlderSubagents => {
      if (!get(mountsAtom(parseFamilyKey(key)[0])).has(`family:${key}`)) return ALL_SUBAGENTS_READ;
      const { first, next, status } = get(familyPagesAtom(key));
      const { failed, failedLookups } = get(childReadsAtom(key));
      // A page whose refresh failed keeps its old rows, which can be out of date.
      const stale = first === "failed" || failed.length > 0;
      return { next, status: status === "ready" && stale ? "failed" : status, failedLookups };
    }).pipe(
      Atom.withEquality<OlderSubagents>(
        (a, b) =>
          a.next === b.next &&
          a.status === b.status &&
          setElementsEqual(a.failedLookups, b.failedLookups),
      ),
    ),
  );
  const hasOlderSubagentsAtom = Atom.family((key: string) =>
    Atom.map(olderSubagentsAtom(key), ({ next }) => next !== undefined),
  );
  /** Reads the next page of a thread's older subagents, and whatever failed again. */
  const loadOlderSubagents = (
    registry: AtomRegistry.AtomRegistry,
    environmentId: EnvironmentId,
    threadId: ThreadId,
  ) => {
    const key = familyKey(environmentId, threadId);
    const { first, status, next } = registry.get(familyPagesAtom(key));
    if (next === undefined || status === "pending") return;
    if (first === "failed") return refresh(registry, environmentId, threadId);
    retryChildReads(registry, environmentId, threadId);
    if (status === "failed") {
      refreshRead(registry, environmentId, { ...firstPage(threadId), before: next });
    } else {
      registry.update(olderPagesAtom(key), (pages) => pages + 1);
    }
  };

  /** The thread's own children that a partial family's pages leave out, read by id. */
  const childReadsAtom = Atom.family((key: string) => {
    const [environmentId, threadId] = parseFamilyKey(key);
    // Older transcript pages name more children, and each is asked for once.
    let batches: ReadonlyArray<{
      readonly threadIds: ReadonlyArray<ThreadId>;
      readonly read: OrchestrationV2ThreadFamily | null;
      /** Its last answer was a failure, also while it is asked again. */
      readonly lost: boolean;
    }> = [];
    return Atom.make((get): ChildReads => {
      if (Option.isNone(get.self())) batches = [];
      const failed: ReadonlyArray<ThreadId>[] = [];
      const unanswered = new Set<ThreadId>();
      const { first: status, reads: pages, status: pagesStatus } = get(familyPagesAtom(key));
      const subagents =
        (subagentsSourceAtom && get(subagentsSourceAtom({ environmentId, threadId })))?.subagents ??
        [];
      const { retained } = get(sessionAtom(environmentId));
      // With every page read, a child in none of them is gone, so no lookup is left to wait for.
      const partial = pagesStatus !== "ready" || pages?.at(-1)?.olderSubagents !== undefined;
      const paged = new Set(pages?.flatMap(({ threads }) => threads.map(({ id }) => id)));
      if (pages !== null && partial) {
        const known = new Set([...paged, ...batches.flatMap(({ threadIds }) => threadIds)]);
        const missing = new Set<ThreadId>();
        for (const { childThreadId: id } of subagents) {
          if (id !== null && !known.has(id)) missing.add(id);
        }
        const added = Arr.chunksOf([...missing].sort(), THREAD_FAMILY_REQUEST_LIMIT);
        batches = [
          ...batches,
          ...added.map((threadIds) => ({ threadIds, read: null, lost: false })),
        ].map(({ threadIds, read, lost }) => {
          const result = get(readFor(environmentId, { threadId, threadIds }));
          const answer = threadFamilyRead(result);
          const open = answer === "settled" ? [] : threadIds.filter((id) => !paged.has(id));
          for (const id of open) unanswered.add(id);
          if (answer === "failed" && open.length > 0) failed.push(threadIds);
          return {
            threadIds,
            read: selectEnvironmentQueryData(result) ?? (retained ? read : null),
            lost: answer === "failed" || (answer === "pending" && lost),
          };
        });
      } else if (pages !== null || !retained) {
        batches = [];
      }
      const reads = batches.flatMap(({ read }) => (read === null ? [] : [read]));
      const lost = batches.flatMap(({ threadIds, lost }) => (lost ? threadIds : []));
      const failedLookups = new Set(lost.filter((id) => !paged.has(id)));
      return { status, subagents, unanswered, failed, failedLookups, reads };
    }).pipe(Atom.withLabel(`environment-thread-family-children:${key}`));
  });
  const retryChildReads = (
    registry: AtomRegistry.AtomRegistry,
    environmentId: EnvironmentId,
    threadId: ThreadId,
  ) => {
    const { failed } = registry.get(childReadsAtom(familyKey(environmentId, threadId)));
    for (const threadIds of failed) refreshRead(registry, environmentId, { threadId, threadIds });
  };

  const familyRowsAtom = Atom.family((key: string) =>
    Atom.make((get) => {
      const pages = get(familyPagesAtom(key)).reads;
      return pages === null ? null : [...pages, ...get(childReadsAtom(key)).reads];
    }).pipe(Atom.withLabel(`environment-thread-family-rows:${key}`)),
  );

  /**
   * Merges `rows` behind the shell rows until the returned release runs. Reads read under `key`
   * share one entry; each read's `snapshotSequence` decides which removals drop its rows.
   */
  const mountRows = (
    registry: AtomRegistry.AtomRegistry,
    environmentId: EnvironmentId,
    key: string,
    rows: MountedRows["rows"],
  ): (() => void) => {
    const atom = mountsAtom(environmentId);
    const mounts = registry.get(atom);
    const entry = mounts.get(key);
    registry.set(
      atom,
      new Map(mounts).set(key, { rows: entry?.rows ?? rows, count: (entry?.count ?? 0) + 1 }),
    );
    let released = false;
    return () => {
      if (released) return;
      released = true;
      if (!registry.getNodes().has(atom)) return;
      const next = new Map(registry.get(atom));
      const entry = next.get(key);
      if (entry !== undefined && entry.count > 1)
        next.set(key, { ...entry, count: entry.count - 1 });
      else next.delete(key);
      registry.set(atom, next);
    };
  };

  /** Keeps a thread's family in the merged rows until the returned release runs. */
  const mount = (
    registry: AtomRegistry.AtomRegistry,
    environmentId: EnvironmentId,
    threadId: ThreadId,
  ): (() => void) => {
    const key = familyKey(environmentId, threadId);
    const release = mountRows(registry, environmentId, `family:${key}`, familyRowsAtom(key));
    // Mounting again after a failure retries instead of keeping the failure until reconnect.
    if (threadFamilyRead(registry.get(familyAtom(key))) === "failed") {
      refresh(registry, environmentId, threadId);
    } else {
      retryChildReads(registry, environmentId, threadId);
    }
    return release;
  };

  /**
   * `read()` once the thread's whole family is merged in, or once its read fails or `timeoutMs` passes,
   * for a handler that needs a row the shell left out (a finished subagent) once.
   */
  const readWithFamily = <A>(
    registry: AtomRegistry.AtomRegistry,
    environmentId: EnvironmentId,
    threadId: ThreadId,
    read: () => A,
    timeoutMs = 5_000,
    signal?: AbortSignal,
  ): Promise<A> => {
    if (signal?.aborted) {
      return Promise.resolve().then(read);
    }
    // Pages and their markers only speak for the thread's own subagents, so this reads everything.
    const whole = readFor(environmentId, { threadId });
    const rows = Atom.map(whole, (result) => {
      const family = selectEnvironmentQueryData(result);
      return family === null ? null : [family];
    });
    const release = mountRows(registry, environmentId, `whole:${threadId}`, rows);
    if (threadFamilyRead(registry.get(whole)) === "failed") {
      refreshRead(registry, environmentId, { threadId });
    }
    return new Promise<A>((resolve, reject) => {
      let done = false;
      let unsubscribe: (() => void) | undefined;
      let timeoutFiber: Fiber.Fiber<void> | undefined;
      const finish = () => {
        if (done) return;
        done = true;
        signal?.removeEventListener("abort", finish);
        if (timeoutFiber !== undefined) {
          Effect.runFork(Fiber.interrupt(timeoutFiber));
        }
        unsubscribe?.();
        try {
          resolve(read());
        } catch (error) {
          reject(error);
        } finally {
          release();
        }
      };
      signal?.addEventListener("abort", finish, { once: true });
      timeoutFiber = Effect.runFork(
        Effect.sleep(timeoutMs).pipe(Effect.andThen(Effect.sync(finish))),
      );
      unsubscribe = registry.subscribe(
        whole,
        (result) => {
          if (threadFamilyRead(result) !== "pending") finish();
        },
        { immediate: true },
      );
      if (done) unsubscribe();
    });
  };

  const mountAtom = Atom.family((key: string) => {
    const [environmentId, threadId] = JSON.parse(key) as [EnvironmentId, ThreadId, string];
    return Atom.make((get) => {
      const release = mount(get.registry, environmentId, threadId);
      get.addFinalizer(release);
      return null;
    }).pipe(Atom.setIdleTTL(0), Atom.withLabel(`environment-thread-family-mount:${key}`));
  });

  const snapshotAtom = Atom.family((environmentId: EnvironmentId) => {
    interface FamilySnapshot {
      readonly mounts: ReadonlyMap<string, MountedRows>;
      readonly reads: ReadonlyMap<MountedRows["rows"], typeof EMPTY_READS> | null;
      readonly snapshot: OrchestrationV2ShellSnapshot;
      readonly removedAt: ReadonlyMap<ThreadId, number>;
      readonly families: ReadonlyArray<OrchestrationV2ThreadFamily>;
      readonly merged: OrchestrationV2ShellSnapshot;
    }
    const view = Atom.make((get): FamilySnapshot | null => {
      const state = shellStateValue(get(shellStateAtom(environmentId)));
      const snapshot = state === null ? null : Option.getOrNull(state.snapshot);
      const mounts = get(mountsAtom(environmentId));
      if (snapshot === null || state === null) return null;
      const previous = Option.getOrNull(get.self<FamilySnapshot | null>());
      const retained = retainsFamilies(state) ? previous : null;
      // A read from before the latest authoritative snapshot can hold threads removed before it,
      // and that snapshot cleared those removals; such reads (a cached search) wait for new ones.
      const cut = snapshot.olderSettled?.asOfSequence ?? 0;
      const reads = mounts.size === 0 ? null : new Map<MountedRows["rows"], typeof EMPTY_READS>();
      const families =
        reads === null
          ? EMPTY_READS
          : [...mounts.values()].flatMap(({ rows }) => {
              const current = get(rows) ?? retained?.reads?.get(rows) ?? EMPTY_READS;
              const valid = current.filter((read) => read.snapshotSequence >= cut);
              reads.set(rows, valid);
              return valid;
            });
      // Most shell updates move only the cursor. With the same rows, removals and families, keep
      // the merged rows so thread lists skip their rebuild.
      let merged = snapshot;
      if (
        previous !== null &&
        previous.snapshot.threads === snapshot.threads &&
        previous.removedAt === state.removedAt &&
        arrayElementsEqual(previous.families, families)
      ) {
        if (previous.snapshot === snapshot && previous.mounts === mounts) return previous;
        if (previous.merged !== previous.snapshot) {
          merged = { ...snapshot, threads: previous.merged.threads };
        }
      } else if (families.length > 0) {
        // A streaming tick replaces one shell row in place: the shell's ids, and so the extras,
        // stay the same. Replace that row in the merged rows and keep the replacement visible.
        const replaced =
          previous !== null &&
          previous.removedAt === state.removedAt &&
          arrayElementsEqual(previous.families, families)
            ? getShellArrayReplacementIndex(previous.snapshot.threads, snapshot.threads)
            : undefined;
        if (previous !== null && replaced !== undefined) {
          if (previous.merged !== previous.snapshot) {
            merged = {
              ...snapshot,
              threads: replaceShellArrayAt(
                previous.merged.threads,
                replaced,
                snapshot.threads[replaced]!,
              ),
            };
          }
          return { snapshot, removedAt: state.removedAt, families, merged, mounts, reads };
        }
        const extras = threadFamilyRowsMissingFromShell({
          shellThreads: snapshot.threads,
          removedAt: state.removedAt,
          families,
        });
        if (extras.length > 0) merged = { ...snapshot, threads: [...snapshot.threads, ...extras] };
      }
      return { snapshot, removedAt: state.removedAt, families, merged, mounts, reads };
    });
    return view.pipe(
      Atom.map((value) => value?.merged ?? null),
      Atom.withLabel(`environment-snapshot-with-families:${environmentId}`),
    );
  });

  return {
    /** The shell snapshot plus the rows of every mounted family. */
    snapshotAtom,
    /**
     * The current generation's family read, for decisions that need a settled answer. It always has
     * the thread and its ancestors; another thread's absence proves nothing in a large family.
     */
    familyAtom: (environmentId: EnvironmentId, threadId: ThreadId) =>
      familyAtom(familyKey(environmentId, threadId)),
    /** Once settled and answered, a child that is missing from the merged rows is gone. */
    childReadsAtom: (environmentId: EnvironmentId, threadId: ThreadId) =>
      childReadsAtom(familyKey(environmentId, threadId)),
    /**
     * A mounted family's paging; `next` is there while older subagents are left to read, and
     * `failed` means `loadOlderSubagents` has something to retry. How the children in
     * `failedLookups` ended is unconfirmed until they are answered. Never starts a read itself.
     */
    olderSubagentsAtom: (environmentId: EnvironmentId, threadId: ThreadId) =>
      olderSubagentsAtom(familyKey(environmentId, threadId)),
    /** Whether a mounted family has subagents left to read. */
    hasOlderSubagentsAtom: (ref: ScopedThreadRef | null) =>
      ref === null
        ? NO_OLDER_SUBAGENTS
        : hasOlderSubagentsAtom(familyKey(ref.environmentId, ref.threadId)),
    loadOlderSubagents,
    /** Atom that mounts a thread's family for as long as it has a subscriber (for `useAtomMount`). */
    mountAtom: (environmentId: EnvironmentId, threadId: ThreadId, scope = "default") =>
      mountAtom(JSON.stringify([environmentId, threadId, scope])),
    mount,
    mountRows,
    readWithFamily,
    refresh,
  };
}
