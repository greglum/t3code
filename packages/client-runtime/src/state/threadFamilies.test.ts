import { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import {
  ORCHESTRATION_V2_WS_METHODS,
  type OrchestrationV2GetThreadFamilyInput,
  OrchestrationV2GetShellSnapshotError,
  type OrchestrationV2ShellSnapshot,
  type OrchestrationV2ThreadFamily,
  type OrchestrationV2ThreadProjection,
  type OrchestrationV2ThreadShell,
} from "@t3tools/contracts/orchestrationV2";
import { describe, expect, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as Atom from "effect/reactivity/Atom";
import * as AtomRegistry from "effect/reactivity/AtomRegistry";

import {
  AVAILABLE_CONNECTION_STATE,
  PrimaryConnectionTarget,
  type PreparedConnection,
  type SupervisorConnectionState,
} from "../connection/model.ts";
import * as EnvironmentRegistry from "../connection/registry.ts";
import * as EnvironmentSupervisor from "../connection/supervisor.ts";
import type { WsRpcProtocolClient } from "../rpc/protocol.ts";
import type * as RpcSession from "../rpc/session.ts";
import { EMPTY_SHELL_STATE, type EnvironmentShellState } from "./shell.ts";
import {
  applyShellStreamEvent,
  getShellArrayReplacementIndex,
  type ShellStreamEvent,
} from "./shellReducer.ts";
import { createThreadFamilyAtoms, threadFamilyRead } from "./threadFamilies.ts";
import { createEnvironmentThreadShellAtoms } from "./threadShell.ts";

const row = (id: string, title = id) =>
  ({
    id: ThreadId.make(id),
    title,
    createdAt: DateTime.makeUnsafe(0),
    updatedAt: DateTime.makeUnsafe(0),
    lineage: { parentThreadId: "parent", relationshipToParent: "subagent" },
  }) as unknown as OrchestrationV2ThreadShell;

const TARGET = new PrimaryConnectionTarget({
  environmentId: EnvironmentId.make("environment-family"),
  label: "Family environment",
  httpBaseUrl: "https://family.example.test",
  wsBaseUrl: "wss://family.example.test",
});

function mountedStreamHarness() {
  const runtime = Atom.runtime(
    Layer.succeed(
      EnvironmentRegistry.EnvironmentRegistry,
      {} as unknown as EnvironmentRegistry.EnvironmentRegistry["Service"],
    ),
  );
  const removedAt: ReadonlyMap<ThreadId, number> = new Map([[ThreadId.make("removed"), 9]]);
  const stateFor = (snapshot: OrchestrationV2ShellSnapshot, removals = removedAt) =>
    AsyncResult.success<EnvironmentShellState>({
      ...EMPTY_SHELL_STATE,
      status: "live",
      generation: 1,
      snapshot: Option.some(snapshot),
      removedAt: removals,
    });
  let snapshot = {
    schemaVersion: 1,
    snapshotSequence: 9,
    projects: [],
    threads: [row("a"), row("b"), row("c")],
    archivedThreads: [],
    olderSettled: { before: "2026-10-01T00:00:00.000Z", asOfSequence: 4, counts: [] },
  } as OrchestrationV2ShellSnapshot;
  const shellState = Atom.make(stateFor(snapshot));
  const families = createThreadFamilyAtoms(runtime, () => shellState);
  const registry = AtomRegistry.make();
  const atom = families.snapshotAtom(TARGET.environmentId);
  registry.mount(atom);
  const merged = () => registry.get(atom)!;
  const page = Atom.make<ReadonlyArray<OrchestrationV2ThreadFamily>>([
    { snapshotSequence: 5, threads: [row("b", "page copy"), row("old"), row("removed")] },
    { snapshotSequence: 3, threads: [row("stale-search-row")] },
  ]);
  return {
    registry,
    page,
    merged,
    mount: () => families.mountRows(registry, TARGET.environmentId, "older-settled:page", page),
    apply: (event: ShellStreamEvent, removals?: ReadonlyMap<ThreadId, number>) => {
      snapshot = applyShellStreamEvent(snapshot, {
        ...event,
        sequence: snapshot.snapshotSequence + 1,
      });
      registry.set(shellState, stateFor(snapshot, removals));
      return merged();
    },
    // The merge as `main` builds it: shell rows, then unseen rows of current, unremoved reads.
    expected: (removals: ReadonlyMap<ThreadId, number> = removedAt) => {
      const seen = new Set(snapshot.threads.map(({ id }) => id));
      const extras = registry
        .get(page)
        .filter((read) => read.snapshotSequence >= 4)
        .flatMap((read) =>
          read.threads.filter((thread) => {
            if (seen.has(thread.id)) return false;
            if ((removals.get(thread.id) ?? -1) > read.snapshotSequence) return false;
            seen.add(thread.id);
            return true;
          }),
        );
      return [...snapshot.threads, ...extras];
    },
  };
}

const patch = (id: string, title: string): ShellStreamEvent => ({
  kind: "thread.patched",
  sequence: 0,
  location: "active",
  threadId: ThreadId.make(id),
  patch: { title },
});

describe("createThreadFamilyAtoms", () => {
  it("keeps mounted rows equal to a full merge across streaming, structural and removal updates", () => {
    const h = mountedStreamHarness();
    const release = h.mount();
    const check = (removals?: ReadonlyMap<ThreadId, number>) => {
      const merged = h.merged().threads;
      const expected = h.expected(removals);
      expect(merged).toHaveLength(expected.length);
      expected.forEach((thread, index) => expect(merged[index]).toBe(thread));
    };
    check();
    const before = h.merged().threads;
    const streamed = h.apply(patch("b", "shell b")).threads;
    expect(streamed.map(({ title }) => title)).toEqual(["a", "shell b", "c", "old"]);
    // Thread lists rescan only row 1 when the merge keeps the reducer's replacement record.
    expect(getShellArrayReplacementIndex(before, streamed)).toBe(1);
    check();
    h.apply({ kind: "cursor", sequence: 0 });
    check();
    h.apply({
      kind: "thread.updated",
      sequence: 0,
      location: "active",
      thread: row("old", "live"),
    });
    check();
    h.apply(patch("old", "live again"));
    check();
    h.apply({
      kind: "thread.removed",
      sequence: 0,
      location: "active",
      threadId: ThreadId.make("old"),
    });
    check();
    const removals = new Map([
      [ThreadId.make("removed"), 9],
      [ThreadId.make("old"), 12],
    ]);
    h.apply(patch("a", "after removal"), removals);
    check(removals);
    h.registry.set(h.page, [
      { snapshotSequence: 20, threads: [row("old", "reread"), row("fresh")] },
    ]);
    h.apply(patch("c", "after reread"), removals);
    check(removals);
    release();
    h.apply(patch("a", "released"), removals);
    expect(h.merged().threads.map(({ id }) => id)).toEqual(["a", "b", "c"]);
    h.registry.dispose();
  });

  it("merges mounted rows behind shell rows until released", () => {
    const runtime = Atom.runtime(
      Layer.succeed(
        EnvironmentRegistry.EnvironmentRegistry,
        {} as unknown as EnvironmentRegistry.EnvironmentRegistry["Service"],
      ),
    );
    const shellState = Atom.make<AsyncResult.AsyncResult<EnvironmentShellState>>(
      AsyncResult.success<EnvironmentShellState>({
        ...EMPTY_SHELL_STATE,
        status: "live",
        generation: 1,
        snapshot: Option.some({
          schemaVersion: 1,
          snapshotSequence: 9,
          projects: [],
          threads: [row("kept")],
          archivedThreads: [],
          olderSettled: { before: "2026-10-01T00:00:00.000Z", asOfSequence: 4, counts: [] },
        } as OrchestrationV2ShellSnapshot),
        removedAt: new Map([[ThreadId.make("removed"), 9]]),
      }),
    );
    const families = createThreadFamilyAtoms(runtime, () => shellState);
    const registry = AtomRegistry.make();
    const merged = () => registry.get(families.snapshotAtom(TARGET.environmentId))?.threads;
    registry.mount(families.snapshotAtom(TARGET.environmentId));
    // A settled shelf page read at sequence 5: the shell's copy wins, a later removal drops a row.
    const page = Atom.make<ReadonlyArray<OrchestrationV2ThreadFamily>>([
      { snapshotSequence: 5, threads: [row("kept", "page copy"), row("old"), row("removed")] },
      // Read before the latest authoritative snapshot (sequence 4), whose removals it cleared.
      { snapshotSequence: 3, threads: [row("stale-search-row")] },
    ]);
    const release = families.mountRows(registry, TARGET.environmentId, "older-settled:page", page);
    expect(merged()?.map(({ id, title }) => [id, title])).toEqual([
      ["kept", "kept"],
      ["old", "old"],
    ]);
    release();
    expect(merged()?.map(({ id }) => id)).toEqual(["kept"]);
    registry.dispose();
  });

  it.effect("reads a family per shell generation and retries a failed read", () =>
    Effect.gen(function* () {
      const replies =
        yield* Queue.unbounded<
          Effect.Effect<OrchestrationV2ThreadFamily, OrchestrationV2GetShellSnapshotError>
        >();
      const asked: OrchestrationV2GetThreadFamilyInput[] = [];
      const client = {
        [ORCHESTRATION_V2_WS_METHODS.getThreadFamily]: (
          input: OrchestrationV2GetThreadFamilyInput,
        ) => {
          asked.push(input);
          return Effect.flatten(Queue.take(replies));
        },
      } as unknown as WsRpcProtocolClient;
      const session = {
        client,
        initialConfig: Effect.succeed({ shellThreadFamilies: true } as never),
        ready: Effect.void,
        probe: Effect.void,
        closed: Effect.never,
      } as unknown as RpcSession.RpcSession;
      const supervisor = EnvironmentSupervisor.EnvironmentSupervisor.of({
        target: TARGET,
        state: yield* SubscriptionRef.make<SupervisorConnectionState>({
          ...AVAILABLE_CONNECTION_STATE,
          desired: true,
          network: "online",
          phase: "connected",
          attempt: 1,
          generation: 1,
        }),
        session: yield* SubscriptionRef.make(Option.some(session)),
        prepared: yield* SubscriptionRef.make(Option.none<PreparedConnection>()),
        connect: Effect.void,
        disconnect: Effect.void,
        retryNow: Effect.void,
      } satisfies EnvironmentSupervisor.EnvironmentSupervisor["Service"]);
      const run: EnvironmentRegistry.EnvironmentRegistry["Service"]["run"] = (
        _environmentId,
        effect,
      ) => Effect.provideService(effect, EnvironmentSupervisor.EnvironmentSupervisor, supervisor);
      const followStream: EnvironmentRegistry.EnvironmentRegistry["Service"]["followStream"] = (
        _environmentId,
        stream,
      ) => Stream.provideService(stream, EnvironmentSupervisor.EnvironmentSupervisor, supervisor);
      const runtime = Atom.runtime(
        Layer.succeed(
          EnvironmentRegistry.EnvironmentRegistry,
          EnvironmentRegistry.EnvironmentRegistry.of({
            run,
            followStream,
          } as unknown as EnvironmentRegistry.EnvironmentRegistry["Service"]),
        ),
      );
      const parent = row("parent");
      const child = row("idle-child");
      const shellSnapshot = {
        schemaVersion: 1,
        snapshotSequence: 3,
        projects: [],
        threads: [parent],
        archivedThreads: [],
      } as OrchestrationV2ShellSnapshot;
      const shellAt = (generation: number): EnvironmentShellState => ({
        ...EMPTY_SHELL_STATE,
        status: "live",
        snapshot: Option.some(shellSnapshot),
        generation,
      });
      const shellState = Atom.make<AsyncResult.AsyncResult<EnvironmentShellState>>(
        AsyncResult.success(shellAt(0)),
      );
      const source = Atom.make<Pick<OrchestrationV2ThreadProjection, "subagents"> | null>(null);
      const setChildren = (...ids: ReadonlyArray<string>) =>
        registry.set(source, {
          subagents: ids.map((childThreadId) => ({ childThreadId, status: "completed" })),
        } as unknown as Pick<OrchestrationV2ThreadProjection, "subagents">);
      const families = createThreadFamilyAtoms(
        runtime,
        () => shellState,
        () => source,
      );
      const registry = yield* Effect.acquireRelease(Effect.sync(AtomRegistry.make), (registry) =>
        Effect.sync(() => registry.dispose()),
      );
      const family = families.familyAtom(TARGET.environmentId, parent.id);
      const mergedIds = () =>
        registry.get(families.snapshotAtom(TARGET.environmentId))?.threads.map(({ id }) => id);
      // Waits for the read to finish either way; the assertions read its outcome.
      const settle = AtomRegistry.getResult(registry, family, { suspendOnWaiting: true }).pipe(
        Effect.ignore,
        Effect.tap(() => Effect.yieldNow),
      );
      registry.mount(families.snapshotAtom(TARGET.environmentId));
      families.mount(registry, TARGET.environmentId, parent.id);

      // A cached shell from before this session's first snapshot reads nothing.
      expect(threadFamilyRead(registry.get(family))).toBe("pending");
      expect(yield* Queue.size(replies)).toBe(0);

      registry.set(shellState, AsyncResult.success(shellAt(1)));
      yield* Queue.offer(replies, Effect.succeed({ snapshotSequence: 3, threads: [child] }));
      yield* settle;
      expect(threadFamilyRead(registry.get(family))).toBe("settled");
      expect(mergedIds()).toEqual(["parent", "idle-child"]);

      // A new authoritative snapshot never reuses the old read, even while the next one waits
      // or fails.
      registry.set(shellState, AsyncResult.success(shellAt(2)));
      expect(threadFamilyRead(registry.get(family))).toBe("pending");
      expect(mergedIds()).toEqual(["parent"]);
      yield* Queue.offer(
        replies,
        Effect.fail(new OrchestrationV2GetShellSnapshotError({ message: "read failed" })),
      );
      yield* settle;
      expect(threadFamilyRead(registry.get(family))).toBe("failed");
      expect(mergedIds()).toEqual(["parent"]);

      families.refresh(registry, TARGET.environmentId, parent.id);
      expect(threadFamilyRead(registry.get(family))).toBe("pending");
      yield* Queue.offer(replies, Effect.succeed({ snapshotSequence: 5, threads: [child] }));
      yield* settle;
      expect(threadFamilyRead(registry.get(family))).toBe("settled");
      expect(mergedIds()).toEqual(["parent", "idle-child"]);

      // A large family comes in pages. A failed page keeps the rows before it and can be retried.
      const ref = { environmentId: TARGET.environmentId, threadId: parent.id };
      const older = families.olderSubagentsAtom(TARGET.environmentId, parent.id);
      const loadOlder = () =>
        families.loadOlderSubagents(registry, TARGET.environmentId, parent.id);
      const olderSettles = AtomRegistry.toStream(registry, older).pipe(
        Stream.filter(({ status }) => status !== "pending"),
        Stream.runHead,
      );
      // Watched before the page arrives, as an open thread does.
      const gone = createEnvironmentThreadShellAtoms({
        catalogValueAtom: Atom.make({
          isReady: true,
          entries: new Map([
            [TARGET.environmentId, { target: TARGET, profile: Option.none(), enabled: true }],
          ]),
        }),
        connectionPhaseAtom: () => Atom.make("connected" as const),
        snapshotAtom: families.snapshotAtom,
        shellStateAtom: () => Atom.make(EMPTY_SHELL_STATE),
        threadFamilyAtom: families.familyAtom,
        childReadsAtom: families.childReadsAtom,
        subagentsSourceAtom: () => source,
        hiddenThreadTagsAtom: () => Atom.make(null),
        threadGroupsEnabledAtom: () => Atom.make(true),
      }).excludedSubagentIdsAtom(ref);
      registry.mount(gone);
      registry.set(shellState, AsyncResult.success(shellAt(3)));
      const before = { updatedAt: "2026-10-01T00:00:00.000Z", threadId: child.id };
      const firstPage = {
        snapshotSequence: 6,
        threads: [child],
        olderSubagents: before,
      };
      yield* Queue.offer(replies, Effect.succeed(firstPage));
      yield* settle;
      expect(registry.get(older)).toMatchObject({ next: before, status: "ready" });
      expect(registry.get(families.hasOlderSubagentsAtom(ref))).toBe(true);
      // Asking about a thread nobody mounted starts no read.
      const reads = asked.length;
      const unmounted = { ...ref, threadId: ThreadId.make("unmounted") };
      expect(registry.get(families.hasOlderSubagentsAtom(unmounted))).toBe(false);
      expect(asked).toHaveLength(reads);

      // A child the parent names but no page has comes by id, with its real status. Older
      // transcript pages name more children, and only those are asked for.
      const childReads = families.childReadsAtom(TARGET.environmentId, parent.id);
      const unanswered = () => [...registry.get(childReads).unanswered];
      const failedLookups = () => [...registry.get(older).failedLookups];
      const lookupAnswers = AtomRegistry.toStream(registry, childReads).pipe(
        Stream.filter(({ unanswered, failed }) => unanswered.size === failed.flat().length),
        Stream.runHead,
      );
      setChildren("idle-child", "resumed");
      expect(unanswered()).toEqual(["resumed"]);
      expect(failedLookups()).toEqual([]);
      yield* Queue.offer(
        replies,
        Effect.succeed({ snapshotSequence: 6, threads: [row("resumed")] }),
      );
      yield* lookupAnswers;
      expect(asked.at(-1)?.threadIds).toEqual(["resumed"]);
      expect(unanswered()).toEqual([]);
      expect(mergedIds()).toEqual(["parent", "idle-child", "resumed"]);

      // A failed lookup offers the same Retry as a failed page and hides nobody. It does not hold
      // back what another lookup proved.
      const failed = Effect.fail(new OrchestrationV2GetShellSnapshotError({ message: "failed" }));
      setChildren("idle-child", "resumed", "gone");
      yield* Queue.offer(replies, failed);
      yield* lookupAnswers;
      expect(asked.at(-1)?.threadIds).toEqual(["gone"]);
      expect(registry.get(gone)).toBeNull();
      expect(registry.get(older)).toMatchObject({ next: before, status: "failed" });
      expect(failedLookups()).toEqual(["gone"]);

      // The shell updates with every streamed event, and the parent's records with every step of
      // a running subagent. Neither changes what the family has, so nobody is notified.
      let notified = 0;
      const notify = () => void (notified += 1);
      const unsubscribe = [
        registry.subscribe(childReads, notify),
        registry.subscribe(older, notify),
        registry.subscribe(gone, notify),
      ];
      const cursorOnly = Option.some({ ...shellSnapshot, snapshotSequence: 7 });
      registry.set(shellState, AsyncResult.success({ ...shellAt(3), snapshot: cursorOnly }));
      expect(notified).toBe(0);
      unsubscribe[0]!();
      const merged = registry.get(families.snapshotAtom(TARGET.environmentId));
      setChildren("idle-child", "resumed", "gone");
      expect(notified).toBe(0);
      expect(registry.get(families.snapshotAtom(TARGET.environmentId))).toBe(merged);
      for (const stop of unsubscribe) stop();

      setChildren("idle-child", "resumed", "gone", "deleted");
      yield* Queue.offer(replies, Effect.succeed({ snapshotSequence: 6, threads: [] }));
      yield* lookupAnswers;
      expect(asked.at(-1)?.threadIds).toEqual(["deleted"]);
      expect([...registry.get(gone)!]).toEqual(["deleted"]);

      // Retry asks for the failed lookup again, next to the page it loads.
      loadOlder();
      expect(registry.get(older).status).toBe("pending");
      expect(registry.get(childReads).failed).toEqual([]);
      expect(failedLookups()).toEqual(["gone"]);
      yield* Queue.offerAll(replies, [failed, failed]);
      yield* olderSettles;
      expect(registry.get(older)).toMatchObject({ next: before, status: "failed" });
      expect(mergedIds()).toEqual(["parent", "idle-child", "resumed"]);

      // With every page read, a child in none of them is gone, even with its lookup still out.
      setChildren("idle-child", "resumed", "gone");
      loadOlder();
      expect(unanswered()).toEqual(["gone"]);
      yield* Queue.offerAll(replies, [
        Effect.never,
        Effect.succeed({ snapshotSequence: 6, threads: [row("older-child"), row("resumed")] }),
      ]);
      yield* olderSettles;
      expect(unanswered()).toEqual([]);
      expect([...registry.get(gone)!]).toEqual(["gone"]);
      expect(registry.get(older)).toMatchObject({ next: undefined, status: "ready" });
      expect(registry.get(families.hasOlderSubagentsAtom(ref))).toBe(false);
      expect(mergedIds()).toEqual(["parent", "idle-child", "older-child", "resumed"]);
      const settledReads = asked.length;
      setChildren("oldest", "idle-child", "resumed", "gone");
      expect(unanswered()).toEqual([]);
      expect(asked).toHaveLength(settledReads);

      // A reconnect keeps the rows, so it keeps saying that older ones exist. Retry after a failed
      // first page reads that page again, not the one after the old cursor.
      const later = {
        updatedAt: "2026-09-01T00:00:00.000Z",
        threadId: ThreadId.make("older-child"),
      };
      const secondPage = {
        snapshotSequence: 6,
        threads: [row("older-child")],
        olderSubagents: later,
      };
      setChildren();
      registry.set(shellState, AsyncResult.success(shellAt(4)));
      yield* Queue.offerAll(replies, [Effect.succeed(firstPage), Effect.succeed(secondPage)]);
      yield* settle;
      yield* olderSettles;
      expect(registry.get(older)).toMatchObject({ next: later, status: "ready" });
      // A session replaced within one generation refreshes the read it already has.
      families.refresh(registry, TARGET.environmentId, parent.id);
      yield* Queue.offer(replies, failed);
      yield* settle;
      expect(registry.get(older)).toMatchObject({ next: later, status: "failed" });
      // A rebuilt shell shows its cached rows first, and then resumes.
      const unwatch = registry.mount(older);
      registry.set(shellState, AsyncResult.success(shellAt(0)));
      registry.set(shellState, AsyncResult.success({ ...shellAt(5), resumedFromCache: true }));
      expect(registry.get(older)).toMatchObject({ next: later, status: "pending" });
      yield* Queue.offer(replies, failed);
      yield* settle;
      expect(mergedIds()).toEqual(["parent", "idle-child", "older-child"]);
      expect(registry.get(older)).toMatchObject({ next: later, status: "failed" });
      expect(registry.get(families.hasOlderSubagentsAtom(ref))).toBe(true);
      const beforeRetry = asked.length;
      loadOlder();
      yield* Queue.offerAll(replies, [Effect.succeed(firstPage), Effect.succeed(secondPage)]);
      yield* settle;
      yield* olderSettles;
      expect(asked.slice(beforeRetry).map((input) => input.before)).toEqual([undefined, before]);
      unwatch();
      expect(registry.get(older)).toMatchObject({ next: later, status: "ready" });

      // A page that has the child answers for its failed lookup, which is not asked for again.
      setChildren("oldest");
      yield* Queue.offer(replies, failed);
      yield* lookupAnswers;
      yield* olderSettles;
      expect(registry.get(older)).toMatchObject({ next: later, status: "failed" });
      loadOlder();
      const last = { ...later, threadId: ThreadId.make("oldest") };
      const thirdPage = { snapshotSequence: 6, threads: [row("oldest")], olderSubagents: last };
      yield* Queue.offerAll(replies, [failed, Effect.succeed(thirdPage)]);
      yield* olderSettles;
      expect(registry.get(older)).toMatchObject({ next: last, status: "ready" });
      expect(unanswered()).toEqual([]);
      expect(failedLookups()).toEqual([]);
      const beforeNext = asked.length;
      loadOlder();
      yield* Queue.offer(replies, Effect.succeed({ snapshotSequence: 6, threads: [] }));
      yield* olderSettles;
      expect(asked.slice(beforeNext).map((input) => input.before)).toEqual([last]);

      // A cursor that does not move ends the paging instead of reading one page forever.
      setChildren();
      registry.set(shellState, AsyncResult.success(shellAt(6)));
      yield* Queue.offer(replies, Effect.succeed(firstPage));
      yield* Queue.offer(replies, Effect.succeed(firstPage));
      yield* settle;
      yield* olderSettles;
      loadOlder();
      yield* olderSettles;
      expect(registry.get(older)).toMatchObject({ next: undefined, status: "ready" });

      // A page without `olderSubagents` can still leave out forks and their subagents.
      registry.set(shellState, AsyncResult.success(shellAt(7)));
      yield* Queue.offer(replies, Effect.succeed({ snapshotSequence: 8, threads: [child] }));
      yield* settle;
      yield* Queue.offer(
        replies,
        Effect.succeed({ snapshotSequence: 8, threads: [child, row("cousin")] }),
      );
      const whole = yield* Effect.promise(() =>
        families.readWithFamily(registry, TARGET.environmentId, parent.id, mergedIds),
      );
      expect(asked.at(-1)?.subagentLimit).toBeUndefined();
      expect(whole).toContain("cousin");
    }),
  );
});
