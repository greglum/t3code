import { PrimaryConnectionTarget } from "@t3tools/client-runtime/connection";
import { scopeThreadRef, scopedThreadKey } from "@t3tools/client-runtime/environment";
import { runAtomCommand } from "@t3tools/client-runtime/state/runtime";
import type {
  EnvironmentShellState,
  EnvironmentThreadShell,
} from "@t3tools/client-runtime/state/shell";
import { createEnvironmentThreadShellAtoms } from "@t3tools/client-runtime/state/threads";
import {
  EnvironmentId,
  ThreadId,
  type OrchestrationV2ShellSnapshot,
  type OrchestrationV2ThreadFamily,
  type OrchestrationV2ThreadShell,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Option from "effect/Option";
import { AsyncResult, Atom, AtomRegistry } from "effect/reactivity";
import { describe, expect, it, vi } from "vite-plus/test";

import { makeThreadFixture } from "../test-fixtures";
import { startThreadVisitedMigration } from "./useThreadVisitedMigration";

type ThreadShellAtoms = ReturnType<typeof createEnvironmentThreadShellAtoms>;

const state = vi.hoisted(() => ({
  localVisits: {} as Record<string, string>,
  shells: null as ThreadShellAtoms | null,
}));

vi.mock("@t3tools/client-runtime/state/runtime", () => ({ runAtomCommand: vi.fn() }));
vi.mock("../uiStateStore", () => ({
  useUiStateStore: { getState: () => ({ threadLastVisitedAtById: state.localVisits }) },
}));
vi.mock("../state/threads", () => ({
  environmentThreadShells: new Proxy({} as ThreadShellAtoms, {
    get(_target, property) {
      if (state.shells === null) throw new Error("Expected setup() to initialize thread shells");
      return Reflect.get(state.shells, property);
    },
  }),
  threadEnvironment: { visit: {} },
}));

const localVisit = "2026-10-27T10:00:00.000Z";

function toSourceThread(thread: EnvironmentThreadShell): OrchestrationV2ThreadShell {
  return {
    ...thread.source,
    id: thread.id,
    projectId: thread.projectId,
    title: thread.title,
    itemCount: thread.itemCount,
    visibleItemCount: thread.visibleItemCount,
    updatedAt: DateTime.makeUnsafe(thread.updatedAt),
    archivedAt: thread.archivedAt === null ? null : DateTime.makeUnsafe(thread.archivedAt),
    lineage: thread.lineage,
    ...(thread.lastVisitedAt === undefined
      ? {}
      : {
          lastVisitedAt:
            thread.lastVisitedAt === null ? null : DateTime.makeUnsafe(thread.lastVisitedAt),
        }),
  };
}

function makeCatalog(environmentIds: ReadonlyArray<EnvironmentId>) {
  return {
    isReady: true,
    entries: new Map(
      environmentIds.map((environmentId) => [
        environmentId,
        {
          target: new PrimaryConnectionTarget({
            environmentId,
            label: environmentId,
            httpBaseUrl: "https://example.test",
            wsBaseUrl: "wss://example.test",
          }),
          profile: Option.none(),
          enabled: true,
        },
      ]),
    ),
  };
}

function setup(
  threads: ReadonlyArray<EnvironmentThreadShell>,
  localVisits?: Record<string, string>,
) {
  state.localVisits =
    localVisits ??
    Object.fromEntries(
      threads.map((thread) => [
        scopedThreadKey(scopeThreadRef(thread.environmentId, thread.id)),
        localVisit,
      ]),
    );
  vi.mocked(runAtomCommand).mockReset().mockResolvedValue(AsyncResult.success(undefined));

  const tasks: Array<() => void> = [];
  const registry = AtomRegistry.make({
    scheduleTask: (task) => {
      tasks.push(task);
      return () => {};
    },
  });
  let callbackRuns = 0;
  const trackedRegistry = new Proxy(registry, {
    get(target, property, receiver) {
      if (property === "subscribe") {
        const subscribe: AtomRegistry.AtomRegistry["subscribe"] = (atom, listener, options) =>
          target.subscribe(
            atom,
            (value) => {
              callbackRuns += 1;
              listener(value);
            },
            options,
          );
        return subscribe;
      }
      const value = Reflect.get(target, property, receiver);
      return typeof value === "function" ? value.bind(target) : value;
    },
  });

  const snapshotAtom = Atom.family((_environmentId: EnvironmentId) =>
    Atom.make<OrchestrationV2ShellSnapshot | null>(null).pipe(Atom.keepAlive),
  );
  const connectionPhaseAtom = Atom.family((_environmentId: EnvironmentId) =>
    Atom.make<"connected">("connected"),
  );
  const shellStateAtom = Atom.family((_environmentId: EnvironmentId) =>
    Atom.make<Pick<EnvironmentShellState, "status" | "removedAt">>({
      status: "live",
      removedAt: new Map(),
    }),
  );
  const familyAtom = Atom.family((_key: string) =>
    Atom.make<AsyncResult.AsyncResult<OrchestrationV2ThreadFamily, unknown>>(AsyncResult.initial()),
  );
  const threadGroupsEnabledAtom = Atom.family((_environmentId: EnvironmentId) => Atom.make(true));
  const catalogValueAtom = Atom.make(makeCatalog([])).pipe(Atom.keepAlive);
  state.shells = createEnvironmentThreadShellAtoms({
    catalogValueAtom,
    connectionPhaseAtom,
    snapshotAtom,
    shellStateAtom,
    threadFamilyAtom: (environmentId, threadId) =>
      familyAtom(JSON.stringify([environmentId, threadId])),
    hiddenThreadTagsAtom: () => Atom.make(null),
    threadGroupsEnabledAtom,
  });

  let sequence = 0;
  const knownEnvironments = new Set<EnvironmentId>();
  const publish = (next: ReadonlyArray<EnvironmentThreadShell>) => {
    sequence += 1;
    const byEnvironment = new Map<EnvironmentId, OrchestrationV2ThreadShell[]>();
    for (const environmentId of knownEnvironments) byEnvironment.set(environmentId, []);
    for (const thread of next) {
      knownEnvironments.add(thread.environmentId);
      const list = byEnvironment.get(thread.environmentId) ?? [];
      list.push(toSourceThread(thread));
      byEnvironment.set(thread.environmentId, list);
    }
    registry.set(catalogValueAtom, makeCatalog([...knownEnvironments]));
    for (const [environmentId, environmentThreads] of byEnvironment) {
      registry.set(snapshotAtom(environmentId), {
        schemaVersion: 1,
        snapshotSequence: sequence,
        projects: [],
        threads: environmentThreads,
        archivedThreads: [],
      });
    }
    for (let task = tasks.shift(); task !== undefined; task = tasks.shift()) task();
  };

  publish(threads);
  const stop = startThreadVisitedMigration(trackedRegistry);
  return {
    get callbackRuns() {
      return callbackRuns;
    },
    setThreads: publish,
    [Symbol.dispose]() {
      stop();
      registry.dispose();
      state.shells = null;
    },
  };
}

describe("startThreadVisitedMigration", () => {
  it("preserves mark unread when a client with a newer local visit reloads", () => {
    using _migration = setup([makeThreadFixture({ lastVisitedAt: "2026-10-27T09:59:59.999Z" })]);

    expect(runAtomCommand).not.toHaveBeenCalled();
  });

  it("seeds unset visits once per environment and thread", () => {
    const thread = makeThreadFixture({ lastVisitedAt: null });
    const remote = { ...thread, environmentId: EnvironmentId.make("remote") };
    using migration = setup([thread, remote]);

    expect(vi.mocked(runAtomCommand).mock.calls.map((call) => call[2])).toEqual([
      {
        environmentId: thread.environmentId,
        input: { threadId: thread.id, visitedAt: localVisit },
      },
      {
        environmentId: remote.environmentId,
        input: { threadId: remote.id, visitedAt: localVisit },
      },
    ]);
    migration.setThreads([{ ...thread }, { ...remote }]);
    expect(runAtomCommand).toHaveBeenCalledTimes(2);
  });

  it("skips re-running on existing shell updates while seeding newly added thread refs", () => {
    const existing = makeThreadFixture({
      id: ThreadId.make("thread-existing"),
      lastVisitedAt: null,
    });
    const newlyAddedArchived = makeThreadFixture({
      id: ThreadId.make("thread-archived"),
      archivedAt: "2026-10-27T09:00:00.000Z",
      lastVisitedAt: null,
    });
    const newlyAddedSideChat = makeThreadFixture({
      environmentId: EnvironmentId.make("remote"),
      id: ThreadId.make("thread-side-chat"),
      lineage: {
        rootThreadId: existing.id,
        parentThreadId: existing.id,
        relationshipToParent: "fork",
        sideChat: true,
      },
      lastVisitedAt: null,
    });
    const localVisits = Object.fromEntries(
      [existing, newlyAddedArchived, newlyAddedSideChat].map((thread) => [
        scopedThreadKey(scopeThreadRef(thread.environmentId, thread.id)),
        localVisit,
      ]),
    );
    using migration = setup([existing], localVisits);

    expect(migration.callbackRuns).toBe(1);
    expect(runAtomCommand).toHaveBeenCalledTimes(1);

    for (let tick = 1; tick <= 10; tick += 1) {
      migration.setThreads([
        {
          ...existing,
          title: `Streaming ${tick}`,
          itemCount: tick,
          updatedAt: new Date(Date.UTC(2026, 9, 27, 10, 0, tick)).toISOString(),
        },
      ]);
    }
    expect(migration.callbackRuns).toBe(1);
    expect(runAtomCommand).toHaveBeenCalledTimes(1);

    migration.setThreads([existing, newlyAddedArchived]);
    expect(migration.callbackRuns).toBe(2);

    migration.setThreads([existing, newlyAddedArchived, newlyAddedSideChat]);
    expect(migration.callbackRuns).toBe(3);
    expect(vi.mocked(runAtomCommand).mock.calls.map((call) => call[2])).toEqual([
      {
        environmentId: existing.environmentId,
        input: { threadId: existing.id, visitedAt: localVisit },
      },
      {
        environmentId: newlyAddedArchived.environmentId,
        input: { threadId: newlyAddedArchived.id, visitedAt: localVisit },
      },
      {
        environmentId: newlyAddedSideChat.environmentId,
        input: { threadId: newlyAddedSideChat.id, visitedAt: localVisit },
      },
    ]);
  });
});
