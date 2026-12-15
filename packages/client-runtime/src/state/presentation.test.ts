import { describe, expect, it } from "@effect/vitest";
import {
  EnvironmentId,
  IsoDateTime,
  ProviderInstanceId,
  type ServerConfig,
  type ServerProvider,
} from "@t3tools/contracts";
import * as Option from "effect/Option";
import { AsyncResult, Atom, AtomRegistry } from "effect/reactivity";
import type { ConnectionCatalogEntry } from "../connection/catalog.ts";
import { AVAILABLE_CONNECTION_STATE, PrimaryConnectionTarget } from "../connection/model.ts";
import {
  createEnvironmentPresentationAtoms,
  createEnvironmentSummaryAtoms,
  reuseProvidersIgnoringCheckedAt,
} from "./presentation.ts";
import { applyServerConfigProjection } from "./serverConfigProjection.ts";
import type { EnvironmentCatalogState } from "./connections.ts";

const FIRST = EnvironmentId.make("first");
const SECOND = EnvironmentId.make("second");
function entry(
  environmentId: EnvironmentId,
  label = environmentId as string,
): ConnectionCatalogEntry {
  return {
    target: new PrimaryConnectionTarget({
      environmentId,
      label,
      httpBaseUrl: "https://example.test",
      wsBaseUrl: "wss://example.test",
    }),
    enabled: true,
    profile: Option.none(),
  };
}
function config(cwd = "/workspace"): ServerConfig {
  return {
    cwd,
    environment: { capabilities: {}, platform: { machine: "desktop" } },
  } as ServerConfig;
}
function harness() {
  const catalog = Atom.make<EnvironmentCatalogState>({
    isReady: true,
    entries: new Map([
      [FIRST, entry(FIRST)],
      [SECOND, entry(SECOND)],
    ]),
  });
  const configs = Atom.family((_id: EnvironmentId) => Atom.make<ServerConfig | null>(config()));
  const state = Atom.make(AsyncResult.success(AVAILABLE_CONNECTION_STATE));
  const full = createEnvironmentPresentationAtoms({
    catalogValueAtom: catalog,
    stateAtom: () => state,
    serverConfigValueAtom: configs,
  });
  const summaries = createEnvironmentSummaryAtoms({
    catalogValueAtom: catalog,
    presentationAtom: full.presentationAtom,
  });
  return { catalog, configs, state, full, ...summaries, registry: AtomRegistry.make() };
}

describe("environment summary subscriptions", () => {
  it("tracks loaded configs across environments, config loss and removal", () => {
    const h = harness();
    const stop = h.registry.subscribe(h.pullRequestsSupportedAtom, () => {});
    try {
      h.registry.set(h.configs(FIRST), null);
      h.registry.set(h.configs(SECOND), null);
      expect(h.registry.get(h.pullRequestsSupportedAtom)).toBe(false);
      h.registry.set(h.configs(FIRST), config());
      expect(h.registry.get(h.pullRequestsSupportedAtom)).toBe(true);
      h.registry.set(h.configs(SECOND), config());
      h.registry.set(h.configs(FIRST), null);
      expect(h.registry.get(h.pullRequestsSupportedAtom)).toBe(true);
      h.registry.set(h.catalog, { isReady: true, entries: new Map([[FIRST, entry(FIRST)]]) });
      expect(h.registry.get(h.pullRequestsSupportedAtom)).toBe(false);
      expect(h.registry.get(h.environmentIdsAtom)).toEqual([FIRST]);
      expect(h.registry.get(h.identitiesAtom)).toEqual([{ environmentId: FIRST, label: "first" }]);
      h.registry.set(h.catalog, {
        isReady: true,
        entries: new Map([
          [SECOND, entry(SECOND)],
          [FIRST, entry(FIRST)],
        ]),
      });
      expect(h.registry.get(h.environmentIdsAtom)).toEqual([SECOND, FIRST]);
      expect(h.registry.get(h.pullRequestsSupportedAtom)).toBe(true);
      h.registry.set(h.configs(SECOND), null);
      expect(h.registry.get(h.pullRequestsSupportedAtom)).toBe(false);
      h.registry.set(h.catalog, { isReady: true, entries: new Map() });
      expect(h.registry.get(h.environmentIdsAtom)).toEqual([]);
      expect(h.registry.get(h.identitiesAtom)).toEqual([]);
      expect(h.registry.get(h.environmentsAtom)).toEqual([]);
    } finally {
      stop();
      h.registry.dispose();
    }
  });
});

describe("presentations with providers", () => {
  it("leaves out disabled connections until they are re-enabled", () => {
    const h = harness();
    const atom = h.full.presentationsWithProvidersAtom;
    const withSecond = (enabled: boolean): EnvironmentCatalogState => ({
      isReady: true,
      entries: new Map([
        [FIRST, entry(FIRST)],
        [SECOND, { ...entry(SECOND), enabled }],
      ]),
    });
    const stop = h.registry.subscribe(atom, () => {});
    try {
      h.registry.set(h.configs(SECOND), config("/second"));
      h.registry.set(h.catalog, withSecond(false));
      expect([...h.registry.get(atom).keys()]).toEqual([FIRST]);
      expect(h.registry.get(h.full.presentationsAtom).has(SECOND)).toBe(true);
      h.registry.set(h.catalog, withSecond(true));
      expect([...h.registry.get(atom).keys()]).toEqual([FIRST, SECOND]);
      expect(h.registry.get(atom).get(SECOND)?.serverConfig?.cwd).toBe("/second");
    } finally {
      stop();
      h.registry.dispose();
    }
  });

  it("orders pinned environments first and re-emits when pin state changes", () => {
    const h = harness();
    const stopPresentations = h.registry.subscribe(h.full.presentationsAtom, () => {});
    const stopSummaries = h.registry.subscribe(h.environmentsAtom, () => {});
    try {
      expect([...h.registry.get(h.full.presentationsAtom).keys()]).toEqual([FIRST, SECOND]);
      expect(h.registry.get(h.environmentIdsAtom)).toEqual([FIRST, SECOND]);
      expect(
        h.registry.get(h.environmentsAtom).map((env) => [env.environmentId, env.isPinned]),
      ).toEqual([
        [FIRST, false],
        [SECOND, false],
      ]);

      h.registry.set(h.catalog, {
        isReady: true,
        entries: new Map([
          [FIRST, entry(FIRST)],
          [SECOND, { ...entry(SECOND), pinned: true }],
        ]),
      });

      expect([...h.registry.get(h.full.presentationsAtom).keys()]).toEqual([SECOND, FIRST]);
      expect(h.registry.get(h.environmentIdsAtom)).toEqual([SECOND, FIRST]);
      expect(h.registry.get(h.identitiesAtom).map((item) => item.environmentId)).toEqual([
        SECOND,
        FIRST,
      ]);
      expect(
        h.registry.get(h.environmentsAtom).map((env) => [env.environmentId, env.isPinned]),
      ).toEqual([
        [SECOND, true],
        [FIRST, false],
      ]);

      h.registry.set(h.catalog, {
        isReady: true,
        entries: new Map([
          [FIRST, entry(FIRST)],
          [SECOND, entry(SECOND)],
        ]),
      });

      expect([...h.registry.get(h.full.presentationsAtom).keys()]).toEqual([FIRST, SECOND]);
      expect(h.registry.get(h.environmentIdsAtom)).toEqual([FIRST, SECOND]);
    } finally {
      stopPresentations();
      stopSummaries();
      h.registry.dispose();
    }
  });

  it("ignores checkStampsUpdated ticks in providersByEnvironmentAtom while notifying on status or model changes", () => {
    const h = harness();
    const instanceId = ProviderInstanceId.make("codex");
    const initialModels = [{ slug: "gpt-5", name: "GPT-5" }];
    const makeProvider = (
      checkedAt: string,
      overrides: Partial<Pick<ServerProvider, "status" | "models">> = {},
    ) =>
      ({
        instanceId,
        status: overrides.status ?? "ready",
        checkedAt: IsoDateTime.make(checkedAt),
        models: overrides.models ?? initialModels,
        usageLimits: { checkedAt: IsoDateTime.make(checkedAt), windows: [] },
        versionAdvisory: { status: "current", checkedAt: IsoDateTime.make(checkedAt) },
      }) as unknown as ServerProvider;

    const initialConfig = {
      ...config(),
      providers: [makeProvider("2026-12-14T10:00:00.000Z")],
    } as ServerConfig;
    let projection = applyServerConfigProjection(Option.none(), {
      version: 1,
      type: "snapshot",
      config: initialConfig,
    });
    expect(Option.isSome(projection)).toBe(true);
    h.registry.set(h.configs(FIRST), Option.getOrThrow(projection).config);

    let providerNotifications = 0;
    let presentationNotifications = 0;
    let presentationsNotifications = 0;
    let usageNotifications = 0;
    let rawConfigNotifications = 0;

    const stopProviders = h.registry.subscribe(h.full.providersByEnvironmentAtom, () => {
      providerNotifications += 1;
    });
    const stopPresentation = h.registry.subscribe(h.full.presentationAtom(FIRST), () => {
      presentationNotifications += 1;
    });
    const stopPresentations = h.registry.subscribe(h.full.presentationsAtom, () => {
      presentationsNotifications += 1;
    });
    const stopUsage = h.registry.subscribe(h.full.presentationsWithProvidersAtom, () => {
      usageNotifications += 1;
    });
    const stopRaw = h.registry.subscribe(h.configs(FIRST), () => {
      rawConfigNotifications += 1;
    });

    try {
      const initialProviders = h.registry.get(h.full.providersByEnvironmentAtom).get(FIRST);
      expect(initialProviders).toBeDefined();

      for (let tick = 1; tick <= 10; tick += 1) {
        const stamp = IsoDateTime.make(`2026-12-14T10:00:${String(tick).padStart(2, "0")}.000Z`);
        projection = applyServerConfigProjection(projection, {
          version: 1,
          type: "checkStampsUpdated",
          payload: {
            providers: [
              {
                instanceId,
                checkedAt: stamp,
                usageLimitsCheckedAt: stamp,
                versionAdvisoryCheckedAt: stamp,
              },
            ],
          },
        });
        h.registry.set(h.configs(FIRST), Option.getOrThrow(projection).config);
      }

      expect(rawConfigNotifications).toBe(10);
      expect(usageNotifications).toBe(10);
      expect(
        h.registry.get(h.full.presentationsWithProvidersAtom).get(FIRST)?.serverConfig?.providers[0]
          ?.checkedAt,
      ).toBe("2026-12-14T10:00:10.000Z");
      expect(providerNotifications).toBe(0);
      expect(presentationNotifications).toBe(0);
      expect(presentationsNotifications).toBe(0);
      expect(h.registry.get(h.full.providersByEnvironmentAtom).get(FIRST)).toBe(initialProviders);

      // A real provider status change notifies immediately.
      projection = applyServerConfigProjection(projection, {
        version: 1,
        type: "providerStatuses",
        payload: {
          providers: [makeProvider("2026-12-14T10:00:11.000Z", { status: "error" })],
        },
      });
      h.registry.set(h.configs(FIRST), Option.getOrThrow(projection).config);
      expect(providerNotifications).toBe(1);
      expect(h.registry.get(h.full.providersByEnvironmentAtom).get(FIRST)?.[0]?.status).toBe(
        "error",
      );
      expect(presentationNotifications).toBe(0);

      // A real model list change notifies immediately too.
      projection = applyServerConfigProjection(projection, {
        version: 1,
        type: "providerStatuses",
        payload: {
          providers: [
            makeProvider("2026-12-14T10:00:12.000Z", {
              status: "error",
              models: [
                ...initialModels,
                { slug: "gpt-5-mini", name: "GPT-5 Mini" },
              ] as unknown as ServerProvider["models"],
            }),
          ],
        },
      });
      h.registry.set(h.configs(FIRST), Option.getOrThrow(projection).config);
      expect(providerNotifications).toBe(2);
      expect(
        h.registry.get(h.full.providersByEnvironmentAtom).get(FIRST)?.[0]?.models,
      ).toHaveLength(2);

      // A real keybindings update still notifies presentation readers.
      projection = applyServerConfigProjection(projection, {
        version: 1,
        type: "keybindingsUpdated",
        payload: { keybindings: [], issues: [] },
      });
      h.registry.set(h.configs(FIRST), Option.getOrThrow(projection).config);
      expect(presentationNotifications).toBe(1);
      expect(h.registry.get(h.full.presentationAtom(FIRST))?.serverConfig?.keybindings).toEqual([]);
    } finally {
      stopProviders();
      stopPresentation();
      stopPresentations();
      stopUsage();
      stopRaw();
      h.registry.dispose();
    }
  });

  it("takes the new provider list when providers are added or reordered while reusing unchanged entries", () => {
    const models = [{ slug: "opus", name: "Opus" }];
    const provider = (instanceId: string, checkedAt: string, status = "ready") =>
      ({
        instanceId,
        status,
        checkedAt,
        models,
        versionAdvisory: { status: "current", checkedAt },
      }) as unknown as ServerProvider;
    const previous = [provider("claude", "a"), provider("codex", "a")];
    const reordered = [provider("codex", "b"), provider("claude", "b")];
    const merged = reuseProvidersIgnoringCheckedAt(previous, reordered);
    expect(merged.map((entry) => entry.instanceId)).toEqual(["codex", "claude"]);
    expect(merged[0]).toBe(previous[1]);
    const added = reuseProvidersIgnoringCheckedAt(previous, [...previous, provider("cursor", "b")]);
    expect(added).toHaveLength(3);
  });
});
