import { useAtomValue } from "@effect/atom-react";
import type { EnvironmentPresentation } from "@t3tools/client-runtime/connection";
import { enabledEnvironmentIds } from "@t3tools/client-runtime/state/connections";
import {
  createEnvironmentPresentationAtoms,
  createEnvironmentSummaryAtoms,
} from "@t3tools/client-runtime/state/presentation";
import type { EnvironmentId, HostPressure } from "@t3tools/contracts";
import { isAgentMcpServerOff } from "@t3tools/shared/agentTools";
import * as Option from "effect/Option";
import { Atom } from "effect/reactivity";
import { shallow } from "zustand/shallow";

import { environmentCatalog } from "../connection/catalog";
import { serverEnvironment } from "./server";
import { expectsPrimaryEnvironment } from "./shell";

export const environmentPresentations = createEnvironmentPresentationAtoms({
  catalogValueAtom: environmentCatalog.catalogValueAtom,
  stateAtom: environmentCatalog.stateAtom,
  serverConfigValueAtom: serverEnvironment.configValueAtom,
});

export const mcpFailuresByEnvironmentAtom = Atom.make((get) => {
  const presentations = get(environmentPresentations.presentationsAtom);
  return [...get(environmentPresentations.providersByEnvironmentAtom)].flatMap(
    ([environmentId, providers]) => {
      const environment = presentations.get(environmentId);
      if (environment?.connection.phase !== "connected") return [];
      const settings = environment.serverConfig?.settings;
      if (!settings) return [];
      const failures = providers.flatMap((provider) =>
        !provider.enabled
          ? []
          : (provider.mcpStartupFailures ?? [])
              .filter(({ name }) => !isAgentMcpServerOff(settings, name))
              .map((failure) => ({
                ...failure,
                instanceId: provider.instanceId,
                provider: provider.displayName ?? provider.driver,
              })),
      );
      if (!failures.length) return [];
      return [{ environmentId, label: environment.entry.target.label, failures }];
    },
  );
}).pipe(Atom.withLabel("web-mcp-startup-failures"));

export const hasMcpFailuresAtom = Atom.make((get) => get(mcpFailuresByEnvironmentAtom).length > 0);

// Host telemetry updates on every sample. Only pressure widgets read the samples.
export const environmentHostPressureAtom = Atom.make((get) => {
  const next = new Map<EnvironmentId, HostPressure>();
  for (const environmentId of enabledEnvironmentIds(get(environmentCatalog.catalogValueAtom))) {
    const pressure = get(serverEnvironment.hostPressureValueAtom(environmentId));
    if (pressure !== undefined) next.set(environmentId, pressure);
  }
  const previous = Option.getOrNull(get.self<ReadonlyMap<EnvironmentId, HostPressure>>());
  return previous !== null && shallow(previous, next) ? previous : next;
}).pipe(Atom.withLabel("web-environment-host-pressure"));

export const environmentSummaries = createEnvironmentSummaryAtoms({
  catalogValueAtom: environmentCatalog.catalogValueAtom,
  presentationAtom: environmentPresentations.presentationAtom,
});

const EMPTY_ENVIRONMENT_PRESENTATION_ATOM = Atom.make<EnvironmentPresentation | null>(null).pipe(
  Atom.withLabel("web-environment-presentation:empty"),
);

/** The catalog has loaded without a usable connection to the environment (as `enabledEnvironmentIds` counts them). */
export const environmentUnreachableAtom = Atom.family((environmentId: EnvironmentId | null) =>
  Atom.make((get) => {
    if (environmentId === null) return false;
    const catalog = get(environmentCatalog.catalogValueAtom);
    if (!catalog.isReady) return false;
    // The catalog is ready before primary discovery lands; until then it cannot prove absence.
    if (
      expectsPrimaryEnvironment() &&
      !Array.from(catalog.entries.values()).some(
        (entry) => entry.target._tag === "PrimaryConnectionTarget",
      )
    ) {
      return false;
    }
    const entry = catalog.entries.get(environmentId);
    return !entry?.enabled || entry.unsupportedReason !== undefined;
  }),
);

export function useEnvironmentPresentation(environmentId: EnvironmentId | null) {
  const catalog = useAtomValue(environmentCatalog.catalogValueAtom);
  const presentation = useAtomValue(
    environmentId === null
      ? EMPTY_ENVIRONMENT_PRESENTATION_ATOM
      : environmentPresentations.presentationAtom(environmentId),
  );
  return {
    isReady: catalog.isReady,
    presentation,
  };
}
