import { CodexSettings, ProviderSessionId, ThreadId } from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as AdapterHarness from "@t3tools/provider-testing/adapterHarness";
import { assert, describe, it } from "@effect/vitest";
import * as Digest from "effect/crypto/Digest";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Schema from "effect/Schema";
import { TestClock } from "effect/testing";

import { ServerConfig } from "../../config.ts";
import * as CodexSampleUsage from "../../usage/CodexSampleUsage.ts";
import * as ProviderReplayHarness from "../../../testkit/ProviderReplayHarness.ts";
import * as CodexAdapter from "./CodexAdapter.ts";
import { makeFakeCodexClient } from "./CodexFakeClient.ts";

const DEFAULT_CODEX_SETTINGS = Schema.decodeSync(CodexSettings)({});
const MODEL_SELECTION = { instanceId: CodexAdapter.CODEX_DEFAULT_INSTANCE_ID, model: "gpt-5.4" };
const RUNTIME_POLICY = {
  cwd: "/workspace",
  workspaceRoots: ["/workspace"],
  runtimeMode: "full-access" as const,
};
const layerAdapterTest = AdapterHarness.testLayer();

describe("CodexThreadNameSync", () => {
  it.effect(
    "starts turn/start without waiting for thread/name/set and serializes quick renames",
    () =>
      Effect.gen(function* () {
        const firstRenameStarted = yield* Deferred.make<void>();
        const secondRenameStarted = yield* Deferred.make<void>();
        const completedRenames: Array<string> = [];
        let inFlightRenames = 0;
        let maxInFlightRenames = 0;
        let renameStarts = 0;
        const fake = yield* makeFakeCodexClient({
          onRequest: (method, params, _ctrl, fallback) => {
            if (method !== "thread/name/set") return fallback();
            const name = (params as { readonly name: string }).name;
            return Effect.gen(function* () {
              renameStarts += 1;
              inFlightRenames += 1;
              maxInFlightRenames = Math.max(maxInFlightRenames, inFlightRenames);
              if (renameStarts === 1) yield* Deferred.succeed(firstRenameStarted, undefined);
              if (renameStarts === 2) yield* Deferred.succeed(secondRenameStarted, undefined);
              yield* Effect.sleep("200 millis");
              const result = yield* fallback();
              completedRenames.push(name);
              return result;
            }).pipe(
              Effect.ensuring(
                Effect.sync(() => {
                  inFlightRenames -= 1;
                }),
              ),
            );
          },
        });
        const serverConfig = yield* ProviderReplayHarness.makeReplayServerConfig(
          "turn-start-async-rename",
        ).pipe(Effect.orDie);
        const adapter = yield* CodexAdapter.makeCodexAdapter({
          instanceId: CodexAdapter.CODEX_DEFAULT_INSTANCE_ID,
          settings: DEFAULT_CODEX_SETTINGS,
          environment: {},
          clientFactory: { open: () => Effect.succeed(fake.client) },
          digest: yield* Digest.Digest,
          fileSystem: yield* FileSystem.FileSystem,
          idAllocator: yield* IdAllocator.IdAllocatorV2,
          serverConfig,
          sampleUsage: yield* CodexSampleUsage.CodexSampleUsage.pipe(
            Effect.provide(CodexSampleUsage.layer),
            Effect.provideService(ServerConfig, serverConfig),
          ),
        });
        const harness = yield* AdapterHarness.open(adapter, {
          threadId: ThreadId.make("thread-turn-start-async-rename"),
          providerSessionId: ProviderSessionId.make("session-turn-start-async-rename"),
          modelSelection: MODEL_SELECTION,
          runtimePolicy: RUNTIME_POLICY,
          promptSuggestions: Effect.succeed(false),
          backgroundCompaction: Effect.succeed(false),
        });
        const thread = yield* harness.ensureThread({
          threadId: harness.defaultThreadId,
          modelSelection: MODEL_SELECTION,
          runtimePolicy: RUNTIME_POLICY,
        });

        const turn = yield* thread.startTurn("Hello");
        assert.include(
          fake.controller.requests().map((request) => request.method),
          "turn/start",
        );
        assert.deepEqual(completedRenames, []);

        yield* Deferred.await(firstRenameStarted);
        const rename1 = yield* thread
          .applyTitle("Middle title")
          .pipe(Effect.forkChild({ startImmediately: true }));
        const rename2 = yield* thread
          .applyTitle("Newest title")
          .pipe(Effect.forkChild({ startImmediately: true }));

        yield* TestClock.adjust("200 millis");
        yield* Deferred.await(secondRenameStarted);
        yield* TestClock.adjust("200 millis");
        yield* Fiber.join(rename1);
        yield* Fiber.join(rename2);
        yield* turn.awaitTerminal();

        const methods = fake.controller.requests().map((request) => request.method);
        assert.isBelow(methods.indexOf("turn/start"), methods.indexOf("thread/name/set"));
        assert.equal(maxInFlightRenames, 1);
        assert.deepEqual(completedRenames, [thread.appThread.title, "Newest title"]);
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );
});
