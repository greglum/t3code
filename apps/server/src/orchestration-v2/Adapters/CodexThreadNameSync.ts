import type * as CodexErrors from "effect-codex-app-server/errors";
import * as Effect from "effect/Effect";
import type * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";

interface ThreadNameState {
  applied?: string;
  desired?: string;
  version: number;
  readonly permit: Semaphore.Semaphore;
}

export function makeCodexThreadNameSync(input: {
  readonly scope: Scope.Scope;
  readonly isRetired: () => boolean;
  readonly rename: (
    threadId: string,
    name: string,
  ) => Effect.Effect<unknown, CodexErrors.CodexAppServerError>;
}) {
  const states = new Map<string, ThreadNameState>();
  const stateOf = (threadId: string) => {
    let state = states.get(threadId);
    if (state === undefined) {
      state = { version: 0, permit: Semaphore.makeUnsafe(1) };
      states.set(threadId, state);
    }
    return state;
  };
  const sync = Effect.fn("CodexAdapter.applyThreadName")(
    function* (threadId: string) {
      const state = stateOf(threadId);
      while (!input.isRetired()) {
        const name = state.desired;
        if (name === undefined || state.applied === name) return;
        const renamed = yield* input
          .rename(threadId, name)
          .pipe(Effect.timeout("10 seconds"), Effect.isSuccess);
        if (renamed) state.applied = name;
        else {
          delete state.applied;
          if (state.desired === name) return;
        }
      }
    },
    (effect, threadId) => stateOf(threadId).permit.withPermit(effect),
  );

  return {
    version: (threadId: string) => states.get(threadId)?.version ?? 0,
    apply: (threadId: string, name: string) =>
      Effect.suspend(() => {
        const state = stateOf(threadId);
        state.desired = name;
        state.version += 1;
        return sync(threadId);
      }),
    schedule: (threadId: string, name: string, version: number) =>
      Effect.suspend(() => {
        const state = stateOf(threadId);
        if (state.version !== version) return Effect.void;
        if (state.applied === name && state.desired === name) return Effect.void;
        state.desired = name;
        state.version += 1;
        return sync(threadId).pipe(Effect.forkIn(input.scope), Effect.asVoid);
      }),
  };
}
