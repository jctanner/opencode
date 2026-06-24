import { Cause, Effect, Layer } from "effect"
import { LocationServiceMap } from "../../location-layer"
import { SessionRunCoordinator } from "../run-coordinator"
import { SessionRunner } from "../runner"
import { SessionSchema } from "../schema"
import { SessionStore } from "../store"
import { SessionExecution } from "../execution"

/** Current-process routing for implicit-local Locations. Future remote placement belongs here. */
export const layer = Layer.effect(
  SessionExecution.Service,
  Effect.gen(function* () {
    yield* Effect.sync(() => {
      console.error("[opencode-debug] SessionExecution.local.layer initialized")
    })
    const store = yield* SessionStore.Service
    const locations = yield* LocationServiceMap
    const coordinator = yield* SessionRunCoordinator.make<SessionSchema.ID, SessionRunner.RunError>({
      drain: Effect.fnUntraced(function* (sessionID: SessionSchema.ID, force) {
        yield* Effect.sync(() => {
          console.error(`[opencode-debug] SessionExecution.local.drain.start sessionID=${sessionID} force=${force}`)
        })
        const session = yield* store.get(sessionID)
        if (!session) {
          yield* Effect.sync(() => {
            console.error(`[opencode-debug] SessionExecution.local.drain.missing-session sessionID=${sessionID}`)
          })
          return yield* Effect.die(`Session not found: ${sessionID}`)
        }
        yield* Effect.sync(() => {
          console.error(
            `[opencode-debug] SessionExecution.local.drain.session sessionID=${sessionID} directory=${session.location.directory} workspaceID=${session.location.workspaceID ?? ""}`,
          )
        })
        return yield* SessionRunner.Service.use((runner) => runner.run({ sessionID, force })).pipe(
          Effect.provide(locations.get(session.location)),
          Effect.tap(() =>
            Effect.sync(() => {
              console.error(`[opencode-debug] SessionExecution.local.drain.done sessionID=${sessionID}`)
            }),
          ),
          Effect.tapCause((cause) =>
            Cause.hasInterruptsOnly(cause)
              ? Effect.void
              : Effect.sync(() => {
                  console.error(`[opencode-debug] SessionExecution.local.drain.error sessionID=${sessionID}`, cause)
                }).pipe(
                  Effect.andThen(
                    Effect.logError("Failed to drain Session", cause).pipe(Effect.annotateLogs({ sessionID })),
                  ),
                ),
          ),
        )
      }),
    })

    return SessionExecution.Service.of({
      interrupt: (sessionID) =>
        Effect.sync(() => {
          console.error(`[opencode-debug] SessionExecution.local.interrupt sessionID=${sessionID}`)
        }).pipe(Effect.andThen(coordinator.interrupt(sessionID))),
      resume: (sessionID) =>
        Effect.sync(() => {
          console.error(`[opencode-debug] SessionExecution.local.resume sessionID=${sessionID}`)
        }).pipe(Effect.andThen(coordinator.run(sessionID))),
      wake: (sessionID) =>
        Effect.sync(() => {
          console.error(`[opencode-debug] SessionExecution.local.wake sessionID=${sessionID}`)
        }).pipe(Effect.andThen(coordinator.wake(sessionID))),
    })
  }),
)

export const defaultLayer = layer.pipe(Layer.provide(SessionStore.defaultLayer))
