import { Effect } from "effect"
import type { Context } from "effect"
import { Atom } from "effect/reactivity"
import type { AnyAudienceClass, AudienceClassValue, OptimisticRows, SyncClientService, SyncedView } from "../index.ts"

export const syncedActionAtom = <
  RuntimeServices,
  ClientIdentifier extends RuntimeServices,
  RuntimeError,
  Name extends string,
  Audience extends AnyAudienceClass,
  Row,
  ActionInput,
  Success,
  SendError,
  SendRequires extends RuntimeServices,
>(input: {
  readonly runtime: Atom.AtomRuntime<RuntimeServices, RuntimeError>
  readonly syncClient: Context.Key<ClientIdentifier, SyncClientService>
  readonly view: SyncedView<Name, Audience, Row>
  readonly optimistic: (
    actionInput: ActionInput,
    optimisticRows: OptimisticRows<Row, AudienceClassValue<Audience>>,
  ) => void
  readonly send: (actionInput: ActionInput) => Effect.Effect<Success, SendError, SendRequires>
}): Atom.AtomResultFn<ActionInput, Success, SendError | RuntimeError> =>
  input.runtime
    .fn(
      (actionInput: ActionInput) =>
        Effect.flatMap(Effect.service(input.syncClient), (syncClient) =>
          syncClient.action(input.view, { optimistic: input.optimistic, send: input.send })(actionInput),
        ),
      { concurrent: true },
    )
    .pipe(Atom.keepAlive)
