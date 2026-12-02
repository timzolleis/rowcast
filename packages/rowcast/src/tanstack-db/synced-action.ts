import { Effect } from "effect"
import type { Context, ManagedRuntime } from "effect"
import type { AnyAudienceClass, AudienceClassValue, OptimisticRows, SyncClientService, SyncedView } from "../index.ts"

export const syncedAction =
  <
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
    readonly runtime: ManagedRuntime.ManagedRuntime<RuntimeServices, RuntimeError>
    readonly syncClient: Context.Key<ClientIdentifier, SyncClientService>
    readonly view: SyncedView<Name, Audience, Row>
    readonly optimistic: (
      actionInput: ActionInput,
      optimisticRows: OptimisticRows<Row, AudienceClassValue<Audience>>,
    ) => void
    readonly send: (actionInput: ActionInput) => Effect.Effect<Success, SendError, SendRequires>
  }) =>
  (actionInput: ActionInput): Promise<Success> =>
    input.runtime.runPromise(
      Effect.flatMap(Effect.service(input.syncClient), (syncClient) =>
        syncClient.action(input.view, { optimistic: input.optimistic, send: input.send })(actionInput),
      ),
    )
