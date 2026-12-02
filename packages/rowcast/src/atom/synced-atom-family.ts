import { Effect, Stream } from "effect"
import type { Context } from "effect"
import { AsyncResult, Atom } from "effect/reactivity"
import type { AnyAudienceClass, AudienceClassValue, SyncClientService, SyncedView } from "../index.ts"

const settledWhileOpen = <Value, Failure>(
  watchResult: AsyncResult.AsyncResult<Value, Failure>,
): AsyncResult.AsyncResult<Value, Failure> =>
  AsyncResult.isSuccess(watchResult) && watchResult.waiting
    ? AsyncResult.success(watchResult.value, { timestamp: watchResult.timestamp })
    : watchResult

export const syncedAtomFamily = <
  RuntimeServices,
  ClientIdentifier extends RuntimeServices,
  RuntimeError,
  Name extends string,
  Audience extends AnyAudienceClass,
  Row,
>(input: {
  readonly runtime: Atom.AtomRuntime<RuntimeServices, RuntimeError>
  readonly syncClient: Context.Key<ClientIdentifier, SyncClientService>
  readonly view: SyncedView<Name, Audience, Row>
}) =>
  Atom.family((audience: AudienceClassValue<Audience>) =>
    Atom.map(
      input.runtime.atom(
        Stream.unwrap(
          Effect.map(Effect.service(input.syncClient), (syncClient) => syncClient.watch(input.view, audience)),
        ),
      ),
      settledWhileOpen,
    ),
  )
