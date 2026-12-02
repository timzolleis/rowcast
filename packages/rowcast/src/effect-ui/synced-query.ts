import { Query } from "effect/ui"
import { Effect, Schema } from "effect"
import type { Context, Duration } from "effect"
import type { Reactivity } from "effect/reactivity"
import { WatchRefused } from "../index.ts"
import type {
  AnyAudienceClass,
  AudienceClassValue,
  AudienceKeyFields,
  SyncClientService,
  SyncedView,
} from "../index.ts"

type KeyedAudienceClass = AnyAudienceClass & { readonly keyFields: AudienceKeyFields }

const Service =
  <Self>() =>
  <const QueryName extends string, ClientIdentifier, Name extends string, Audience extends KeyedAudienceClass, Row>(
    queryName: QueryName,
    definition: {
      readonly syncClient: Context.Key<ClientIdentifier, SyncClientService>
      readonly view: SyncedView<Name, Audience, Row>
      readonly idleTimeToLive?: Duration.Input | undefined
      readonly tags?: ReadonlyArray<Query.Tag> | undefined
      readonly reactivityKeys?:
        | ((queryArgs: Query.Service.ArgsSchema<Audience["keyFields"]>["Type"]) => Reactivity.KeysInput)
        | undefined
    },
  ) => {
    const keyFields: Audience["keyFields"] = definition.view.audience.keyFields

    const streamQuery = Query.StreamService<Self>()(queryName, {
      args: keyFields,
      success: Schema.Array(definition.view.row),
      error: WatchRefused,
      idleTimeToLive: definition.idleTimeToLive,
      tags: definition.tags,
      reactivityKeys: definition.reactivityKeys,
    })

    // SAFETY: the query's args schema is the struct of the audience's key fields, so its type is the key `make` takes.
    const audienceInArgs = definition.view.audience.make as (
      queryArgs: (typeof streamQuery)["args"]["Type"],
    ) => AudienceClassValue<Audience>

    return Object.assign(streamQuery, {
      layer: streamQuery.toLayer(
        Effect.map(
          Effect.service(definition.syncClient),
          (syncClient) => (queryArgs) => syncClient.watch(definition.view, audienceInArgs(queryArgs)),
        ),
      ),
    })
  }

export const SyncedQuery = { Service }
