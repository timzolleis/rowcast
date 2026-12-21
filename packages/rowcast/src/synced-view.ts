import { Context, Data, Layer, Schema } from "effect"
import type { Effect } from "effect"
import type { AnyAudienceClass, AudienceClassValue, TaggedEvent } from "./audience.ts"
import type { RowSelection, ViewPage } from "./row-selection.ts"

export class ViewChange extends Data.TaggedClass("ViewChange")<{
  readonly view: { readonly name: string }
  readonly audience: { readonly audienceName: string; readonly key: string }
  readonly ids: ReadonlyArray<string>
}> {}

export type ViewChangeRoute = {
  readonly changesOnEvent: (event: TaggedEvent) => ReadonlyArray<ViewChange>
}

export type AudienceRows<Audience> = { readonly audience: Audience; readonly ids: ReadonlyArray<string> }

export type SyncedViewDefinition<Audience, Row> = {
  readonly list: (input: {
    readonly audience: Audience
    readonly selection: RowSelection
  }) => Effect.Effect<ReadonlyArray<Row> | ViewPage<Row>>
  readonly changes: ReadonlyArray<ViewChangeRoute>
}

export interface SyncedViewService<Name extends string> {
  readonly syncedViewName: Name
}

export interface SyncedView<Name extends string, Audience extends AnyAudienceClass, Row> {
  readonly name: Name
  readonly audience: Audience
  readonly row: Schema.Codec<Row, unknown>
  readonly id: (viewRow: Row) => string
  readonly service: Context.Service<SyncedViewService<Name>, SyncedViewDefinition<AudienceClassValue<Audience>, Row>>
  readonly toLayer: <BuildError, BuildRequires>(
    build: Effect.Effect<SyncedViewDefinition<AudienceClassValue<Audience>, Row>, BuildError, BuildRequires>,
  ) => Layer.Layer<SyncedViewService<Name>, BuildError, BuildRequires>
  readonly changed: (audienceRows: AudienceRows<AudienceClassValue<Audience>>) => ViewChange
  readonly changedOn: <EventSchema extends Schema.Schema<TaggedEvent>>(
    eventSchema: EventSchema,
    changedRowsOnEvent: (
      event: EventSchema["Type"],
    ) => AudienceRows<AudienceClassValue<Audience>> | ReadonlyArray<AudienceRows<AudienceClassValue<Audience>>>,
  ) => ViewChangeRoute
}

const make = <
  const Name extends string,
  Audience extends AnyAudienceClass,
  RowSchema extends Schema.Codec<unknown, unknown>,
>(
  name: Name,
  definition: {
    readonly audience: Audience
    readonly row: RowSchema
    readonly id: (viewRow: RowSchema["Type"]) => string
  },
): SyncedView<Name, Audience, RowSchema["Type"]> => {
  type ViewAudience = AudienceClassValue<Audience>

  type Row = RowSchema["Type"]

  const service = Context.Service<SyncedViewService<Name>, SyncedViewDefinition<ViewAudience, Row>>(
    `rowcast/SyncedView/${name}`,
  )

  const viewChangeFromAudienceRows = (audienceRows: AudienceRows<ViewAudience>) =>
    new ViewChange({ view: { name }, audience: audienceRows.audience, ids: audienceRows.ids })

  return {
    name,
    audience: definition.audience,
    row: definition.row,
    id: definition.id,
    service,
    toLayer: (build) => Layer.effect(service, build),
    changed: viewChangeFromAudienceRows,
    changedOn: (eventSchema, changedRowsOnEvent) => {
      const isRoutedEvent = Schema.is(eventSchema)

      return {
        changesOnEvent: (event) => {
          if (!isRoutedEvent(event)) return []

          const audienceRows = changedRowsOnEvent(event)

          return (Array.isArray(audienceRows) ? audienceRows : [audienceRows]).map(viewChangeFromAudienceRows)
        },
      }
    },
  }
}

export const SyncedView = { make }
