import { Context, Data, Effect, Layer } from "effect"
import type { Schema } from "effect"

export type SyncMode = "eager" | "on-demand"

export type AudienceKeyFields = Readonly<Record<string, Schema.Schema<string | number>>>

export type AudienceKey<Fields extends AudienceKeyFields> = { readonly [Field in keyof Fields]: Fields[Field]["Type"] }

export type AudienceValue<Name extends string, Fields extends AudienceKeyFields> = AudienceKey<Fields> & {
  readonly audienceName: Name
  readonly key: string
}

export type TaggedEvent = { readonly _tag: string }

export class AudienceAccessDenied extends Data.TaggedError("AudienceAccessDenied")<{
  readonly audienceKey: string
}> {}

export type EagerAudienceDefinition<Value, Requires> = {
  readonly list: Effect.Effect<ReadonlyArray<Value>, never, Requires>
  readonly refreshOn: ReadonlyArray<Schema.Schema<TaggedEvent>>
}

export type OnDemandAudienceDefinition<Value, Requires, AccessError> = {
  readonly ensureAccess: (audience: Value) => Effect.Effect<void, AccessError, Requires>
}

export type AudienceDefinition<Mode extends SyncMode, Value, Requires, AccessError> = Mode extends "eager"
  ? EagerAudienceDefinition<Value, Requires>
  : OnDemandAudienceDefinition<Value, Requires, AccessError>

export type AudienceImplementation<Mode extends SyncMode, Value, Requires> = AudienceDefinition<
  Mode,
  Value,
  Requires,
  AudienceAccessDenied
>

export type AudienceRequirement<Options> = Options extends { readonly requires: infer Requires } ? Requires : never

export interface AudienceClass<
  Self,
  Name extends string,
  Fields extends AudienceKeyFields,
  Mode extends SyncMode,
  Requires,
> extends Context.ServiceClass<
  Self,
  `rowcast/Audience/${Name}`,
  AudienceImplementation<Mode, AudienceValue<Name, Fields>, Requires>
> {
  readonly audienceName: Name
  readonly syncMode: Mode
  readonly keyFields: Fields
  readonly make: (key: AudienceKey<Fields>) => AudienceValue<Name, Fields>
  readonly toLayer: <AccessError, BuildError, BuildRequires>(
    build: Effect.Effect<
      AudienceDefinition<Mode, AudienceValue<Name, Fields>, Requires, AccessError>,
      BuildError,
      BuildRequires
    >,
  ) => Layer.Layer<Self, BuildError, BuildRequires>
}

export type AnyAudienceClass = {
  readonly audienceName: string
  readonly syncMode: SyncMode
  readonly make: (key: never) => { readonly audienceName: string; readonly key: string }
}

export type AudienceClassValue<Class extends AnyAudienceClass> = ReturnType<Class["make"]>

const audienceKeyText = (input: {
  readonly audienceName: string
  readonly keyValues: ReadonlyArray<string | number>
}) => [input.audienceName, ...input.keyValues.map((keyValue) => encodeURIComponent(String(keyValue)))].join(":")

const refusingOnAccessError = <Mode extends SyncMode, Value extends { readonly key: string }, Requires, AccessError>(
  syncMode: Mode,
  definition: AudienceDefinition<Mode, Value, Requires, AccessError>,
): AudienceImplementation<Mode, Value, Requires> => {
  if (syncMode === "eager") {
    // SAFETY: an eager definition has no access error, so it is already the implementation.
    return definition as AudienceImplementation<Mode, Value, Requires>
  }

  // SAFETY: the sync mode is "on-demand", so the definition is the on-demand one.
  const onDemandDefinition = definition as OnDemandAudienceDefinition<Value, Requires, AccessError>

  const implementation: OnDemandAudienceDefinition<Value, Requires, AudienceAccessDenied> = {
    ensureAccess: (audience) =>
      Effect.mapError(
        onDemandDefinition.ensureAccess(audience),
        () => new AudienceAccessDenied({ audienceKey: audience.key }),
      ),
  }

  // SAFETY: the sync mode is "on-demand", so the implementation is the on-demand one.
  return implementation as AudienceImplementation<Mode, Value, Requires>
}

const Service =
  <Self, Options extends { readonly requires?: unknown } = {}>() =>
  <const Name extends string, const Fields extends AudienceKeyFields, const Mode extends SyncMode>(
    audienceName: Name,
    definition: { readonly key: Fields; readonly syncMode: Mode },
  ): AudienceClass<Self, Name, Fields, Mode, AudienceRequirement<Options>> => {
    type Value = AudienceValue<Name, Fields>

    type Requires = AudienceRequirement<Options>

    const audienceService = Context.Service<Self, AudienceImplementation<Mode, Value, Requires>>()(
      `rowcast/Audience/${audienceName}`,
    )

    const fieldNames = Object.keys(definition.key)

    const make = (key: AudienceKey<Fields>): Value => ({
      ...key,
      audienceName,
      key: audienceKeyText({
        audienceName,
        keyValues: fieldNames.map((fieldName): string | number => key[fieldName] ?? ""),
      }),
    })

    return Object.assign(audienceService, {
      audienceName,
      syncMode: definition.syncMode,
      keyFields: definition.key,
      make,
      toLayer: <AccessError, BuildError, BuildRequires>(
        build: Effect.Effect<AudienceDefinition<Mode, Value, Requires, AccessError>, BuildError, BuildRequires>,
      ) =>
        Layer.effect(
          audienceService,
          Effect.map(build, (audienceDefinition) => refusingOnAccessError(definition.syncMode, audienceDefinition)),
        ),
    })
  }

export const Audience = { Service }
