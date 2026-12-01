import { Array, Context, Effect, Layer, Option, Schema } from "effect"

export type SyncMode = "eager" | "on-demand"

export type AudienceKeyFields = Readonly<Record<string, Schema.Codec<string | number, string | number>>>

export type AudienceKey<Fields extends AudienceKeyFields> = { readonly [Field in keyof Fields]: Fields[Field]["Type"] }

export type AudienceValue<Name extends string, Fields extends AudienceKeyFields> = AudienceKey<Fields> & {
  readonly audienceName: Name
  readonly key: string
}

export type TaggedEvent = { readonly _tag: string }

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

export type HeldAudiences<Value> = {
  readonly held: ReadonlyArray<Value>
  readonly refusedKeys: ReadonlyArray<string>
}

export type AudienceImplementation<Value, Requires> = {
  readonly heldAudiences: (watchedKeys: ReadonlyArray<string>) => Effect.Effect<HeldAudiences<Value>, never, Requires>
  readonly refreshOn: ReadonlyArray<Schema.Schema<TaggedEvent>>
}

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
  AudienceImplementation<AudienceValue<Name, Fields>, Requires>
> {
  readonly audienceName: Name
  readonly syncMode: Mode
  readonly keyFields: Fields
  readonly make: (key: AudienceKey<Fields>) => AudienceValue<Name, Fields>
  readonly decodeKey: (keyText: string) => Option.Option<AudienceValue<Name, Fields>>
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

const keySeparator = ":"

const implementationFromDefinition = <
  Mode extends SyncMode,
  Value extends { readonly key: string },
  Requires,
  AccessError,
>(input: {
  readonly syncMode: Mode
  readonly definition: AudienceDefinition<Mode, Value, Requires, AccessError>
  readonly decodeKey: (keyText: string) => Option.Option<Value>
}): AudienceImplementation<Value, Requires> => {
  if (input.syncMode === "eager") {
    // SAFETY: the sync mode is "eager", so the definition is the eager one.
    const eagerDefinition = input.definition as EagerAudienceDefinition<Value, Requires>

    return {
      heldAudiences: () => Effect.map(eagerDefinition.list, (held) => ({ held, refusedKeys: [] })),
      refreshOn: eagerDefinition.refreshOn,
    }
  }

  // SAFETY: the sync mode is "on-demand", so the definition is the on-demand one.
  const onDemandDefinition = input.definition as OnDemandAudienceDefinition<Value, Requires, AccessError>

  return {
    heldAudiences: (watchedKeys) =>
      Effect.map(
        Effect.partition(Array.getSomes(watchedKeys.map(input.decodeKey)), (audience) =>
          Effect.mapBoth(onDemandDefinition.ensureAccess(audience), {
            onFailure: () => audience.key,
            onSuccess: () => audience,
          }),
        ),
        ([held, refusedKeys]) => ({ held, refusedKeys }),
      ),
    refreshOn: [],
  }
}

const decodeUriComponent = Option.liftThrowable(decodeURIComponent)

const Service =
  <Self, Options extends { readonly requires?: unknown } = {}>() =>
  <const Name extends string, const Fields extends AudienceKeyFields, const Mode extends SyncMode>(
    audienceName: Name,
    definition: { readonly key: Fields; readonly syncMode: Mode },
  ): AudienceClass<Self, Name, Fields, Mode, AudienceRequirement<Options>> => {
    type Value = AudienceValue<Name, Fields>

    type Requires = AudienceRequirement<Options>

    const audienceService = Context.Service<Self, AudienceImplementation<Value, Requires>>()(
      `rowcast/Audience/${audienceName}`,
    )

    const fieldNames = Object.keys(definition.key)

    const make = (key: AudienceKey<Fields>): Value => ({
      ...key,
      audienceName,
      key: [audienceName, ...fieldNames.map((fieldName) => encodeURIComponent(String(key[fieldName] ?? "")))].join(
        keySeparator,
      ),
    })

    const decodeKeyValue = (fieldName: string, keyPart: string): Option.Option<string | number> => {
      const fieldSchema = definition.key[fieldName]

      if (fieldSchema === undefined) return Option.none()

      const decodeField = Schema.decodeUnknownOption(fieldSchema)

      return Option.orElse(Option.flatMap(decodeUriComponent(keyPart), decodeField), () => decodeField(Number(keyPart)))
    }

    const decodeKey = (keyText: string): Option.Option<Value> => {
      const [keyAudienceName, ...keyParts] = keyText.split(keySeparator)

      if (keyAudienceName !== audienceName || keyParts.length !== fieldNames.length) return Option.none()

      const keyValues = Option.all(
        fieldNames.map((fieldName, fieldIndex) => decodeKeyValue(fieldName, keyParts[fieldIndex] ?? "")),
      )

      return Option.map(keyValues, (values) =>
        // SAFETY: each value was decoded with its own field's schema, in field order.
        make(
          Object.fromEntries(
            fieldNames.map((fieldName, fieldIndex) => [fieldName, values[fieldIndex]]),
          ) as AudienceKey<Fields>,
        ),
      )
    }

    return Object.assign(audienceService, {
      audienceName,
      syncMode: definition.syncMode,
      keyFields: definition.key,
      make,
      decodeKey,
      toLayer: <AccessError, BuildError, BuildRequires>(
        build: Effect.Effect<AudienceDefinition<Mode, Value, Requires, AccessError>, BuildError, BuildRequires>,
      ) =>
        Layer.effect(
          audienceService,
          Effect.map(build, (audienceDefinition) =>
            implementationFromDefinition({ syncMode: definition.syncMode, definition: audienceDefinition, decodeKey }),
          ),
        ),
    })
  }

export const Audience = { Service }
