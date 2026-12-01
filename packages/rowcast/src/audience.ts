import { Array, Context, Effect, Layer, Option, Predicate, Schema } from "effect"

export type SyncMode = "eager" | "on-demand"

export type AudienceKeyFields = Readonly<Record<string, Schema.Codec<unknown, unknown>>>

export type ReservedAudienceKeyFields = { readonly key?: never; readonly audienceName?: never }

export type AudienceKey<Fields extends AudienceKeyFields> = Schema.Struct<Fields>["Type"]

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

const reservedKeyFieldNames: ReadonlyArray<string> = ["key", "audienceName"]

const keyFieldText = (input: { readonly keyTree: Schema.StringTree; readonly fieldName: string }) => {
  const fieldText = Predicate.hasProperty(input.keyTree, input.fieldName) ? input.keyTree[input.fieldName] : undefined

  if (!Predicate.isString(fieldText)) {
    throw new Error(`rowcast: the audience key field "${input.fieldName}" must encode to one string`)
  }

  return fieldText
}

const Service =
  <Self, Options extends { readonly requires?: unknown } = {}>() =>
  <
    const Name extends string,
    const Fields extends AudienceKeyFields & ReservedAudienceKeyFields,
    const Mode extends SyncMode,
  >(
    audienceName: Name,
    definition: { readonly key: Fields; readonly syncMode: Mode },
  ): AudienceClass<Self, Name, Fields, Mode, AudienceRequirement<Options>> => {
    type Value = AudienceValue<Name, Fields>

    type Requires = AudienceRequirement<Options>

    const audienceService = Context.Service<Self, AudienceImplementation<Value, Requires>>()(
      `rowcast/Audience/${audienceName}`,
    )

    const fieldNames = Object.keys(definition.key)
    const reservedFieldNames = fieldNames.filter((fieldName) => reservedKeyFieldNames.includes(fieldName))

    if (reservedFieldNames.length > 0) {
      throw new Error(`rowcast: the audience "${audienceName}" has a key field named ${reservedFieldNames.join(", ")}`)
    }

    const keyCodec = Schema.toCodecStringTree(Schema.Struct(definition.key))
    const encodeKeyTree = Schema.encodeSync(keyCodec)
    const decodeKeyTree = Schema.decodeUnknownOption(keyCodec)

    const make = (key: AudienceKey<Fields>): Value => {
      const keyTree = encodeKeyTree(key)

      return {
        ...key,
        audienceName,
        key: [
          audienceName,
          ...fieldNames.map((fieldName) => encodeURIComponent(keyFieldText({ keyTree, fieldName }))),
        ].join(keySeparator),
      }
    }

    const decodeKey = (keyText: string): Option.Option<Value> => {
      const [keyAudienceName, ...keyParts] = keyText.split(keySeparator)

      if (keyAudienceName !== audienceName || keyParts.length !== fieldNames.length) return Option.none()

      return Option.all(keyParts.map(decodeUriComponent)).pipe(
        Option.flatMap((fieldTexts) =>
          decodeKeyTree(
            Object.fromEntries(fieldNames.map((fieldName, fieldIndex) => [fieldName, fieldTexts[fieldIndex]])),
          ),
        ),
        Option.map(make),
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
