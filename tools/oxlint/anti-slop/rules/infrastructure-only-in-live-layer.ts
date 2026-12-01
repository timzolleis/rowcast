import { defineRule } from "@oxlint/plugins";
import type { ESTree } from "@oxlint/plugins";

const INWARD_LAYER_FILE = /\/(application|view)\/[^/]+\.tsx?$/;
const INFRASTRUCTURE_SOURCE = /(^|\/)infrastructure\//;

function isInsideLiveLayer(node: ESTree.Node): boolean {
  let ancestor: ESTree.Node | null = node.parent;
  while (ancestor !== null) {
    if (
      ancestor.type === "PropertyDefinition" &&
      ancestor.static &&
      ancestor.key.type === "Identifier" &&
      ancestor.key.name === "layer"
    )
      return true;
    ancestor = ancestor.parent;
  }
  return false;
}

function isImportBinding(node: ESTree.Node): boolean {
  const parent = node.parent;
  return (
    parent !== null &&
    (parent.type === "ImportSpecifier" ||
      parent.type === "ImportDefaultSpecifier" ||
      parent.type === "ImportNamespaceSpecifier")
  );
}

export const infrastructureOnlyInLiveLayerRule = defineRule({
  meta: {
    type: "problem",
    docs: {
      description:
        "In application/ and view/, use an infrastructure/ import only inside `static layer`, the live variant that provides default adapters (effect-ddd Layout).",
    },
    messages: {
      typeImport:
        "Don't import types from infrastructure/ in {{layerName}}/: depend on the port in domain/ instead.",
      outsideLiveLayer:
        'Use "{{name}}" only inside `static layer = layerNoDeps.pipe(Layer.provide(…))`; everything else in {{layerName}}/ sees only ports.',
    },
  },
  createOnce(context) {
    let layerName: string | null = null;
    const infrastructureBindings = new Set<string>();

    return {
      Program() {
        infrastructureBindings.clear();
        layerName = INWARD_LAYER_FILE.exec(context.filename)?.[1] ?? null;
      },
      ImportDeclaration(node) {
        if (layerName === null || !INFRASTRUCTURE_SOURCE.test(node.source.value)) return;
        for (const specifier of node.specifiers) {
          const isTypeOnly =
            node.importKind === "type" || (specifier.type === "ImportSpecifier" && specifier.importKind === "type");
          if (isTypeOnly) {
            context.report({ node: specifier, messageId: "typeImport", data: { layerName } });
            continue;
          }
          infrastructureBindings.add(specifier.local.name);
        }
      },
      Identifier(node) {
        if (layerName === null || !infrastructureBindings.has(node.name) || isImportBinding(node)) return;
        if (isInsideLiveLayer(node)) return;
        context.report({ node, messageId: "outsideLiveLayer", data: { name: node.name, layerName } });
      },
    };
  },
});
