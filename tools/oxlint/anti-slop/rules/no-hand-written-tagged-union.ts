import { defineRule } from "@oxlint/plugins";
import type { ESTree } from "@oxlint/plugins";

function isTagKey(node: ESTree.TSPropertySignature): boolean {
  if (node.computed) return false;
  if (node.key.type === "Identifier") return node.key.name === "_tag";
  return node.key.type === "Literal" && node.key.value === "_tag";
}

function isLiteralTagType(node: ESTree.TSType): boolean {
  if (node.type === "TSLiteralType") return true;
  return node.type === "TSUnionType" && node.types.every(isLiteralTagType);
}

export const noHandWrittenTaggedUnionRule = defineRule({
  meta: {
    type: "problem",
    docs: {
      description:
        "Disallow a literal `_tag` member in a type literal; derive tagged types from `Schema.TaggedUnion` / `Schema.TaggedStruct` or `Data.TaggedEnum`.",
    },
    messages: {
      handWrittenTag:
        "Don't write a `_tag` case by hand. Declare the cases with `Schema.TaggedUnion` (stored or decoded) or `Data.TaggedEnum<{ … }>`, and pick one case with `Data.TaggedEnum.Value` or `typeof X.cases.Case.Type`.",
    },
  },
  createOnce(context) {
    return {
      TSPropertySignature(node) {
        if (!isTagKey(node) || node.typeAnnotation === null) return;
        if (isLiteralTagType(node.typeAnnotation.typeAnnotation)) context.report({ node, messageId: "handWrittenTag" });
      },
    };
  },
});
