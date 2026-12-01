import { defineRule } from "@oxlint/plugins";
import type { ESTree } from "@oxlint/plugins";

const GENERIC_NAMES = new Set(["data", "result", "res", "ret", "prev", "tmp", "obj", "info", "val", "before", "after", "helper", "row", "rows", "changed"]);

const TRANSLATION_PREFIXES = new Set(["to", "map"]);

const TRAILING_PREPOSITIONS = new Set(["Of", "For", "From", "To", "By", "With", "Within", "Into"]);

const TYPE_SYSTEM_WORDS = new Set(["Union", "Tuple", "Generic", "Mapped", "Intersection"]);

function typeSystemWord(words: ReadonlyArray<string>): string | null {
  return words.find((word) => TYPE_SYSTEM_WORDS.has(word.charAt(0).toUpperCase() + word.slice(1))) ?? null;
}

const LIVE_COMPOUNDS = new Set(["Sync", "Query"]);

function isLiveCompound(words: ReadonlyArray<string>, liveIndex: number): boolean {
  const wordBefore = words[liveIndex - 1] ?? "";
  if (wordBefore === "To") return (words[liveIndex - 2] ?? "").toLowerCase() === "time";
  return LIVE_COMPOUNDS.has(words[liveIndex + 1] ?? "");
}

function hasVagueLive(words: ReadonlyArray<string>): boolean {
  return words.some((word, index) => word.toLowerCase() === "live" && !isLiveCompound(words, index));
}

const COMPOUND_WORDS = /(?:(?<![a-zA-Z])a|A)llOf(?=[A-Z]|$)/g;

function camelCaseWords(name: string): ReadonlyArray<string> {
  return name
    .replace(/^_+/, "")
    .replace(COMPOUND_WORDS, (compound) => compound.toLowerCase())
    .split(/(?=[A-Z])/);
}

function vagueNamePart(input: { name: string; namesFunction: boolean; namesType: boolean }): string | null {
  const words = camelCaseWords(input.name);
  if (GENERIC_NAMES.has(input.name)) return input.name;
  if (hasVagueLive(words)) return "live";
  const jargon = input.namesType ? typeSystemWord(words) : null;
  if (jargon !== null) return jargon;
  if (words.length < 2) return null;
  if (input.namesFunction && TRANSLATION_PREFIXES.has(words[0] ?? "")) return words[0] ?? null;
  if (words.slice(1).includes("Of")) return "Of";
  const lastWord = words.at(-1) ?? "";
  return input.namesFunction && TRAILING_PREPOSITIONS.has(lastWord) ? lastWord : null;
}

function isFunctionValue(node: ESTree.Node | null): boolean {
  return node !== null && (node.type === "ArrowFunctionExpression" || node.type === "FunctionExpression");
}

export const noVagueNamesRule = defineRule({
  meta: {
    type: "problem",
    docs: {
      description:
        'Disallow "Of" in declared names, generic names (`data`, `result`, `prev`), and function names that start with `to`/`map` or end in a preposition; name the output and the input (`<output>From<input>`) or the thing itself.',
    },
    messages: {
      vagueName:
        'Rename "{{name}}": "{{vaguePart}}" doesn\'t say what it is. A translation is `<output>From<input>`; otherwise name the thing itself, as effect-ddd naming.md says.',
    },
  },
  createOnce(context) {
    const reportVagueName = (node: ESTree.Node & { name: string }, namesFunction: boolean) => {
      const vaguePart = vagueNamePart({ name: node.name, namesFunction, namesType: false });
      if (vaguePart === null) return;
      context.report({ node, messageId: "vagueName", data: { name: node.name, vaguePart } });
    };

    const reportVagueTypeName = (node: ESTree.Node & { name: string }) => {
      const vaguePart = vagueNamePart({ name: node.name, namesFunction: false, namesType: true });
      if (vaguePart === null) return;
      context.report({ node, messageId: "vagueName", data: { name: node.name, vaguePart } });
    };

    const reportVagueLive = (node: ESTree.Node & { name: string }) => {
      if (!hasVagueLive(camelCaseWords(node.name))) return;
      context.report({ node, messageId: "vagueName", data: { name: node.name, vaguePart: "live" } });
    };

    return {
      VariableDeclarator(node) {
        if (node.id.type === "Identifier") reportVagueName(node.id, isFunctionValue(node.init));
        if (node.id.type !== "ArrayPattern") return;
        for (const element of node.id.elements) {
          if (element !== null && element.type === "Identifier") reportVagueName(element, false);
        }
      },
      FunctionDeclaration(node) {
        if (node.id !== null) reportVagueName(node.id, true);
      },
      TSTypeAliasDeclaration(node) {
        reportVagueTypeName(node.id);
      },
      TSInterfaceDeclaration(node) {
        reportVagueTypeName(node.id);
      },
      TSEnumDeclaration(node) {
        reportVagueTypeName(node.id);
      },
      TSTypeParameter(node) {
        reportVagueTypeName(node.name);
      },
      ClassDeclaration(node) {
        if (node.id !== null) reportVagueLive(node.id);
      },
      TSMethodSignature(node) {
        if (node.key.type === "Identifier") reportVagueLive(node.key);
      },
      TSPropertySignature(node) {
        if (node.key.type === "Identifier") reportVagueLive(node.key);
      },
      MethodDefinition(node) {
        if (node.key.type === "Identifier") reportVagueLive(node.key);
      },
      Property(node) {
        if (node.key.type !== "Identifier" || node.computed) return;
        if (isFunctionValue(node.value)) reportVagueLive(node.key);
      },
    };
  },
});
