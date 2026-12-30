import { MAX_SECTION_TAG_LENGTH, REFUSAL_SECTION_TAG } from "./constants";

const SECTION_TAG_PATTERN = /^[A-Za-z_][A-Za-z0-9_.:-]*$/;
const TAG_ONLY_LINE_PATTERN = /^<\/?[A-Za-z_][A-Za-z0-9_.:-]*>$/;
const TAG_PATTERN = /<(\/?)([A-Za-z_][A-Za-z0-9_.:-]{0,63})>/g;
const TAG_NAME_SOURCE = "[A-Za-z_][A-Za-z0-9_.:-]{0,63}";

const LITERAL_TAG_PATTERN = new RegExp(`^<${TAG_NAME_SOURCE}>$`);

export type PromptSection = {
  tag: string;
  content: string;
  depth: number;
  container: boolean;
  searchText: string;
  conflict: boolean;
  count: number;
  parameter: boolean;
};

export type SectionParts = {
  prefix: string;
  content: string;
  suffix: string;
};

export type SectionRange = {
  contentStart: number;
  contentEnd: number;
};

export function normalizeSectionTag(raw: string): string {
  return raw.trim().replace(/^<\/?/, "").replace(/\/?>$/, "").trim();
}

export function isValidSectionTag(tag: string): boolean {
  return (
    tag.length > 0 &&
    tag.length <= MAX_SECTION_TAG_LENGTH &&
    SECTION_TAG_PATTERN.test(tag)
  );
}

export function isUnstablePromptHeader(line: string): boolean {
  return (
    /^x-anthropic-billing-header\s*:/i.test(line) ||
    /^cc_(version|entrypoint)\s*=/i.test(line)
  );
}

export function promptSnippet(text: string): string {
  const lines = text
    .split(/\r?\n/)
    .map((item) => item.trim())
    .filter(Boolean);
  const useful = lines.filter(
    (line) =>
      !isUnstablePromptHeader(line) && !TAG_ONLY_LINE_PATTERN.test(line),
  );
  const line =
    useful.find((item) => item.length >= 12) ?? useful[0] ?? lines[0] ?? "";
  return line.length > 160 ? `${line.slice(0, 160)}...` : line;
}

/** 生成不会随着客户端版本/请求头变化的稳定命中片段。 */
export function stableMatchSnippet(text: string): string {
  for (const tag of [
    REFUSAL_SECTION_TAG,
    "claude_behavior",
    "application_details",
  ]) {
    if (text.includes(`<${tag}>`)) return `<${tag}>`;
  }
  const lines = text
    .split(/\r?\n/)
    .map((item) => item.trim())
    .filter((line) => Boolean(line) && !isUnstablePromptHeader(line));
  const line =
    lines.find(
      (item) => item.length >= 16 && !TAG_ONLY_LINE_PATTERN.test(item),
    ) ??
    lines[0] ??
    text.trim();
  return line.length > 120 ? line.slice(0, 120) : line;
}

/** 与后端 `proxy::system_prompt::replace_section` 相同：匹配所有完整的同名段落。 */
function findSectionRanges(
  text: string,
  tagInput: string,
  blockEnds: number[] = [text.length],
): SectionRange[] {
  const tag = normalizeSectionTag(tagInput);
  if (!isValidSectionTag(tag)) return [];
  const open = `<${tag}>`;
  const close = `</${tag}>`;
  const ranges: SectionRange[] = [];
  let offset = 0;
  for (const end of blockEnds) {
    const block = text.slice(offset, end);
    let cursor = 0;
    while (cursor < block.length) {
      const start = block.indexOf(open, cursor);
      if (start < 0) break;
      const inner = start + open.length;
      const stop = block.indexOf(close, inner);
      if (stop < 0) break;
      ranges.push({ contentStart: offset + inner, contentEnd: offset + stop });
      cursor = stop + close.length;
    }
    offset = end + 2;
  }
  return ranges;
}

export const MAX_GROWTH = 2 * 1024 * 1024;
const utf8 = new TextEncoder();

export function inspectSection(
  text: string,
  tag: string,
  replacement: string,
  blockEnds?: number[],
) {
  const ranges = findSectionRanges(text, tag, blockEnds);
  return { ranges, ...checkRanges(text, ranges, replacement, tag) };
}

function checkRanges(
  text: string,
  ranges: SectionRange[],
  replacement: string,
  tag: string,
): {
  status: "missing" | "differing" | "oversized" | "matched";
  growth: number;
} {
  if (!ranges.length) return { status: "missing", growth: 0 };
  const first = text.slice(ranges[0].contentStart, ranges[0].contentEnd);
  if (
    first.includes(`<${normalizeSectionTag(tag)}>`) ||
    ranges.some(
      ({ contentStart, contentEnd }) =>
        text.slice(contentStart, contentEnd) !== first,
    )
  )
    return { status: "differing", growth: 0 };
  const growth =
    (utf8.encode(replacement).length - utf8.encode(first).length) *
    ranges.length;
  return {
    status: growth > MAX_GROWTH ? "oversized" : "matched",
    growth: Math.max(0, growth),
  };
}

export function replaceSectionContent(
  text: string,
  tagInput: string,
  replacement: string,
  blockEnds?: number[],
): string | null {
  const ranges = findSectionRanges(text, tagInput, blockEnds);
  if (checkRanges(text, ranges, replacement, tagInput).status !== "matched")
    return null;
  let result = "";
  let cursor = 0;
  for (const range of ranges) {
    result += text.slice(cursor, range.contentStart) + replacement;
    cursor = range.contentEnd;
  }
  return result + text.slice(cursor);
}

export function extractSectionContent(
  text: string,
  tagInput: string,
  blockEnds?: number[],
): string | null {
  const [range] = findSectionRanges(text, tagInput, blockEnds);
  return range ? text.slice(range.contentStart, range.contentEnd) : null;
}

/** 拆出目标段落的前文、内文与后文，用于在原文上下文中就地编辑。 */
export function extractSectionParts(
  text: string,
  tagInput: string,
  blockEnds?: number[],
): SectionParts | null {
  const [range] = findSectionRanges(text, tagInput, blockEnds);
  if (!range) return null;
  return {
    prefix: text.slice(0, range.contentStart),
    content: text.slice(range.contentStart, range.contentEnd),
    suffix: text.slice(range.contentEnd),
  };
}

/** 统计同名段落在原文中出现的次数与总字符数（后端会替换所有同名段落）。 */
export function sectionOccurrenceStats(
  text: string,
  tagInput: string,
  blockEnds?: number[],
): { count: number; chars: number } {
  const ranges = findSectionRanges(text, tagInput, blockEnds);
  return {
    count: ranges.length,
    chars: ranges.reduce(
      (total, range) => total + range.contentEnd - range.contentStart,
      0,
    ),
  };
}

/** Each block is independent. Only completed pairs contribute to the outline. */
export function listPromptSections(
  text: string,
  blockEnds: number[] = [text.length],
): PromptSection[] {
  const byTag = new Map<string, PromptSection>();
  let offset = 0;
  for (const end of blockEnds) {
    const block = text.slice(offset, end);
    offset = end + 2;
    type Open = { tag: string; start: number; inner: number };
    const stack: Open[] = [];
    type Pair = Open & { end: number; children: Pair[]; depth: number };
    const pairs: Pair[] = [];
    for (const match of block.matchAll(TAG_PATTERN)) {
      const tag = match[2],
        start = match.index;
      if (!match[1]) {
        stack.push({ tag, start, inner: start + match[0].length });
        continue;
      }
      let i = stack.length - 1;
      while (i >= 0 && stack[i].tag !== tag) i--;
      if (i < 0) continue;
      pairs.push({ ...stack[i], end: start, children: [], depth: 0 });
      stack.length = i;
    }
    pairs.sort((a, b) => a.start - b.start);
    const parents: typeof pairs = [];
    for (const pair of pairs) {
      while (parents.length && parents[parents.length - 1].end < pair.start)
        parents.pop();
      pair.depth = parents.length;
      parents.at(-1)?.children.push(pair);
      parents.push(pair);
    }
    for (const pair of pairs) {
      // Search direct text, not the contents of every descendant.
      let cursor = pair.inner;
      let searchText = "";
      for (const child of pair.children) {
        searchText += block.slice(cursor, child.start) + " ";
        cursor = child.end + child.tag.length + 3;
      }
      searchText += block.slice(cursor, pair.end);
      const content = block.slice(pair.inner, pair.end);
      const previous = byTag.get(pair.tag);
      if (previous) {
        previous.count++;
        if (previous.content !== content) {
          previous.searchText += " " + searchText;
          previous.conflict = true;
          previous.parameter = false;
        }
        continue;
      }
      byTag.set(pair.tag, {
        tag: pair.tag,
        searchText,
        content,
        depth: pair.depth,
        container: pair.children.length > 0,
        count: 1,
        conflict: false,
        parameter: /^(?:true|false|null|[-+]?\d+(?:\.\d+)?)?$/i.test(
          content.trim(),
        ),
      });
    }
  }
  return [...byTag.values()];
}

export function looksLikeTagMatch(raw: string): boolean {
  return LITERAL_TAG_PATTERN.test(raw.trim());
}
