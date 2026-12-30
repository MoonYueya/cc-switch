import type { CapturedSystemPrompt } from "@/lib/api/settings";

export const tooLong = (text: string) =>
  new TextEncoder().encode(text).length > 4096;

/** Never treat the two synthetic newlines between system blocks as source text. */
export function inspectFragment(
  text: string,
  needle: string,
  replacement: string,
  ends: number[] = [text.length],
) {
  const ranges: { contentStart: number; contentEnd: number }[] = [];
  let offset = 0;
  if (needle.trim())
    for (const end of ends) {
      const block = text.slice(offset, end);
      const i = block.indexOf(needle);
      if (i >= 0) {
        if (ranges.length || block.indexOf(needle, i + 1) >= 0)
          return { status: "ambiguous" as const, ranges: [], growth: 0 };
        ranges.push({
          contentStart: offset + i,
          contentEnd: offset + i + needle.length,
        });
      }
      offset = end + 2;
    }
  if (!ranges.length)
    return { status: "unmatched" as const, ranges, growth: 0 };
  const utf8 = new TextEncoder();
  return {
    status: "matched" as const,
    ranges,
    growth: Math.max(
      0,
      utf8.encode(replacement).length - utf8.encode(needle).length,
    ),
  };
}

export function paragraphs(item: CapturedSystemPrompt) {
  const result: string[] = [];
  let offset = 0;
  for (const end of item.blockEnds) {
    const block = item.text.slice(offset, end);
    offset = end + 2;
    for (const part of block.split(
      /(?:\r?\n[ \t]*){2,}|(?<=;)[ \t]*\r?\n(?=You are )/,
    )) {
      const value = part.trim();
      if (value) result.push(value);
    }
  }
  return [...new Set(result)];
}
