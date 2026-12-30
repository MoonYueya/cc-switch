import { inspectFragment } from "./fragment";
import type { TFunction } from "i18next";
import type {
  CapturedSystemPrompt,
  SystemPromptRule,
} from "@/lib/api/settings";
import { REFUSAL_SECTION_TAG, SUPPORTED_APPS } from "./constants";
import {
  extractSectionContent,
  isValidSectionTag,
  normalizeSectionTag,
  replaceSectionContent,
  inspectSection,
  MAX_GROWTH,
  type SectionRange,
  stableMatchSnippet,
} from "./promptText";

export function isSupportedApp(app: string): boolean {
  return (SUPPORTED_APPS as readonly string[]).includes(app);
}

export function normalizeApps(apps: string[]): string[] {
  const kept = apps.filter(isSupportedApp);
  return kept.length > 0 ? kept : [...SUPPORTED_APPS];
}

export function appLabel(app: string, t: TFunction): string {
  if (app === "claude") return t("systemPrompt.appClaude");
  if (app === "claude-desktop") return t("systemPrompt.appClaudeDesktop");
  return app;
}

export function formatTime(seconds: number, language: string): string {
  try {
    return new Date(seconds * 1000).toLocaleString(language, {
      hour: "2-digit",
      minute: "2-digit",
      month: "numeric",
      day: "numeric",
    });
  } catch {
    return new Date(seconds * 1000).toLocaleString();
  }
}

export function formatCharCount(
  t: TFunction,
  language: string,
  count: number,
): string {
  return t("systemPrompt.charCount", { count }).replace(
    String(count),
    count.toLocaleString(language),
  );
}

type Claim = { whole: boolean; ranges: SectionRange[]; growth: number };
function condition(
  item: CapturedSystemPrompt,
  lower: string,
  rule: SystemPromptRule,
) {
  if (rule.mode === "replaceText")
    return inspectFragment(
      item.text,
      rule.matchText,
      rule.prompt,
      item.blockEnds,
    );
  const needle = rule.matchText.trim().toLowerCase();
  if (!needle || !lower.includes(needle))
    return {
      status:
        rule.mode === "replaceSection"
          ? ("missing" as const)
          : ("unmatched" as const),
      ranges: [],
      growth: 0,
    };
  return rule.mode === "replaceSection"
    ? inspectSection(item.text, rule.sectionTag, rule.prompt, item.blockEnds)
    : { status: "matched" as const, ranges: [], growth: 0 };
}

// Compare sorted original ranges, never match against inserted text.
function conflict(
  prior: Claim | undefined,
  next: ReturnType<typeof condition>,
) {
  if (!prior) return;
  if (prior.whole || !next.ranges.length) return "shadowed";
  let j = 0;
  for (const range of next.ranges) {
    while (
      j < prior.ranges.length &&
      prior.ranges[j].contentEnd < range.contentStart
    )
      j++;
    if (
      j < prior.ranges.length &&
      prior.ranges[j].contentStart <= range.contentEnd
    )
      return "shadowed";
  }
  if (prior.growth + next.growth > MAX_GROWTH) return "oversized";
}

export function indexSamples(
  captures: CapturedSystemPrompt[],
  rules: SystemPromptRule[],
  id: string,
  combine = false,
) {
  const position = rules.findIndex((rule) => rule.id === id);
  const preceding = rules
    .slice(0, position < 0 ? rules.length : position)
    .filter((rule) => rule.enabled && rule.prompt.trim());
  return captures.map((item) => {
    const lower = item.text.toLowerCase();
    const claimed = new Map<string, Claim>();
    if (!item.truncated)
      for (const rule of preceding) {
        const apps = item.apps.filter(
          (app) =>
            (!rule.apps.length || rule.apps.includes(app)) &&
            !claimed.get(app)?.whole,
        );
        if (!apps.length) continue;
        const next = condition(item, lower, rule);
        if (next.status !== "matched") continue;
        for (const app of apps) {
          const prior = claimed.get(app);
          if (conflict(prior, next)) continue;
          const whole = !combine || !next.ranges.length;
          claimed.set(app, {
            whole,
            growth: (prior?.growth ?? 0) + next.growth,
            ranges: whole
              ? []
              : [...(prior?.ranges ?? []), ...next.ranges].sort(
                  (a, b) => a.contentStart - b.contentStart,
                ),
          });
        }
      }
    return { item, lower, claimed };
  });
}

export function sampleStatus(
  { item, lower, claimed }: ReturnType<typeof indexSamples>[number],
  rule: SystemPromptRule,
) {
  const apps = item.apps.filter((app) => rule.apps.includes(app));
  if (!apps.length) return "excluded";
  if (item.truncated) return "incomplete";
  const next = condition(item, lower, rule);
  if (next.status !== "matched") return next.status;
  const blocked = apps.map((app) => conflict(claimed.get(app), next));
  if (blocked.includes(undefined)) return "matched";
  return blocked.includes("oversized") ? "oversized" : "shadowed";
}

export function defaultCaptureId(
  captures: CapturedSystemPrompt[],
  rule: SystemPromptRule,
): string {
  if (captures.length === 0) return "";
  const newest = (items: CapturedSystemPrompt[]) =>
    [...items].sort((a, b) => b.lastSeen - a.lastSeen)[0];
  const apps = rule.apps.filter(isSupportedApp);
  const compatible = captures.filter((item) =>
    item.apps.some((app) => apps.includes(app)),
  );
  const pool = compatible.length ? compatible : captures;
  if (rule.mode === "replaceSection" || rule.mode === "replaceText") {
    const available = pool.filter(
      (item) =>
        !item.truncated &&
        condition(item, item.text.toLowerCase(), rule).status === "matched",
    );
    if (available.length) return newest(available).id;
  }
  const matchNeedle = rule.matchText.trim().toLowerCase();
  if (matchNeedle) {
    const matched = newest(
      pool.filter((item) => item.text.toLowerCase().includes(matchNeedle)),
    );
    if (matched) return matched.id;
  }
  if (rule.mode === "replaceSection") {
    const tag = normalizeSectionTag(rule.sectionTag);
    if (isValidSectionTag(tag)) {
      const withTag = newest(
        pool.filter((item) => item.text.includes(`<${tag}>`)),
      );
      if (withTag) return withTag.id;
    }
  }
  if (apps.includes("claude-desktop")) {
    const withRefusal = newest(
      pool.filter((item) => item.text.includes(`<${REFUSAL_SECTION_TAG}>`)),
    );
    if (withRefusal) return withRefusal.id;
  }
  return newest(pool).id;
}

export function applyRuleText(
  original: string,
  rule: Pick<SystemPromptRule, "mode" | "sectionTag" | "prompt"> & {
    matchText?: string;
  },
  blockEnds?: number[],
): string | null {
  switch (rule.mode) {
    case "replaceText": {
      const [range] = inspectFragment(
        original,
        rule.matchText ?? "",
        rule.prompt,
        blockEnds,
      ).ranges;
      return range
        ? original.slice(0, range.contentStart) +
            rule.prompt +
            original.slice(range.contentEnd)
        : null;
    }
    case "replace":
      return rule.prompt;
    case "prepend":
      return `${rule.prompt}\n\n${original}`;
    case "replaceSection":
      return replaceSectionContent(
        original,
        rule.sectionTag,
        rule.prompt,
        blockEnds,
      );
    case "append":
    default:
      return `${original}\n\n${rule.prompt}`;
  }
}

export function newRuleId(): string {
  try {
    return crypto.randomUUID();
  } catch {
    return `rule-${Date.now()}-${Math.random().toString(36).slice(2, 10)}`;
  }
}

export function emptyRule(): SystemPromptRule {
  return {
    id: newRuleId(),
    name: "",
    enabled: true,
    apps: [...SUPPORTED_APPS],
    matchText: "",
    mode: "append",
    sectionTag: "",
    prompt: "",
  };
}

export function ruleFromCapture(
  item: CapturedSystemPrompt,
  t: TFunction,
): SystemPromptRule {
  return {
    id: newRuleId(),
    name: t("systemPrompt.editor.defaultName"),
    enabled: true,
    apps: normalizeApps(item.apps),
    matchText: stableMatchSnippet(item.text),
    mode: "append",
    sectionTag: "",
    prompt: "",
  };
}

export function refusalRuleFromCapture(
  item: CapturedSystemPrompt,
  t: TFunction,
): SystemPromptRule {
  const content = extractSectionContent(
    item.text,
    REFUSAL_SECTION_TAG,
    item.blockEnds,
  );
  return {
    id: newRuleId(),
    name: t("systemPrompt.editor.defaultNameRefusal"),
    enabled: true,
    apps: normalizeApps(item.apps),
    matchText: `<${REFUSAL_SECTION_TAG}>`,
    mode: "replaceSection",
    sectionTag: REFUSAL_SECTION_TAG,
    prompt: content ?? "",
  };
}
