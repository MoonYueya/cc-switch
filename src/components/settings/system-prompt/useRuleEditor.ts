import { inspectFragment, paragraphs, tooLong } from "./fragment";
import { useEffect, useMemo, useRef, useState } from "react";
import { useTranslation } from "react-i18next";
import type {
  CapturedSystemPrompt,
  SystemPromptOverrideMode,
  SystemPromptRule,
} from "@/lib/api/settings";
import { REFUSAL_SECTION_TAG } from "./constants";
import {
  applyRuleText,
  defaultCaptureId,
  indexSamples,
  isSupportedApp,
  sampleStatus,
} from "./rules";
import {
  extractSectionContent,
  extractSectionParts,
  isUnstablePromptHeader,
  isValidSectionTag,
  listPromptSections,
  looksLikeTagMatch,
  normalizeSectionTag,
  sectionOccurrenceStats,
} from "./promptText";

export function useRuleEditor({
  combineSections,
  initialRule,
  sourceId,
  captures,
  rules,
  onSave,
}: {
  combineSections?: boolean;
  initialRule: SystemPromptRule;
  sourceId?: string;
  captures: CapturedSystemPrompt[];
  rules: SystemPromptRule[];
  onSave: (rule: SystemPromptRule) => void;
}) {
  const { t, i18n } = useTranslation();
  const language = i18n.resolvedLanguage || i18n.language || "en";
  const [rule, setRule] = useState(initialRule);
  const [pickedCaptureId, setCapture] = useState(
    () => sourceId ?? defaultCaptureId(captures, initialRule),
  );
  const [showFullPreview, setShowFullPreview] = useState(false);
  const pickedCapture = captures.find((item) => item.id === pickedCaptureId);
  const sourceText = pickedCapture?.text;
  const sourceTruncated = pickedCapture?.truncated;
  const blockEnds = pickedCapture?.blockEnds;
  const trimmedPrompt = rule.prompt.trim();
  const isFragment = rule.mode === "replaceText";
  const isReplaceSection = rule.mode === "replaceSection";
  const sectionTag = normalizeSectionTag(rule.sectionTag);
  const sectionTagValid = isValidSectionTag(sectionTag);
  const orderedSections = useMemo(() => {
    if (!isReplaceSection || !sourceText) return [];
    return listPromptSections(sourceText, blockEnds);
  }, [isReplaceSection, sourceText, blockEnds]);
  const detectedSection = orderedSections.find(
    (item) => item.tag === sectionTag,
  );
  const errors = {
    name: !rule.name.trim(),
    apps: !rule.apps.some(isSupportedApp),
    match:
      !isReplaceSection && (!rule.matchText.trim() || tooLong(rule.matchText)),
    sectionTag: isReplaceSection && !sectionTagValid,
    prompt: !trimmedPrompt,
  };
  type Field = keyof typeof errors;
  const [touched, setTouched] = useState<Partial<Record<Field, boolean>>>({});
  const touch = (field: Field) =>
    setTouched((previous) => ({ ...previous, [field]: true }));
  const update = (patch: Partial<SystemPromptRule>) =>
    setRule((previous) => ({ ...previous, ...patch }));
  const toggleApp = (app: string, checked: boolean) => {
    update({
      apps: checked
        ? [...rule.apps, app]
        : rule.apps.filter((item) => item !== app),
    });
    touch("apps");
  };

  const sourceParts = useMemo(() => {
    if (!sourceText) return null;
    if (isFragment) {
      const [range] = inspectFragment(
        sourceText,
        rule.matchText,
        "",
        blockEnds,
      ).ranges;
      return range
        ? {
            prefix: sourceText.slice(0, range.contentStart),
            content: rule.matchText,
            suffix: sourceText.slice(range.contentEnd),
          }
        : null;
    }
    return isReplaceSection && sectionTagValid
      ? extractSectionParts(sourceText, sectionTag, blockEnds)
      : null;
  }, [
    isFragment,
    rule.matchText,
    sourceText,
    isReplaceSection,
    sectionTag,
    sectionTagValid,
    blockEnds,
  ]);
  const sourceSectionMissing = Boolean(
    sourceText && isReplaceSection && sectionTagValid && !sourceParts,
  );
  const canUseOriginal = Boolean(
    sourceText &&
      !sourceTruncated &&
      (!(isReplaceSection || isFragment) ||
        (sourceParts && !detectedSection?.conflict)),
  );
  const occurrenceStats = useMemo(
    () =>
      sourceParts && sourceText
        ? sectionOccurrenceStats(sourceText, sectionTag, blockEnds)
        : { count: 0, chars: 0 },
    [sourceText, sourceParts, sectionTag, blockEnds],
  );
  const restChars =
    (sourceText?.length ?? 0) -
    (isFragment ? rule.matchText.length : occurrenceStats.chars);

  const drafts = useRef(new Map<string | null, string>());
  const generalMatch = useRef(
    initialRule.mode === "replaceText" ? "" : initialRule.matchText,
  );
  const lastFragment = useRef(
    initialRule.mode === "replaceText" ? initialRule.matchText : undefined,
  );
  const fragments = useMemo(
    () =>
      pickedCapture && (isReplaceSection || isFragment)
        ? paragraphs(pickedCapture)
        : [],
    [pickedCapture, isReplaceSection, isFragment],
  );
  const changeMode = (value: string, selection?: string) => {
    const mode = value as SystemPromptOverrideMode;
    if (mode === rule.mode && selection === undefined) return;
    if (isFragment) lastFragment.current = rule.matchText;
    else if (!isReplaceSection) generalMatch.current = rule.matchText;
    drafts.current.set(
      isFragment ? `#${rule.matchText}` : isReplaceSection ? sectionTag : null,
      rule.prompt,
    );
    if (mode === "replaceText") {
      const candidates =
        selection === undefined && pickedCapture
          ? paragraphs(pickedCapture)
          : [];
      const matchText =
        selection ??
        lastFragment.current ??
        candidates.find((s) => !isUnstablePromptHeader(s) && !tooLong(s)) ??
        candidates[0] ??
        "";
      update({
        mode,
        matchText,
        prompt: drafts.current.get(`#${matchText}`) ?? matchText,
      });
      return;
    }
    if (mode !== "replaceSection") {
      update({
        mode,
        matchText: generalMatch.current,
        prompt: drafts.current.get(null) ?? "",
      });
      return;
    }
    const sections = sourceText
      ? listPromptSections(sourceText, blockEnds)
      : [];
    const hint = looksLikeTagMatch(rule.matchText)
      ? normalizeSectionTag(rule.matchText)
      : "";
    const leaf = sections.find(
      (s) => !s.parameter && !s.container && !s.conflict,
    );
    const next =
      sectionTag ||
      sections.find(
        (s) => s.tag === hint && !s.conflict && !s.container && !s.parameter,
      )?.tag ||
      sections.find((s) => s.tag === REFUSAL_SECTION_TAG && !s.conflict)?.tag ||
      leaf?.tag ||
      sections.find((s) => !s.conflict)?.tag ||
      (sections.length ? "" : hint);
    update({
      mode,
      sectionTag: next,
      prompt:
        drafts.current.get(next) ??
        (next && sourceText
          ? extractSectionContent(sourceText, next, blockEnds)
          : "") ??
        "",
    });
  };
  const updateSectionTag = (raw: string) => {
    const tag = normalizeSectionTag(raw);
    if (tag !== sectionTag && sectionTagValid) {
      if (
        rule.prompt === sourceParts?.content &&
        !rules.some((r) => r.id === rule.id)
      )
        drafts.current.delete(sectionTag);
      else drafts.current.set(sectionTag, rule.prompt);
    }
    const original =
      sourceText && extractSectionContent(sourceText, tag, blockEnds);
    const prompt =
      tag === sectionTag
        ? rule.prompt
        : ((tag && drafts.current.get(tag)) ?? original ?? "");
    update({ sectionTag: raw, prompt });
  };
  const chooseCapture = (id: string) => {
    // Only follow a sample's original text for untouched, unsaved drafts.
    const target = captures.find((item) => item.id === id);
    if (
      target &&
      isReplaceSection &&
      sourceParts &&
      rule.prompt === sourceParts.content &&
      !rules.some((r) => r.id === rule.id) &&
      !target.truncated
    ) {
      const next = extractSectionContent(
        target.text,
        sectionTag,
        target.blockEnds,
      );
      if (next !== null) update({ prompt: next });
    }
    setCapture(id);
  };
  const chooseSection = (tag: string) => {
    updateSectionTag(tag);
    touch("sectionTag");
  };
  const useOriginal = () => {
    if (!canUseOriginal || !sourceText) return;
    if ((isReplaceSection || isFragment) && sourceParts)
      update({ prompt: sourceParts.content });
    else update({ mode: "replace", prompt: sourceText });
    touch("prompt");
  };
  const prepared = {
    ...rule,
    name: rule.name.trim(),
    apps: rule.apps.filter(isSupportedApp),
    matchText: isReplaceSection
      ? `<${sectionTag}>`
      : isFragment
        ? rule.matchText
        : rule.matchText.trim(),
    sectionTag: isReplaceSection ? sectionTag : "",
  };
  const samples = useMemo(
    () => indexSamples(captures, rules, initialRule.id, combineSections),
    [captures, rules, initialRule.id, combineSections],
  );
  const results = samples.map((sample) => ({
    capture: sample.item,
    status: sampleStatus(sample, prepared),
  }));
  const status = results.find(
    (result) => result.capture.id === pickedCaptureId,
  )?.status;
  const matched = results.filter(
    (result) => result.status === "matched",
  ).length;
  const excluded = results.filter(
    (result) => result.status === "excluded",
  ).length;
  const invalid = Object.values(errors).some(Boolean);
  const save = () => {
    if (!invalid) onSave(prepared);
  };
  const effective =
    trimmedPrompt &&
    sourceText &&
    status === "matched" &&
    (!(isReplaceSection || isFragment) || showFullPreview)
      ? applyRuleText(sourceText, prepared, blockEnds)
      : null;

  const promptScrollRef = useRef<HTMLDivElement | null>(null);
  const promptInputRef = useRef<HTMLTextAreaElement | null>(null);
  useEffect(() => {
    const input = promptInputRef.current;
    if (!sourceParts || !input) return;
    const border = input.offsetHeight - input.clientHeight;
    input.style.height = "auto";
    input.style.height = `${input.scrollHeight + border}px`;
  }, [rule.prompt, sourceParts]);
  useEffect(() => {
    setShowFullPreview(false);
    const scroller = promptScrollRef.current;
    const input = promptInputRef.current;
    if (!sourceParts || !scroller || !input) return;
    const frame = window.requestAnimationFrame(() => {
      scroller.scrollTop = Math.max(
        0,
        input.offsetTop - scroller.clientHeight * 0.35,
      );
    });
    return () => window.cancelAnimationFrame(frame);
  }, [sourceParts, rule.mode, pickedCaptureId]);
  const modeHint = {
    append: t("systemPrompt.editor.appendHint"),
    prepend: t("systemPrompt.editor.prependHint"),
    replace: t("systemPrompt.editor.replaceHint"),
    replaceText: t("systemPrompt.editor.fragmentHint"),
    replaceSection: t("systemPrompt.editor.replaceSectionHint", {
      tag: sectionTag || "tag",
    }),
  }[rule.mode];
  return {
    language,
    rule,
    results,
    status,
    matched,
    excluded,
    sourceText,
    sourceTruncated,
    pickedCapture,
    pickedCaptureId,
    trimmedPrompt,
    isReplaceSection,
    isFragment,
    fragments,
    sectionTag,
    sectionTagValid,
    detectedSection,
    orderedSections,
    errors,
    invalid,
    touched,
    effective,
    sourceParts,
    sourceSectionMissing,
    canUseOriginal,
    occurrenceStats,
    restChars,
    promptScrollRef,
    promptInputRef,
    showFullPreview,
    setShowFullPreview,
    modeHint,
    update,
    touch,
    toggleApp,
    changeMode,
    updateSectionTag,
    chooseSection,
    chooseCapture,
    save,
    useOriginal,
  };
}
export type RuleEditorController = ReturnType<typeof useRuleEditor>;
