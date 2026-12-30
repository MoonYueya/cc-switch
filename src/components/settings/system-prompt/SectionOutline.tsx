import { useEffect, useMemo, useRef, useState } from "react";
import { useTranslation } from "react-i18next";
import { ChevronDown, ChevronRight, Search, Check } from "lucide-react";
import { Input } from "@/components/ui/input";
import { cn } from "@/lib/utils";
import type { RuleEditorController } from "./useRuleEditor";

export function SectionOutline({ editor }: { editor: RuleEditorController }) {
  const { t } = useTranslation();
  const {
    orderedSections,
    sectionTag,
    detectedSection,
    chooseSection,
    sourceSectionMissing,
    sectionTagValid,
    errors,
    touched,
  } = editor;
  const [query, setQuery] = useState("");
  const [manual, setManual] = useState(!orderedSections.length);
  const [parameters, setParameters] = useState(
    !!detectedSection?.parameter || orderedSections.every((s) => s.parameter),
  );
  const [collapsed, setCollapsed] = useState(new Set<string>());
  const selected = useRef<HTMLButtonElement>(null);
  const filter = query
    .trim()
    .toLowerCase()
    .replace(/^<\/?|>$/g, "");
  const count = orderedSections.filter((s) => s.parameter).length;
  const visible = useMemo(() => {
    let hiddenBelow = Infinity;
    return orderedSections.filter((s) => {
      if (filter)
        return (
          s.tag.toLowerCase().includes(filter) ||
          s.searchText.toLowerCase().includes(filter)
        );
      if (s.depth > hiddenBelow) return false;
      hiddenBelow = collapsed.has(s.tag) ? s.depth : Infinity;
      return parameters || !s.parameter;
    });
  }, [orderedSections, filter, parameters, collapsed]);
  useEffect(() => {
    const row = selected.current;
    const list = row?.closest("[data-outline]");
    if (!list || !row) return;
    const top =
      row.getBoundingClientRect().top - list.getBoundingClientRect().top;
    if (top < 0 || top + row.offsetHeight > list.clientHeight)
      list.scrollTop += top - list.clientHeight / 3;
  }, [manual, sectionTag, filter]);
  return (
    <div className="space-y-1.5">
      <div className="flex items-center justify-between gap-2 text-caption font-medium text-fg-2">
        <label htmlFor="system-prompt-rule-section">
          {manual
            ? t("systemPrompt.editor.sectionTag")
            : t("systemPrompt.editor.sectionSelectLabel")}
        </label>
        {orderedSections.length > 0 && (
          <button
            type="button"
            className="shrink-0 text-fg-3 hover:text-fg-1 hover:underline"
            onClick={() => setManual(!manual)}
          >
            {manual
              ? t("systemPrompt.editor.sectionSelectPlaceholder")
              : t("systemPrompt.editor.sectionTagCustom")}
          </button>
        )}
      </div>
      {manual ? (
        <Input
          id="system-prompt-rule-section"
          value={editor.rule.sectionTag}
          placeholder={t("systemPrompt.editor.sectionTagPlaceholder")}
          aria-invalid={(errors.sectionTag && touched.sectionTag) || undefined}
          onChange={(event) => editor.updateSectionTag(event.target.value)}
          onBlur={() => editor.touch("sectionTag")}
        />
      ) : (
        <div className="overflow-hidden rounded-control border border-border bg-surface">
          <div className="flex items-center gap-2 border-b border-border px-2.5 focus-within:bg-subtle">
            <Search className="size-3.5 shrink-0 text-fg-3" aria-hidden />
            <input
              id="system-prompt-rule-section"
              type="search"
              className="h-8 min-w-0 flex-1 bg-transparent text-caption outline-none placeholder:text-fg-3"
              placeholder={t("systemPrompt.editor.searchSections")}
              value={query}
              onChange={(e) => setQuery(e.target.value)}
            />
            <span className="text-caption tabular-nums text-fg-3">
              {visible.length}
            </span>
          </div>
          <div
            data-outline
            className="h-[clamp(8rem,calc(60vh-22rem),15rem)] overflow-y-auto p-1 [scrollbar-gutter:stable]"
          >
            {visible.map((s) => {
              const active = sectionTag === s.tag;
              const expandable = s.container && !filter;
              const snippet = s.searchText
                .slice(0, 320)

                .replace(/\s+/g, " ")
                .trim();
              return (
                <div
                  key={s.tag}
                  style={{
                    paddingInlineStart: filter ? 0 : Math.min(5, s.depth) * 10,
                  }}
                  className={cn(
                    "flex items-center rounded-md hover:bg-subtle",
                    active && "bg-subtle ring-1 ring-inset ring-border",
                  )}
                >
                  {expandable ? (
                    <button
                      type="button"
                      aria-label={`${t("systemPrompt.editor.sectionSelectLabel")}: ${s.tag}`}
                      aria-expanded={!collapsed.has(s.tag)}
                      className="p-1 text-fg-2"
                      onClick={() =>
                        setCollapsed((prev) => {
                          const next = new Set(prev);
                          if (!next.delete(s.tag)) next.add(s.tag);
                          return next;
                        })
                      }
                    >
                      {collapsed.has(s.tag) ? (
                        <ChevronRight className="size-3.5" />
                      ) : (
                        <ChevronDown className="size-3.5" />
                      )}
                    </button>
                  ) : (
                    <span className="w-[22px] shrink-0" />
                  )}
                  <button
                    ref={active ? selected : undefined}
                    type="button"
                    aria-pressed={active}
                    title={s.tag}
                    className="min-w-0 flex-1 py-1.5 pe-2 text-start text-caption"
                    onClick={() => chooseSection(s.tag)}
                  >
                    <span className="flex items-center gap-1.5">
                      <span className="truncate font-mono text-fg-1">
                        {s.tag}
                      </span>
                      {s.count > 1 && (
                        <span className="text-fg-3">×{s.count}</span>
                      )}
                      {s.conflict && (
                        <span className="shrink-0 text-danger-text">
                          {t("systemPrompt.editor.conflict")}
                        </span>
                      )}
                      {active && (
                        <Check className="ms-auto size-3.5 shrink-0 text-success-text" />
                      )}
                    </span>
                    {snippet && (
                      <span className="block truncate text-fg-3" dir="auto">
                        {snippet}
                      </span>
                    )}
                  </button>
                </div>
              );
            })}
            {!visible.length && (
              <p className="p-2 text-caption text-fg-3">
                {t("systemPrompt.editor.noResults")}
              </p>
            )}
          </div>
          {count > 0 && !filter && (
            <button
              type="button"
              className="flex w-full items-center gap-1 border-t border-border px-2 py-1.5 text-caption text-fg-2 hover:bg-subtle"
              aria-expanded={parameters}
              onClick={() => setParameters(!parameters)}
            >
              {parameters ? (
                <ChevronDown className="size-3.5" />
              ) : (
                <ChevronRight className="size-3.5" />
              )}
              {t("systemPrompt.editor.parameters", { count })}
            </button>
          )}
        </div>
      )}
      {errors.sectionTag && touched.sectionTag ? (
        <p className="text-caption text-danger-text">
          {sectionTag
            ? t("systemPrompt.editor.sectionTagInvalidError")
            : t("systemPrompt.editor.sectionTagEmptyError")}
        </p>
      ) : (
        (manual ||
          sourceSectionMissing ||
          !detectedSection ||
          !!filter ||
          collapsed.size > 0 ||
          (detectedSection.parameter && !parameters)) && (
          <p className="break-all text-caption text-fg-3">
            {sourceSectionMissing
              ? t("systemPrompt.editor.sectionNotFound", { tag: sectionTag })
              : sectionTagValid
                ? t("systemPrompt.editor.derivedMatchNote", { tag: sectionTag })
                : t("systemPrompt.editor.sectionTagHelp")}
          </p>
        )
      )}
    </div>
  );
}
