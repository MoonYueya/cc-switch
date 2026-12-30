import { tooLong } from "./fragment";
import { Textarea } from "@/components/ui/textarea";
import { useTranslation } from "react-i18next";
import { Checkbox } from "@/components/ui/checkbox";
import { Input } from "@/components/ui/input";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import { SUPPORTED_APPS } from "./constants";
import { appLabel, formatCharCount, formatTime } from "./rules";
import { SectionOutline } from "./SectionOutline";
import { promptSnippet } from "./promptText";
import type { RuleEditorController } from "./useRuleEditor";

export function RuleIdentity({ editor }: { editor: RuleEditorController }) {
  const { t } = useTranslation();
  const { rule, errors, touched, update, touch, toggleApp } = editor;
  return (
    <div className="grid gap-3 md:grid-cols-[minmax(0,19rem)_minmax(0,1fr)] md:gap-4">
      {" "}
      <div className="space-y-1.5">
        <label
          htmlFor="system-prompt-rule-name"
          className="flex items-center text-caption font-medium text-fg-2"
        >
          {t("systemPrompt.editor.name")}
        </label>
        <Input
          id="system-prompt-rule-name"
          value={rule.name}
          placeholder={t("systemPrompt.editor.namePlaceholder")}
          aria-invalid={errors.name && touched.name ? true : undefined}
          onChange={(event) => update({ name: event.target.value })}
          onBlur={() => touch("name")}
        />
        {errors.name && touched.name && (
          <p className="text-caption text-danger-text">
            {t("systemPrompt.editor.nameEmptyError")}
          </p>
        )}
      </div>
      <div className="space-y-1.5">
        <div className="flex flex-wrap items-baseline gap-x-2">
          <span className="text-caption font-medium text-fg-2">
            {t("systemPrompt.editor.apps")}
          </span>
          <span className="text-caption text-fg-3">
            {t("systemPrompt.editor.appsHint")}
          </span>
        </div>
        <div className="flex min-h-8 flex-wrap items-center gap-x-4 gap-y-2">
          {SUPPORTED_APPS.map((app) => (
            <label
              key={app}
              className="flex cursor-pointer select-none items-center gap-2 text-body text-fg-1"
            >
              <Checkbox
                checked={rule.apps.includes(app)}
                onCheckedChange={(checked) => toggleApp(app, checked === true)}
              />
              {appLabel(app, t)}
            </label>
          ))}
        </div>
        {errors.apps && touched.apps && (
          <p className="text-caption text-danger-text">
            {t("systemPrompt.editor.appsEmptyError")}
          </p>
        )}
      </div>
    </div>
  );
}

export function RuleEditorSidebar({
  editor,
}: {
  editor: RuleEditorController;
}) {
  const { t } = useTranslation();
  const {
    rule,
    language,
    results,
    matched,
    excluded,
    pickedCapture,
    pickedCaptureId,
    isReplaceSection,
    errors,
    touched,
    update,
    touch,
    chooseCapture,
  } = editor;

  return (
    <aside className="min-w-0 space-y-3">
      {!isReplaceSection && !editor.isFragment && (
        <div className="space-y-1.5">
          <label
            htmlFor="system-prompt-rule-match"
            className="block text-caption font-medium text-fg-2"
          >
            {t("systemPrompt.editor.matchText")}
          </label>
          <Input
            id="system-prompt-rule-match"
            value={rule.matchText}
            placeholder={t("systemPrompt.editor.matchTextPlaceholder")}
            aria-invalid={errors.match && touched.match ? true : undefined}
            onChange={(event) => update({ matchText: event.target.value })}
            onBlur={() => touch("match")}
          />
          {errors.match && touched.match ? (
            <p className="text-caption text-danger-text">
              {t("systemPrompt.editor.matchTextEmptyError")}
            </p>
          ) : (
            <p className="text-caption text-fg-3">
              {t("systemPrompt.editor.matchTextHelp")}
            </p>
          )}
        </div>
      )}

      {results.length > 0 ? (
        <div className="space-y-1.5">
          <label
            htmlFor="system-prompt-source-select"
            className="flex flex-wrap items-center justify-between gap-1 text-caption font-medium text-fg-2"
          >
            {t("systemPrompt.editor.pickPreview")}
            <span
              role="status"
              className="rounded-full bg-subtle px-2 py-0.5 tabular-nums text-fg-1"
            >
              {t("systemPrompt.editor.scope", {
                matched,
                total: results.length - excluded,
              })}
            </span>
          </label>
          {excluded > 0 && (
            <p className="text-caption text-fg-3">
              {t("systemPrompt.editor.outside", { count: excluded })}
            </p>
          )}
          <Select
            value={pickedCaptureId || undefined}
            onValueChange={chooseCapture}
          >
            <SelectTrigger id="system-prompt-source-select" className="w-full">
              <SelectValue>
                {pickedCapture && (
                  <span className="text-caption">
                    {pickedCapture.apps
                      .map((app) => appLabel(app, t))
                      .join(" / ")}{" "}
                    · {formatCharCount(t, language, pickedCapture.text.length)}{" "}
                    · {formatTime(pickedCapture.lastSeen, language)}
                  </span>
                )}
              </SelectValue>
            </SelectTrigger>
            <SelectContent
              position="popper"
              className="max-h-[min(18rem,var(--radix-select-content-available-height))] w-[var(--radix-select-trigger-width)]"
            >
              {results.map(({ capture, status }) => (
                <SelectItem
                  key={capture.id}
                  value={capture.id}
                  className="text-caption [&>span:last-child]:min-w-0 [&>span:last-child]:w-full"
                >
                  <span className="flex justify-between gap-2">
                    <span className="truncate">
                      {capture.apps.map((app) => appLabel(app, t)).join(" / ")}
                    </span>
                    <span className="shrink-0 tabular-nums">
                      {formatCharCount(t, language, capture.text.length)}
                    </span>
                  </span>
                  <span className="flex justify-between gap-2 text-fg-3">
                    <span className="shrink-0">
                      {formatTime(capture.lastSeen, language)}
                    </span>
                    <span
                      className={
                        status === "matched" ? "text-success-text" : "text-end"
                      }
                    >
                      {t(
                        `systemPrompt.editor.${status === "differing" ? "conflict" : status === "oversized" ? "tooLarge" : status}`,
                      )}
                    </span>
                  </span>
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
          {!isReplaceSection && !editor.isFragment && pickedCapture && (
            <p
              className="truncate text-caption text-fg-3"
              title={promptSnippet(pickedCapture.text)}
            >
              {promptSnippet(pickedCapture.text)}
            </p>
          )}
        </div>
      ) : (
        isReplaceSection && (
          <div className="rounded-control border border-border bg-subtle px-3 py-2 text-caption leading-relaxed text-fg-2">
            {t("systemPrompt.editor.noSourceHint")}
          </div>
        )
      )}
      {editor.isFragment && (
        <div className="space-y-1.5">
          <label
            className="text-caption font-medium text-fg-2"
            htmlFor="fragment-source"
          >
            {t("systemPrompt.editor.originalText")}
          </label>
          <Textarea
            id="fragment-source"
            className="h-24 font-mono text-caption"
            value={rule.matchText}
            onChange={(event) => update({ matchText: event.target.value })}
            aria-invalid={errors.match || undefined}
          />
          {tooLong(rule.matchText) && (
            <p className="text-caption text-danger-text">
              {t("systemPrompt.editor.tooLarge")} · 4 KiB
            </p>
          )}
        </div>
      )}
      {editor.fragments.length > 0 && (
        <details open={editor.isFragment} className="text-caption text-fg-2">
          <summary className="cursor-pointer font-medium">
            {t("systemPrompt.editor.paragraphs")}
          </summary>
          <div className="mt-1 max-h-40 overflow-y-auto rounded-control border border-border p-1">
            {editor.fragments.map((part, i) => (
              <button
                type="button"
                key={i}
                aria-pressed={editor.isFragment && part === rule.matchText}
                className="block w-full rounded-md px-2 py-1.5 text-start hover:bg-subtle aria-pressed:bg-subtle"
                onClick={() => editor.changeMode("replaceText", part)}
              >
                <span className="line-clamp-2 break-words">
                  {part.slice(0, 220)}
                </span>
              </button>
            ))}
          </div>
        </details>
      )}
      {isReplaceSection && (
        <SectionOutline key={pickedCaptureId} editor={editor} />
      )}
    </aside>
  );
}
