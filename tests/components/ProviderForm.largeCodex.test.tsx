import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import { QueryClientProvider } from "@tanstack/react-query";
import { expect, it, vi } from "vitest";
import { ProviderForm } from "@/components/providers/forms/ProviderForm";
import type { ProviderMeta } from "@/types";
import { createTestQueryClient } from "../utils/testQueryClient";

vi.mock("@/components/JsonEditor", () => ({
  default: ({ value }: { value: string }) => (
    <textarea readOnly value={value} />
  ),
}));

HTMLElement.prototype.scrollIntoView ??= vi.fn();
const submit = vi.fn();
function editor(
  meta?: ProviderMeta,
  id = "relay",
  settingsConfig = {
    auth: { OPENAI_API_KEY: "synthetic" },
    config: `model_provider = "relay"
model = "test"
[model_providers.relay]
name = "relay"
base_url = "https://relay.invalid/v1"
wire_api = "responses"`,
  },
) {
  return (
    <QueryClientProvider client={createTestQueryClient()}>
      <ProviderForm
        appId="codex"
        providerId={meta ? id : undefined}
        initialData={meta ? { name: id, settingsConfig, meta } : undefined}
        submitLabel="Save"
        onSubmit={submit}
        onCancel={vi.fn()}
      />
    </QueryClientProvider>
  );
}

function field() {
  if (!document.querySelector("#codex-large-requests")) {
    fireEvent.click(screen.getByRole("button", { name: /高级选项/ }));
  }
  return screen.getByRole("combobox", { name: "大请求转发" });
}

async function choose(name: RegExp) {
  fireEvent.keyDown(field(), { key: "ArrowDown" });
  fireEvent.click(await screen.findByRole("option", { name }));
}

async function save() {
  submit.mockClear();
  fireEvent.click(screen.getByRole("button", { name: "Save" }));
  await waitFor(() => expect(submit).toHaveBeenCalledOnce());
  const data: { meta: ProviderMeta; settingsConfig: string } = JSON.parse(
    JSON.stringify(submit.mock.calls[0][0]),
  );
  return { meta: data.meta, settingsConfig: JSON.parse(data.settingsConfig) };
}

it("creates, reopens and disables large native requests without retaining zstd", async () => {
  const add = render(editor());
  fireEvent.change(add.container.querySelector('input[name="name"]')!, {
    target: { value: "relay" },
  });
  fireEvent.change(add.container.querySelector("#codexBaseUrl")!, {
    target: { value: "https://relay.invalid/v1" },
  });
  fireEvent.change(screen.getByLabelText("API Key"), {
    target: { value: "synthetic" },
  });
  expect(field()).toHaveTextContent("关闭");
  await choose(/原始 zstd/);
  const first = await save();
  expect(first.meta.allowLargeCodexResponses).toBe(true);
  expect(first.meta.acceptZstdCodexResponses).toBe(true);
  add.unmount();
  const edit = render(editor(first.meta, "relay", first.settingsConfig));
  expect(field()).toHaveTextContent("原始 zstd");
  await choose(/关闭/);
  const second = await save();
  expect(second.meta.allowLargeCodexResponses).toBeUndefined();
  expect(second.meta.acceptZstdCodexResponses).toBeUndefined();
  edit.unmount();
  render(editor(second.meta, "relay", second.settingsConfig));
  expect(field()).toHaveTextContent("关闭");
});

it("resets on provider changes and never infers opt-in from zstd alone", async () => {
  const view = render(
    editor({ allowLargeCodexResponses: true, acceptZstdCodexResponses: true }),
  );
  expect(field()).toHaveTextContent("原始 zstd");
  view.rerender(
    editor({ acceptZstdCodexResponses: true, isPartner: true }, "other"),
  );
  expect(field()).toHaveTextContent("关闭");
  await choose(/流式转发明文/);
  const { meta } = await save();
  expect(meta.allowLargeCodexResponses).toBe(true);
  expect(meta.acceptZstdCodexResponses).toBeUndefined();
  expect(meta.isPartner).toBe(true);
  view.rerender(editor({ apiFormat: "openai_chat" }, "converted"));
  expect(document.querySelector("#codex-large-requests")).toBeNull();
  view.rerender(editor(meta, "plain"));
  expect(field()).toHaveTextContent("流式转发明文");
  view.rerender(editor({ ...meta, isFullUrl: true }, "full"));
  expect(field()).toHaveTextContent("流式转发明文");
  expect(screen.getByText(/暂不生效/)).toBeVisible();
});

async function chooseUpstream(name: RegExp) {
  fireEvent.keyDown(document.querySelector("#codex-upstream-stream-mode")!, {
    key: "ArrowDown",
  });
  fireEvent.click(await screen.findByRole("option", { name }));
}

it.each([
  ["stream", /改成流式/, /原始 zstd/, true],
  ["nonStream", /改成非流式/, /流式转发明文/, undefined],
] as const)("retains the preference through %s, save, reopen and auto", async (mode, option, label, zstd) => {
  const first = render(editor({}));
  await choose(label);
  await chooseUpstream(option);
  expect(screen.getByText(/暂不生效/)).toBeVisible();
  const paused = await save();
  expect(paused.meta.upstreamStreamMode).toBe(mode);
  expect(paused.meta.allowLargeCodexResponses).toBe(true);
  expect(paused.meta.acceptZstdCodexResponses).toBe(zstd);
  first.unmount();
  render(editor(paused.meta, "relay", paused.settingsConfig));
  expect(field()).toHaveTextContent(label);
  expect(screen.getByText(/暂不生效/)).toBeVisible();
  await chooseUpstream(/不改/);
  expect(screen.queryByText(/暂不生效/)).toBeNull();
  expect(field()).toHaveTextContent(label);
  const resumed = await save();
  expect(resumed.meta.upstreamStreamMode).toBeUndefined();
  expect(resumed.meta.allowLargeCodexResponses).toBe(true);
  expect(resumed.meta.acceptZstdCodexResponses).toBe(zstd);
});

it("allows explicit opt-out while paused", async () => {
  render(editor({
    allowLargeCodexResponses: true,
    acceptZstdCodexResponses: true,
    upstreamStreamMode: "stream",
  }));
  await choose(/关闭/);
  const { meta } = await save();
  expect(meta.allowLargeCodexResponses).toBeUndefined();
  expect(meta.acceptZstdCodexResponses).toBeUndefined();
  expect(meta.upstreamStreamMode).toBe("stream");
});
