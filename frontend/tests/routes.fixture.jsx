import * as React from "react";
import { createRoot } from "react-dom/client";
import { MemoryRouter, Route, Routes } from "react-router";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import channels from "@channels-entry";
import "@channels-style.css";

const base = "/workspace/w/apps/saurlax.channels/overview";
const source = { channel_id: "qq", kind: "*", conversation_id: "*" };
const defaults = { default_principal_id: "owner", senders: { qq: { specific: "other" } } };
const saved = {
  id: "saved", name: "Saved route", agent_id: "agent", enabled: true, sources: [source],
  thread_policy: "conversation", context_idle_seconds: 3600, fixed_thread_id: null,
  multiparty_messages: "mentions", wake_agent_id: null, allowed_users: {}, sender_identities: defaults,
};
const legacy = { ...saved, id: "legacy", name: "Legacy route", sender_identities: null, allowed_users: { qq: ["old"] } };
const github = { ...saved, id: "github", name: "GitHub route", sources: [
  { channel_id: "gh", kind: "*", conversation_id: "*", repository: "owner/repo" },
], sender_identities: { default_principal_id: "owner", senders: { gh: { login: "other" } } } };
const manyAccounts = Array.from({ length: 51 }, (_, index) => ({
  id: `qq-${index + 1}`, name: `QQ bot ${index + 1}`, platform: "qq", conversation_kinds: ["private"],
}));
const manySenders = Object.fromEntries(manyAccounts.map(({ id }) => [id, { first: "owner", second: "other" }]));
const large = {
  ...saved, id: "large", name: "Route with 102 sender mappings", sources: [{ ...source, channel_id: "*" }],
  sender_identities: { default_principal_id: null, senders: manySenders },
};
const accounts = [
  { id: "qq", name: "QQ bot", platform: "qq", conversation_kinds: ["private"] },
  { id: "gh", name: "GitHub bot", platform: "github", conversation_kinds: ["issue"] },
  ...manyAccounts,
];
const writes = [];
let identityRequests = 0;
window.channelFixture = (path, _signal, options) => {
  if (options?.method) {
    writes.push([options.method, path, JSON.parse(options.body)]);
    return {};
  }
  if (path === "/routes") return { configured: true, routes: [saved, legacy, github, large] };
  if (path === "/accounts") return { accounts };
  if (path === "/route-agents") return { items: [{ id: "agent", name: "Assistant" }], next_cursor: null };
  if (path === "/route-identities") {
    identityRequests++;
    return [
      { id: "owner", name: "Owner", kind: "user", can_delegate: true },
      { id: "other", name: "Other", kind: "user", can_delegate: true },
    ];
  }
  throw Error(`Unexpected request ${path}`);
};

const root = createRoot(document.querySelector("#root"));
const App = channels.pages[0].component;
let page = 0;
const table = () => document.querySelector('table[aria-label="Execution identities"]');
const rows = () => [...table().tBodies[0].rows];
const account = row => row.querySelector('[aria-label="Channel account"]');
const identity = row => row.querySelector('[aria-label="Execution identity"]');
const sender = row => row.querySelector('input[aria-label="Sender IDs"]');
const remove = row => row.querySelector('[aria-label="Remove sender mapping"]').click();
const button = text => [...document.querySelectorAll("button")].find(button => button.textContent.trim() === text);

function expect(condition, message) {
  if (!condition) throw Error(message);
}

async function waitFor(condition, description) {
  for (let attempt = 0; attempt < 200; attempt++) {
    if (condition()) return;
    await new Promise(resolve => setTimeout(resolve, 20));
  }
  throw Error(`Timed out waiting for ${description}`);
}

async function openRoute(key, editable = true) {
  const previous = document.querySelector("main");
  window.channelCanEdit = editable;
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  root.render(<MemoryRouter key={++page} initialEntries={[`${base}/routes/${key}`]}>
    <QueryClientProvider client={client}><Routes><Route path={`${base}/*`} element={<App />} /></Routes></QueryClientProvider>
  </MemoryRouter>);
  const title = { new: "Add route", saved: saved.name, legacy: legacy.name, github: github.name, large: large.name }[key];
  await waitFor(() => document.querySelector("main") !== previous && document.querySelector("h1")?.textContent === title,
    `${key} route editor`);
}

async function choose(trigger, label, disabled = false) {
  trigger.click();
  const option = () => {
    const popup = document.getElementById(trigger.getAttribute("aria-controls"));
    return [...(popup?.querySelectorAll('[role="option"]') ?? [])].find(item => item.textContent.trim() === label);
  };
  await waitFor(option, `${label} option in ${trigger.closest("table")?.getAttribute("aria-label") ?? "route settings"} (${trigger.textContent.trim()})`);
  const item = option();
  const unavailable = item.hasAttribute("data-disabled") || item.getAttribute("aria-disabled") === "true";
  expect(unavailable === disabled, `Expected ${label} to be ${disabled ? "disabled" : "available"}`);
  if (disabled) {
    document.activeElement.dispatchEvent(new KeyboardEvent("keydown", { key: "Escape", bubbles: true }));
  } else {
    item.dispatchEvent(new PointerEvent("pointerdown", { pointerType: "mouse", bubbles: true }));
    item.click();
  }
  await waitFor(() => trigger.getAttribute("aria-expanded") === "false", `closed ${label} menu`);
}

function fill(input, value) {
  Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value").set.call(input, value);
  input.dispatchEvent(new Event("input", { bubbles: true }));
}

function verifyWrite(index, method, path, expected) {
  const [actual, target, payload] = writes[index];
  const identities = payload.sender_identities;
  expect(actual === method && target === path, `Unexpected save target ${actual} ${target}`);
  expect(JSON.stringify(identities) === JSON.stringify(expected), `Unexpected saved identities ${JSON.stringify(identities)}`);
}

async function run() {
  await openRoute("new");
  expect([...document.querySelectorAll("form > section.a13n-route-sources")].map(section => section.getAttribute("aria-label")).join("/") ===
    "Sources/Execution identities/Filters", "Unexpected editor section order");
  expect(!document.querySelector(".a13n-route-notice") && ![...document.querySelectorAll("label")].some(label => label.textContent.trim() === "All senders"), "Global control or notice remains");
  fill(document.querySelector('input[maxlength="80"]'), "New route");
  await choose(document.querySelector('form > div [role="combobox"]'), "Assistant");
  await choose(document.querySelector('table[aria-label="Sources"] [aria-label="Channel account"]'), "QQ bot");
  await choose(account(rows()[0]), "All senders");
  expect(!sender(rows()[0]), "Default row should have no sender input");
  await choose(identity(rows()[0]), "Owner");
  button("Add sender mapping").click();
  await waitFor(() => rows().length === 2, "second sender mapping row");
  await choose(account(rows()[1]), "All senders", true);
  await choose(account(rows()[1]), "QQ bot");
  fill(sender(rows()[1]), "specific");
  await choose(identity(rows()[1]), "Other");
  button("Save").click();
  await waitFor(() => writes.length === 1, "new route save");
  verifyWrite(0, "POST", "/routes", defaults);

  await openRoute("saved");
  expect(account(rows()[0]).textContent.includes("All senders") && identity(rows()[0]).textContent.includes("Owner"), "Stored default was not restored");
  expect(!sender(rows()[0]) && sender(rows()[1]).value === "specific", "Stored sender rows were not restored");
  button("Save").click();
  await waitFor(() => writes.length === 2, "existing route save");
  verifyWrite(1, "PUT", "/routes/saved", defaults);

  await openRoute("saved");
  await waitFor(() => rows().length === 2, "restored saved route");
  await choose(account(rows()[0]), "QQ bot");
  expect(sender(rows()[0])?.required && sender(rows()[0]).value === "", "Switching to an account should enable sender IDs");
  await choose(account(rows()[0]), "All senders");
  remove(rows()[0]);
  await waitFor(() => rows().length === 1, "removed default row");
  button("Save").click();
  await waitFor(() => writes.length === 3, "route save without default");
  verifyWrite(2, "PUT", "/routes/saved", { ...defaults, default_principal_id: null });

  await openRoute("github");
  remove(rows()[1]);
  await waitFor(() => rows().length === 1, "removed GitHub sender");
  button("Save").click();
  await waitFor(() => document.querySelector('[role="alert"]')?.textContent.includes("GitHub"), "GitHub validation");
  expect(writes.length === 3, "A default alone must not cover GitHub");

  await openRoute("legacy");
  expect(!table() && !document.querySelector('table[aria-label="Allowed users"] [role="combobox"]').textContent.includes("All senders"), "Legacy editor acquired a default row");
  expect(document.querySelector('input[aria-label="User"]').value === "old", "Legacy allowlist was not restored");
  button("Save").click();
  await waitFor(() => writes.length === 4, "legacy route save");
  verifyWrite(3, "PUT", "/routes/legacy", null);
  expect(writes[3][2].allowed_users.qq.join(",") === "old", "Legacy allowlist changed when saved");
  const before = identityRequests;
  await openRoute("saved", false);
  expect(account(rows()[0]).textContent.includes("All senders") && identity(rows()[0]).textContent.includes("owner"), "Read-only view lost the default");
  expect(account(rows()[0]).disabled && identity(rows()[0]).disabled && !button("Save") && !button("Add sender mapping"), "Read-only controls are editable");
  expect(identityRequests === before, "Read-only view requested the identity directory");

  await openRoute("large");
  expect(rows().length === 102, "Existing sender mappings did not all load");
  const addMapping = button("Add sender mapping");
  expect(!addMapping.disabled, "Existing rows prevent adding an All senders row");
  addMapping.click();
  await waitFor(() => rows().length === 103, "additional sender mapping row");
  const fallback = rows().at(-1);
  await choose(account(fallback), "All senders");
  expect(!sender(fallback), "Default row should have no sender input");
  await choose(identity(fallback), "Owner");
  button("Save").click();
  await waitFor(() => writes.length === 5, "large route save with default");
  verifyWrite(4, "PUT", "/routes/large", { default_principal_id: "owner", senders: manySenders });
}

run().then(() => { document.body.dataset.smoke = "passed"; }, error => {
  document.body.dataset.reason = error.message;
});
