import * as React from "react";
import { createRoot } from "react-dom/client";
import { MemoryRouter, Route, Routes } from "react-router";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import channels from "@channels-entry";
import "@channels-style.css";

const base = "/workspace/w/apps/saurlax.channels/overview";
const source = {
  channel_id: "gh", kind: "issue", conversation_id: "owner/repo#1", conversation_name: "Open issue",
  channel_name: "Issue bot", platform: "github", account_id: "A",
};

function summary(fields) {
  return {
    ...source, ...fields,
    latest_message: { id: fields.conversation_id ?? "open", text: "Preview",
      timestamp: "2026-12-13T07:00:00Z", direction: "outgoing", attachments: [] },
  };
}

const filler = Array.from({ length: 202 }, (_, index) => summary({
  channel_id: "filler", account_id: "filler-bot", conversation_id: `filler-${index}`, conversation_name: `Filler ${index}`,
}));
const deleted = summary({ channel_id: "deleted", account_id: "deleted-bot", conversation_name: "Deleted account row" });
const oldBinding = summary({
  channel_id: "rebound", account_id: "old-bot", conversation_id: "shared", conversation_name: "Old binding row",
});
const newBinding = summary({ ...oldBinding, account_id: "new-bot", conversation_name: "New binding row" });

function message(label, tall = false) {
  return { id: label, direction: "incoming", sender_id: "Sender",
    text: label + (tall ? "\nLong message content".repeat(12) : ""),
    timestamp: "2026-12-13T06:00:00Z", attachments: [] };
}

let refreshList = false;
let refreshedSecondPage = false;
let account = "A";
let burst = false;
let initialTranscript;
let pendingA;
let pendingB;
let catchup = 0;

function listPage(params) {
  check(params.get("limit") === "200", "Unexpected page size");
  const rows = refreshList
    ? [summary({}), newBinding, ...filler]
    : [summary({}), ...filler.slice(0, 199), deleted, oldBinding, ...filler.slice(199)];
  const cursor = refreshList ? "refreshed-page" : "initial-page";
  const requested = params.get("cursor");
  if (requested) {
    check(requested === cursor, "The refresh used a stale list cursor");
    if (refreshList) refreshedSecondPage = true;
    return { configured: true, conversations: rows.slice(200), has_more: false, next_cursor: null };
  }
  return { configured: true, conversations: rows.slice(0, 200), has_more: true, next_cursor: cursor };
}

window.channelFixture = (path, signal) => {
  const { pathname, searchParams } = new URL(path, "http://fixture");
  if (pathname === "/conversations") return listPage(searchParams);
  check(searchParams.get("conversation_id") === source.conversation_id, "Incorrect conversation ID");
  const before = searchParams.get("before");
  const expected = searchParams.get("account_id");
  const conversation = { ...source, account_id: account, channel_name: `Issue bot ${account}` };
  if (!before) {
    check(expected === null, "Latest requests must discover rebinding");
    const messages = account === "A"
      ? Array.from({ length: 12 }, (_, i) => message(`A-current-${i}`, true))
      : [message(burst ? "B-burst-top" : "B-current", true)];
    const page = { conversation, messages, has_more: true, next_before: account === "A" ? "a-earlier" : burst ? "burst-0" : "b-delayed" };
    if (account === "A" && !initialTranscript) {
      return new Promise(resolve => {
        initialTranscript = () => resolve({ conversation, messages: [], has_more: false, next_before: null });
      });
    }
    return page;
  }
  check(expected === account, "An earlier request was missing the account guard");
  if (before === "a-earlier") {
    return { conversation, messages: [message("A-earlier", true)], next_before: "a-delayed" };
  }
  if (before === "a-delayed") return new Promise(resolve => { pendingA = { resolve, signal, conversation }; });
  if (before === "b-delayed") return new Promise(resolve => { pendingB = { resolve, signal, conversation }; });
  if (before === "burst-5") {
    check(catchup === 5, "Polling fetched beyond the catch-up limit");
    return { conversation, messages: [message("B-valid-next")], next_before: null };
  }
  check(burst && before === `burst-${catchup}` && catchup < 5, `Unexpected transcript cursor ${before}`);
  catchup++;
  return { conversation, messages: [message(`B-catchup-${catchup}`)], next_before: `burst-${catchup}` };
};

const Component = channels.pages[0].component;
const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
createRoot(document.getElementById("root")).render(<QueryClientProvider client={client}>
  <MemoryRouter initialEntries={[base + "?tab=messages"]}>
    <div data-slot="sidebar-inset">
      <main id="main-content"><Routes><Route path={base + "/*"} element={<Component />} /></Routes></main>
    </div>
  </MemoryRouter>
</QueryClientProvider>);

function check(condition, detail) {
  if (!condition) throw Error(detail);
}
const pause = ms => new Promise(resolve => setTimeout(resolve, ms));
const includes = value => document.body.textContent.includes(value);
const names = () => Array.from(document.querySelectorAll(".a13n-msg-name a"), element => element.textContent);
const messages = () => [...document.querySelectorAll(".a13n-chat-message")];
const loadEarlier = () => document.querySelector(".a13n-chat-earlier button").click();
const backLink = () => document.querySelector('.a13n-chat-header a[href*="tab=messages"]');

async function waitFor(condition, description) {
  for (let attempt = 0; attempt < 160; attempt++) {
    if (condition()) return;
    await pause(50);
  }
  throw Error(`Timed out waiting for ${description}`);
}

async function smoke() {
  await waitFor(() => names().length === 200, "the first page");
  check(document.querySelector("h1").textContent === "Channels", "Channels page title changed");
  const inset = document.querySelector('[data-slot="sidebar-inset"]');
  inset.style.width = "480px";
  const list = document.querySelector(".a13n-msg-list");
  const row = list.querySelector("tbody tr");
  const latest = row.querySelector(".a13n-msg-latest");
  const rowStyle = getComputedStyle(row);
  const contentWidth = row.clientWidth - parseFloat(rowStyle.paddingLeft) - parseFloat(rowStyle.paddingRight);
  check(list.clientWidth < 560 && getComputedStyle(latest).flexBasis === "100%" &&
    Math.abs(latest.getBoundingClientRect().width - contentWidth) <= 2,
    "The latest-message cell does not span the narrow row");
  inset.style.removeProperty("width");
  document.querySelector(".a13n-msg-more button").click();
  await waitFor(() => names().length === 205, "205 conversations");
  check(names().includes("Deleted account row") && names().includes("Old binding row"), "Older fixture rows are missing");
  refreshList = true;
  await waitFor(() => refreshedSecondPage && names().length === 204, "the two refreshed pages");
  check(names().includes("New binding row") && names().includes("Filler 201"), "The refresh dropped current rows");
  check(!names().includes("Deleted account row") && !names().includes("Old binding row"), "The list retained stale rows");
  check(new Set(names()).size === names().length, "The list duplicated a row");

  const link = [...document.querySelectorAll(".a13n-msg-name a")].find(element => element.textContent === "Open issue");
  link.click();
  await waitFor(() => initialTranscript && backLink(), "the transcript loading header");
  const loadingBackTop = backLink().getBoundingClientRect().top;
  initialTranscript();
  await waitFor(() => includes("No messages in this conversation"), "the empty transcript");
  await waitFor(() => includes("A-current-11"), "account A transcript");
  check(document.querySelector(".a13n-chat-earlier button"), "The first burst lost its earlier-message cursor");
  check(!document.querySelector("nav") && backLink().textContent.trim() === "Messages",
    "Detail page navigation changed");
  const viewport = document.querySelector(".a13n-chat-viewport");
  const header = document.querySelector(".a13n-chat-header");
  check(viewport.scrollTop > 0 && Math.abs(viewport.scrollHeight - viewport.clientHeight - viewport.scrollTop) <= 1,
    "The first transcript page did not follow to the bottom");
  check(window.scrollY === 0 && document.querySelector("#main-content").scrollTop === 0,
    "Opening the transcript scrolled the outer page");
  const headerBounds = header.getBoundingClientRect();
  const backBounds = backLink().getBoundingClientRect();
  check(headerBounds.top === 0 && headerBounds.bottom < window.innerHeight &&
    backBounds.top >= headerBounds.top && backBounds.bottom <= headerBounds.bottom,
    "The header or Back link left the viewport");
  check(backBounds.top === loadingBackTop, "The Back link moved after loading");

  const anchor = messages()[2];
  viewport.scrollTop += anchor.getBoundingClientRect().top - viewport.getBoundingClientRect().top + 12;
  const beforeTop = anchor.getBoundingClientRect().top;
  loadEarlier();
  await waitFor(() => includes("A-earlier"), "prepended messages");
  check(Math.abs(anchor.getBoundingClientRect().top - beforeTop) <= 2, "Prepending moved the visible message");
  check(window.scrollY === 0 && backLink().getBoundingClientRect().top === loadingBackTop,
    "Prepending moved the outer page or header");

  loadEarlier();
  await waitFor(() => pendingA, "outstanding account A request");
  account = "B";
  await waitFor(() => includes("B-current"), "account B transcript");
  check(pendingA.signal.aborted && !includes("A-current") && !includes("A-earlier"), "Rebinding retained the A transcript");
  pendingA.resolve({ conversation: pendingA.conversation, messages: [message("A-delayed-response")], next_before: null });
  await pause(100);
  check(!includes("A-delayed-response") && catchup === 0, "Rebinding mixed account histories");

  loadEarlier();
  await waitFor(() => pendingB, "outstanding same-account request");
  burst = true;
  await waitFor(() => includes("B-burst-top"), "same-account burst reset");
  check(pendingB.signal.aborted, "The burst reset left the prior request active");
  check(catchup === 5 && messages().length === 6 && !includes("B-current"), "The reset retained disconnected history");
  pendingB.resolve({
    conversation: pendingB.conversation, messages: [message("B-stale-page")], next_before: "b-stale-cursor",
  });
  await pause(100);
  check(!includes("B-stale-page") && messages().length === 6, "The delayed page entered the new history");
  loadEarlier();
  await waitFor(() => includes("B-valid-next"), "the new generation's earlier cursor");
  check(messages().length === 7 && !includes("B-stale-page"), "The delayed response overwrote the new cursor");

  backLink().click();
  await waitFor(() => names().includes("New binding row"), "the Messages back link");
  document.body.dataset.smoke = "passed";
}

smoke().catch(error => {
  document.body.dataset.smoke = "failed";
  document.body.dataset.reason = String(error);
});

