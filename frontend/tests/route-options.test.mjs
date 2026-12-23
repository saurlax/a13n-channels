import assert from "node:assert/strict";
import { test } from "node:test";

import { identityOptions, sourceCoversAccount } from "../src/route-options.ts";

test("same-name options keep stable distinct labels when selected or reordered", () => {
  const first = { id: "usr_first", name: "Alex", kind: "user", can_delegate: true };
  const second = { id: "usr_second", name: "Alex", kind: "user", can_delegate: false };
  const text = { serviceAccount: "Service account", identityUnavailable: "Unavailable" };
  const options = identityOptions([first, second], first.id, text);
  assert.deepEqual(options, [
    { value: first.id, label: "usr_first · Alex", disabled: false },
    { value: second.id, label: "usr_second · Alex · Unavailable", disabled: true },
  ]);
  assert.deepEqual(identityOptions([second, first], second.id, text), [...options].reverse());
});

test("a matching account or a non-GitHub wildcard is required for sender mappings", () => {
  const qq = { id: "qq-b", platform: "qq" };
  const github = { id: "gh", platform: "github_app" };
  assert.equal(sourceCoversAccount(new Set(["qq-a"]), qq), false);
  assert.equal(sourceCoversAccount(new Set(["qq-b"]), qq), true);
  assert.equal(sourceCoversAccount(new Set(["*"]), qq), true);
  assert.equal(sourceCoversAccount(new Set(["*"]), github), false);
  assert.equal(sourceCoversAccount(new Set(["*", "gh"]), github), true);
});
