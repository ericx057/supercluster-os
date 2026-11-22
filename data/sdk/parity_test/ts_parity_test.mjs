import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import path from "node:path";

import {
  fromError,
  ResultTooLarge,
  RateLimited,
  Quarantined,
} from "../ts/result.ts";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const fixture = JSON.parse(
  readFileSync(path.join(__dirname, "errorcodes.json"), "utf8")
);

const wrapperClasses = {
  ResultTooLarge,
  RateLimited,
  Quarantined,
};

for (const entry of fixture) {
  const { code, label, typed } = entry;

  test(`parity: ${label} (code=${code})`, () => {
    const result = fromError({ code, message: "parity_probe" });

    if (typed === null) {
      assert.strictEqual(
        result,
        null,
        `code ${code} (${label}): expected null, got ${result?.constructor?.name ?? result}`
      );
    } else {
      assert.ok(
        result !== null,
        `code ${code} (${label}): expected ${typed} instance, got null`
      );
      const expectedCls = wrapperClasses[typed];
      assert.ok(
        result instanceof expectedCls,
        `code ${code} (${label}): expected instanceof ${typed}, got ${result?.constructor?.name}`
      );
      assert.strictEqual(
        result.constructor.name,
        typed,
        `code ${code} (${label}): class name mismatch: ${result.constructor.name} !== ${typed}`
      );
    }
  });
}
