import test from "node:test";
import assert from "node:assert/strict";
import { createParcelQueue, parcelKey } from "../parcelQueue.js";

const wait = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

test("pairs of one box share a key, another seller or shop does not", () => {
  const a = { "Shopify Order Number": "1074", "Linked Seller ID": ["recS"], Client: ["recU"] };

  assert.equal(parcelKey(a), parcelKey({ ...a }));
  assert.notEqual(parcelKey(a), parcelKey({ ...a, "Linked Seller ID": ["recX"] }));
  assert.notEqual(parcelKey(a), parcelKey({ ...a, Client: ["recX"] }));
  assert.equal(parcelKey({ "Shopify Order Number": "1074" }), "");
});

test("three requests at once make one label", async () => {
  const run = createParcelQueue();
  const rows = { a: null, b: null, c: null };
  let bought = 0;

  const request = (id) => run("box", async () => {
    if (rows[id]) return;
    await wait(5);
    const label = `L${++bought}`;
    for (const key of Object.keys(rows)) rows[key] ||= label;
  });

  await Promise.all([request("a"), request("b"), request("c")]);
  assert.equal(bought, 1);
  assert.deepEqual(rows, { a: "L1", b: "L1", c: "L1" });
});

test("a failed request does not block the next, other boxes do not wait", async () => {
  const run = createParcelQueue();
  const failed = run("box", async () => { throw new Error("no label"); });
  const next = run("box", async () => "ok");

  await assert.rejects(failed, /no label/);
  assert.equal(await next, "ok");

  let release;
  const slow = run("one", () => new Promise((resolve) => { release = resolve; }));
  assert.equal(await run("two", async () => "free"), "free");
  release();
  await slow;
});
