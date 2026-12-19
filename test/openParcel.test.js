import test from "node:test";
import assert from "node:assert/strict";
import { findOpenParcel } from "../openParcel.js";

const base = { "Shopify Order Number": "1074", "Linked Seller ID": ["recS"], Client: ["recU"] };
const boxed = (id, extra = {}) => ({
  id,
  fields: {
    ...base,
    "Tracking Number": "T1",
    "Fulfillment Status": "Ready to Ship",
    "Shipping Status": "Pending",
    "Shipping Label URL (Permanent)": "https://x/l.pdf",
    "Linked Inventory Unit": [`unit-${id}`],
    ...extra
  }
});
const find = (rows, isOpen = async () => true) => findOpenParcel({ orderId: "late", orderFields: base, rows, isOpen });

test("a late pair joins the open box", async () => {
  assert.equal((await find([boxed("a"), boxed("b")])).id, "a");
});

test("not when the label is printed, moving, held or someone else's", async () => {
  assert.equal(await find([boxed("a"), boxed("b")], async (unit) => unit !== "unit-b"), null);
  assert.equal(await find([boxed("a"), boxed("b", { "Shipping Status": "Shipped" })]), null);
  assert.equal(await find([boxed("a", { "Fulfillment Status": "Cancelled" })]), null);
  assert.equal(await find([boxed("a", { "Inbound Status": "Received" })]), null);
  assert.equal(await find([boxed("a", { "Label Error Message": "held" })]), null);
  assert.equal(await find([boxed("a", { "Linked Seller ID": ["recX"] })]), null);
  assert.equal(await find([boxed("a", { Client: ["recX"] })]), null);
  assert.equal(await find([boxed("late")]), null);
  assert.equal(await find([]), null);
});

test("a printed box is passed over for one that is still open", async () => {
  const rows = [boxed("a"), boxed("b", { "Tracking Number": "T2" })];
  assert.equal((await find(rows, async (unit) => unit !== "unit-a")).id, "b");
});
