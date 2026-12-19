import test from "node:test";
import assert from "node:assert/strict";
import { labelCanAlsoCover, sameConsignor } from "../sharedLabel.js";

const row = (id, extra = {}) => ({
  id,
  fields: {
    "Linked Seller ID": ["recS"],
    Client: ["recC"],
    "Shopify Order Number": "1",
    "Fulfillment Status": "Requested Label",
    ...extra
  }
});
const ids = (order, rows) => labelCanAlsoCover(order, rows).map((r) => r.id);

test("offers the consignor's other open requests, same order first", () => {
  assert.deepEqual(ids(row("a"), [row("a"), row("b", { "Shopify Order Number": "2" }), row("c")]), ["c", "b"]);
});

test("offers nothing that is another store's, consignor's, labelled, not asked for or elsewhere", () => {
  const no = [
    { Client: ["recX"] },
    { "Linked Seller ID": ["recX"] },
    { "Tracking Number": "T" },
    { "Shipping Label": [{}] },
    { "Fulfillment Status": "Allocated" },
    { Marketplace: "bol" },
    { "Inbound Status": "Received" }
  ];
  for (const extra of no) assert.deepEqual(ids(row("a"), [row("b", extra)]), [], JSON.stringify(extra));
  assert.deepEqual(ids(row("a", { "Linked Seller ID": [] }), [row("b", { "Linked Seller ID": [] })]), []);
});

test("a consignor only sees his own pairs on a shared number", () => {
  assert.equal(sameConsignor({ "Linked Seller ID": ["x"] }, { "Linked Seller ID": ["x"] }), true);
  assert.equal(sameConsignor({ "Linked Seller ID": ["x"] }, { "Linked Seller ID": ["y"] }), false);
  assert.equal(sameConsignor({ "Linked Seller ID": ["x"] }, {}), false);
  assert.equal(sameConsignor({ "Claimed Channel ID": "1" }, { "Claimed Channel ID": "1" }), true);
  assert.equal(sameConsignor({}, {}), true);
});
