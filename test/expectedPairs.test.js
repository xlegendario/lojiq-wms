import test from "node:test";
import assert from "node:assert/strict";
import { isProductBarcode, labelState, matchExpectedPairs, returnPairRow, sizeKey, skuKey } from "../src/expectedPairs.js";

const order = (over) => {
  const base = { order_id: "ORD-1", order_date: "2026-12-01", sku: "DD1391-100", size: "42", status: "Allocated", tracking_number: "", has_label: false, ...over };
  return { ...base, ...labelState(base) };
};

test("a product barcode has a valid check digit and is never a DPD tracking", () => {
  assert.equal(isProductBarcode("191448430938"), true);
  assert.equal(isProductBarcode("0191448430938"), true);
  assert.equal(isProductBarcode("191448430939"), false);
  assert.equal(isProductBarcode("05162999756713"), false);
  assert.equal(isProductBarcode("1Z3C79D86823021437"), false);
});

test("SKU and size compare whatever the writing", () => {
  assert.equal(skuKey("dd1391 100"), skuKey("DD1391-100"));
  assert.equal(sizeKey("EU 42,5"), sizeKey("42.50"));
  assert.equal(sizeKey("42⅔"), "42 2/3");
  assert.equal(sizeKey("40"), "40");
  assert.notEqual(sizeKey("42"), sizeKey("42 2/3"));
});

test("same size first, other sizes apart, oldest order on top", () => {
  const { exact, same_sku } = matchExpectedPairs(
    [
      order({ order_id: "NEW", order_date: "2026-12-10" }),
      order({ order_id: "OLD" }),
      order({ order_id: "SIZE", size: "43" }),
      order({ order_id: "OTHER", sku: "JR1094" })
    ],
    [{ sku: "DD1391-100", size: "42" }]
  );
  assert.deepEqual(exact.map((o) => o.order_id), ["OLD", "NEW"]);
  assert.deepEqual(same_sku.map((o) => o.order_id), ["SIZE"]);
});

test("a pair that still needs its label comes before one that has it", () => {
  const { exact } = matchExpectedPairs(
    [order({ order_id: "HAS", status: "Requested Label" }), order({ order_id: "NEEDS", order_date: "2026-12-12" })],
    [{ sku: "DD1391-100", size: "42" }]
  );
  assert.deepEqual(exact.map((o) => o.order_id), ["NEEDS", "HAS"]);
});

test("a barcode with two SKUs finds the orders of both", () => {
  const { exact } = matchExpectedPairs(
    [order({ order_id: "A" }), order({ order_id: "B", sku: "JR1094" })],
    [{ sku: "DD1391-100", size: "42" }, { sku: "JR1094", size: "42" }]
  );
  assert.equal(exact.length, 2);
});

test("a label is never asked for twice", () => {
  assert.equal(labelState({ status: "Allocated", tracking_number: "1Z", has_label: false }).requestable, false);
  assert.equal(labelState({ status: "Allocated", tracking_number: "", has_label: true }).requestable, false);
  assert.equal(labelState({ status: "Requested Label" }).requestable, false);
  assert.equal(labelState({ status: "Label Error" }).requestable, true);
});

test("a cancelled order's pair is found by its open return", () => {
  const open = { id: "r1", return_number: 167, status: "expected", order_id: "ORD-035690", sku: "IR2175-400", size: "44", unit_type: "Custom" };
  const row = returnPairRow(open);
  assert.equal(row.receivable, true);
  assert.equal(matchExpectedPairs([row], [{ sku: "IR2175-400", size: "EU 44" }]).exact[0].return_number, 167);
  assert.equal(returnPairRow({ ...open, status: "to_decide" }).receivable, false);
  assert.equal(returnPairRow({ ...open, status: "done" }), null);
});
