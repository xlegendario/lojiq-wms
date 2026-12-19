import { parcelKey } from "./parcelQueue.js";

/*
 * The box a late pair can still go into.
 *
 * UNION #1074 (19-12-2026): three pairs had their label when Mikail accepted
 * the fourth, and it got a label of its own. Same order, same consignor, same
 * box - as long as nobody has printed that label and nothing has moved.
 *
 * `rows` are the orders with the same order number, `isOpen(unitId)` says
 * whether that pair is still with the consignor with its label unopened.
 * Returns the row whose label to share, or null.
 */
const text = (value) => String((Array.isArray(value) ? value[0] : value) ?? "").trim();
const LABELLED = new Set(["Requested Label", "Ready to Ship"]);

export async function findOpenParcel({ orderId, orderFields, rows, isOpen }) {
  const key = parcelKey(orderFields);

  if (!key) return null;

  const boxes = new Map();

  for (const row of rows) {
    const f = row.fields || {};
    const tracking = text(f["Tracking Number"]);

    if (row.id === orderId || !tracking || parcelKey(f) !== key) continue;

    boxes.set(tracking, [...(boxes.get(tracking) || []), row]);
  }

  for (const box of boxes.values()) {
    const still = box.every(({ fields: f }) =>
      LABELLED.has(text(f["Fulfillment Status"])) &&
      ["", "Pending"].includes(text(f["Shipping Status"])) &&
      !text(f["Inbound Status"]) &&
      !text(f["Label Error Message"]) &&
      text(f["Linked Inventory Unit"])
    );

    const lead = box.find(({ fields: f }) => text(f["Shipping Label URL (Permanent)"]));

    if (!still || !lead) continue;

    const open = await Promise.all(box.map(({ fields: f }) => isOpen(text(f["Linked Inventory Unit"]))));

    if (open.every(Boolean)) return lead;
  }

  return null;
}
