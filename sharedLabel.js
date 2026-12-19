/*
 * One label a store supplies, for more than one pair.
 *
 * A store is asked per order. With two pairs at the same consignor it often
 * sends one label for both, and uploading that twice gave him a message for
 * one pair first and for two pairs later. The upload page now offers the
 * other open requests (labelCanAlsoCover), and the consignor gets one message.
 */
const text = (value) => String((Array.isArray(value) ? value[0] : value) ?? "").trim();
const here = (f) => text(f["Inbound Status"]) === "Received";

/* Still waiting for a label of this store, at the same consignor. */
export function labelCanAlsoCover(order, rows) {
  const own = order.fields || {};
  const seller = text(own["Linked Seller ID"]);
  const client = text(own["Client"]);

  if (!seller || !client || text(own["Marketplace"])) return [];

  const number = text(own["Shopify Order Number"]);

  return rows
    .filter(({ id, fields: f = {} }) =>
      id !== order.id &&
      text(f["Linked Seller ID"]) === seller &&
      text(f["Client"]) === client &&
      !text(f["Marketplace"]) &&
      text(f["Fulfillment Status"]) === "Requested Label" &&
      !text(f["Tracking Number"]) &&
      !(Array.isArray(f["Shipping Label"]) && f["Shipping Label"].length) &&
      here(f) === here(own)
    )
    .sort((a, b) =>
      (text(b.fields["Shopify Order Number"]) === number) - (text(a.fields["Shopify Order Number"]) === number)
    );
}

/*
 * Whether two orders on one tracking number go to the same consignor.
 *
 * A marketplace makes one label per order whoever holds the pairs, so two
 * consignors can end up on one number (Shade 9794, 16-12-2026). Each is told
 * about his own pairs only: he cannot pack somebody else's.
 */
export function sameConsignor(a = {}, b = {}) {
  const same = (field) => text(a[field]) && text(a[field]) === text(b[field]);

  if (same("Linked Seller ID") || same("Claimed Channel ID")) return true;

  return ["Linked Seller ID", "Claimed Channel ID"].every((field) => !text(a[field]) && !text(b[field]));
}
