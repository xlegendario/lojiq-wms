/*
 * Expected pairs: what Receive Parcels shows when a shoe box is scanned.
 *
 * A pair from a warehouse seller often arrives with nothing on the outside
 * that names the order - a carton from SE-00455 holds dozens of them. The
 * barcode on the shoe box says what the pair is, and these rules say which
 * open orders it can be for. No network here, so the rules can be tested.
 */

function text(value) {
  if (Array.isArray(value)) return text(value[0]);
  return value === undefined || value === null ? "" : String(value).trim();
}

/*
 * UPC-A, EAN-13 and EAN-8 with a correct check digit. Deliberately not 14
 * digits: that is what a DPD tracking number looks like on this same field.
 */
export function isProductBarcode(value) {
  const digits = text(value).replace(/\s+/g, "");
  if (!/^(\d{8}|\d{12}|\d{13})$/.test(digits)) return false;

  const body = digits.slice(0, -1).split("").reverse();
  const sum = body.reduce((total, digit, index) => total + Number(digit) * (index % 2 === 0 ? 3 : 1), 0);

  return (10 - (sum % 10)) % 10 === Number(digits.slice(-1));
}

// "dd1391 100", "DD1391-100" and "DD1391100" are one shoe.
export function skuKey(value) {
  return text(value).toUpperCase().replace(/[^A-Z0-9]/g, "");
}

// "42,5", "EU 42.5" and "42.50" are one size, and so are "42 2/3" and "42⅔".
export function sizeKey(value) {
  return text(value)
    .toUpperCase()
    .replace(/⅓/g, " 1/3")
    .replace(/⅔/g, " 2/3")
    .replace(/½/g, ".5")
    .replace(/,/g, ".")
    .replace(/\bEU\b/g, "")
    .replace(/(\.\d*?)0+(?=\s|$)/g, "$1")
    .replace(/\.(?=\s|$)/g, "")
    .replace(/\s+/g, " ")
    .trim();
}

export const REQUESTABLE_STATUSES = ["Allocated", "Awaiting Label", "Label Error"];

/*
 * Whether a label can be asked for, and if not, why. A pair that already has
 * one stays in the list: "nothing expected" would send somebody looking for
 * an order that is simply a step further.
 */
export function labelState(order) {
  if (text(order.tracking_number) || order.has_label) return { requestable: false, state: "Label is already there" };
  if (REQUESTABLE_STATUSES.includes(order.status)) return { requestable: true, state: "" };
  if (order.status === "Requested Label") return { requestable: false, state: "Label already requested" };
  if (order.status === "Ready to Ship") return { requestable: false, state: "Ready to Ship" };
  return { requestable: false, state: `Not allocated yet (${order.status || "no status"})` };
}

function byUrgency(a, b) {
  return (
    Number(b.requestable) - Number(a.requestable) ||
    text(a.order_date).localeCompare(text(b.order_date)) ||
    text(a.order_id).localeCompare(text(b.order_id))
  );
}

/*
 * The open orders a scanned pair can be for: the same size first, then the
 * other sizes of that SKU, because a size that was converted wrong is the
 * usual reason for no exact match. Oldest order first.
 *
 * `products` is a list: one barcode can stand for more than one SKU.
 */
export function matchExpectedPairs(orders, products) {
  const wanted = (products || [])
    .map((product) => ({ sku: skuKey(product.sku), size: sizeKey(product.size) }))
    .filter((product) => product.sku);

  const exact = [];
  const sameSku = [];

  for (const order of orders) {
    const sku = skuKey(order.sku);
    const matches = wanted.filter((product) => product.sku === sku);

    if (!matches.length) continue;
    if (matches.some((product) => product.size && product.size === sizeKey(order.size))) exact.push(order);
    else sameSku.push(order);
  }

  return { exact: exact.sort(byUrgency), same_sku: sameSku.sort(byUrgency) };
}

export function sortExpectedPairs(orders) {
  return [...orders].sort(byUrgency);
}

/*
 * An open return as a row in the same list. `receivable` is one click: the
 * pair is OK and stays with us. One that still waits for a decision
 * (to_decide) is settled on the Returns page, with its questions.
 */
export function returnPairRow(row) {
  if (!["expected", "received", "to_decide"].includes(row?.status)) return null;

  return {
    return_id: row.id,
    return_number: row.return_number,
    order_id: text(row.order_id),
    order_date: text(row.created_at),
    shopify_order_number: text(row.shopify_order_number),
    channel: text(row.store_name),
    product_name: text(row.product_name),
    sku: text(row.sku),
    size: text(row.size),
    image_url: text(row.image_url),
    seller_id: text(row.seller_id),
    partner: row.unit_type === "Partner Consignment",
    receivable: row.status !== "to_decide",
    requestable: false
  };
}
