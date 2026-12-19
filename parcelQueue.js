/*
 * One label request at a time per parcel.
 *
 * A consignor with three pairs in one order presses Request Label for all
 * three at once, and the requests arrive together. Each saw the others still
 * without a label, so each bought one for the whole box and marked the others
 * as "told on Discord": two labels, no Discord message at all, and Shopify
 * kept the number of the label nobody uses (UNION #1073 and #1074,
 * 18-12-2026). Waiting in line, the second finds the label already there.
 *
 * In memory, so it holds for one running instance - which is what we run.
 */
const text = (value) => String((Array.isArray(value) ? value[0] : value) ?? "").trim();

/* What decides that two pairs share a box: the same grouping as
   parcelSiblingOrders. Empty when there is nothing to share. */
export function parcelKey(fields = {}) {
  const order = text(fields["Shopify Order Number"]);
  const seller = text(fields["Linked Seller ID"]);

  if (!order || !seller) return "";

  return [order, seller, text(fields["Client"]), text(fields["Marketplace"]).toLowerCase()].join("|");
}

export function createParcelQueue() {
  const tails = new Map();

  return async function run(key, work) {
    if (!key) return work();

    const before = tails.get(key) || Promise.resolve();
    const mine = before.then(work);
    // Whoever is next waits for this one to end, also when it fails.
    const tail = mine.then(() => {}, () => {});

    tails.set(key, tail);

    try {
      return await mine;
    } finally {
      if (tails.get(key) === tail) tails.delete(key);
    }
  };
}
