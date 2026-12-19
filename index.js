import dotenv from "dotenv";
import express from "express";
import path from "path";
import { fileURLToPath } from "url";
import Airtable from "airtable";
import { S3Client, PutObjectCommand } from "@aws-sdk/client-s3";
import { PDFDocument } from "pdf-lib";
import returnsRouter from "./src/routes/returns.js";
import { putSenderOnUpsLabel, renderPages, senderLines } from "./src/labelSender.js";
import { createInboundBatchLabels, sellerReturnAddress, warehouseReturnAddress } from "./src/inboundBatch.js";
import { labelState, matchExpectedPairs, returnPairRow, sortExpectedPairs } from "./src/expectedPairs.js";
import { createParcelQueue, parcelKey } from "./parcelQueue.js";
import { findOpenParcel } from "./openParcel.js";
import { labelCanAlsoCover, sameConsignor } from "./sharedLabel.js";

dotenv.config();

const app = express();
const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

app.use(express.static(path.join(__dirname, "public")));
app.use(express.json({ limit: "10mb" }));

const {
  PORT = 3000,
  AIRTABLE_TOKEN,
  AIRTABLE_BASE_ID,
  AIRTABLE_STOCK_LEVELS_TABLE = "Stock Levels",
  AIRTABLE_INCOMING_STOCK_TABLE = "Incoming Stock",
  AIRTABLE_SELLERS_TABLE = "Sellers Database",
  AIRTABLE_MERCHANTS_TABLE = "Merchants",
  AIRTABLE_INVENTORY_UNITS_TABLE = "Inventory Units",
  AIRTABLE_RETURNS_TABLE = "Incoming Returns",
  AIRTABLE_FORWARDING_SERVICE_LOG_TABLE = "Forwarding Service Log",
  AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE = "Unfulfilled Orders Log",
  BUYERS_AIRTABLE_BASE_ID,
  AIRTABLE_BUYERS_TABLE = "Buyers Database", // Main Airtable
  BUYERS_AIRTABLE_TABLE = "Buyer Database",  // External Airtable
  BUYERS_AIRTABLE_TOKEN,
  AIRTABLE_OUTBOUND_SHIPPING_CODES_TABLE = "Outbound Shipping Codes",
  AIRTABLE_LABEL_REQUEST_ROUTING_TABLE = "Label Request Routing",
  SENDCLOUD_PUBLIC_KEY,
  SENDCLOUD_SECRET_KEY,
  SENDCLOUD_PARCELS_URL = "https://panel.sendcloud.sc/api/v2/parcels",
  SENDCLOUD_SHIPPING_METHODS_URL = "https://panel.sendcloud.sc/api/v2/shipping_methods",
  SENDCLOUD_SERVICE_POINTS_URL = "https://servicepoints.sendcloud.sc/api/v2/service-points",
  /*
    The sender a marketplace label is made out to.

    Always our Dutch address, whatever country the consignor ships from:
    that is what the courier routing exists for, because DPD only accepts
    these parcels abroad against a Dutch sender while UPS takes them from
    anywhere. Its own id rather than the account default, so the name on a
    bol parcel can read UNION Amsterdam without renaming every store label
    and every return at the same time.
  */
  SENDCLOUD_MARKETPLACE_SENDER_ADDRESS_ID = "",
  /*
    What a boxed pair actually weighs, declared rather than guessed.

    It picks the method as well as paying for it: most UPS tariffs are one
    method per half kilo, so a parcel declared at half a kilo is quoted in
    the wrong band and re-weighed by the courier at their own price.
  */
  SENDCLOUD_MARKETPLACE_WEIGHT_KG = "1.5",
  /*
    The number a marketplace label carries when the shopper gave none.

    bol hands over no phone number at all, and UPS refuses to announce a
    parcel without one: the first bol pair shipped from outside the
    Netherlands came back "Announcement failed" for exactly that. Ours, so a
    courier who needs to call reaches someone who can act on it.
  */
  SENDCLOUD_MARKETPLACE_FALLBACK_PHONE = "+31634349800",
  /*
    Where a pair goes when it comes to us first.

    A consignor outside DPD's reach cannot post a Woovin parcel himself, so
    he sends it here and we send it on. That label is ours to ours: Kickz
    Caviar on both ends, the same address Woovin already prints as our
    sender account, and UPS because it takes a Dutch label from anywhere.
  */
  WAREHOUSE_NAME = "Kickz Caviar",
  WAREHOUSE_ADDRESS = "Havenstraat",
  WAREHOUSE_HOUSE_NUMBER = "74D",
  WAREHOUSE_POSTCODE = "1271AG",
  WAREHOUSE_CITY = "Huizen",
  WAREHOUSE_COUNTRY = "NL",
  WAREHOUSE_PHONE = "+31687070075",
  WAREHOUSE_EMAIL = "",
  R2_ACCOUNT_ID,
  R2_ACCESS_KEY_ID,
  R2_SECRET_ACCESS_KEY,
  R2_BUCKET,
  R2_PUBLIC_BASE_URL,
  APP_PUBLIC_BASE_URL,
  DISCORD_BOT_BASE_URL,
  KICKZ_PORTAL_BASE_URL = "https://kickz-caviar-portal.onrender.com"
} = process.env;

if (!AIRTABLE_TOKEN) {
  throw new Error("Missing AIRTABLE_TOKEN environment variable");
}

if (!AIRTABLE_BASE_ID) {
  throw new Error("Missing AIRTABLE_BASE_ID environment variable");
}

const airtable = new Airtable({ apiKey: AIRTABLE_TOKEN }).base(AIRTABLE_BASE_ID);

if (!BUYERS_AIRTABLE_BASE_ID) {
  throw new Error("Missing BUYERS_AIRTABLE_BASE_ID environment variable");
}

const buyersBase = new Airtable({
  apiKey: BUYERS_AIRTABLE_TOKEN || AIRTABLE_TOKEN
}).base(BUYERS_AIRTABLE_BASE_ID);

const r2 = new S3Client({
  region: "auto",
  endpoint: `https://${R2_ACCOUNT_ID}.r2.cloudflarestorage.com`,
  credentials: {
    accessKeyId: R2_ACCESS_KEY_ID,
    secretAccessKey: R2_SECRET_ACCESS_KEY
  }
});

function asText(value) {
  if (value === null || value === undefined) return "";
  return String(value).trim();
}

const sellerCodeCache = new Map();

async function getSellerCodeFromRecordId(sellerRecordId) {
  if (!sellerRecordId) return "";

  if (sellerCodeCache.has(sellerRecordId)) {
    return sellerCodeCache.get(sellerRecordId);
  }

  const record = await airtable(AIRTABLE_SELLERS_TABLE).find(sellerRecordId);
  const sellerCode = asText(record.fields["Seller ID"]);

  sellerCodeCache.set(sellerRecordId, sellerCode);

  return sellerCode;
}

/*
 * The other way round: a seller's record from his code.
 *
 * Only our own seller is looked up this way, so the answer is cached for the
 * life of the process - the record does not move. An empty answer means the
 * code is not in Sellers Database, and the caller decides what that means
 * rather than getting an exception from here.
 */
const sellerRecordIdCache = new Map();

async function sellerRecordIdForCode(sellerCode) {
  const code = asText(sellerCode).toUpperCase();

  if (!code) return "";

  if (sellerRecordIdCache.has(code)) {
    return sellerRecordIdCache.get(code);
  }

  const [record] = await airtable(AIRTABLE_SELLERS_TABLE)
    .select({
      filterByFormula: `UPPER(TRIM({Seller ID} & '')) = '${escapeFormulaValue(code)}'`,
      fields: ["Seller ID"],
      maxRecords: 1
    })
    .firstPage()
    .catch((error) => {
      console.error(`Seller ${code} could not be looked up:`, error.message);
      return [];
    });

  const recordId = record?.id || "";

  if (recordId) sellerRecordIdCache.set(code, recordId);

  return recordId;
}

function escapeFormulaValue(value) {
  return asText(value).replace(/'/g, "\\'");
}

function buildBasicAuthHeader(publicKey, secretKey) {
  const token = Buffer.from(`${publicKey}:${secretKey}`).toString("base64");
  return `Basic ${token}`;
}

function sanitizeFileName(name) {
  return String(name || "").replace(/[^a-zA-Z0-9._-]/g, "_");
}

function first(value) {
  if (Array.isArray(value)) return value[0] ?? null;
  return value ?? null;
}

function splitStreetAndHouseNumber(addressLine1, addressLine2 = "") {
  const line1 = asText(addressLine1);
  const line2 = asText(addressLine2);

  if (!line1) {
    return {
      street: "",
      houseNumber: "",
      usedAddress2AsHouseNumber: false
    };
  }

  // 1. If address2 is only a house number, trust it first
  // Examples:
  // address1 = "Zuiderkeerkring"
  // address2 = "248"
  if (/^\d+[a-zA-Z0-9\-\/]*$/.test(line2)) {
    return {
      street: line1,
      houseNumber: line2,
      usedAddress2AsHouseNumber: true
    };
  }

  /*
   * 1b. A Belgian box number: "Heidestraat 94 BUS4", "Kerkstraat 12 bus 3",
   *     "Rue Royale 5 bte 2".
   *
   *     Flats in Belgium share the house number and are told apart by the
   *     bus, so the bus is part of where the parcel goes but not of the
   *     number. It goes on the second address line, where the courier
   *     prints it. ORD-030744 (bol, 02-11-2026) could not get a label at all,
   *     and "Kerkstraat 12 bus 3" was worse: rule 2 read it as number 3.
   *     So this runs first.
   */
  let match = line1.match(/^(.*\S)\s+(\d+[a-zA-Z]?)\s*,?\s*(bus|bte|boîte|boite|box)\s*\.?\s*([a-zA-Z0-9]+)$/i);
  if (match) {
    return {
      street: asText(match[1]),
      houseNumber: asText(match[2]),
      addition: `${match[3].toLowerCase()} ${asText(match[4])}`,
      usedAddress2AsHouseNumber: false
    };
  }

  /*
   * 1c. A floor written apart from the number: "Utrechtsestraat 70 -1",
   *     "Kerkstraat 12 - 2", "Prinsengracht 300- H".
   *
   *     Amsterdam writes the floor after a dash, and rule 2 only reads it
   *     when it is glued on ("70-1"). With a space before the dash nothing
   *     matched and ORD-032175 (bol, 11-11-2026) got no label; with spaces
   *     on both sides rule 2 read the floor as the house number. So this
   *     runs first, and glues it back on.
   */
  match = line1.match(/^(.*\S)\s+(\d+[a-zA-Z]?)\s*-\s*([a-zA-Z0-9]{1,4})$/);
  if (match && /\s-|-\s/.test(line1.slice(match[1].length))) {
    return {
      street: asText(match[1]),
      houseNumber: `${asText(match[2])}-${asText(match[3])}`,
      usedAddress2AsHouseNumber: false
    };
  }

  // 2. Standard format: "Kalverstraat 12", "Dorpsweg 15A", "Street 84-1"
  match = line1.match(/^(.*\S)\s+(\d+[a-zA-Z0-9\-\/]*)$/);
  if (match) {
    return {
      street: asText(match[1]),
      houseNumber: asText(match[2]),
      usedAddress2AsHouseNumber: false
    };
  }

  /*
   * 3. The number and its addition written apart: "Voorsterweg 34 A",
   *    "P.A. de Genestetstraat 9 B".
   *
   *    A Dutch huisnummertoevoeging is written with a space as often as
   *    without one, and rule 2 cannot see it: that one wants the last word to
   *    begin with a digit, and here the last word is the letter. Both of the
   *    addresses above came back as "no detectable house number" on
   *    12-10-2026 and left a consignor unable to get any label at all.
   *
   *    Deliberately narrow. A street name can end in a word after a number -
   *    "Rue du 8 Mai" - and reading that word as an addition would put a
   *    parcel on the wrong doorstep. So only what an addition really looks
   *    like: a single letter, or one of the few words used for it. Anything
   *    else still falls through to rule 4 and is reported rather than
   *    guessed at.
   */
  match = line1.match(/^(.*\S)\s+(\d+)\s+([a-z]|bis|ter|hs|bs)$/i);
  if (match) {
    return {
      street: asText(match[1]),
      houseNumber: `${asText(match[2])}${asText(match[3])}`,
      usedAddress2AsHouseNumber: false
    };
  }

  // 4. Reverse format: "12 Kalverstraat", "15A Dorpsweg"
  match = line1.match(/^(\d+[a-zA-Z0-9\-\/]*)\s+(.*\S)$/);
  if (match) {
    return {
      street: asText(match[2]),
      houseNumber: asText(match[1]),
      usedAddress2AsHouseNumber: false
    };
  }

  // 5. Nothing reliable found
  return {
    street: line1,
    houseNumber: "",
    usedAddress2AsHouseNumber: false
  };
}

async function fetchBuffer(url, headers = {}) {
  const res = await fetch(url, { headers });

  if (!res.ok) {
    const text = await res.text().catch(() => "");
    throw new Error(`Failed to fetch buffer from ${url}: ${res.status} ${text}`);
  }

  return Buffer.from(await res.arrayBuffer());
}

async function uploadPdfToR2({ key, pdfBuffer }) {
  await r2.send(
    new PutObjectCommand({
      Bucket: R2_BUCKET,
      Key: key,
      Body: pdfBuffer,
      ContentType: "application/pdf"
    })
  );

  return `${R2_PUBLIC_BASE_URL}/${key}`;
}

async function getShopifyOrder({ shopDomain, accessToken, orderId }) {
  const url = `https://${shopDomain}/admin/api/2024-01/orders/${orderId}.json`;

  const res = await fetch(url, {
    headers: {
      "X-Shopify-Access-Token": accessToken,
      "Content-Type": "application/json"
    }
  });

  if (!res.ok) {
    const text = await res.text().catch(() => "");
    throw new Error(`Shopify order fetch failed: ${res.status} ${text}`);
  }

  const data = await res.json();
  return data.order;
}

/*
 * The store's Shopify order marked as sent, with our tracking on it.
 *
 * A store on our contract gets its label from us, so nothing else ever
 * learns the tracking number: Shopify kept the order open, and the shopper
 * never had the mail with the link in it. One fulfillment per fulfillment
 * order, holding every pair that travels in this box, and Shopify mails the
 * shopper itself.
 *
 * Only lines that are still open are touched. A line the store already
 * fulfilled, or one that was cancelled, is left as it is - and the label
 * stands either way: a parcel on its way matters more than the mail about it.
 */
async function fulfillShopifyOrderWithTracking({
  shopDomain,
  accessToken,
  shopifyOrderId,
  variantIds,
  trackingNumber,
  trackingUrl,
  carrier
}) {
  const base = `https://${shopDomain}/admin/api/2024-01`;
  const headers = {
    "X-Shopify-Access-Token": accessToken,
    "Content-Type": "application/json"
  };

  const res = await fetch(`${base}/orders/${shopifyOrderId}/fulfillment_orders.json`, { headers });

  if (!res.ok) {
    const text = await res.text().catch(() => "");
    throw new Error(`Shopify fulfillment orders failed: ${res.status} ${text}`);
  }

  const fulfillmentOrders = (await res.json())?.fulfillment_orders || [];

  // One pair per variant id in the box; two of the same size are two entries.
  const wanted = variantIds.map((id) => asText(id)).filter(Boolean);
  const byFulfillmentOrder = new Map();
  const missing = [];

  for (const variantId of wanted) {
    let placed = false;

    for (const fo of fulfillmentOrders) {
      if (!["open", "in_progress"].includes(asText(fo.status))) continue;
      if (!(fo.supported_actions || []).includes("create_fulfillment")) continue;

      const line = (fo.line_items || []).find((item) => {
        const taken = byFulfillmentOrder.get(fo.id)?.get(item.id) || 0;
        return asText(item.variant_id) === variantId && Number(item.fulfillable_quantity) > taken;
      });

      if (!line) continue;

      const lines = byFulfillmentOrder.get(fo.id) || new Map();
      lines.set(line.id, (lines.get(line.id) || 0) + 1);
      byFulfillmentOrder.set(fo.id, lines);
      placed = true;
      break;
    }

    if (!placed) missing.push(variantId);
  }

  const fulfilled = [];

  for (const [fulfillmentOrderId, lines] of byFulfillmentOrder) {
    const body = {
      fulfillment: {
        notify_customer: true,
        tracking_info: {
          number: trackingNumber,
          company: carrier,
          ...(trackingUrl ? { url: trackingUrl } : {})
        },
        line_items_by_fulfillment_order: [
          {
            fulfillment_order_id: fulfillmentOrderId,
            fulfillment_order_line_items: [...lines].map(([id, quantity]) => ({ id, quantity }))
          }
        ]
      }
    };

    const created = await fetch(`${base}/fulfillments.json`, {
      method: "POST",
      headers,
      body: JSON.stringify(body)
    });

    if (!created.ok) {
      const text = await created.text().catch(() => "");
      throw new Error(`Shopify fulfillment failed: ${created.status} ${text}`);
    }

    fulfilled.push(fulfillmentOrderId);
  }

  return { fulfilled, missing };
}

/*
 * A new label on an order Shopify already counts as sent: the shopper's link
 * has to follow the parcel. Finds the fulfillment by the old number and puts
 * the new one on it; Shopify mails the shopper the change. Null when no
 * fulfillment carries the old number, so the caller can create one instead.
 */
async function updateShopifyFulfillmentTracking({
  shopDomain,
  accessToken,
  shopifyOrderId,
  oldTrackingNumber,
  trackingNumber,
  trackingUrl,
  carrier
}) {
  const base = `https://${shopDomain}/admin/api/2024-01`;
  const headers = {
    "X-Shopify-Access-Token": accessToken,
    "Content-Type": "application/json"
  };

  const res = await fetch(`${base}/orders/${shopifyOrderId}/fulfillments.json`, { headers });

  if (!res.ok) {
    throw new Error(`Shopify fulfillments failed: ${res.status} ${await res.text().catch(() => "")}`);
  }

  const fulfillment = ((await res.json())?.fulfillments || []).find(
    (row) =>
      asText(row.status) !== "cancelled" &&
      [row.tracking_number, ...(row.tracking_numbers || [])].some((n) => asText(n) === oldTrackingNumber)
  );

  if (!fulfillment) return null;

  const updated = await fetch(`${base}/fulfillments/${fulfillment.id}/update_tracking.json`, {
    method: "POST",
    headers,
    body: JSON.stringify({
      fulfillment: {
        notify_customer: true,
        tracking_info: {
          number: trackingNumber,
          company: carrier,
          ...(trackingUrl ? { url: trackingUrl } : {})
        }
      }
    })
  });

  if (!updated.ok) {
    throw new Error(`Shopify tracking update failed: ${updated.status} ${await updated.text().catch(() => "")}`);
  }

  return { updated: fulfillment.id };
}

function extractCustomerAddress(shopifyOrder) {
  const addr = shopifyOrder?.shipping_address;

  if (!addr) {
    throw new Error("Shopify order missing shipping address");
  }

  const { street, houseNumber, addition } = splitStreetAndHouseNumber(
    addr.address1 || "",
    addr.address2 || ""
  );

  return {
    name: `${addr.first_name || ""} ${addr.last_name || ""}`.trim(),
    company: addr.company || "",
    address1: street,
    houseNumber,
    address2: [addr.address2, addition].filter(Boolean).join(" "),
    city: addr.city || "",
    postalCode: addr.zip || "",
    country: addr.country_code || "",
    email: shopifyOrder?.email || "",
    // The shipping address is often without one while the checkout still
    // has it elsewhere; the carrier would rather reach the shopper than us.
    phone:
      addr.phone ||
      shopifyOrder?.phone ||
      shopifyOrder?.billing_address?.phone ||
      shopifyOrder?.customer?.phone ||
      ""
  };
}

async function getOutboundShippingOptionCode(countryCode) {
  const safeCountryCode = escapeFormulaValue(countryCode);

  const records = await airtable(AIRTABLE_OUTBOUND_SHIPPING_CODES_TABLE)
    .select({
      fields: ["Country Code", "Shipping Option Code"],
      filterByFormula: `TRIM({Country Code} & '') = '${safeCountryCode}'`,
      maxRecords: 1
    })
    .firstPage();

  if (!records.length) {
    throw new Error(`No outbound shipping option configured for country ${countryCode}`);
  }

  const shippingOptionCode = asText(records[0].fields["Shipping Option Code"]);

  if (!shippingOptionCode) {
    throw new Error(`Shipping Option Code missing for country ${countryCode}`);
  }

  return shippingOptionCode;
}

/*
 * The shopper's address, read off our own order instead of out of Shopify.
 *
 * A marketplace order has no Shopify order behind it to look anything up
 * in, so bol's address travels on the record from the moment the sale is
 * read. The street and the house number arrive as one line there, which is
 * the one thing that has to be taken apart again: Sendcloud refuses a
 * parcel without a house number of its own.
 */
function customerAddressFromOrderFields(orderFields) {
  const line = asText(orderFields["Customer Address"]);

  const { street, houseNumber, addition } = splitStreetAndHouseNumber(line, "");

  return {
    name: asText(orderFields["Customer Name"]),
    company: "",
    address1: street || line,
    houseNumber,
    address2: addition || "",
    city: asText(orderFields["Customer City"]),
    postalCode: asText(orderFields["Customer Zipcode"]),
    country: asText(orderFields["Customer Country"]).toUpperCase(),
    email: asText(orderFields["Customer Email"]),
    // Only a store warehouse has one (APLUG); otherwise our own number.
    phone: asText(orderFields["Customer Phone"])
  };
}

/*
 * Which courier carries this one, decided by where the consignor sits.
 *
 * Label Request Routing already answers this for a human, in a sentence.
 * The same row answers it for us: a country that reads UPS/DPD can do both
 * against our Dutch sender, and where it may, it always does. Everywhere
 * else only UPS reaches, which is why those rows say so and why UPS is the
 * fallback when a country has no row at all.
 */
async function pickMarketplaceCarrier(sellerCountryCode) {
  const { preferredCourier } = await getPreferredCourierForCountryCode(
    sellerCountryCode
  );

  return /dpd/i.test(asText(preferredCourier)) ? "DPD" : "UPS";
}

/*
 * Courier and Sendcloud method for a parcel from this country to that one.
 *
 * DPD where it can collect, UPS everywhere else, and UPS again when DPD
 * turns out not to reach the shopper: a pair that ships a few euros dearer
 * beats a pair that does not ship.
 */
async function pickCarrierAndMethod({ orderId, fromCountry, toCountry, weightKg, senderAddressId }) {
  let carrier = await pickMarketplaceCarrier(fromCountry);

  const lookup = () =>
    findSendcloudShippingMethod({ carrier, toCountry, senderAddressId, weightKg });

  let method = await lookup().catch((error) => {
    if (carrier === "UPS") throw error;

    console.warn(`${orderId}: no DPD to ${toCountry}, falling back to UPS`);

    carrier = "UPS";

    return null;
  });

  if (!method) method = await lookup();

  console.log(
    `${orderId}: from ${fromCountry || "?"} -> ${carrier} "${method.name}" (#${method.id}) to ${toCountry}`
  );

  return { carrier, method };
}

/*
 * A store order where the shopper chose a pick-up point instead of the door.
 *
 * The store sells it as its own shipping rate ("UPS Access Point" at UNION),
 * so the rate's title on the order is what says so. Everything else about
 * the order looks like home delivery: the shipping address is still the
 * shopper's own, which is exactly what Sendcloud wants next to the point.
 */
const UPS_ACCESS_POINT_METHOD = "UPS Standard to Access Point";
const PICKUP_RATE = /access\s*point|service\s*point|pick-?\s*up\s*point|afhaalpunt/i;

function wantsServicePoint(shopifyOrder) {
  return (shopifyOrder?.shipping_lines || []).some((line) =>
    PICKUP_RATE.test(`${asText(line.title)} ${asText(line.code)}`)
  );
}

/*
 * The point the shopper picked, if the store's checkout wrote it down.
 *
 * Sendcloud's picker on the thank-you page keeps the choice on the order,
 * as a note attribute or a metafield - which of the two, and under which
 * key, is not documented anywhere we could find. So both are read, only
 * keys that say "service point" count, and whatever number comes out is
 * checked against Sendcloud before it is trusted: a stray number from some
 * other app must not send a parcel to a shop in the wrong town.
 */
function servicePointIdFromValue(value) {
  const text = asText(typeof value === "string" ? value : JSON.stringify(value ?? ""));

  if (/^\d+$/.test(text)) return text;

  try {
    const parsed = JSON.parse(text);
    const id = parsed?.id ?? parsed?.service_point_id ?? parsed?.servicePointId ?? parsed?.service_point?.id;

    if (/^\d+$/.test(asText(id))) return asText(id);
  } catch (_) {
    // not JSON - fall through to the loose read
  }

  const loose = /"?(?:service_?point_?)?id"?\s*[:=]\s*"?(\d+)/i.exec(text);

  return loose ? loose[1] : null;
}

async function readChosenServicePointId({ shopDomain, accessToken, shopifyOrder }) {
  const isPointKey = (key) => /service.?point|servicepoint/i.test(asText(key));

  for (const attribute of shopifyOrder?.note_attributes || []) {
    if (!isPointKey(attribute?.name)) continue;

    const id = servicePointIdFromValue(attribute.value);

    if (id) return { id, source: `note attribute "${attribute.name}"` };
  }

  const res = await fetch(
    `https://${shopDomain}/admin/api/2024-01/orders/${shopifyOrder.id}/metafields.json`,
    { headers: { "X-Shopify-Access-Token": accessToken } }
  ).catch(() => null);

  const body = res && res.ok ? await res.json().catch(() => ({})) : {};

  for (const metafield of body?.metafields || []) {
    if (!isPointKey(`${metafield.namespace}.${metafield.key}`)) continue;

    const id = servicePointIdFromValue(metafield.value);

    if (id) return { id, source: `metafield ${metafield.namespace}.${metafield.key}` };
  }

  return null;
}

async function sendcloudServicePoints(path, params = null) {
  const query = params ? `?${new URLSearchParams(params)}` : "";

  const res = await fetch(`${SENDCLOUD_SERVICE_POINTS_URL}${path}${query}`, {
    headers: {
      Authorization: buildBasicAuthHeader(SENDCLOUD_PUBLIC_KEY, SENDCLOUD_SECRET_KEY)
    }
  });

  const body = await res.json().catch(() => null);

  if (!res.ok) {
    throw new Error(`Sendcloud service points ${path || "search"} failed: ${res.status} ${JSON.stringify(body)}`);
  }

  return body;
}

/*
 * Which point the parcel goes to, or null for the door.
 *
 * The shopper's own pick first. When the order does not carry one we can
 * read - the picker skipped, or written somewhere we do not look - the UPS
 * point nearest to their address: they asked not to have it at the door,
 * and the nearest point is what any courier would offer them. Only when
 * Sendcloud knows no point at all does it go home, and the response says so.
 */
async function resolveServicePoint({ orderId, shopDomain, accessToken, shopifyOrder, customerAddress }) {
  if (!wantsServicePoint(shopifyOrder)) return null;

  const chosen = await readChosenServicePointId({ shopDomain, accessToken, shopifyOrder }).catch((error) => {
    console.warn(`${orderId}: could not read the chosen pick-up point:`, error.message);
    return null;
  });

  if (chosen) {
    const point = await sendcloudServicePoints(`/${chosen.id}`).catch((error) => {
      console.warn(`${orderId}: pick-up point ${chosen.id} from ${chosen.source} not found:`, error.message);
      return null;
    });

    if (point && /ups/i.test(asText(point.carrier))) {
      return { point, how: `chosen by the shopper (${chosen.source})` };
    }

    if (point) {
      console.warn(`${orderId}: pick-up point ${chosen.id} is ${point.carrier}, not UPS - looking for the nearest UPS one`);
    }
  }

  const nearby = await sendcloudServicePoints("", {
    country: customerAddress.country,
    carrier: "ups",
    postal_code: customerAddress.postalCode,
    house_number: customerAddress.houseNumber,
    address: `${customerAddress.address1} ${customerAddress.houseNumber}`.trim(),
    city: customerAddress.city,
    radius: "5000"
  }).catch((error) => {
    console.warn(`${orderId}: no pick-up point search:`, error.message);
    return [];
  });

  const nearest = (Array.isArray(nearby) ? nearby : [])
    .filter((point) => /ups/i.test(asText(point.carrier)))
    .sort((a, b) => Number(a.distance ?? Infinity) - Number(b.distance ?? Infinity))[0];

  if (nearest) {
    return { point: nearest, how: "nearest UPS point to the shopper - no chosen point on the order" };
  }

  return { point: null, how: "pick-up point asked for, but Sendcloud found none - shipped to the door" };
}

/*
 * Courier, method and pick-up point for a store order.
 *
 * A pick-up point is a UPS Access Point whatever the consignor's country:
 * only UPS delivers to one, and UPS collects everywhere we have consignors.
 * Should the access point service not be on offer to that country, the
 * parcel goes to the door like any other rather than not at all.
 */
async function pickStoreShipping({ orderId, fromCountry, customerAddress, weightKg, shopDomain, accessToken, shopifyOrder }) {
  const servicePoint = await resolveServicePoint({
    orderId,
    shopDomain,
    accessToken,
    shopifyOrder,
    customerAddress
  });

  if (servicePoint?.point) {
    const method = await findSendcloudShippingMethod({
      carrier: "UPS",
      service: UPS_ACCESS_POINT_METHOD,
      toCountry: customerAddress.country,
      weightKg
    }).catch((error) => {
      console.warn(`${orderId}: no "${UPS_ACCESS_POINT_METHOD}" - shipping to the door:`, error.message);
      return null;
    });

    if (method) {
      const point = servicePoint.point;

      console.log(
        `${orderId}: from ${fromCountry || "?"} -> UPS "${method.name}" (#${method.id}) to point ${point.id} ` +
          `${asText(point.name)}, ${asText(point.city)} - ${servicePoint.how}`
      );

      return { carrier: "UPS", method, servicePoint };
    }

    servicePoint.how = `pick-up point found, but no "${UPS_ACCESS_POINT_METHOD}" to ${customerAddress.country} - shipped to the door`;
  }

  if (servicePoint) console.warn(`${orderId}: ${servicePoint.how}`);

  const { carrier, method } = await pickCarrierAndMethod({
    orderId,
    fromCountry,
    toCountry: customerAddress.country,
    weightKg
  });

  return { carrier, method, servicePoint: servicePoint ? { ...servicePoint, point: null } : null };
}

function describeServicePoint(servicePoint) {
  if (!servicePoint) return null;

  const point = servicePoint.point;

  return {
    how: servicePoint.how,
    point: point
      ? {
          id: point.id,
          name: asText(point.name),
          address: `${asText(point.street)} ${asText(point.house_number)}, ${asText(point.postal_code)} ${asText(point.city)}`.trim()
        }
      : null
  };
}

/*
 * Which Sendcloud method each courier means, by name.
 *
 * One service per courier, and deliberately not the cheapest one on offer:
 * what Sendcloud quotes is not what we pay, because both couriers bill on
 * our own contract the moment their method is picked. So the cheapest-looking
 * option is a number with no bearing on the invoice, and choosing on it would
 * quietly move parcels onto a service nobody agreed to - a pick-up point the
 * shopper never chose, or a drop-off the consignor cannot reach.
 */
const MARKETPLACE_METHOD_BY_CARRIER = {
  DPD: "DPD Home",
  UPS: "UPS Standard"
};

/*
 * Sendcloud's own id for that service to that country.
 *
 * Asked rather than kept in a table. The Outbound Shipping Codes table holds
 * one id for three countries and knows nothing about couriers, so it cannot
 * express "DPD where DPD reaches" - and a table of ids is wrong the day
 * Sendcloud renumbers a contract, silently, on the next label.
 *
 * Matched on the name, because the list is full of near misses: "UPS Standard
 * 1-2kg", "UPS Standard - Signature" and "UPS Standard to Access Point" all
 * read as UPS Standard to anything looser than this.
 *
 * FIXED - that match was on the exact string, and it counted "UPS® Standard"
 * among the near misses. It is not one: ® is a trademark sign, not a service.
 * A new UPS contract (352122, made in October 2026 when the old one was
 * replaced) carries the plain service under that name and no other, so
 * nothing matched and every UPS label was refused while the same label could
 * be made by hand. The sign is now noise; a suffix still is not.
 */
const SERVICE_NAME = (name) => asText(name).replace(/[®™©]/g, "").replace(/\s+/g, " ").trim();
async function findSendcloudShippingMethod({
  carrier,
  toCountry,
  senderAddressId,
  weightKg = Number(SENDCLOUD_MARKETPLACE_WEIGHT_KG),
  // A named service other than the courier's plain one, e.g. delivery to
  // a UPS Access Point. Matched exactly like the plain one.
  service = null
}) {
  const wantedName = service || MARKETPLACE_METHOD_BY_CARRIER[carrier];

  if (!wantedName) throw new Error(`No Sendcloud method configured for ${carrier}`);

  const params = new URLSearchParams({ to_country: asText(toCountry) });

  if (senderAddressId) params.set("sender_address", String(senderAddressId));

  const res = await fetch(`${SENDCLOUD_SHIPPING_METHODS_URL}?${params}`, {
    headers: {
      Authorization: buildBasicAuthHeader(SENDCLOUD_PUBLIC_KEY, SENDCLOUD_SECRET_KEY)
    }
  });

  const body = await res.json().catch(() => ({}));

  if (!res.ok) {
    throw new Error(
      `Sendcloud shipping methods failed: ${res.status} ${JSON.stringify(body)}`
    );
  }

  const methods = Array.isArray(body?.shipping_methods) ? body.shipping_methods : [];

  const wanted = asText(toCountry).toUpperCase();

  const onLane = (method) =>
    asText(method.carrier).toLowerCase() === carrier.toLowerCase() &&
    (method.countries || []).some(
      (country) => asText(country.iso_2).toUpperCase() === wanted
    );

  /*
    The plain name on our own contract, a weight band on Sendcloud's.

    Our contract offers "UPS Standard" for any weight. With it switched off
    (blocked by UPS in September 2026) the same service comes from Sendcloud
    as "UPS Standard 1-2kg", "UPS Standard 2-3kg" and so on, so the plain
    name finds nothing. The band that holds the declared weight is the same
    service at Sendcloud's price - lower bound included, upper excluded, the
    way their bands are cut.
  */
  const bandOf = (method) => {
    const name = SERVICE_NAME(method.name);
    const prefix = `${wantedName} `;

    if (!name.startsWith(prefix)) return null;

    const found = /^(\d+(?:\.\d+)?)-(\d+(?:\.\d+)?)kg$/.exec(name.slice(prefix.length));

    return found ? { from: Number(found[1]), to: Number(found[2]) } : null;
  };

  const match =
    methods.find((method) => SERVICE_NAME(method.name) === wantedName && onLane(method)) ||
    methods.find((method) => {
      const band = bandOf(method);

      return band && onLane(method) && weightKg >= band.from && weightKg < band.to;
    });

  if (!match) {
    // Names only change with the contract behind them, so say what IS on
    // offer for this carrier: that is the whole answer to "what now".
    const offered = methods
      .filter((method) => asText(method.carrier).toLowerCase() === carrier.toLowerCase())
      .filter((method) => (method.countries || []).some((country) => asText(country.iso_2).toUpperCase() === wanted))
      .map((method) => `${method.name} (#${method.id})`);

    throw new Error(
      `Sendcloud does not offer "${wantedName}" to ${toCountry}` +
        (senderAddressId ? ` from sender address ${senderAddressId}` : "") +
        `. ${carrier} methods on offer: ${offered.length ? offered.join(", ") : "none"}`
    );
  }

  /*
    A parcel outside the band would be refused at creation, and DPD Home
    stops well before UPS Standard does.
  */
  if (
    Number.isFinite(weightKg) &&
    (weightKg < Number(match.min_weight) || weightKg > Number(match.max_weight))
  ) {
    throw new Error(
      `"${wantedName}" carries ${match.min_weight}kg to ${match.max_weight}kg, ` +
        `and this parcel is declared at ${weightKg}kg`
    );
  }

  // raw: what Sendcloud says about it, which is where the contract behind a
  // method lives. Carried along for the dry run only.
  return { id: match.id, name: asText(match.name), raw: match };
}

function buildSendcloudOrderNumber(orderId, storeName, shopifyOrderNumber) {
  const cleanOrderId = asText(orderId)
    .replace(/\s+/g, "")
    .replace(/[^a-zA-Z0-9-_]/g, "");

  const cleanStore = asText(storeName)
    .replace(/\s+/g, "")
    .replace(/[^a-zA-Z0-9-_]/g, "");

  const cleanShopifyOrderNumber = asText(shopifyOrderNumber)
    .replace(/^#/, "") // verwijdert eventuele '#'
    .replace(/\s+/g, "")
    .replace(/[^a-zA-Z0-9-_]/g, "");

  return [
    cleanOrderId,
    cleanStore,
    cleanShopifyOrderNumber
  ].filter(Boolean).join("-");
}

async function createSendcloudLabel({
  customerAddress,
  shippingOptionCode,
  orderId,
  storeName,
  shopifyOrderNumber,
  senderAddressId = "",
  weightKg = null,
  fallbackPhone = "",
  contractId = null,
  // Only used to find the carrier's direct contract when Sendcloud says the
  // method needs it - see directContractFor below.
  carrier = "",
  // { length, width, height } in cm, all three or none: Sendcloud and the
  // carrier work out the volumetric weight from them.
  dimensionsCm = null,
  // Sendcloud's id of the pick-up point the parcel goes to instead of the
  // door. Only with a method that delivers to one.
  servicePointId = null
}) {
  const payload = {
    parcel: {
      // Both left out for a store order, which keeps the account default
      // sender and the weight this function has always sent.
      sender_address: senderAddressId ? Number(senderAddressId) : undefined,
      name: customerAddress.name,
      company_name: customerAddress.company || undefined,
      address: customerAddress.address1,
      house_number: customerAddress.houseNumber,
      address_2: customerAddress.address2 || undefined,
      city: customerAddress.city,
      postal_code: customerAddress.postalCode,
      country: customerAddress.country,
      email: customerAddress.email || undefined,
      telephone: customerAddress.phone || fallbackPhone || undefined,
      shipment: {
        id: Number(shippingOptionCode)
      },
      request_label: true,
      apply_shipping_rules: false,
      // Only when asked for: which carrier contract pays, e.g. Sendcloud's
      // own rates instead of ours while our UPS contract is blocked.
      ...(contractId ? { contract: Number(contractId) } : {}),
      ...(servicePointId ? { to_service_point: Number(servicePointId) } : {}),
      weight: weightKg ? String(weightKg) : "0.5",
      ...(dimensionsCm ? { length: String(dimensionsCm.length), width: String(dimensionsCm.width), height: String(dimensionsCm.height) } : {}),
      order_number: buildSendcloudOrderNumber(
        orderId,
        storeName,
        shopifyOrderNumber
      )
    }
  };

  // verbose-carrier: when the carrier refuses the announcement, Sendcloud
  // answers 400 with the carrier's own reason instead of a parcel that only
  // says "Announcement failed" (a partner label to Germany, 14-10-2026).
  const postParcel = async () => {
    const res = await fetch(`${SENDCLOUD_PARCELS_URL}?errors=verbose-carrier`, {
      method: "POST",
      headers: {
        Authorization: buildBasicAuthHeader(SENDCLOUD_PUBLIC_KEY, SENDCLOUD_SECRET_KEY),
        "Content-Type": "application/json"
      },
      body: JSON.stringify(payload)
    });

    return { res, body: await res.json().catch(() => ({})) };
  };

  let { res, body } = await postParcel();

  /*
    FIXED - every UPS label refused from 07-12-2026: "This method can only be
    used when direct contract is selected."

    Our own UPS contract (UPS x LOJIQ, direct) works again after its block in
    September, and with it Sendcloud offers the plain "UPS Standard" again -
    the name findSendcloudShippingMethod looks for first. The contract picked
    for the parcel was still one of Sendcloud's own (subbroker) ones, and a
    direct method cannot go on those. The method decides: when Sendcloud says
    it needs the direct contract, the parcel goes on the carrier's active
    direct contract instead. Asked once, so a refusal for any other reason is
    still the one that is shown.
  */
  if (
    !res.ok &&
    payload.parcel.contract &&
    /direct contract is selected/i.test(JSON.stringify(body))
  ) {
    const direct = await directContractFor(carrier);

    if (direct && Number(direct) !== Number(payload.parcel.contract)) {
      console.warn(
        `${orderId}: method ${shippingOptionCode} needs a direct contract; ` +
          `contract ${payload.parcel.contract} -> ${direct}.`
      );
      payload.parcel.contract = Number(direct);
      ({ res, body } = await postParcel());
    }
  }

  if (!res.ok) {
    const said = JSON.stringify(body);

    /*
     * Sendcloud's own words, plus the one thing they leave out.
     *
     * "No subbroker contract found. Please contact customer support." reads
     * like the account has no contract at all. It has eight. What it does
     * not have is one for the BRAND behind the sender address on this
     * label: contracts hang off a brand, and this account carries two
     * companies. Two days went into finding that out from a sentence that
     * pointed at support.
     */
    if (/subbroker|contract/i.test(said)) {
      throw new Error(
        `Sendcloud create parcel failed: ${res.status} ${said}` +
          ` - sender address ${senderAddressId || "account default"}.` +
          " A Sendcloud contract hangs off the brand of that sender address," +
          " so this is about which company the label goes out as, not about the carrier."
      );
    }

    throw new Error(`Sendcloud create parcel failed: ${res.status} ${said}`);
  }

  const parcel = body?.parcel || {};

  const rawLabelUrl =
    asText(parcel?.label?.normal_printer) ||
    asText(parcel?.label?.label_printer) ||
    asText(parcel?.label_url) ||
    "";

  const labelUrl = rawLabelUrl
    .split(",")
    .map((part) => asText(part))
    .filter(Boolean)[0] || "";

  const trackingNumber =
    asText(parcel?.tracking_number) ||
    asText(parcel?.tracking_no) ||
    "";

  if (!labelUrl) {
    const state = asText(parcel?.status?.message);
    if (state) throw new Error(`Sendcloud parcel ${parcel?.id}: ${state} (${asText(parcel?.carrier?.code)}, ${asText(parcel?.shipment?.name)}). The reason is on the parcel in the Sendcloud panel.`);
    throw new Error(`Sendcloud response missing label URL: ${JSON.stringify(body)}`);
  }

  if (!trackingNumber) {
    throw new Error(`Sendcloud response missing tracking number: ${JSON.stringify(body)}`);
  }

  return {
    labelUrl,
    trackingNumber,
    trackingUrl: asText(parcel?.tracking_url)
  };
}

async function updateInventoryUnitsToForwardPending(recordIds) {
  const uniqueIds = [...new Set((recordIds || []).filter(Boolean))];

  for (let i = 0; i < uniqueIds.length; i += 10) {
    const batch = uniqueIds.slice(i, i + 10);

    await airtable(AIRTABLE_INVENTORY_UNITS_TABLE).update(
      batch.map((id) => ({
        id,
        fields: {
          "Availability Status": "Forward Pending"
        }
      }))
    );
  }
}

async function updateInventoryUnitsToReserved(recordIds) {
  const uniqueIds = [...new Set((recordIds || []).filter(Boolean))];

  for (let i = 0; i < uniqueIds.length; i += 10) {
    const batch = uniqueIds.slice(i, i + 10);

    await airtable(AIRTABLE_INVENTORY_UNITS_TABLE).update(
      batch.map((id) => ({
        id,
        fields: {
          "Availability Status": "Reserved",
          "Selling Method": "Kickz Caviar"
        }
      }))
    );
  }
}

/*
 * Tracking numbers as typed: one per row, or several in one field separated
 * by commas, spaces or new lines. Duplicates dropped, order kept.
 */
function trackingList(value) {
  const raw = Array.isArray(value) ? value.join(",") : asText(value);

  // One per line or separated by commas - never by spaces: a UPS number is
  // often typed with them ("1Z FV6 483 68 2567 1031") and must stay one
  // number. The spaces inside it are dropped.
  return [
    ...new Set(
      raw
        .split(/[,;\r\n]+/)
        .map((part) => part.replace(/\s+/g, ""))
        .filter(Boolean)
    )
  ];
}

/*
 * Label PDFs sent along with an outbound, stored in R2.
 *
 * Arrive as data URLs from the page. Anything that is not a PDF is refused
 * rather than stored, because a label that will not print is found out at
 * the moment the parcel has to go.
 */
/*
 * A label that arrives as a photo or screenshot, as a one-page PDF.
 *
 * Carriers and partners send JPEG and PNG labels as often as PDFs, and
 * everything after this - R2, Pack & Ship, printing - expects a PDF. The page
 * is the image's own size, so nothing is scaled.
 */
async function imageLabelToPdf(dataUrl) {
  const match = asText(dataUrl).match(/^data:image\/(jpeg|jpg|png);base64,(.+)$/i);
  if (!match) return null;

  const bytes = Buffer.from(match[2], "base64");
  const pdf = await PDFDocument.create();
  const image = /png/i.test(match[1]) ? await pdf.embedPng(bytes) : await pdf.embedJpg(bytes);
  const page = pdf.addPage([image.width, image.height]);

  page.drawImage(image, { x: 0, y: 0, width: image.width, height: image.height });

  return Buffer.from(await pdf.save());
}

async function storeLabelFiles(files, folder) {
  const stored = [];

  for (const [index, file] of (Array.isArray(files) ? files : []).entries()) {
    let buffer = null;

    try {
      buffer = (await imageLabelToPdf(file?.data_url)) || pdfBufferFromDataUrl(asText(file?.data_url));
    } catch {
      buffer = null;
    }

    if (!buffer || buffer.length < 100 || buffer.subarray(0, 5).toString("latin1") !== "%PDF-") {
      throw Object.assign(new Error(`Label ${index + 1} is not a PDF, JPEG or PNG file`), { statusCode: 400 });
    }

    // A converted image keeps its name with .pdf on the end.
    const name = sanitizeFileName(
      (asText(file?.filename) || `label-${index + 1}.pdf`).replace(/\.(jpe?g|png)$/i, ".pdf")
    );
    const key = `${folder}/${Date.now()}-${index + 1}-${name}`;
    const url = await uploadPdfToR2({ key, pdfBuffer: buffer });

    stored.push({
      url,
      filename: name,
      tracking: asText(file?.tracking) || null,
      uploaded_at: new Date().toISOString()
    });
  }

  return stored;
}

async function getAverageForwardingFeeForSellerIds(sellerIds) {
  const uniqueSellerIds = [...new Set((sellerIds || []).filter(Boolean))];
  if (!uniqueSellerIds.length) return 0;

  const sellerRecords = await Promise.all(
    uniqueSellerIds.map((id) => airtable(AIRTABLE_SELLERS_TABLE).find(id))
  );

  const fees = sellerRecords
    .map((record) => Number(record.fields["Forwarding Fee"]))
    .filter((value) => Number.isFinite(value));

  if (!fees.length) return 0;
  return fees.reduce((sum, value) => sum + value, 0) / fees.length;
}

async function updateInventoryUnitsToSold(recordIds) {
  const uniqueIds = [...new Set((recordIds || []).filter(Boolean))];

  for (let i = 0; i < uniqueIds.length; i += 10) {
    const batch = uniqueIds.slice(i, i + 10);

    await airtable(AIRTABLE_INVENTORY_UNITS_TABLE).update(
      batch.map((id) => ({
        id,
        fields: {
          "Availability Status": "Sold"
        }
      }))
    );
  }
}

async function findMainBuyerRecordByBuyerId(buyerIdValue) {
  const safeBuyerId = escapeFormulaValue(buyerIdValue);

  const records = await airtable(AIRTABLE_BUYERS_TABLE)
    .select({
      fields: ["Buyer ID"],
      filterByFormula: `TRIM({Buyer ID} & '') = '${safeBuyerId}'`,
      maxRecords: 1
    })
    .firstPage();

  return records[0] || null;
}

/*
 * Every way a scanned barcode can be stored.
 *
 * A UPC-A is an EAN-13 with a leading zero: 197600040076 and 0197600040076
 * are the same box, and a scanner hands back whichever length the symbol
 * encodes. Looking up only the scanned form found half the stock. Anything
 * that is not a plain barcode is matched exactly as scanned.
 */
function barcodeForms(value) {
  const code = asText(value).replace(/\s+/g, "");

  if (!/^\d{8,14}$/.test(code)) return code ? [code] : [];

  const forms = new Set([code]);
  const stripped = code.replace(/^0+/, "");

  if (code.length > 8 && stripped) {
    for (const length of [12, 13, 14]) {
      if (stripped.length <= length) forms.add(stripped.padStart(length, "0"));
    }
  }

  return [...forms];
}

function barcodeFormula(fieldNames, code) {
  const checks = [];

  for (const field of fieldNames) {
    for (const form of barcodeForms(code)) {
      checks.push(`TRIM({${field}} & '') = '${escapeFormulaValue(form)}'`);
    }
  }

  return checks.length ? `OR(${checks.join(", ")})` : "FALSE()";
}

/*
 * Stock Levels has the barcode in two fields: Product GTIN, and Product EAN
 * for the European boxes. Only the first was ever read, which is why most
 * EAN-13 scans found nothing.
 */
async function findStockLevelByGTIN(gtin) {
  const records = await airtable(AIRTABLE_STOCK_LEVELS_TABLE)
    .select({
      filterByFormula: `AND(
        ${barcodeFormula(["Product GTIN", "Product EAN"], gtin)},
        TRIM({SKU} & '') != '',
        TRIM({Size} & '') != ''
      )`,
      maxRecords: 1
    })
    .firstPage();

  return records[0] || null;
}

async function findIncomingStockByGTIN(gtin) {
  const records = await airtable(AIRTABLE_INCOMING_STOCK_TABLE)
    .select({
      filterByFormula: `AND(
        ${barcodeFormula(["Product GTIN"], gtin)},
        TRIM({SKU} & '') != '',
        TRIM({Size} & '') != ''
      )`,
      maxRecords: 1
    })
    .firstPage();

  return records[0] || null;
}

/*
 * The portal knows what the WMS does not: bol_barcodes, SKU Master and the
 * StockX catalog. Same secret as the Lojiq bot call below.
 */
/*
 * External Sales live in Supabase (blocks 2, 3 and 9 of the plan).
 *
 * A Selling outbound is made by the Lojiq portal - deal, pairs and parcels in
 * Supabase, units Reserved, the invoice made and mailed - and packed from
 * there. The Airtable External Sales Log is read-only history since
 * 23-09-2026: nothing here reads it or writes to it.
 */
const LOJIQ_PORTAL_BASE_URL = String(process.env.LOJIQ_PORTAL_BASE_URL || "https://lojiq-client-portal.onrender.com").replace(/\/$/, "");

// The Lojiq portal, with the secret the WMS already shares with the portals.
async function callLojiq(pathName, body, { timeoutMs = 60000 } = {}) {
  const secret = process.env.COUNTER_OFFERS_SECRET;
  if (!secret) throw new Error("COUNTER_OFFERS_SECRET is not set on the WMS");

  const response = await fetch(`${LOJIQ_PORTAL_BASE_URL}${pathName}`, {
    method: "POST",
    headers: { "Content-Type": "application/json", "x-kc-secret": secret },
    body: JSON.stringify(body),
    signal: AbortSignal.timeout(timeoutMs)
  });

  const data = await response.json().catch(() => ({}));
  return { ...data, httpStatus: response.status, ok: response.ok && data.ok !== false };
}

// One parcel per label, carrying its tracking number; a tracking number
// without a label is a parcel too.
function parcelsFrom(stored, trackingNumbers) {
  const parcels = stored.map((file) => ({
    tracking_number: trackingList(file.tracking)[0] || null,
    label_url: file.url,
    label_filename: file.filename
  }));
  const onLabels = new Set(parcels.map((parcel) => parcel.tracking_number).filter(Boolean));
  for (const tracking of trackingNumbers) {
    if (!onLabels.has(tracking)) parcels.push({ tracking_number: tracking, label_url: null, label_filename: null });
  }
  return parcels;
}

async function callPortal(pathName, body, { timeoutMs = 20000 } = {}) {
  const secret = process.env.COUNTER_OFFERS_SECRET;

  if (!secret) {
    throw new Error("COUNTER_OFFERS_SECRET is not set on the WMS");
  }

  const response = await fetch(`${KICKZ_PORTAL_BASE_URL.replace(/\/$/, "")}${pathName}`, {
    method: "POST",
    headers: { "Content-Type": "application/json", "x-kc-secret": secret },
    body: JSON.stringify(body),
    signal: AbortSignal.timeout(timeoutMs)
  });

  const data = await response.json().catch(() => ({}));

  // A refusal with reasons (a barcode lookup's `reason`, a partner-stock
  // call's `errors`) is an answer for the caller, not a failure.
  if (!response.ok && !data?.reason && !Array.isArray(data?.errors)) {
    throw new Error(`Portal ${pathName} failed: ${data.details || data.error || response.status}`);
  }

  return { ...data, httpStatus: response.status };
}

/*
 * Partner pairs a forward can take, merged into a Create Outbound lookup.
 *
 * A partner's pairs live in Supabase until they leave, so the Ready to
 * Forward units in Airtable are no longer the whole shelf. The pairs travel
 * through the page as "ps:<id>" next to real record ids, and only become
 * Inventory Units when the outbound is submitted. Units that were already in
 * Airtable before the switch still come along as they always did.
 */
const PARTNER_PAIR_PREFIX = "ps:";

async function partnerForwardableLookup({ sellerRecordId, barcode = "", sku = "", size = "" }) {
  const data = await callPortal(
    "/api/internal/partner-stock/forwardable",
    { seller_record_id: sellerRecordId, barcode, sku, size },
    { timeoutMs: 15000 }
  );

  if (!data?.ok) {
    throw new Error((data?.errors || []).join("; ") || "Partner stock lookup failed");
  }

  return data.is_partner ? data : null;
}

/*
 * Selling a partner pair (block 10, 23-09-2026).
 *
 * Partner stock sits on our shelf without an Inventory Unit, so it cannot be
 * found among the units; the portal knows it. What comes back is grouped by
 * what we owe the partner, because two pairs at the same price are the same
 * choice and a cheaper batch is not.
 */
async function partnerSellableGroups({ sku, size }) {
  if (!sku || !size) return [];

  try {
    const data = await callLojiq("/api/internal/external-sales/partner-stock", { sku, size }, { timeoutMs: 15000 });
    return data?.ok ? (data.groups || []) : [];
  } catch (error) {
    // The sale can still be made from our own stock; the partner pairs are
    // simply not offered this time.
    console.error("partner stock lookup failed:", error.message);
    return [];
  }
}

/*
 * What is available for a shoe, as the choices Dario makes: our own units by
 * what they cost us, then the partner's pairs. One group means no choice to
 * make and Create Outbound adds it straight away.
 */
function sellingGroups(records, partnerGroups) {
  const own = new Map();

  for (const record of records) {
    const price = Math.round((Number(record.fields["Purchase Price"]) || 0) * 100) / 100;
    if (!own.has(price)) own.set(price, { kind: "own", price, ids: [], seller_id: "" });
    own.get(price).ids.push(record.id);
  }

  const groups = [...own.values()]
    .sort((a, b) => a.price - b.price)
    .map((group) => ({ ...group, available: group.ids.length, label: `Own stock` }));

  for (const partner of partnerGroups) {
    groups.push({
      kind: "partner",
      price: Number(partner.price) || 0,
      seller_id: partner.seller_id || "",
      available: partner.available,
      ids: (partner.ids || []).map((id) => `${PARTNER_PAIR_PREFIX}${id}`),
      label: `Partner ${partner.seller_id || ""}`.trim()
    });
  }

  return groups;
}

function mergePartnerPairs({ partner, records, fallback }) {
  const pairs = partner?.pairs || [];

  if (!pairs.length) return null;

  const first = records[0]?.fields || {};
  const fee = Number(partner.forwarding_fee) || 0;
  const available = records.length + pairs.length;

  return {
    found: true,
    gtin: fallback.gtin || asText(first["Product GTIN"]) || asText(pairs[0].barcode),
    product_name: asText(first["Product Name"]) || asText(pairs[0].product_name),
    sku: asText(first["SKU"]) || pairs[0].sku,
    size: asText(first["Size"]) || pairs[0].size,
    available_quantity: available,
    unit_price: fee,
    total_available_price: fee * available,
    inventory_unit_ids: [
      ...records.map((record) => record.id),
      ...pairs.map((pair) => `${PARTNER_PAIR_PREFIX}${pair.id}`)
    ],
    seller_ids: [fallback.sellerId],
    unit_forwarding_fee: fee
  };
}

const MANUAL_STOCK_SELLER_CODES = [
  "SE-00309",
  "SE-00537",
  "SE-00781",
  "SE-00455",
  "SE-00281",
  "SE-00467",
  // Ships from the Italian warehouse, not from here: deliberately not in
  // the warehouse lists below, so the label request reads the seller's own
  // country (IT) and Label Request Routing asks for UPS.
  "SE-00469"
];

/*
 * Pack & Ship orders that someone else packs.
 *
 * SE-00469 ships from the Italian warehouse, which uses this same WMS. Their
 * orders belong in the list, but nobody in Huizen should pick one up, so the
 * name of whoever packs it goes after the label.
 */
const PACK_SHIP_PACKER_BY_SELLER = {
  "SE-00469": "Emanuele"
};

function parseTrackingNumbers(value) {
  return asText(value)
    .split(",")
    .map((entry) => entry.trim())
    .filter(Boolean);
}

// 👇 PASTE HERE
/*
 * Our own pair, said by the unit itself.
 *
 * The lists below answer "does this seller's stock live here?", which is a
 * property of the seller and gets a pair of a seller who also consigns
 * wrong. "Own Stock?" is set on the unit the moment the pair becomes ours -
 * bought outright, taken off a partner's shelf, or a consignor's pair that
 * came back from a buyer and that we keep - and it stays right whatever the
 * Seller ID on it says, because that field is the origin and nothing more.
 *
 * It is checked before the lists, and the lists stay as the fallback for
 * units made before the field existed.
 */
/*
 * Sellers whose every pair is on our shelf, whatever its Item ID.
 *
 * The OUT- rule below covers sellers we buy for; SE-00281 also consigns
 * through his own shelf, and those units are CS-. Dario (08-12-2026):
 * "SE-00281 gaat altijd via mij". ORD-037389 (CS-009626) was Ready to Ship
 * with its Woovin label and never showed in Pack & Ship.
 */
const ALWAYS_WAREHOUSE_SELLER_CODES = ["SE-00281"];

function isOwnStockUnit(inventoryRecord) {
  return inventoryRecord?.fields?.["Own Stock?"] === true;
}

function isWarehouseItemFast(inventoryRecord, sellerCodeById) {
  if (isOwnStockUnit(inventoryRecord)) {
    return true;
  }

  const unitSellerIds = Array.isArray(inventoryRecord.fields["Seller ID"])
    ? inventoryRecord.fields["Seller ID"]
    : [];

  if (unitSellerIds.some((id) => ALWAYS_WAREHOUSE_SELLER_CODES.includes(sellerCodeById?.get(id)))) {
    return true;
  }

  const itemId = asText(inventoryRecord.fields["Item ID"]).toUpperCase();

  if (
    itemId.startsWith("PCS-") ||
    itemId.startsWith("KC-") ||
    itemId.startsWith("RSC-")
  ) {
    return true;
  }

  if (itemId.startsWith("OUT-")) {
    const allowedSellerCodes = ["SE-00537", "SE-00309", "SE-00781", "SE-00455", "SE-00467", "SE-00469", "SE-00281"];

    const sellerRecordIds = Array.isArray(inventoryRecord.fields["Seller ID"])
      ? inventoryRecord.fields["Seller ID"]
      : [];

    for (const sellerRecordId of sellerRecordIds) {
      const sellerCode = sellerCodeById?.get(sellerRecordId);

      if (allowedSellerCodes.includes(sellerCode)) {
        return true;
      }
    }
  }

  return false;
}

/*
 * An order whose pair was sent to us first and has been scanned in.
 *
 * Who holds stock here is mostly a property of the seller, which is what the
 * lists above encode. But a consignor can also send one particular pair to
 * the warehouse - a Woovin order they cannot post themselves on DPD - and ship
 * the next one straight to the buyer. That is decided per order, so it is
 * read off the order: Receive Parcels sets Inbound Status to Received when
 * the inbound label is scanned, and from then on the pair is on our table
 * whoever's shelf it came from.
 */
function arrivedAtWarehouse(orderRecord) {
  return asText(orderRecord?.fields?.["Inbound Status"]) === "Received";
}

async function isWarehouseItem(inventoryRecord) {
  if (isOwnStockUnit(inventoryRecord)) {
    return true;
  }

  const itemId = asText(inventoryRecord?.fields["Item ID"]).toUpperCase();

  const sellerRecordIds = Array.isArray(inventoryRecord?.fields["Seller ID"])
    ? inventoryRecord.fields["Seller ID"]
    : [];

  for (const sellerRecordId of sellerRecordIds) {
    if (ALWAYS_WAREHOUSE_SELLER_CODES.includes(await getSellerCodeFromRecordId(sellerRecordId))) {
      return true;
    }
  }

  // Always allowed
  if (
    itemId.startsWith("PCS-") ||
    itemId.startsWith("KC-") ||
    itemId.startsWith("RSC-")
  ) {
    return true;
  }

  // Conditional OUT-
  if (itemId.startsWith("OUT-")) {
    const allowedSellerCodes = ["SE-00537", "SE-00309", "SE-00781", "SE-00455", "SE-00467", "SE-00469", "SE-00281"];

    for (const sellerRecordId of sellerRecordIds) {
      const sellerCode = await getSellerCodeFromRecordId(sellerRecordId);

      if (allowedSellerCodes.includes(sellerCode)) {
        return true;
      }
    }

    return false;
  }

  return false;
}

const MEMBER_WTBS_TABLE = "Member WTBs";

const MEMBER_WTB_READY_FILTER = `AND(
  {Fulfillment Status} = 'Ready to Ship',
  OR(
    {Shipping Status} = BLANK(),
    TRIM({Shipping Status} & '') = '',
    {Shipping Status} = 'Pending'
  )
)`;

// The pairs of one Member WTB that are on our shelf.
async function memberWtbWarehouseUnits(record) {
  const unitIds = Array.isArray(record.fields["Linked Inventory Unit"]) ? record.fields["Linked Inventory Unit"] : [];
  const units = await Promise.all(unitIds.map((id) => airtable(AIRTABLE_INVENTORY_UNITS_TABLE).find(id)));
  const here = [];

  for (const unit of units) {
    if (await isWarehouseItem(unit)) here.push(unit);
  }

  return here;
}

async function getMemberWtbPackShipOptions() {
  const records = await airtable(MEMBER_WTBS_TABLE)
    .select({
      fields: ["Member WTB ID", "Buyer Name", "Linked Inventory Unit", "Tracking Number"],
      filterByFormula: `AND(${MEMBER_WTB_READY_FILTER}, TRIM({Tracking Number} & '') != '')`
    })
    .all();

  const options = [];

  for (const record of records) {
    if (!(await memberWtbWarehouseUnits(record)).length) continue;

    const buyer = Array.isArray(record.fields["Buyer Name"]) ? record.fields["Buyer Name"][0] : record.fields["Buyer Name"];

    options.push({
      id: record.id,
      source_table: "member_wtbs",
      label: `${asText(record.fields["Member WTB ID"]) || record.id} - ${asText(buyer) || "Unknown Buyer"}`,
      shipping_status: "Ready to Ship",
      tracking_numbers_count: 1
    });
  }

  return options;
}

async function getPackShipOutboundOptions() {
  const forwardingRecords = await airtable(AIRTABLE_FORWARDING_SERVICE_LOG_TABLE)
    .select({
      fields: [
        "Forwarding ID",
        "Buyer Name",
        "Shipping Status",
        "Tracking Numbers"
      ],
      filterByFormula: `{Shipping Status} = 'Ready to Ship'`
    })
    .all();

  const unfulfilledRecords = await airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE)
    .select({
      fields: [
        "Shopify Order Number",
        "Store Name",
        "Fulfillment Status",
        "Shipping Status",
        "Linked Inventory Unit",
        "Shipping Label",
        "Tracking Number",
        "Inbound Status"
      ],
      filterByFormula: `AND(
        {Fulfillment Status} = 'Ready to Ship',
        OR(
          {Shipping Status} = BLANK(),
          TRIM({Shipping Status} & '') = '',
          {Shipping Status} = 'Pending'
        )
      )`
    })
    .all();

  const salesOptions = [];

  const forwardingOptions = forwardingRecords
    .map((record) => {
      const shippingStatus = asText(record.fields["Shipping Status"]);
      const trackingNumbers = parseTrackingNumbers(record.fields["Tracking Numbers"]);
      const forwardingId = asText(record.fields["Forwarding ID"]);
      const buyerName = asText(record.fields["Buyer Name"]);

      return {
        id: record.id,
        source_table: "forwarding_service_log",
        label: `${forwardingId || record.id} - ${buyerName || "Unknown Buyer"}`,
        shipping_status: shippingStatus,
        tracking_numbers_count: trackingNumbers.length
      };
    })
    .filter((option) => option.tracking_numbers_count > 0);

  /*
    Partner forwards live in Supabase. Same rule as the Airtable logs: Ready
    to Ship and at least one tracking number. A portal that does not answer
    must not take the rest of Pack & Ship down with it.
  */
  let supabaseForwardOptions = [];

  try {
    const data = await callPortal("/api/internal/forwarding/list", { statuses: ["ready_to_ship"] });

    supabaseForwardOptions = (data?.forwards || [])
      .filter((forward) => (forward.tracking_numbers || []).length > 0)
      .map((forward) => ({
        id: forward.id,
        source_table: "forwarding_log",
        label: `${forward.display_id} - ${forward.buyer_name || forward.seller_name || forward.seller_id}`,
        shipping_status: "Ready to Ship",
        tracking_numbers_count: forward.tracking_numbers.length
      }));
  } catch (error) {
    console.error("pack-ship: partner forwards not loaded:", error.message);
  }

  forwardingOptions.push(...supabaseForwardOptions);

  // External Sales made in Supabase. A portal that does not answer must not
  // take the rest of Pack & Ship down with it.
  try {
    const data = await callLojiq("/api/internal/external-sales/pack-ship/list", {}, { timeoutMs: 20000 });
    for (const sale of data?.sales || []) {
      salesOptions.push({
        id: sale.id,
        source_table: "external_sales",
        label: `${sale.deal} - ${sale.buyer || "Unknown Buyer"}`,
        shipping_status: "Ready to Ship",
        tracking_numbers_count: sale.tracking_count
      });
    }
  } catch (error) {
    console.error("pack-ship: external sales from Supabase not loaded:", error.message);
  }

  /*
    Member WTBs sent from our own shelf. Pack & Ship only knew store orders,
    forwards and external sales, so a want-to-buy filled from our stock had
    a label and a tracking number and nowhere to be packed: MWTB-000601
    (CS-008077, a Woovin return we kept) on 11-12-2026. A pair the seller
    ships himself is not ours to pack, so the same warehouse check applies.
  */
  try {
    salesOptions.push(...await getMemberWtbPackShipOptions());
  } catch (error) {
    console.error("pack-ship: member WTBs not loaded:", error.message);
  }

  const unfulfilledInventoryIds = [
    ...new Set(
      unfulfilledRecords.flatMap((record) =>
        Array.isArray(record.fields["Linked Inventory Unit"])
          ? record.fields["Linked Inventory Unit"]
          : []
      )
    )
  ];
  
  const inventoryUnitsById = new Map();

  if (!unfulfilledInventoryIds.length) {
    return [...salesOptions, ...forwardingOptions];
  }
  
  for (let i = 0; i < unfulfilledInventoryIds.length; i += 50) {
    const batch = unfulfilledInventoryIds.slice(i, i + 50);
  
    const inventoryRecords = await airtable(AIRTABLE_INVENTORY_UNITS_TABLE)
      .select({
        filterByFormula: `OR(${batch
          .map((id) => `RECORD_ID() = '${id}'`)
          .join(",")})`
      })
      .all();
  
    for (const record of inventoryRecords) {
      inventoryUnitsById.set(record.id, record);
    }
  }

  // 🔥 STEP 1: Collect all seller record IDs
  const allSellerRecordIds = new Set();
  
  for (const record of inventoryUnitsById.values()) {
    const sellerIds = Array.isArray(record.fields["Seller ID"])
      ? record.fields["Seller ID"]
      : [];
  
    sellerIds.forEach(id => allSellerRecordIds.add(id));
  }
  
  // 🔥 STEP 2: Fetch all sellers in batch
  const sellerCodeById = new Map();
  
  const sellerIdsArray = Array.from(allSellerRecordIds);
  
  for (let i = 0; i < sellerIdsArray.length; i += 50) {
    const batch = sellerIdsArray.slice(i, i + 50);
  
    const sellerRecords = await airtable(AIRTABLE_SELLERS_TABLE)
      .select({
        filterByFormula: `OR(${batch.map(id => `RECORD_ID()='${id}'`).join(",")})`
      })
      .all();
  
    for (const record of sellerRecords) {
      const code = asText(record.fields["Seller ID"]).trim().toUpperCase();
      sellerCodeById.set(record.id, code);
    }
  }
  
  const groupedOrders = new Map();

  for (const record of unfulfilledRecords) {
    const shopifyOrderNumber = asText(record.fields["Shopify Order Number"]);
    const trackingNumber = asText(record.fields["Tracking Number"]);
    const storeName = asText(record.fields["Store Name"]);
    const linkedInventoryUnitIds = Array.isArray(record.fields["Linked Inventory Unit"])
      ? record.fields["Linked Inventory Unit"]
      : [];
  
    const warehouseInventoryUnitIds = [];
    const packers = new Set();
  
    for (const id of linkedInventoryUnitIds) {
      const inventoryRecord = inventoryUnitsById.get(id);
      if (!inventoryRecord) continue;
  
      if (arrivedAtWarehouse(record) || isWarehouseItemFast(inventoryRecord, sellerCodeById)) {
        warehouseInventoryUnitIds.push(id);

        for (const sellerRecordId of inventoryRecord.fields["Seller ID"] || []) {
          const packer = PACK_SHIP_PACKER_BY_SELLER[sellerCodeById.get(sellerRecordId)];
          if (packer) packers.add(packer);
        }
      }
    }
  
    if (!warehouseInventoryUnitIds.length) continue;
  
    const hasTrackingNumber = !!trackingNumber;
    const groupKey = hasTrackingNumber
      ? `tracking||${trackingNumber}||${storeName}`
      : `shopify||${shopifyOrderNumber}||${storeName}`;
  
    if (!groupedOrders.has(groupKey)) {
      groupedOrders.set(groupKey, {
        id: groupKey,
        source_table: "unfulfilled_orders_log",
        shipping_status: asText(record.fields["Shipping Status"]) || "Pending",
        tracking_numbers_count: 1,
        store_name: storeName || "Unknown Store",
        order_numbers: new Set(),
        packers: new Set()
      });
    }

    packers.forEach((packer) => groupedOrders.get(groupKey).packers.add(packer));
  
    if (shopifyOrderNumber) {
      groupedOrders.get(groupKey).order_numbers.add(shopifyOrderNumber);
    }
  }
  
  const unfulfilledOptions = Array.from(groupedOrders.values()).map((group) => {
    const orderNumbers = Array.from(group.order_numbers);
    const orderNumbersText = orderNumbers.length
      ? orderNumbers.join(", ")
      : "No Order Number";
  
    return {
      id: group.id,
      source_table: group.source_table,
      label: `${group.store_name} / ${orderNumbersText}` +
        (group.packers.size ? ` (${Array.from(group.packers).join(", ")})` : ""),
      shipping_status: group.shipping_status,
      tracking_numbers_count: group.tracking_numbers_count
    };
  });
  
  return [...salesOptions, ...forwardingOptions, ...unfulfilledOptions];
}

async function getForwardingSellerOptions() {
  const records = await airtable(AIRTABLE_SELLERS_TABLE)
    .select({
      fields: ["Full Name", "Supplier/Forwarder?"],
      filterByFormula: `{Supplier/Forwarder?} = 1`,
      sort: [{ field: "Full Name", direction: "asc" }]
    })
    .all();

  return records
    .map((record) => ({
      id: record.id,
      label: asText(record.fields["Full Name"])
    }))
    .filter((option) => option.label);
}

async function getSellerCodeByRecordId(sellerRecordId) {
  const record = await airtable(AIRTABLE_SELLERS_TABLE).find(sellerRecordId);
  return asText(record.fields["Seller ID"]);
}

function looksLikeAirtableRecordId(value) {
  return /^rec[a-zA-Z0-9]{14}$/.test(asText(value));
}

async function findSellerRecordBySellerId(sellerIdValue) {
  const safeSellerId = escapeFormulaValue(sellerIdValue);

  const records = await airtable(AIRTABLE_SELLERS_TABLE)
    .select({
      fields: ["Seller ID", "Country Code", "Full Name", "Company Name"],
      filterByFormula: `TRIM({Seller ID} & '') = '${safeSellerId}'`,
      maxRecords: 1
    })
    .firstPage();

  return records[0] || null;
}

async function getSellerRecordFromLinkedSellerValue(value) {
  const sellerValue = asText(value);

  if (!sellerValue) {
    return null;
  }

  // Case 1 → already Airtable record ID
  if (looksLikeAirtableRecordId(sellerValue)) {
    return await airtable(AIRTABLE_SELLERS_TABLE).find(sellerValue);
  }

  // Case 2 → Seller ID like SE-00001
  return await findSellerRecordBySellerId(sellerValue);
}

/*
 * NEW - shipping rules, decided by the KC portal (/api/internal/shipping-route).
 *
 * UPS holds parcels from RO/HU/CZ whose label names another sender. Before
 * a store is asked for a label: an order the consignor cannot ship from home
 * goes to his inbound batch instead, and otherwise the store is told the
 * only carriers he can post. If the portal cannot be reached the request
 * goes out as before.
 */
async function shippingRouteForOrder(orderRecordId) {
  try {
    return await callPortal("/api/internal/shipping-route", { order_record_id: orderRecordId }, { timeoutMs: 15000 });
  } catch (error) {
    console.error(`shipping-route for ${orderRecordId} failed, old path:`, error.message);
    return null;
  }
}

function courierFromRoute(route, fallback) {
  if (route?.route !== "direct" || !Array.isArray(route.carriers) || !route.carriers.length) return fallback;

  return {
    preferredCourier: route.carriers.join("/"),
    instructionText:
      `Please provide a ${route.carriers.join(" or ")} label only. ` +
      `This consignor cannot ship other carriers' labels from his country.`
  };
}

/*
 * The carrier a tracking number belongs to: UPS numbers start with 1Z, DPD
 * has 14 digits, and its French side Chronopost two letters, nine digits
 * and two letters (Nordic's BTB orders). Anything else is not guessed.
 */
function carrierFromTracking(trackingNumber) {
  const number = asText(trackingNumber).replace(/\s+/g, "").toUpperCase();

  if (/^1Z[0-9A-Z]{16}$/.test(number)) return "UPS";
  if (/^\d{14}$/.test(number) || /^[A-Z]{2}\d{9}[A-Z]{2}$/.test(number)) return "DPD";

  return "";
}

/*
 * NEW - the consignor's own address as the sender, before a label is stored.
 *
 * Returns the PDF to store and the field that says whose address is on it.
 * The portal decides who needs it (shippingRules.js there); everyone else
 * gets the label exactly as it came.
 *
 * When it did not work, a seller UPS does not stop gets the label as it came,
 * as before. `failed` means he needs it: the label stays as it was and he
 * must not get it. Labels that go out through labelDestination are
 * held there, because the field is empty; a route that posts the label
 * itself calls holdLabelForWarehouse.
 */
async function withConsignorSender({ recordId, orderId, trackingNumber, pdfBuffer }) {
  const asItCame = { pdfBuffer, fields: { "Label Sender Edited For": null }, failed: "" };

  if (carrierFromTracking(trackingNumber) !== "UPS") return asItCame;

  // Until the portal says otherwise: no answer is no reason to send it out.
  let required = true;

  try {
    const answer = await callPortal("/api/internal/label-sender", { order_record_id: recordId }, { timeoutMs: 15000 });

    if (!answer?.edit) return asItCame;

    required = answer.required !== false;

    const sender = senderLines(answer.sender);
    if (!sender) throw new Error(`the address of ${answer.seller_id} is not complete in Sellers Database`);

    const edited = await putSenderOnUpsLabel(pdfBuffer, sender);

    await uploadPdfToR2({
      key: `shipping-labels/original-${sanitizeFileName(orderId)}-${sanitizeFileName(trackingNumber)}.pdf`,
      pdfBuffer
    }).catch((error) => console.error(`${orderId}: the label as it came was not kept:`, error.message));

    console.log(`${orderId}: UPS label now names ${answer.seller_id} as the sender.`);

    return { pdfBuffer: edited, fields: { "Label Sender Edited For": answer.seller_id }, failed: "" };
  } catch (error) {
    console.error(`${orderId}: sender on the UPS label not changed (${required ? "held" : "sent as it came"}):`, error.message);

    if (!required) return asItCame;

    return { ...asItCame, failed: error.message };
  }
}

/*
 * NEW - a pair that goes to his inbound batch, told in Discord.
 *
 * Someone who only uses Discord asked for a label and heard nothing more:
 * the batch is on the dashboard. Goes wherever his label would have gone,
 * and is never worth failing the request over.
 */
async function tellSellerToUseBatch(recordId) {
  try {
    const record = await airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE).find(recordId);
    const destination = await labelDestination(record, { forNotice: true });

    if (destination.skipped) return;

    const fields = record.fields || {};
    const orderId = asText(fields["Order ID"]) || recordId;

    await postToLabelDestination(
      destination,
      {
        embed: {
          title: "📦 Added To Your Inbound Batch",
          description:
            `**${orderId}**\n${asText(fields["Product Name"]) || "—"}\n` +
            `${asText(fields["SKU"]) || "—"} · ${asText(fields["Size"]) || "—"}\n\n` +
            "This pair ships to our warehouse first, so you will not get a separate label for it.\n\n" +
            "**What to do:** open your dashboard, Inbound batch, and make one label there for all the pairs " +
            "you put in the box.",
          color: 0xf39c12
        },
        components:
          destination.storeSeller || !KICKZ_PORTAL_BASE_URL
            ? []
            : [linkButton("Open Dashboard", `${KICKZ_PORTAL_BASE_URL.replace(/\/$/, "")}/dashboard`)]
      },
      orderId
    );
  } catch (error) {
    console.error(`${recordId}: could not tell the seller about his inbound batch:`, error.message);
  }
}

async function holdLabelForWarehouse(recordIds, orderId, reason) {
  for (const id of recordIds) {
    await airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE).update(id, {
      "Inbound Status": "In Batch",
      "Label Sent To Discord?": true,
      "Label Error Message":
        `UPS label held: the consignor's address could not be put on it (${reason}). ` +
        `The pair comes to Huizen in his inbound batch; ship it from here on this label.`
    });
    await tellSellerToUseBatch(id);
  }

  console.warn(`${orderId}: UPS label held for Huizen, pair joins the inbound batch.`);
}

async function getSellerCountryCodeFromOrderFields(orderFields) {
  const warehouseSellerCodes = [
    "SE-00309",
    "SE-00537",
    "SE-00781",
    "SE-00455",
    "SE-00467"
  ];

  const linkedSellerValues = Array.isArray(orderFields["Linked Seller ID"])
    ? orderFields["Linked Seller ID"].map((value) => asText(value)).filter(Boolean)
    : [];

  if (linkedSellerValues.length) {
    const linkedValue = asText(linkedSellerValues[0]).trim().toUpperCase();

    if (warehouseSellerCodes.includes(linkedValue)) {
      return "NL";
    }

    const sellerRecord = await getSellerRecordFromLinkedSellerValue(linkedSellerValues[0]);

    if (sellerRecord) {
      const sellerId = asText(sellerRecord.fields["Seller ID"]).trim().toUpperCase();

      if (warehouseSellerCodes.includes(sellerId)) {
        return "NL";
      }

      return asText(sellerRecord.fields["Country Code"]);
    }
  }

  const claimedSellerRecordIds = Array.isArray(orderFields["Claimed Seller ID"])
    ? orderFields["Claimed Seller ID"].map((value) => asText(value)).filter(Boolean)
    : [];

  if (!claimedSellerRecordIds.length) {
    return "";
  }

  const sellerRecord = await airtable(AIRTABLE_SELLERS_TABLE).find(
    claimedSellerRecordIds[0]
  );

  const sellerId = asText(sellerRecord.fields["Seller ID"]).trim().toUpperCase();

  if (warehouseSellerCodes.includes(sellerId)) {
    return "NL";
  }

  return asText(sellerRecord.fields["Country Code"]);
}

async function getPreferredCourierForCountryCode(countryCode) {
  const safeCountryCode = escapeFormulaValue(countryCode);

  if (!safeCountryCode) {
    return {
      preferredCourier: "",
      instructionText: ""
    };
  }

  const records = await airtable(AIRTABLE_LABEL_REQUEST_ROUTING_TABLE)
    .select({
      fields: ["Country Code", "Preferred Courier", "Instruction Text"],
      filterByFormula: `TRIM({Country Code} & '') = '${safeCountryCode}'`,
      maxRecords: 1
    })
    .firstPage();

  if (!records.length) {
    return {
      preferredCourier: "",
      instructionText: ""
    };
  }

  return {
    preferredCourier: asText(records[0].fields["Preferred Courier"]),
    instructionText: asText(records[0].fields["Instruction Text"])
  };
}

async function getInboundPartyOptions() {
  const sellerRecords = await airtable(AIRTABLE_SELLERS_TABLE)
    .select({
      fields: ["Full Name", "Supplier/Forwarder?"],
      filterByFormula: `{Supplier/Forwarder?} = 1`,
      sort: [{ field: "Full Name", direction: "asc" }]
    })
    .all();

  const merchantRecords = await airtable(AIRTABLE_MERCHANTS_TABLE)
    .select({
      fields: ["Store Name", "Supplier/Forwarder?"],
      filterByFormula: `{Supplier/Forwarder?} = 1`,
      sort: [{ field: "Store Name", direction: "asc" }]
    })
    .all();

  const sellerOptions = sellerRecords
    .map((record) => ({
      id: record.id,
      label: asText(record.fields["Full Name"]),
      source: "seller"
    }))
    .filter((option) => option.label);

  const merchantOptions = merchantRecords
    .map((record) => ({
      id: record.id,
      label: asText(record.fields["Store Name"]),
      source: "merchant"
    }))
    .filter((option) => option.label);

  return [...sellerOptions, ...merchantOptions];
}

/*
 * Buyers come from Supabase public.buyers, through the portal (22-09-2026).
 * They used to be read from the "Buyer Database" in a separate Airtable base
 * and copied into the main base, and the two had drifted from Rompslomp. The
 * option id is the Supabase buyer id; resolveBuyer turns it into what a deal
 * needs.
 */
async function getBuyerOptions() {
  const data = await callPortal("/api/internal/buyers/list", {});
  if (!data?.ok) throw new Error((data?.errors || []).join(" ") || "Buyers could not be loaded");
  return data.options || [];
}

async function getBuyerCountryOptions() {
  const data = await callPortal("/api/internal/buyers/list", {});
  if (!data?.ok) throw new Error((data?.errors || []).join(" ") || "Countries could not be loaded");
  return data.countries || [];
}

// The buyer behind a Create Outbound option, with the main-base Airtable row
// an External Sales Log deal still links to (the portal makes it if needed).
async function resolveBuyer(optionId) {
  const data = await callPortal("/api/internal/buyers/get", { id: optionId, with_airtable: true });
  if (!data?.ok || !data.buyer) return null;

  const b = data.buyer;
  return {
    recordId: asText(b.airtable_record_id),
    buyerId: asText(b.buyer_id),
    name: asText(b.full_name) || asText(b.company_name),
    country: asText(b.country)
  };
}

function manualSellerMatchesOrder(orderFields, sellerId, sellerRecordId) {
  const normalizedSellerId = asText(sellerId).toUpperCase();
  const normalizedSellerRecordId = asText(sellerRecordId);

  const linkedSellerValues = Array.isArray(orderFields["Linked Seller ID"])
    ? orderFields["Linked Seller ID"].map((value) => asText(value)).filter(Boolean)
    : [];

  if (linkedSellerValues.length) {
    return linkedSellerValues.some((value) => {
      const normalizedValue = asText(value).toUpperCase();
      return normalizedValue === normalizedSellerId || value === normalizedSellerRecordId;
    });
  }

  const claimedSellerValues = Array.isArray(orderFields["Claimed Seller ID"])
    ? orderFields["Claimed Seller ID"].map((value) => asText(value)).filter(Boolean)
    : [];

  return claimedSellerValues.some((value) => {
    const normalizedValue = asText(value).toUpperCase();
    return normalizedValue === normalizedSellerId || value === normalizedSellerRecordId;
  });
}

async function findManualStockOrderMatch({ sellerId, sellerRecordId, sku, size }) {
  const safeSku = escapeFormulaValue(sku);
  const safeSize = escapeFormulaValue(size);

  const records = await airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE)
    .select({
      fields: [
        "Order ID",
        "Order Date",
        "Fulfillment Status",
        "Client",
        "Shopify Order Number",
        "Store Name",
        "Product Name",
        "SKU",
        "Size",
        "Linked Inventory Unit",
        "Linked Seller ID",
        "Claimed Seller ID",
        "Shipping Label",
        "Tracking Number",
        // Decides which road the label takes below: a marketplace hands us
        // one, a store has to be asked for it.
        "Marketplace"
      ],
      filterByFormula: `AND(
        ARRAYJOIN({Linked Inventory Unit}) != '',
        OR(
          {Fulfillment Status} = 'Allocated',
          {Fulfillment Status} = 'Awaiting Label'
        ),
        TRIM({SKU} & '') = '${safeSku}',
        TRIM({Size} & '') = '${safeSize}'
      )`,
      sort: [{ field: "Order Date", direction: "asc" }]
    })
    .all();

  return records.find((record) =>
    manualSellerMatchesOrder(record.fields || {}, sellerId, sellerRecordId)
  ) || null;
}

/*
 * The Sendcloud sender address a Labels On Contract store's labels go out
 * with, so the shopper sees the store's name on the parcel and not ours.
 *
 * Sendcloud's API can only list sender addresses, not create them: each
 * store's address is made once in the Sendcloud panel (Settings > Addresses
 * > Sender, under the brand our carrier contracts hang off), with the
 * store's name as company name. The first label after that finds it here by
 * name and writes its id onto the Merchant, so later labels skip the lookup.
 *
 * No address with that name yet: the account default, which is what every
 * contract label used before this existed. A label is never held up for it.
 */
async function contractStoreSenderAddressId({ merchantRecordId, merchantFields }) {
  const saved = asText(merchantFields["Sendcloud Sender Address ID"]);
  if (/^\d+$/.test(saved)) return saved;

  const storeName = asText(merchantFields["Store Name"]);
  if (!storeName) return "";

  const addresses = await listSendcloudSenderAddresses().catch((error) => {
    console.warn(`Sendcloud sender addresses unreadable for ${storeName}:`, error.message);
    return [];
  });

  if (!Array.isArray(addresses)) return "";

  const norm = (value) => asText(value).toLowerCase().replace(/\s+/g, " ").trim();
  const match = addresses.find((address) => norm(address.company) === norm(storeName));

  if (!match) {
    console.warn(`No Sendcloud sender address named "${storeName}" - label uses the account default`);
    return "";
  }

  if (merchantRecordId) {
    await airtable(AIRTABLE_MERCHANTS_TABLE)
      .update(merchantRecordId, { "Sendcloud Sender Address ID": String(match.id) })
      .catch((error) => console.warn(`Could not save sender address on ${storeName}:`, error.message));
  }

  return String(match.id);
}

/*
 * A store sender address under a brand without our carrier contracts makes
 * Sendcloud refuse the label ("No subbroker contract found"). Then the label
 * is made again with the account default, so the parcel still leaves today.
 */
async function createSendcloudLabelAsStore(args, { merchantRecordId, merchantFields }) {
  const senderAddressId = await contractStoreSenderAddressId({ merchantRecordId, merchantFields });

  if (!senderAddressId) return createSendcloudLabel(args);

  try {
    return await createSendcloudLabel({ ...args, senderAddressId });
  } catch (error) {
    if (!/subbroker|contract/i.test(error.message)) throw error;
    console.warn(`${args.orderId}: store sender address ${senderAddressId} refused (${error.message}) - retrying with the account default`);
    return createSendcloudLabel(args);
  }
}

/*
 * Makes the label for a store whose shipping we pay for (Labels On Contract)
 * and attaches it to the order.
 *
 * Shared by the parcel scan and Manual Stock Input. Manual receiving used to
 * post a Discord label request for every store, contract or not, so a GOAT
 * pair for UNION sat on Requested Label waiting for a label nobody would
 * send: UNION does not make labels, we do (ORD-034334).
 */
async function createContractStoreLabel({ orderRecord, merchantFields, fromCountry = "NL", replaceTracking = "", bundle = false }) {
  const orderFields = orderRecord.fields || {};
  const orderId = asText(orderFields["Order ID"]) || orderRecord.id;

  const shopDomain = asText(merchantFields["Shopify Store URL"])
    .replace(/^https?:\/\//, "")
    .replace(/\/$/, "");

  const accessToken = asText(merchantFields["Shopify Token"]);
  const shopifyOrderId = asText(orderFields["Shopify Order ID"]);
  const storeName = asText(orderFields["Store Name"]) || asText(merchantFields["Store Name"]);
  const shopifyOrderNumber = asText(orderFields["Shopify Order Number"]);

  if (!shopDomain) {
    throw new Error(`Missing Shopify Store URL for merchant linked to order ${orderId}`);
  }

  if (!accessToken) {
    throw new Error(`Missing Shopify Token for merchant linked to order ${orderId}`);
  }

  if (!shopifyOrderId) {
    throw new Error(`Missing Shopify Order ID on order ${orderId}`);
  }

  const shopifyOrder = await getShopifyOrder({
    shopDomain,
    accessToken,
    orderId: shopifyOrderId
  });

  const customerAddress = extractCustomerAddress(shopifyOrder);

  if (!customerAddress.houseNumber) {
    throw new Error(`Customer address is missing a detectable house number for order ${orderId}`);
  }

  /*
    The consignor's other pairs in this order, when he ships them himself.

    Only then: a pair on our table is packed here, and his other pairs may
    still be at his place. UNION #1070 was a hoodie and pants from Mikail;
    the label went on the hoodie alone (ORD-038845, 18-12-2026).
  */
  const siblings = bundle && !replaceTracking ? await parcelSiblingOrders({ orderRecord, orderFields }) : [];
  const parcelWeightKg = (Number(SENDCLOUD_MARKETPLACE_WEIGHT_KG) * (1 + siblings.length)).toFixed(2);

  if (siblings.length) {
    console.log(`${orderId}: one contract parcel with ${siblings.map((row) => asText(row.fields?.["Order ID"]) || row.id).join(", ")}`);
  }

  /*
    The pair is on our table, so it leaves from here. Same choice as a
    Request Label, with the warehouse as the consignor.

    FIXED - this read Outbound Shipping Codes, which only has NL, BE and
    DE: a shopper anywhere else got no label.

    `fromCountry` is for the pair that is not on our table after all: a
    seller who usually sends here holding this one in Spain needs a courier
    that collects there (ORD-039379 got a DPD label in Madrid).
  */
  const { carrier, method, servicePoint } = await pickStoreShipping({
    orderId,
    fromCountry,
    customerAddress,
    weightKg: Number(parcelWeightKg),
    shopDomain,
    accessToken,
    shopifyOrder
  });

  const sendcloud = await createSendcloudLabelAsStore({
    customerAddress,
    shippingOptionCode: method.id,
    orderId,
    storeName,
    shopifyOrderNumber,
    weightKg: parcelWeightKg,
    // Sendcloud refuses a service-point parcel without a telephone, and a
    // shopper who leaves none on the order is not rare: ORD-033976 for
    // UNION came back "Telephone is required for servicepoint shipment".
    // The marketplace labels fall back to our own number the same way.
    fallbackPhone: SENDCLOUD_MARKETPLACE_FALLBACK_PHONE,
    servicePointId: servicePoint?.point?.id || null
  }, { merchantRecordId: first(orderFields["Client"]), merchantFields });

  const labelPdfBuffer = await fetchBuffer(sendcloud.labelUrl, {
    Authorization: buildBasicAuthHeader(SENDCLOUD_PUBLIC_KEY, SENDCLOUD_SECRET_KEY)
  });

  // A replacement gets a file name of its own, so nobody opens the old label
  // out of a cache.
  const r2Key = replaceTracking
    ? `shipping-labels/${sanitizeFileName(orderId)}-${sanitizeFileName(sendcloud.trackingNumber)}.pdf`
    : `shipping-labels/${sanitizeFileName(orderId)}.pdf`;
  const label = await withConsignorSender({
    recordId: orderRecord.id,
    orderId,
    trackingNumber: sendcloud.trackingNumber,
    pdfBuffer: labelPdfBuffer
  });
  const uploadedPdfUrl = await uploadPdfToR2({
    key: r2Key,
    pdfBuffer: label.pdfBuffer
  });

  // The same label on the rest of the box; the one embed names them all.
  // Written before the row itself, so the automation never posts it alone.
  for (const row of siblings) {
    await airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE).update(row.id, {
      "Fulfillment Status": "Requested Label",
      "Tracking Number": sendcloud.trackingNumber,
      "Shipping Carrier": carrier,
      "Shipping Label": [{ url: uploadedPdfUrl, filename: `${sanitizeFileName(orderId)}.pdf` }],
      "Shipping Label URL (Permanent)": uploadedPdfUrl,
      "Label Error Message": null,
      "Label Sent To Discord?": true,
      ...label.fields
    });
  }

  await airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE).update(orderRecord.id, {
    // A replaced label leaves the order where it was.
    ...(replaceTracking ? {} : { "Fulfillment Status": "Requested Label" }),
    "Tracking Number": sendcloud.trackingNumber,
    ...(replaceTracking && sendcloud.trackingUrl ? { "Tracking URL": sendcloud.trackingUrl } : {}),
    "Shipping Carrier": carrier,
    "Shipping Label": [
      {
        url: uploadedPdfUrl,
        filename: `${sanitizeFileName(orderId)}.pdf`
      }
    ],
    "Shipping Label URL (Permanent)": uploadedPdfUrl,
    "Label Error Message": null,
    ...label.fields
  });

  // Told after the record says Requested Label - see /api/request-label.
  let shopifyFulfillment = null;

  if ((asText(merchantFields["Shopify Fulfillment Mode"]) || "None") !== "None") {
    const tracking = {
      shopDomain,
      accessToken,
      shopifyOrderId,
      trackingNumber: sendcloud.trackingNumber,
      trackingUrl: sendcloud.trackingUrl,
      carrier
    };

    const tellShopify = async () =>
      (replaceTracking &&
        (await updateShopifyFulfillmentTracking({ ...tracking, oldTrackingNumber: replaceTracking }))) ||
      fulfillShopifyOrderWithTracking({
        ...tracking,
        variantIds: [orderFields, ...siblings.map((row) => row.fields || {})].map((f) => f["Shopify Variant ID"])
      });

    shopifyFulfillment = await tellShopify().catch((error) => {
      console.error(`${orderId}: label made, Shopify not told:`, error.message);
      return { error: error.message };
    });
  }

  return { carrier, shopifyFulfillment, trackingNumber: sendcloud.trackingNumber, labelUrl: uploadedPdfUrl };
}

async function sendLabelRequestForUnfulfilledOrder(orderRecord) {
  const orderFields = orderRecord.fields || {};
  const orderId = asText(orderFields["Order ID"]) || orderRecord.id;

  /*
   * A marketplace sale has its label waiting at the marketplace.
   *
   * Everything below asks a store for one, through its Discord channel. For
   * a Woovin, SneakerAsk or Hypeneedz order there is no store to ask: the
   * label exists the moment the pair is ours, and posting a request puts a
   * question in a channel that nobody will ever answer.
   *
   * The parcel scan next door already knew this - it calls the portal's
   * label-after-arrival, which fetches the marketplace's own label, stores
   * it and moves the order to Ready to Ship. Manual receiving is the same
   * arrival, typed in instead of scanned, so it takes the same road.
   *
   * This is how a dropshipped pair reaches the buyer: bought at GOAT or
   * StockX against a marketplace sale, received here by Seller + SKU + size,
   * and packed under the marketplace's label.
   */
  if (asText(orderFields["Marketplace"])) {
    const fetched = await callPortal("/api/internal/marketplace/label-after-arrival", {
      order_record_id: orderRecord.id
    });

    if (fetched?.ok === false) {
      throw new Error(
        `The ${asText(orderFields["Marketplace"])} label for ${orderId} could not be fetched: ` +
          `${fetched.error || fetched.details || "unknown reason"}`
      );
    }

    return {
      order_id: orderId,
      shopify_order_number: asText(orderFields["Shopify Order Number"]),
      sku: asText(orderFields["SKU"]),
      size: asText(orderFields["Size"]),
      marketplace_label: true
    };
  }

  const clientId = first(orderFields["Client"]);
  if (!clientId) {
    throw new Error(`The Order ${orderId} has no linked Client`);
  }

  const merchantRecord = await airtable(AIRTABLE_MERCHANTS_TABLE).find(clientId);
  const merchantFields = merchantRecord.fields || {};

  // The pair is on our table and the store's labels are ours to make: make
  // it now, the same as the parcel scan does.
  if (merchantFields["Labels On Contract?"]) {
    try {
      // The manual-receive match reads a handful of fields; the label needs
      // the Shopify ids, so the whole order is read again here.
      const fullOrderRecord = await airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE).find(orderRecord.id);
      const { carrier } = await createContractStoreLabel({ orderRecord: fullOrderRecord, merchantFields });
      return {
        order_id: orderId,
        shopify_order_number: asText(orderFields["Shopify Order Number"]),
        sku: asText(orderFields["SKU"]),
        size: asText(orderFields["Size"]),
        carrier
      };
    } catch (error) {
      await markUnfulfilledOrderLabelError(orderRecord.id, error.message).catch(() => {});
      throw new Error(`Label for ${orderId} could not be made: ${error.message}`);
    }
  }

  const labelRequestChannelId = asText(merchantFields["Label Request Channel ID"]);
  if (!labelRequestChannelId) {
    throw new Error(`Missing Label Request Channel ID for merchant linked to order ${orderId}`);
  }

  if (!APP_PUBLIC_BASE_URL) {
    throw new Error("Missing APP_PUBLIC_BASE_URL");
  }

  const labelRequestUrl =
    `${asText(APP_PUBLIC_BASE_URL).replace(/\/$/, "")}/label-request.html?record_id=${encodeURIComponent(orderRecord.id)}`;

  const shippingRoute = await shippingRouteForOrder(orderRecord.id);

  if (shippingRoute?.route === "via_warehouse") {
    console.log(`📦 ${orderId}: no label request to the store, the pair goes to our warehouse first.`);
    return { ok: true, batched: true };
  }

  await airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE).update(orderRecord.id, {
    "Fulfillment Status": "Requested Label",
    "Label Error Message": null
  });

  const sellerCountryCode = await getSellerCountryCodeFromOrderFields(orderFields);

  const { preferredCourier, instructionText } = courierFromRoute(
    shippingRoute,
    await getPreferredCourierForCountryCode(sellerCountryCode)
  );

  const courierInstruction =
    instructionText ||
    (preferredCourier ? `Please provide a ${preferredCourier} label.` : "");

  await postLabelRequestToDiscordBot({
    channelId: labelRequestChannelId,
    recordId: orderRecord.id,
    orderId,
    shopifyOrderNumber: asText(orderFields["Shopify Order Number"]),
    productName: asText(orderFields["Product Name"]),
    sku: asText(orderFields["SKU"]),
    size: asText(orderFields["Size"]),
    storeName: asText(orderFields["Store Name"]) || asText(merchantFields["Store Name"]),
    labelRequestUrl,
    sellerCountryCode,
    preferredCourier,
    courierInstruction
  });

  return {
    order_id: orderId,
    shopify_order_number: asText(orderFields["Shopify Order Number"]),
    sku: asText(orderFields["SKU"]),
    size: asText(orderFields["Size"])
  };
}

async function markUnfulfilledOrderLabelError(recordId, errorMessage) {
  await airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE).update(recordId, {
    "Fulfillment Status": "Label Error",
    "Label Error Message": asText(errorMessage)
  });
}

/*
 * A label for a Lojiq store consignor goes through the Lojiq bot.
 *
 * A seller linked to a Merchant is a Lojiq store. Its labels channel lives in
 * the Lojiq server, where this service's own bot has no access (ORD-024891:
 * 403 Missing Access), and its footer said Kickz Caviar to a store that must
 * never see that name. The Lojiq bot can post there, and the message says
 * Lojiq. Needs COUNTER_OFFERS_SECRET on this service, the same value the
 * portal and that bot use.
 */
const LOJIQ_BOT_URL = process.env.LOJIQ_BOT_URL || "https://airtable-discord-updates.onrender.com";

function isStoreSellerRecord(sellerRecord) {
  const merchants = sellerRecord?.fields?.["Merchants"];

  return Array.isArray(merchants) && merchants.length > 0;
}

async function sendLabelToLojiqStoreChannel({ channelId, orderId, trackingNumber, labelUrl, productName, sku, size, items = [] }) {
  const secret = process.env.COUNTER_OFFERS_SECRET;

  if (!secret) {
    throw new Error("COUNTER_OFFERS_SECRET is not set on the WMS, so a store label cannot be posted through the Lojiq bot");
  }

  if (!asText(channelId)) {
    throw new Error(`Store consignor has no Labels Channel ID for ${orderId}`);
  }

  const response = await fetch(`${LOJIQ_BOT_URL.replace(/\/$/, "")}/post-member-wtb-store-message`, {
    method: "POST",
    headers: { "Content-Type": "application/json", "x-kc-secret": secret },
    body: JSON.stringify({
      channel_id: channelId,
      content: "",
      embeds: [
        {
          title: "📦 Shipping Label Ready",
          color: 0x2F80ED,
          description: labelEmbedDescription({
            items,
            orderId,
            trackingNumber,
            labelUrl,
            productName,
            sku,
            size
          }),
          footer: { text: "Lojiq" }
        }
      ],
      components: []
    })
  });

  const data = await response.json().catch(() => ({}));

  if (!response.ok) {
    throw new Error(`Lojiq bot refused the label for ${orderId}: ${data.error || response.status}`);
  }

  return true;
}

async function sendFinalLabelToDiscordChannel({
  channelId,
  orderId,
  trackingNumber,
  labelUrl,
  productName,
  sku,
  size,
  items = [],
  markLabelOk = true
}) {
  if (!process.env.DISCORD_TOKEN) {
    throw new Error("Missing DISCORD_TOKEN");
  }

  const fallbackChannelId = "1506989427183058996";
  const targetChannelId = asText(channelId) || fallbackChannelId;

  const url = `https://discord.com/api/v10/channels/${targetChannelId}/messages`;

  const body = {
    embeds: [
      {
        title: "📦 Shipping Label Ready",
        color: 0x00b894,
        description: labelEmbedDescription({
          items,
          orderId,
          trackingNumber,
          labelUrl,
          productName,
          sku,
          size
        }),
        footer: {
          text: asText(channelId)
            ? "Kickz Caviar"
            : "Kickz Caviar • Internal fallback"
        }
      }
    ]
  };

  const response = await fetch(url, {
    method: "POST",
    headers: {
      "Authorization": `Bot ${process.env.DISCORD_TOKEN}`,
      "Content-Type": "application/json"
    },
    body: JSON.stringify(body)
  });

  const text = await response.text().catch(() => "");

  if (!response.ok) {
    throw new Error(`Discord API error: ${response.status} ${text}`);
  }

  if (markLabelOk && asText(channelId)) {
    await markChannelLabelOk(channelId);
  }

  return true;
}

async function sendFinalLabelToDiscordDM({
  discordUserId,
  orderId,
  trackingNumber,
  labelUrl,
  productName,
  sku,
  size,
  items = []
}) {
  if (!process.env.DISCORD_TOKEN) {
    throw new Error("Missing DISCORD_TOKEN");
  }

  const userId = asText(discordUserId);

  if (!userId) {
    throw new Error("Missing Discord ID for seller DM fallback");
  }

  const dmResponse = await fetch("https://discord.com/api/v10/users/@me/channels", {
    method: "POST",
    headers: {
      "Authorization": `Bot ${process.env.DISCORD_TOKEN}`,
      "Content-Type": "application/json"
    },
    body: JSON.stringify({
      recipient_id: userId
    })
  });

  const dmText = await dmResponse.text().catch(() => "");
  let dmData = {};

  try {
    dmData = dmText ? JSON.parse(dmText) : {};
  } catch {
    dmData = {};
  }

  if (!dmResponse.ok || !dmData.id) {
    throw new Error(`Failed to create DM: ${dmResponse.status} ${dmText}`);
  }

  const messageResponse = await fetch(`https://discord.com/api/v10/channels/${dmData.id}/messages`, {
    method: "POST",
    headers: {
      "Authorization": `Bot ${process.env.DISCORD_TOKEN}`,
      "Content-Type": "application/json"
    },
    body: JSON.stringify({
      embeds: [
        {
          title: "📦 Shipping Label Ready",
          color: 0x00b894,
          description: labelEmbedDescription({
            items,
            orderId,
            trackingNumber,
            labelUrl,
            productName,
            sku,
            size
          }),
          footer: {
            text: "Kickz Caviar"
          }
        }
      ]
    })
  });

  const messageText = await messageResponse.text().catch(() => "");

  if (!messageResponse.ok) {
    throw new Error(`Discord DM send failed: ${messageResponse.status} ${messageText}`);
  }

  return true;
}

async function markChannelLabelOk(channelId) {
  if (!process.env.DISCORD_TOKEN) {
    throw new Error("Missing DISCORD_TOKEN");
  }

  const url = `https://discord.com/api/v10/channels/${channelId}`;

  const getResponse = await fetch(url, {
    method: "GET",
    headers: {
      "Authorization": `Bot ${process.env.DISCORD_TOKEN}`,
      "Content-Type": "application/json"
    }
  });

  const getText = await getResponse.text().catch(() => "");
  let channelData = {};

  try {
    channelData = getText ? JSON.parse(getText) : {};
  } catch {
    channelData = {};
  }

  if (!getResponse.ok) {
    throw new Error(`Failed to load channel: ${getResponse.status} ${getText}`);
  }

  const currentName = asText(channelData.name).toLowerCase();

  if (!currentName) {
    return;
  }

  if (currentName.endsWith("-labelok")) {
    return;
  }

  let newName = `${currentName}-labelok`;

  if (newName.length > 100) {
    newName = newName.slice(0, 100);
  }

  const patchResponse = await fetch(url, {
    method: "PATCH",
    headers: {
      "Authorization": `Bot ${process.env.DISCORD_TOKEN}`,
      "Content-Type": "application/json"
    },
    body: JSON.stringify({
      name: newName
    })
  });

  const patchText = await patchResponse.text().catch(() => "");

  if (!patchResponse.ok) {
    throw new Error(`Failed to rename channel: ${patchResponse.status} ${patchText}`);
  }
}

async function postLabelRequestToDiscordBot({
  channelId,
  recordId,
  orderId,
  shopifyOrderNumber,
  productName,
  sku,
  size,
  storeName,
  labelRequestUrl,
  sellerCountryCode,
  preferredCourier,
  courierInstruction
}) {
  if (!DISCORD_BOT_BASE_URL) {
    throw new Error("Missing DISCORD_BOT_BASE_URL");
  }

  const url = `${DISCORD_BOT_BASE_URL.replace(/\/$/, "")}/post-label-request`;

  const response = await fetch(url, {
    method: "POST",
    headers: {
      "Content-Type": "application/json"
    },
    body: JSON.stringify({
      channel_id: channelId,
      record_id: recordId,
      order_id: orderId,
      shopify_order_number: shopifyOrderNumber,
      product_name: productName,
      sku,
      size,
      store_name: storeName,
      label_request_url: labelRequestUrl,
      seller_country_code: sellerCountryCode,
      preferred_courier: preferredCourier,
      courier_instruction: courierInstruction
    })
  });

  const rawText = await response.text().catch(() => "");
  let data = {};

  try {
    data = rawText ? JSON.parse(rawText) : {};
  } catch {
    data = {};
  }

  if (!response.ok) {
    throw new Error(
      data.details ||
      data.error ||
      `Discord bot returned ${response.status}: ${rawText || "No response body"}`
    );
  }

  return data;
}
/*
 * The label-request endpoints below serve two kinds of order.
 *
 * A store order lives in this base and is handled here, exactly as it
 * always was. A Lojiq manual order is a Member WTB and lives in the
 * Kickz Caviar portal, which already owns every rule about it: where the
 * file is stored, which fields it writes, what happens after. So these
 * two forward and normalise, and hold no rule of their own - a second
 * copy of those rules is precisely what would drift apart.
 */
/*
 * Whether this id is really a row in Unfulfilled Orders Log.
 *
 * .find() cannot answer that: an Airtable record id resolves across the
 * whole base, so asking this table for a Member WTB id hands one back,
 * and the fields the two tables happen to share then fill in while the
 * rest sits empty. That is not an error anywhere - it just quietly shows
 * half a page. A select scoped to the table only returns rows that are
 * actually in it, so this is the question the id can honestly answer.
 *
 * It exists so the two endpoints below do not depend on the caller
 * passing a type. The type is still read first and still decides when it
 * is there; this is what happens when a link predates it.
 */
async function isUnfulfilledOrderRecord(recordId) {
  const records = await airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE)
    .select({
      filterByFormula: `RECORD_ID() = "${recordId}"`,
      maxRecords: 1
    })
    .firstPage();

  return records.length > 0;
}

/*
 * Which of the two kinds of order an id is, given whatever the caller
 * said about it. An explicit type wins and costs nothing; without one
 * the base is asked.
 */
async function resolveLabelRequestType(recordId, declaredType) {
  if (asText(declaredType) === "member_wtb") return "member_wtb";

  return (await isUnfulfilledOrderRecord(recordId))
    ? "store_order"
    : "member_wtb";
}

async function fetchKickzMemberWtbLabelRequest(recordId) {
  const url =
    `${KICKZ_PORTAL_BASE_URL}/api/member-wtb/label-request/${encodeURIComponent(recordId)}`;

  const response = await fetch(url);
  const data = await response.json().catch(() => ({}));

  if (!response.ok) {
    throw new Error(
      data.details || data.error || `Label request lookup failed (${response.status})`
    );
  }

  // Mapped onto the shape a store order already answers with, so the page
  // keeps one renderer instead of a branch per field.
  return {
    record_id: asText(data.record_id) || recordId,
    order_id: asText(data.member_wtb_id),
    shopify_order_number: "",
    product_name: asText(data.product_name),
    size: asText(data.size),
    sku: asText(data.sku),
    store_name: asText(data.buyer_name),
    fulfillment_status: "",
    tracking_number: asText(data.tracking_number)
  };
}

async function submitKickzMemberWtbLabel({
  recordId,
  trackingNumber,
  fileName,
  fileDataUrl,
  fileType
}) {
  const response = await fetch(
    `${KICKZ_PORTAL_BASE_URL}/api/member-wtb/label-request-submit`,
    {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        member_wtb_record_id: recordId,
        tracking_number: trackingNumber,
        label_file: {
          name: fileName,
          type: fileType || "application/pdf",
          data: fileDataUrl
        }
      })
    }
  );

  const data = await response.json().catch(() => ({}));

  if (!response.ok) {
    throw new Error(
      data.details || data.error || `Label submit failed (${response.status})`
    );
  }

  return data;
}

async function getUnfulfilledOrderRecordById(recordId) {
  return airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE).find(recordId);
}

function pdfBufferFromDataUrl(dataUrl) {
  const value = asText(dataUrl);

  const match = value.match(/^data:application\/pdf;base64,(.+)$/);

  if (!match) {
    throw new Error("Invalid PDF upload format");
  }

  return Buffer.from(match[1], "base64");
}

async function findIncomingReturnByTrackingNumber(trackingNumber) {
  const safeTrackingNumber = escapeFormulaValue(trackingNumber);

  if (!safeTrackingNumber) {
    return null;
  }

  const records = await airtable(AIRTABLE_RETURNS_TABLE)
    .select({
      filterByFormula: `TRIM({Tracking Number} & '') = '${safeTrackingNumber}'`,
      maxRecords: 1
    })
    .firstPage();

  return records[0] || null;
}

async function updateUnfulfilledOrderManualLabel({
  recordId,
  orderId,
  trackingNumber,
  pdfBuffer,
  originalFileName,
  siblingIds = []
}) {
  const safeOrderId = sanitizeFileName(orderId || recordId || "label");
  const safeFileName = sanitizeFileName(originalFileName || `${safeOrderId}.pdf`);
  const r2Key = `shipping-labels/manual-${safeOrderId}-${Date.now()}-${safeFileName}`;
  const label = await withConsignorSender({ recordId, orderId: safeOrderId, trackingNumber, pdfBuffer });

  const uploadedPdfUrl = await uploadPdfToR2({
    key: r2Key,
    pdfBuffer: label.pdfBuffer
  });

  const labelFields = {
    "Tracking Number": trackingNumber,
    "Shipping Label": [
      {
        url: uploadedPdfUrl,
        filename: safeFileName.endsWith(".pdf") ? safeFileName : `${safeFileName}.pdf`
      }
    ],
    "Shipping Label URL (Permanent)": uploadedPdfUrl,
    "Fulfillment Status": "Ready to Ship",
    "Label Error Message": null,
    ...label.fields
  };

  /*
    The other pairs in the same box get the same label - before the row
    itself, so the automation never posts it while they are still bare.

    Marked as told already: the row this label came in on is the one the
    automation posts, and that one embed names every pair on the tracking
    number (send-label-to-channel). One per row would read as two labels.
  */
  for (const siblingId of siblingIds) {
    await airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE).update(siblingId, {
      ...labelFields,
      "Label Sent To Discord?": true
    });
  }

  await airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE).update(recordId, labelFields);

  return uploadedPdfUrl;
}

async function getPackShipOutboundDetails(outboundId, sourceTable) {
  if (sourceTable === "unfulfilled_orders_log") {
    const [groupType, groupValue, storeName] = outboundId.split("||");
  
    if (!groupType || !groupValue) {
      throw new Error("Invalid unfulfilled outbound id");
    }
  
    const groupFilter =
      groupType === "tracking"
        ? `TRIM({Tracking Number} & '') = '${escapeFormulaValue(groupValue)}'`
        : `TRIM({Shopify Order Number} & '') = '${escapeFormulaValue(groupValue)}'`;
  
    const records = await airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE)
      .select({
        fields: [
          "Shopify Order Number",
          "Tracking Number",
          "Store Name",
          "Fulfillment Status",
          "Shipping Status",
          "Linked Inventory Unit",
          "Shipping Label",
          "Inbound Status"
        ],
        filterByFormula: `AND(
          ${groupFilter},
          TRIM({Store Name} & '') = '${escapeFormulaValue(storeName || "")}',
          {Fulfillment Status} = 'Ready to Ship',
          OR(
            {Shipping Status} = BLANK(),
            TRIM({Shipping Status} & '') = '',
            {Shipping Status} = 'Pending'
          )
        )`
      })
      .all();

    const linkedInventoryUnitIds = [
      ...new Set(
        records.flatMap((record) =>
          Array.isArray(record.fields["Linked Inventory Unit"])
            ? record.fields["Linked Inventory Unit"]
            : []
        )
      )
    ];

    const inventoryUnitRecords = await Promise.all(
      linkedInventoryUnitIds.map((id) => airtable(AIRTABLE_INVENTORY_UNITS_TABLE).find(id))
    );

    const arrivedUnitIds = new Set(
      records
        .filter(arrivedAtWarehouse)
        .flatMap((record) => record.fields["Linked Inventory Unit"] || [])
    );

    const filteredItems = [];

    for (const itemRecord of inventoryUnitRecords) {
      if (arrivedUnitIds.has(itemRecord.id) || await isWarehouseItem(itemRecord)) {
        filteredItems.push(itemRecord);
      }
    }
    
    const items = filteredItems.map((itemRecord) => ({
        id: itemRecord.id,
        gtin: asText(itemRecord.fields["Product GTIN"]),
        product_name: asText(itemRecord.fields["Product Name"]),
        sku: asText(itemRecord.fields["SKU"]),
        size: asText(itemRecord.fields["Size"])
      }));

    const firstLabelRecord = records.find((record) => {
      const files = Array.isArray(record.fields["Shipping Label"]) ? record.fields["Shipping Label"] : [];
      return files.length > 0;
    });

    return {
      id: outboundId,
      source_table: "unfulfilled_orders_log",
      shipping_status: "Ready To Ship",
      tracking_numbers: [groupType === "tracking" ? groupValue : "ORDER"],
      shipping_labels: firstLabelRecord && Array.isArray(firstLabelRecord.fields["Shipping Label"])
        ? firstLabelRecord.fields["Shipping Label"]
        : [],
      items
    };
  }

  if (sourceTable === "member_wtbs") {
    const record = await airtable(MEMBER_WTBS_TABLE).find(outboundId);
    const units = await memberWtbWarehouseUnits(record);

    return {
      id: record.id,
      source_table: "member_wtbs",
      shipping_status: asText(record.fields["Fulfillment Status"]),
      tracking_numbers: [asText(record.fields["Tracking Number"])].filter(Boolean),
      shipping_labels: Array.isArray(record.fields["Shipping Label"]) ? record.fields["Shipping Label"] : [],
      items: units.map((unit) => ({
        id: unit.id,
        gtin: asText(unit.fields["Product GTIN"]),
        product_name: asText(unit.fields["Product Name"]),
        sku: asText(unit.fields["SKU"]),
        size: asText(unit.fields["Size"])
      }))
    };
  }

  if (sourceTable === "external_sales") {
    const data = await callLojiq("/api/internal/external-sales/pack-ship/get", { id: outboundId }, { timeoutMs: 20000 });

    if (!data.ok || !data.sale) throw new Error(data.error || "Sale not found");

    return {
      id: data.sale.id,
      source_table: "external_sales",
      shipping_status: data.sale.shipping_status === "ready_to_ship" ? "Ready to Ship" : data.sale.shipping_status,
      tracking_numbers: data.sale.tracking_numbers || [],
      shipping_labels: data.sale.labels || [],
      items: data.sale.items || []
    };
  }

  if (sourceTable === "forwarding_log") {
    const data = await callPortal("/api/internal/forwarding/get", { id: outboundId });

    if (!data?.ok) throw new Error((data?.errors || []).join(" ") || "Forward not found");

    return {
      id: data.forward.id,
      source_table: "forwarding_log",
      shipping_status: data.forward.shipping_status === "ready_to_ship" ? "Ready to Ship" : data.forward.shipping_status,
      tracking_numbers: data.forward.tracking_numbers || [],
      shipping_labels: (data.forward.labels || []).map((label) => ({ url: label.url, filename: label.filename })),
      items: (data.pairs || []).map((pair) => ({
        id: `${PARTNER_PAIR_PREFIX}${pair.id}`,
        gtin: asText(pair.barcode),
        product_name: asText(pair.product_name),
        sku: asText(pair.sku),
        size: asText(pair.size)
      }))
    };
  }

  const record = await airtable(AIRTABLE_FORWARDING_SERVICE_LOG_TABLE).find(outboundId);

  const trackingNumbers = parseTrackingNumbers(record.fields["Tracking Numbers"]);
  const linkedInventoryUnitIds = Array.isArray(record.fields["Linked Inventory Units"])
    ? record.fields["Linked Inventory Units"]
    : [];

  const inventoryUnitRecords = await Promise.all(
    linkedInventoryUnitIds.map((id) => airtable(AIRTABLE_INVENTORY_UNITS_TABLE).find(id))
  );

  const items = inventoryUnitRecords.map((itemRecord) => ({
    id: itemRecord.id,
    gtin: asText(itemRecord.fields["Product GTIN"]),
    product_name: asText(itemRecord.fields["Product Name"]),
    sku: asText(itemRecord.fields["SKU"]),
    size: asText(itemRecord.fields["Size"])
  }));

  return {
    id: record.id,
    source_table: "forwarding_service_log",
    shipping_status: asText(record.fields["Shipping Status"]),
    tracking_numbers: trackingNumbers,
    shipping_labels: Array.isArray(record.fields["Shipping Labels"])
      ? record.fields["Shipping Labels"]
      : [],
    items
  };
}

app.get("/api/manual-stock-sellers", async (_req, res) => {
  try {
    const records = await Promise.all(
      MANUAL_STOCK_SELLER_CODES.map((sellerCode) =>
        findSellerRecordBySellerId(sellerCode)
      )
    );

    const sellers = records
      .filter(Boolean)
      .map((record) => {
        const sellerId = asText(record.fields["Seller ID"]);
        const companyName = asText(record.fields["Company Name"]);
        const fullName = asText(record.fields["Full Name"]);

        return {
          seller_id: sellerId,
          seller_record_id: record.id,
          label: `${sellerId} — ${companyName || fullName || "Unknown"}`
        };
      });

    return res.status(200).json({
      ok: true,
      sellers
    });
  } catch (error) {
    console.error("manual-stock-sellers failed:", error);
    return res.status(500).json({
      error: "Failed to load manual stock sellers",
      details: error.message
    });
  }
});

app.post("/api/manual-stock-label-request", async (req, res) => {
  try {
    const sellerId = asText(req.body?.seller_id).toUpperCase();
    const sellerRecordId = asText(req.body?.seller_record_id);
    const trackingNumber = asText(req.body?.tracking_number);
    const items = Array.isArray(req.body?.items) ? req.body.items : [];

    if (!MANUAL_STOCK_SELLER_CODES.includes(sellerId)) {
      return res.status(400).json({ error: "Invalid seller_id" });
    }

    if (!sellerRecordId) {
      return res.status(400).json({ error: "Missing seller_record_id" });
    }

    if (!items.length) {
      return res.status(400).json({ error: "No items provided" });
    }

    const results = [];

    for (const item of items) {
      const sku = asText(item.sku);
      const size = asText(item.size);

      if (!sku || !size) {
        results.push({
          sku,
          size,
          status: "missing_input"
        });
        continue;
      }

      const orderRecord = await findManualStockOrderMatch({
        sellerId,
        sellerRecordId,
        sku,
        size
      });

      if (!orderRecord) {
        results.push({
          sku,
          size,
          status: "not_found"
        });
        continue;
      }

      const labelResult = await sendLabelRequestForUnfulfilledOrder(orderRecord);

      results.push({
        sku,
        size,
        status: "label_requested",
        order_id: labelResult.order_id,
        shopify_order_number: labelResult.shopify_order_number
      });
    }

    const matchedCount = results.filter((result) => result.status === "label_requested").length;
    const notFoundCount = results.filter((result) => result.status === "not_found").length;

    let incomingStockCreated = false;

    if (matchedCount === 0 && trackingNumber) {
      await airtable(AIRTABLE_INCOMING_STOCK_TABLE).create({
        "Tracking Number": trackingNumber,
        "Status": "Received",
        "Received At": new Date().toISOString()
      });

      incomingStockCreated = true;
    }

    return res.status(200).json({
      ok: true,
      matched_count: matchedCount,
      not_found_count: notFoundCount,
      incoming_stock_created: incomingStockCreated,
      results
    });
  } catch (error) {
    console.error("manual-stock-label-request failed:", error);
    return res.status(500).json({
      error: "Manual stock label request failed",
      details: error.message
    });
  }
});

app.get("/", (_req, res) => {
  res.sendFile(path.join(__dirname, "public", "index.html"));
});

app.get("/api/inbound-parties", async (_req, res) => {
  try {
    const options = await getInboundPartyOptions();

    return res.status(200).json({
      ok: true,
      options
    });
  } catch (error) {
    console.error("inbound-parties failed:", error);
    return res.status(500).json({
      error: "Failed to load inbound party options",
      details: error.message
    });
  }
});

// What a barcode is: { found, gtin, sku, size, source, reason }. Shared by the
// product lookup and the shoe-box scan on Receive Parcels.
async function lookupProductByBarcode(gtin) {
  const isBarcode = /^\d{8,14}$/.test(gtin.replace(/\s+/g, ""));

  /*
   * Cheapest first, all at once: the barcode table in Supabase, then Stock
   * Levels, then earlier intake. Only when none of them knows the box is
   * StockX asked, because that is the one call that takes a second.
   *
   * A failure of the quick portal check is not fatal - Airtable may still
   * know the barcode, and StockX gets its own try below.
   */
  const [catalog, stockLevel, incoming] = await Promise.all([
    isBarcode
      ? callPortal("/api/internal/lookup-barcode", { barcode: gtin, stockx: false }, { timeoutMs: 8000 })
          .catch((err) => {
            console.error("lookup-product: quick portal check failed:", err.message);
            return null;
          })
      : null,
    findStockLevelByGTIN(gtin),
    findIncomingStockByGTIN(gtin)
  ]);

  const answer = (sku, size, source, extra = {}) =>
    ({ found: true, gtin, sku: asText(sku), size: asText(size), source, ...extra });

  if (catalog?.found) {
    return answer(catalog.sku, catalog.size, "bol_barcodes", {
      alternatives: catalog.alternatives || []
    });
  }

  if (stockLevel) {
    return answer(stockLevel.fields?.["SKU"], stockLevel.fields?.["Size"], "stock_levels");
  }

  if (incoming) {
    return answer(incoming.fields?.["SKU"], incoming.fields?.["Size"], "incoming_stock");
  }

  let reason = "not_found";

  if (isBarcode) {
    try {
      const fromStockx = await callPortal("/api/internal/lookup-barcode", { barcode: gtin });

      if (fromStockx.found) {
        return answer(fromStockx.sku, fromStockx.size, fromStockx.source || "stockx", {
          alternatives: fromStockx.alternatives || []
        });
      }

      reason = fromStockx.reason || "not_found";
    } catch (err) {
      console.error("lookup-product: StockX lookup failed:", err.message);
      reason = "lookup_failed";
    }
  }

  return {
    found: false,
    gtin,
    sku: "",
    size: "",
    source: null,
    // "lookup_failed" means try again; "not_found" means type it in.
    reason: reason === "lookup_failed" ? "lookup_failed" : "not_found"
  };
}

app.post("/api/lookup-product", async (req, res) => {
  try {
    const gtin = asText(req.body?.gtin);

    if (!gtin) {
      return res.status(400).json({ error: "Missing gtin" });
    }

    return res.status(200).json(await lookupProductByBarcode(gtin));
  } catch (error) {
    console.error("lookup-product failed:", error);
    return res.status(500).json({
      error: "Failed to lookup product",
      details: error.message
    });
  }
});

/*
 * Receive Parcels: scan the shoe box instead of typing SKU and size.
 *
 * The list is every open order whose pair comes from a warehouse seller (the
 * same sellers as Manual Stock Input). Read once and kept for half a minute,
 * so a carton of forty pairs does not read it forty times; the request below
 * always reads the order itself again before it does anything.
 */
const EXPECTED_PAIRS_TTL_MS = 30000;
let expectedPairsCache = { at: 0, rows: null };

async function warehouseSellerByRecordId() {
  const entries = await Promise.all(
    MANUAL_STOCK_SELLER_CODES.map(async (code) => [await sellerRecordIdForCode(code), code])
  );
  return new Map(entries.filter(([id]) => id));
}

const EXPECTED_PAIR_FIELDS = [
  "Order ID",
  "Order Date",
  "Fulfillment Status",
  "Client",
  "Shopify Order Number",
  "Store Name",
  "Product Name",
  "SKU",
  "Size",
  "Picture",
  "Linked Inventory Unit",
  "Linked Seller ID",
  "Claimed Seller ID",
  "Shipping Label",
  "Tracking Number",
  "Marketplace"
];

function warehouseSellerOfOrder(fields, sellers) {
  for (const [recordId, code] of sellers) {
    if (manualSellerMatchesOrder(fields, code, recordId)) return code;
  }
  return "";
}

function expectedPairRow(record, sellerCode) {
  const f = record.fields || {};
  const picture = Array.isArray(f["Picture"]) ? f["Picture"][0] : null;
  const row = {
    order_record_id: record.id,
    order_id: asText(f["Order ID"]),
    order_date: asText(f["Order Date"]),
    shopify_order_number: asText(f["Shopify Order Number"]),
    channel: asText(f["Marketplace"]) || asText(first(f["Store Name"])),
    product_name: asText(f["Product Name"]),
    sku: asText(f["SKU"]),
    size: asText(f["Size"]),
    image_url: asText(picture?.thumbnails?.large?.url || picture?.url),
    seller_id: sellerCode,
    status: asText(f["Fulfillment Status"]),
    tracking_number: asText(f["Tracking Number"]),
    has_label: Array.isArray(f["Shipping Label"]) && f["Shipping Label"].length > 0
  };
  return { ...row, ...labelState(row) };
}

async function loadExpectedPairs() {
  if (expectedPairsCache.rows && Date.now() - expectedPairsCache.at < EXPECTED_PAIRS_TTL_MS) {
    return expectedPairsCache.rows;
  }

  const [sellers, records] = await Promise.all([
    warehouseSellerByRecordId(),
    airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE)
      .select({
        fields: EXPECTED_PAIR_FIELDS,
        filterByFormula: `AND(
          ARRAYJOIN({Linked Inventory Unit}) != '',
          OR(
            {Fulfillment Status} = 'Allocated',
            {Fulfillment Status} = 'Awaiting Label',
            {Fulfillment Status} = 'Label Error',
            {Fulfillment Status} = 'Requested Label',
            {Fulfillment Status} = 'Claim Processing',
            AND(
              {Fulfillment Status} = 'Ready to Ship',
              OR(TRIM({Shipping Status} & '') = '', {Shipping Status} = 'Pending')
            )
          )
        )`
      })
      .all()
  ]);

  const rows = records
    .map((record) => expectedPairRow(record, warehouseSellerOfOrder(record.fields || {}, sellers)))
    .filter((row) => row.seller_id);

  expectedPairsCache = { at: Date.now(), rows };
  learnExpectedBarcodes(rows);
  return rows;
}

/*
 * The barcodes of every SKU we are waiting for, fetched before the box is
 * here. Two thirds of a carton from SE-00455 was unknown to our barcode table
 * (15-12-2026), and each of those scans would wait on StockX. One SKU at a
 * time with a pause, since the StockX key is shared; the portal answers at
 * once for a SKU it already has. Each SKU once per run of this service.
 */
const barcodesAskedFor = new Set();
let learningExpectedBarcodes = false;

async function learnExpectedBarcodes(rows) {
  if (learningExpectedBarcodes) return;
  learningExpectedBarcodes = true;

  try {
    for (const row of rows) {
      const sku = row.sku.toUpperCase();
      if (!row.requestable || !sku || barcodesAskedFor.has(sku)) continue;
      barcodesAskedFor.add(sku);

      const answer = await callPortal("/api/internal/learn-barcodes", { sku }, { timeoutMs: 40000 }).catch((error) => {
        console.error("learn-barcodes failed:", { sku, error: error.message });
        barcodesAskedFor.delete(sku);
        return null;
      });

      // The portal does not answer or StockX is busy: leave it for later.
      if (!answer || answer.reason === "lookup_failed") return;
      if (!answer.already_known) await new Promise((resolve) => setTimeout(resolve, 2000));
    }
  } finally {
    learningExpectedBarcodes = false;
  }
}

/*
 * The pairs of cancelled and returned orders, from the Returns tab. A buyer
 * can cancel while the pair is still on its way to us: no label to ask for
 * any more, but the pair does arrive, and it has to end up in our stock.
 * Every seller's, not only the warehouse sellers', as a return is what it is.
 *
 * null when the portal does not answer: the orders are still worth showing,
 * as long as the page says that this half is missing.
 */
let expectedReturnsCache = { at: 0, rows: null };

async function loadExpectedReturns() {
  if (expectedReturnsCache.rows && Date.now() - expectedReturnsCache.at < EXPECTED_PAIRS_TTL_MS) {
    return expectedReturnsCache.rows;
  }

  try {
    const data = await callLojiq("/api/internal/returns/open", {}, { timeoutMs: 20000 });
    if (!data.ok || !Array.isArray(data.returns)) throw new Error(data.error || "no list in the answer");
    const rows = data.returns.map(returnPairRow).filter(Boolean);
    expectedReturnsCache = { at: Date.now(), rows };
    return rows;
  } catch (error) {
    console.error("expected returns failed:", error.message);
    return null;
  }
}

app.post("/api/expected-pairs", async (req, res) => {
  try {
    const barcode = asText(req.body?.barcode).replace(/\s+/g, "");
    const typedSku = asText(req.body?.sku);

    if (!barcode && !typedSku) {
      const [rows, returns] = await Promise.all([loadExpectedPairs(), loadExpectedReturns()]);
      return res.json({
        ok: true,
        pairs: sortExpectedPairs(rows.filter((row) => row.requestable)),
        returns: sortExpectedPairs(returns || []),
        returns_failed: !returns
      });
    }

    const [rows, returns, product] = await Promise.all([
      loadExpectedPairs(),
      loadExpectedReturns(),
      barcode ? lookupProductByBarcode(barcode) : { found: true, sku: typedSku, size: "" }
    ]);

    if (!product.found) {
      return res.json({ ok: true, found: false, reason: product.reason });
    }

    const products = [product, ...(product.alternatives || [])];
    const back = matchExpectedPairs(returns || [], products);

    return res.json({
      ok: true,
      found: true,
      sku: product.sku,
      size: product.size,
      ...matchExpectedPairs(rows, products),
      returns: back.exact,
      returns_same_sku: back.same_sku,
      returns_failed: !returns
    });
  } catch (error) {
    console.error("expected-pairs failed:", error);
    return res.status(500).json({ error: "Failed to look up the expected pairs", details: error.message });
  }
});

// One request per order at a time: a double click must not ask a store twice.
const pairLabelsInFlight = new Set();

/*
 * The pair is on the table: receive it and get its label, by the road its
 * order needs - ask the store, make it ourselves (Labels On Contract), or
 * fetch it from the marketplace.
 */
app.post("/api/expected-pairs/request-label", async (req, res) => {
  const recordId = asText(req.body?.order_record_id);

  if (!/^rec[A-Za-z0-9]{14}$/.test(recordId)) {
    return res.status(400).json({ error: "Missing or invalid order_record_id" });
  }

  if (pairLabelsInFlight.has(recordId)) {
    return res.status(409).json({ error: "This label is already being requested" });
  }

  pairLabelsInFlight.add(recordId);

  try {
    const orderRecord = await airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE).find(recordId);
    const fields = orderRecord.fields || {};
    const sellerCode = warehouseSellerOfOrder(fields, await warehouseSellerByRecordId());
    const row = expectedPairRow(orderRecord, sellerCode);

    if (!sellerCode || !first(fields["Linked Inventory Unit"])) {
      return res.status(409).json({ error: `${row.order_id} is not a pair from a warehouse seller` });
    }

    if (!row.requestable) {
      return res.status(409).json({ error: `${row.order_id}: ${row.state}` });
    }

    const marketplace = asText(fields["Marketplace"]);

    /*
     * Received, so the shipping rules see a pair in Huizen: no label limited
     * to what the seller's own country can post, and the label stays here
     * instead of going to the seller. Not for SE-00469, whose pairs are
     * scanned in the Italian warehouse.
     */
    if (sellerCode !== "SE-00469") {
      await airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE).update(recordId, { "Inbound Status": "Received" }, { typecast: true });
    }

    try {
      if (marketplace && marketplace !== "Woovin") {
        // label-after-arrival only knows Woovin and inbound batches; every
        // other marketplace has its label behind the ordinary request.
        await callPortal("/api/consignment/request-label", { order_record_id: recordId }, { timeoutMs: 90000 });
      } else {
        const result = await sendLabelRequestForUnfulfilledOrder(orderRecord);
        if (result?.batched) throw new Error("the shipping rules sent this order to an inbound batch, so no label was requested");
      }
    } catch (error) {
      // A store order can already say Requested Label while the question was
      // never posted. Label Error is the truth, and can be tried again.
      if (!marketplace) await markUnfulfilledOrderLabelError(recordId, error.message).catch(() => {});
      throw error;
    }

    console.log(`📦 ${row.order_id} (${sellerCode}) received by shoe box, label requested`);
    return res.json({ ok: true, order_id: row.order_id, channel: row.channel });
  } catch (error) {
    console.error(`expected-pairs label ${recordId} failed:`, error.message);
    return res.status(500).json({ error: "The label could not be requested", details: error.message });
  } finally {
    pairLabelsInFlight.delete(recordId);
    expectedPairsCache = { at: 0, rows: null };
  }
});

/*
 * Name and picture for a SKU, so the person scanning sees whether the box in
 * hand is the shoe on screen.
 *
 * Goes through the portal's resolver: SKU Master first, StockX on an exact
 * match only, and a SKU Master record is created for a code that did not
 * have one yet. `learn` is for a SKU typed in by hand - every size of it is
 * then stored with its barcodes, so the next box of that SKU just scans.
 */
app.post("/api/product-info", async (req, res) => {
  const sku = asText(req.body?.sku).toUpperCase();

  if (!sku) {
    return res.status(400).json({ error: "Missing sku" });
  }

  if (req.body?.learn) {
    callPortal("/api/internal/learn-barcodes", { sku }).catch((err) =>
      console.error("learn-barcodes failed:", { sku, error: err.message })
    );
  }

  try {
    const data = await callPortal("/api/internal/resolve-sku", { sku });
    const result = data?.results?.[sku] || { ok: false, reason: "not_found" };

    return res.status(200).json({ sku, ...result });
  } catch (error) {
    console.error("product-info failed:", { sku, error: error.message });

    return res.status(200).json({ sku, ok: false, reason: "lookup_failed" });
  }
});

/*
 * Returns: a pair coming back off a sale. The list and every rule live in
 * the Lojiq portal (admin/returns.js); this only passes the scan through, so
 * the person at the table answers one question - OK or flaw - and the
 * portal does the books, the payout and the stock.
 */
async function returnsCall(res, pathName, body) {
  try {
    const data = await callLojiq(pathName, body, { timeoutMs: 120000 });
    return res.status(data.ok ? 200 : data.httpStatus || 502).json(data);
  } catch (error) {
    console.error(`${pathName} failed:`, error.message);
    return res.status(502).json({ ok: false, error: error.message });
  }
}

app.post("/api/returns/match", (req, res) =>
  returnsCall(res, "/api/internal/returns/match", { sku: asText(req.body?.sku), size: asText(req.body?.size) })
);

app.post("/api/returns/open", (req, res) =>
  returnsCall(res, "/api/internal/returns/open", { q: asText(req.body?.q) })
);

app.post("/api/returns/receive", async (req, res) => {
  await returnsCall(res, "/api/internal/returns/receive", {
    id: asText(req.body?.id),
    verdict: asText(req.body?.verdict),
    then: asText(req.body?.then),
    note: asText(req.body?.note),
    barcode: asText(req.body?.barcode),
    by: asText(req.body?.by) || "WMS"
  });
  expectedReturnsCache = { at: 0, rows: null };
});

/*
 * Partners: sellers who keep pairs in our warehouse.
 *
 * Marked by a Default VAT Type on Sellers Database - the field exists only
 * for this, and it is also the VAT type their pairs get at intake.
 */
async function getPartnerOptions() {
  const records = await airtable(AIRTABLE_SELLERS_TABLE)
    .select({
      fields: ["Full Name", "Seller ID", "Default VAT Type", "Forwarding Fee"],
      filterByFormula: `NOT({Default VAT Type} = BLANK())`,
      sort: [{ field: "Full Name", direction: "asc" }]
    })
    .all();

  return records
    .map((record) => ({
      id: record.id,
      label: asText(record.fields["Full Name"]) || asText(record.fields["Seller ID"]),
      seller_id: asText(record.fields["Seller ID"]),
      vat_type: asText(record.fields["Default VAT Type"]),
      forwarding_fee: Number(record.fields["Forwarding Fee"]) || 0
    }))
    .filter((option) => option.seller_id);
}

app.get("/api/partners", async (_req, res) => {
  try {
    return res.status(200).json({ ok: true, partners: await getPartnerOptions() });
  } catch (error) {
    console.error("partners failed:", error);
    return res.status(500).json({ error: "Failed to load partners", details: error.message });
  }
});

// Pass a partner-stock refusal through with its own status and reasons.
function sendPortalAnswer(res, data, fallbackError) {
  if (data?.ok) return res.status(200).json(data);

  return res.status(data?.httpStatus && data.httpStatus >= 400 ? data.httpStatus : 500).json({
    ok: false,
    errors: Array.isArray(data?.errors) && data.errors.length ? data.errors : [fallbackError],
    // The portal's own reason behind a bare "Intake failed", for the screen.
    details: data?.details || undefined
  });
}

const PARTNER_INTAKE_MODES = {
  Consignment: "consignment",
  Forwarding: "forwarding",
  Both: "both"
};

/*
 * A partner parcel: every pair into Supabase partner_stock, nothing into
 * Incoming Stock or Inventory Units. Listed pairs are on consignment within
 * one sync round; a unit only appears when a pair sells or is sent on.
 *
 * The parcel's placeholder row in Incoming Stock, made when the parcel was
 * received, is still marked Verified, so that log keeps showing which parcels
 * were checked. It carries no SKU, so nothing downstream acts on it.
 */
app.post("/api/submit-partner-intake", async (req, res) => {
  try {
    const trackingNumber = asText(req.body?.tracking_number);
    const mode = PARTNER_INTAKE_MODES[asText(req.body?.type)];
    const sellerRecordId = asText(req.body?.seller_record_id);
    const items = Array.isArray(req.body?.items) ? req.body.items : [];

    if (!trackingNumber) return res.status(400).json({ ok: false, errors: ["Missing tracking number"] });
    if (!mode) return res.status(400).json({ ok: false, errors: ["Pick Consignment, Forwarding or both"] });
    if (!sellerRecordId) return res.status(400).json({ ok: false, errors: ["Pick the partner"] });

    const data = await callPortal(
      "/api/internal/partner-stock/intake",
      {
        seller_record_id: sellerRecordId,
        mode,
        tracking_number: trackingNumber,
        // A closed box: the parcel goes on unopened, one row for the box.
        box: req.body?.box === true,
        append: Boolean(req.body?.append),
        items: items.map((item) => ({
          barcode: asText(item.gtin),
          sku: asText(item.sku),
          size: asText(item.size),
          quantity: Number(item.quantity),
          partner_price: item.partner_price,
          markup: item.markup,
          // What the partner pays us to send this pair on. Left empty here
          // means his own standard fee, which the portal fills in.
          forwarding_fee: item.forwarding_fee
        }))
      },
      { timeoutMs: 60000 }
    );

    if (!data?.ok) return sendPortalAnswer(res, data, "Intake failed");

    try {
      const placeholders = await airtable(AIRTABLE_INCOMING_STOCK_TABLE)
        .select({
          filterByFormula: `AND(
            TRIM({Tracking Number} & '') = '${escapeFormulaValue(trackingNumber)}',
            TRIM({SKU} & '') = ''
          )`,
          maxRecords: 1
        })
        .firstPage();

      if (placeholders[0]) {
        await airtable(AIRTABLE_INCOMING_STOCK_TABLE).update(placeholders[0].id, {
          "Status": "Verified",
          "Verified At": new Date().toISOString(),
          "Supplier": [sellerRecordId]
        });
      }
    } catch (logError) {
      // The pairs are in; a parcel log that did not update is not worth
      // failing the intake over.
      console.error("submit-partner-intake: parcel log not updated:", logError.message);
    }

    return res.status(200).json(data);
  } catch (error) {
    console.error("submit-partner-intake failed:", error);
    return res.status(500).json({ ok: false, errors: ["Intake failed"], details: error.message });
  }
});

app.get("/api/partner-stock", async (req, res) => {
  try {
    const statuses = asText(req.query?.statuses || "in_stock")
      .split(",")
      .map((status) => status.trim())
      .filter(Boolean);

    const data = await callPortal("/api/internal/partner-stock/list", {
      seller_record_id: asText(req.query?.seller_record_id),
      statuses,
      sku: asText(req.query?.sku)
    }, { timeoutMs: 60000 });

    return sendPortalAnswer(res, data, "Could not load partner stock");
  } catch (error) {
    console.error("partner-stock list failed:", error);
    return res.status(500).json({ ok: false, errors: ["Could not load partner stock"], details: error.message });
  }
});

app.post("/api/partner-stock/update", async (req, res) => {
  try {
    const data = await callPortal("/api/internal/partner-stock/update", {
      seller_record_id: asText(req.body?.seller_record_id),
      ids: Array.isArray(req.body?.ids) ? req.body.ids : [],
      changes: req.body?.changes || {}
    }, { timeoutMs: 60000 });

    return sendPortalAnswer(res, data, "Update failed");
  } catch (error) {
    console.error("partner-stock update failed:", error);
    return res.status(500).json({ ok: false, errors: ["Update failed"], details: error.message });
  }
});

/*
 * Direct: stock we bought ourselves, straight into Inventory Units.
 *
 * Built, but off until DIRECT_INTAKE_ENABLED=true on this service. When it is
 * on: pick Direct, the seller it was bought from, and a purchase price per
 * line, and every pair becomes an Available unit on submit.
 */
const DIRECT_INTAKE_ENABLED = /^(1|true|yes|on)$/i.test(process.env.DIRECT_INTAKE_ENABLED || "");

app.get("/api/direct-intake-status", (_req, res) => {
  res.json({ enabled: DIRECT_INTAKE_ENABLED });
});

app.post("/api/submit-direct-intake", async (req, res) => {
  if (!DIRECT_INTAKE_ENABLED) {
    return res.status(403).json({ ok: false, errors: ["Direct intake is not switched on yet"] });
  }

  try {
    const trackingNumber = asText(req.body?.tracking_number);
    const sellerRecordId = asText(req.body?.seller_record_id);
    const items = Array.isArray(req.body?.items) ? req.body.items : [];
    const errors = [];

    if (!sellerRecordId) errors.push("Pick the seller it was bought from");
    if (!items.length) errors.push("No items");

    const lines = items.map((item) => ({
      gtin: asText(item.gtin),
      sku: asText(item.sku).toUpperCase(),
      size: asText(item.size),
      quantity: Number(item.quantity),
      price: Number(String(item.partner_price ?? "").replace(",", "."))
    }));

    for (const line of lines) {
      const name = `${line.sku || "?"} / ${line.size || "?"}`;
      if (!line.sku || !line.size) errors.push(`${name}: SKU and size are required`);
      if (!Number.isInteger(line.quantity) || line.quantity < 1) errors.push(`${name}: invalid quantity`);
      if (!(line.price > 0)) errors.push(`${name}: purchase price is required`);
    }

    if (errors.length) return res.status(400).json({ ok: false, errors });

    const seller = await airtable(AIRTABLE_SELLERS_TABLE).find(sellerRecordId);
    const vatType = asText(seller.fields["Default VAT Type"]) || "Margin";

    // Names and brands from the catalogue, so the units are not nameless.
    const catalogue = await callPortal("/api/internal/resolve-sku", {
      skus: [...new Set(lines.map((line) => line.sku))].slice(0, 50)
    }).catch(() => ({ results: {} }));
    const today = new Date().toISOString().split("T")[0];

    const fieldsList = lines.flatMap((line) =>
      Array.from({ length: line.quantity }, () => {
        const product = catalogue?.results?.[line.sku] || {};

        const fields = {
          "Product Name": asText(product.product_name),
          "Brand": asText(product.brand),
          "SKU": line.sku,
          "Size": line.size,
          "VAT Type": vatType,
          "Purchase Price": line.price,
          "Payment Note": String(line.price),
          "Purchase Date": today,
          "Seller ID": [sellerRecordId],
          "Ticket Number": trackingNumber,
          "Type": "Direct",
          "Source": "Regular",
          "Verification Status": "Verified",
          "Payment Status": "To Pay",
          "Availability Status": "Available",

          // Bought outright and on our shelf from this moment: the seller on
          // the unit is where it came from, not someone who still ships it
          // or gets paid for it twice. See isOwnStockUnit.
          "Own Stock?": true
        };

        if (line.gtin) fields["Product GTIN"] = line.gtin;

        return { fields };
      })
    );

    let created = 0;

    for (let i = 0; i < fieldsList.length; i += 10) {
      const records = await airtable(AIRTABLE_INVENTORY_UNITS_TABLE).create(fieldsList.slice(i, i + 10));
      created += records.length;
    }

    return res.status(200).json({ ok: true, units_created: created });
  } catch (error) {
    console.error("submit-direct-intake failed:", error);
    return res.status(500).json({ ok: false, errors: ["Direct intake failed"], details: error.message });
  }
});

/*
 * Store one label PDF and hand back its address.
 *
 * For the Lojiq Admin portal, which adds labels to a forward after the fact
 * and has no R2 keys of its own.
 */
/*
 * Labels for a partner's own parcels (the Lojiq portal's Partner Labels).
 *
 * A partner sometimes ships a parcel himself and asks us for the label: it
 * goes out from our own sender address, on our contract, and he is charged
 * for it afterwards. Nothing in Airtable is involved - the portal keeps the
 * request and the money in Supabase and asks here only for the labels.
 *
 * One parcel per box, each with its own label and tracking number. Behind
 * COUNTER_OFFERS_SECRET, because every label made here is paid by us.
 *
 * dry: everything decided (method per box, sender, Sendcloud's quoted
 * price), nothing made - the admin looks before anything is spent.
 *
 * The sender is Lojiq Plug & Play Fulfillment (432314);
 * SENDCLOUD_PARTNER_SENDER_ADDRESS_ID overrides it.
 */
const PARTNER_LABEL_CARRIERS = ["UPS", "DPD"];

// A box's size in cm: null when not given, false when only half given.
function partnerBoxSize(box = {}) {
  const parts = [box.length_cm, box.width_cm, box.height_cm];
  if (parts.every((v) => v === undefined || v === null || v === "")) return null;
  const [length, width, height] = parts.map(Number);
  if (![length, width, height].every((v) => v >= 1 && v <= 300)) return false;
  return { length, width, height };
}

function partnerLabelAddress(input = {}) {
  const country = asText(input.country).toUpperCase();
  const address = {
    name: asText(input.name),
    company: asText(input.company),
    address1: asText(input.street),
    houseNumber: asText(input.house_number),
    address2: asText(input.address2),
    city: asText(input.city),
    postalCode: asText(input.postal_code),
    country,
    email: asText(input.email),
    phone: asText(input.phone)
  };

  const missing = [];
  if (!address.name && !address.company) missing.push("name");
  if (!address.address1) missing.push("street");
  if (!address.houseNumber) missing.push("house number");
  if (!address.postalCode) missing.push("postcode");
  if (!address.city) missing.push("city");
  if (!/^[A-Z]{2}$/.test(country)) missing.push("country (two letters)");

  return { address, missing };
}

app.post("/api/partner-labels/create", async (req, res) => {
  if (turumCallRefused(req)) return res.status(401).json({ ok: false, error: "Unauthorized" });

  const dry = req.body?.dry === true;
  const reference = sanitizeFileName(asText(req.body?.reference)) || "LBL";
  const carrier = asText(req.body?.carrier).toUpperCase();
  const boxes = Array.isArray(req.body?.boxes) ? req.body.boxes : [];
  const { address, missing } = partnerLabelAddress(req.body?.address);

  const problems = [...missing.map((field) => `The address has no ${field}.`)];
  if (!PARTNER_LABEL_CARRIERS.includes(carrier)) problems.push("Choose UPS or DPD.");
  if (!boxes.length || boxes.length > 20) problems.push("Give between 1 and 20 boxes.");
  if (boxes.some((box) => !(Number(box?.weight_kg) > 0) || Number(box?.weight_kg) > 70)) problems.push("Every box needs a weight between 0 and 70 kg.");
  if (boxes.some((box) => partnerBoxSize(box) === false)) problems.push("A box size needs length, width and height, each between 1 and 300 cm.");
  if (problems.length) return res.status(400).json({ ok: false, error: problems.join(" ") });

  // Lojiq Plug & Play Fulfillment (Dario, 14-10-2026): the account default
  // sender made UPS refuse the announcement. The env still overrides it.
  const senderAddressId = asText(process.env.SENDCLOUD_PARTNER_SENDER_ADDRESS_ID) || "432314";

  // UPS refuses a parcel without an e-mail. The receiver's when he gave one,
  // else ours - as with the phone - so a carrier message reaches someone.
  if (!address.email) address.email = asText(process.env.SENDCLOUD_PARTNER_FALLBACK_EMAIL) || asText(WAREHOUSE_EMAIL);
  if (!address.email && carrier === "UPS") {
    return res.status(400).json({ ok: false, error: "UPS needs an e-mail for this address. Fill one in, or set SENDCLOUD_PARTNER_FALLBACK_EMAIL on the WMS." });
  }

  try {
    // Method per box: the weight band decides the method, so boxes differ.
    const plan = [];
    for (const box of boxes) {
      const weightKg = Number(box.weight_kg);
      const method = await findSendcloudShippingMethod({ carrier, toCountry: address.country, senderAddressId, weightKg });
      const lane = (method.raw?.countries || []).find((c) => asText(c.iso_2).toUpperCase() === address.country);
      plan.push({ weightKg, size: partnerBoxSize(box), method, quotedPrice: lane?.price ?? null });
    }

    // UPS goes on 352123, the contract of this sender's brand: the first
    // label (14-10-2026) worked on it, while 352122 with the account default
    // was refused. Two are active for NL, so "the first one" is not safe.
    const pinned = carrier === "UPS" ? asText(process.env.SENDCLOUD_PARTNER_UPS_CONTRACT_ID) || "352123" : "";
    const contractId = pinned
      || (senderAddressId ? await pickSendcloudContract(carrier, await sendcloudSenderCountry(senderAddressId)) : null);

    if (dry) {
      return res.status(200).json({
        ok: true,
        dry: true,
        carrier,
        sender: senderAddressId || "account default",
        contract: contractId,
        senderAddresses: await listSendcloudSenderAddresses().catch((error) => ({ error: error.message })),
        boxes: plan.map((p) => ({ weight_kg: p.weightKg, size_cm: p.size, method: `${p.method.name} (#${p.method.id})`, quoted_price: p.quotedPrice })),
        ship_to: { ...address, phone: address.phone || SENDCLOUD_MARKETPLACE_FALLBACK_PHONE }
      });
    }

    /*
      Box by box. A box that fails stops the rest, and what was made before
      it is handed back all the same: those labels exist and are paid for,
      so the portal must keep them.
    */
    const made = [];
    for (let i = 0; i < plan.length; i += 1) {
      try {
        const sendcloud = await createSendcloudLabel({
          customerAddress: address,
          shippingOptionCode: plan[i].method.id,
          orderId: `${reference}-${i + 1}`,
          storeName: "",
          shopifyOrderNumber: "",
          senderAddressId,
          weightKg: plan[i].weightKg,
          fallbackPhone: SENDCLOUD_MARKETPLACE_FALLBACK_PHONE,
          contractId,
          carrier,
          dimensionsCm: plan[i].size
        });

        const pdf = await fetchBuffer(sendcloud.labelUrl, {
          Authorization: buildBasicAuthHeader(SENDCLOUD_PUBLIC_KEY, SENDCLOUD_SECRET_KEY)
        });

        // A name nobody can guess: the label carries the receiver's address.
        const key = `partner-labels/${reference}-${i + 1}-${globalThis.crypto.randomUUID()}.pdf`;
        const url = await uploadPdfToR2({ key, pdfBuffer: pdf });

        made.push({
          box: i + 1,
          weight_kg: plan[i].weightKg,
          tracking: sendcloud.trackingNumber,
          tracking_url: sendcloud.trackingUrl || "",
          label_url: url,
          method: plan[i].method.name,
          quoted_price: plan[i].quotedPrice
        });
      } catch (error) {
        console.error(`partner label ${reference} box ${i + 1} failed:`, error.message);
        return res.status(made.length ? 207 : 502).json({ ok: false, error: error.message, labels: made });
      }
    }

    console.log(`partner label ${reference}: ${made.length} ${carrier} label(s) to ${address.country}`);
    return res.status(200).json({ ok: true, carrier, labels: made });
  } catch (error) {
    console.error(`partner label ${reference} failed:`, error.message);
    return res.status(502).json({ ok: false, error: error.message });
  }
});

app.post("/api/upload-label-file", async (req, res) => {
  try {
    const [stored] = await storeLabelFiles(
      [{ filename: req.body?.file_name, data_url: req.body?.file_data_url, tracking: req.body?.tracking }],
      asText(req.body?.folder).replace(/[^a-z0-9-]/gi, "") || "labels"
    );

    return res.status(200).json({ ok: true, ...stored });
  } catch (error) {
    console.error("upload-label-file failed:", error.message);
    return res.status(error.statusCode || 500).json({ ok: false, error: error.message });
  }
});

app.post("/api/submit-inbound", async (req, res) => {
  try {
    const trackingNumber = asText(req.body?.tracking_number);
    const submittedType = asText(req.body?.type);
    const selectedPartyId = asText(req.body?.party_id);
    const selectedPartySource = asText(req.body?.party_source);
    const items = Array.isArray(req.body?.items) ? req.body.items : [];

    const typeToSave =
      submittedType === "Consignment" ||
      submittedType === "Forwarding" ||
      submittedType === "Regular"
        ? submittedType
        : null;
    const clientFieldValue =
      selectedPartySource === "merchant" && selectedPartyId
        ? [selectedPartyId]
        : [];
    
    const supplierFieldValue =
      selectedPartySource === "seller" && selectedPartyId
        ? [selectedPartyId]
        : [];

    if (!trackingNumber) {
      return res.status(400).json({ error: "Missing tracking_number" });
    }

    if (!items.length) {
      return res.status(400).json({ error: "No items provided" });
    }

    const now = new Date().toISOString();
    let createdCount = 0;
    let updatedCount = 0;

    const safeTracking = escapeFormulaValue(trackingNumber);

    const placeholderRecords = await airtable(AIRTABLE_INCOMING_STOCK_TABLE)
      .select({
        filterByFormula: `AND(
          TRIM({Tracking Number} & '') = '${safeTracking}',
          OR(
            {Product GTIN} = BLANK(),
            TRIM({Product GTIN} & '') = ''
          )
        )`,
        maxRecords: 1
      })
      .firstPage();

    let placeholderRecord = placeholderRecords[0] || null;

    const parcelReceivedAt = placeholderRecord?.fields?.["Received At"] || now;

    for (const item of items) {
      const gtin = asText(item.gtin);
      const sku = asText(item.sku);
      const size = asText(item.size);
      const quantity = Number(item.quantity) || 0;

      if (!gtin && (!sku || !size)) {
        throw new Error("One or more items are missing both Product GTIN and SKU/Size");
      }

      if (quantity <= 0) {
        throw new Error(`Invalid quantity for item ${gtin || `${sku} / ${size}`}`);
      }

      const safeGtin = escapeFormulaValue(gtin);
      const safeSku = escapeFormulaValue(sku);
      const safeSize = escapeFormulaValue(size);

      const existingRecords = await airtable(AIRTABLE_INCOMING_STOCK_TABLE)
        .select({
          filterByFormula: gtin
            ? `AND(
                TRIM({Tracking Number} & '') = '${safeTracking}',
                TRIM({Product GTIN} & '') = '${safeGtin}'
              )`
            : `AND(
                TRIM({Tracking Number} & '') = '${safeTracking}',
                OR(
                  {Product GTIN} = BLANK(),
                  TRIM({Product GTIN} & '') = ''
                ),
                TRIM({SKU} & '') = '${safeSku}',
                TRIM({Size} & '') = '${safeSize}'
              )`,
          maxRecords: 1
        })
        .firstPage();

      const existingRecord = existingRecords[0] || null;

      const receivedAtToUse =
        placeholderRecord?.fields?.["Received At"] ||
        existingRecord?.fields?.["Received At"] ||
        now;

      if (existingRecord) {
        await airtable(AIRTABLE_INCOMING_STOCK_TABLE).update(existingRecord.id, {
          "Tracking Number": trackingNumber,
          "Product GTIN": gtin || null,
          "SKU": sku,
          "Size": size,
          "Quantity": quantity,
          "Type": typeToSave,
          "Client": clientFieldValue,
          "Supplier": supplierFieldValue,
          "Status": "Verified",
          "Verified At": now,
          "Received At": receivedAtToUse
        });

        updatedCount += 1;
        continue;
      }

      if (placeholderRecord) {
        await airtable(AIRTABLE_INCOMING_STOCK_TABLE).update(placeholderRecord.id, {
          "Tracking Number": trackingNumber,
          "Product GTIN": gtin || null,
          "SKU": sku,
          "Size": size,
          "Quantity": quantity,
          "Type": typeToSave,
          "Client": clientFieldValue,
          "Supplier": supplierFieldValue,
          "Status": "Verified",
          "Verified At": now,
          "Received At": receivedAtToUse
        });

        updatedCount += 1;
        placeholderRecord = null;
        continue;
      }

      await airtable(AIRTABLE_INCOMING_STOCK_TABLE).create({
        "Tracking Number": trackingNumber,
        "Product GTIN": gtin || null,
        "SKU": sku,
        "Size": size,
        "Quantity": quantity,
        "Type": typeToSave,
        "Client": clientFieldValue,
        "Supplier": supplierFieldValue,
        "Status": "Verified",
        "Verified At": now,
        "Received At": parcelReceivedAt
      });

      createdCount += 1;
    }

    return res.status(200).json({
      ok: true,
      created_count: createdCount,
      updated_count: updatedCount
    });
  } catch (error) {
    console.error("submit-inbound failed:", error);
    return res.status(500).json({
      error: "Failed to submit inbound parcel",
      details: error.message
    });
  }
});

app.post("/api/receive-parcel", async (req, res) => {
  let matchedOrderRecordId = "";
  let matchedOrderId = "";

  try {
    const trackingNumber = asText(req.body?.tracking_number);

    if (!trackingNumber) {
      return res.status(400).json({ error: "Missing tracking_number" });
    }

    const now = new Date().toISOString();
    const safeTracking = escapeFormulaValue(trackingNumber);

    // 0. First check Incoming Returns
    const incomingReturnRecord = await findIncomingReturnByTrackingNumber(trackingNumber);
    
    if (incomingReturnRecord) {
      const currentStatus = asText(incomingReturnRecord.fields["Return Status"]);
    
      if (currentStatus === "Received") {
        return res.status(200).json({
          message: "Return already received",
          exists: true,
          flow_type: "return",
          already_received: true,
          return_record_id: incomingReturnRecord.id
        });
      }
    
      await airtable(AIRTABLE_RETURNS_TABLE).update(incomingReturnRecord.id, {
        "Return Status": "Received",
        "Received At": now
      });
    
      return res.status(200).json({
        message: "Return received",
        exists: true,
        flow_type: "return",
        already_received: false,
        return_record_id: incomingReturnRecord.id
      });
    }

    // 1. First check Incoming Stock (existing behavior)
    const incomingRecords = await airtable(AIRTABLE_INCOMING_STOCK_TABLE)
      .select({
        filterByFormula: `TRIM({Tracking Number} & '') = '${safeTracking}'`,
        maxRecords: 1
      })
      .firstPage();

    if (incomingRecords.length > 0) {
      await airtable(AIRTABLE_INCOMING_STOCK_TABLE).update(incomingRecords[0].id, {
        "Status": "Received",
        "Received At": now
      });

      return res.json({
        message: "Parcel updated",
        exists: true
      });
    }

    // 2. If not found in Incoming Stock, check Unfulfilled Orders Log
    const unfulfilledRecords = await airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE)
      .select({
        fields: [
          "Order ID",
          "Fulfillment Status",
          "StockX Tracking Number",
          "GOAT Tracking Number",
          "Client",
          "Shopify Order ID",
          "Shopify Order Number",
          "Store Name",
          "Product Name",
          "SKU",
          "Size",
          "Shipping Label",
          "Tracking Number",
          "Linked Seller ID",
          "Claimed Seller ID",
          "Inbound Tracking Number",
          "Inbound Status",
          "Inbound Batch",
          "Linked Inventory Unit",
          "Marketplace"
        ],
        filterByFormula: `OR(
          TRIM({StockX Tracking Number} & '') = '${safeTracking}',
          TRIM({GOAT Tracking Number} & '') = '${safeTracking}',
          TRIM({Inbound Tracking Number} & '') = '${safeTracking}'
        )`
      })
      .all();

    /*
     * A pair that came to us so we can send it on.
     *
     * A marketplace consignor outside DPD's reach ships to the warehouse
     * with our own label; this scan is the moment it lands. From here the
     * order is an ordinary one: the marketplace's own label is fetched, it
     * goes to Ready to Ship, and Pack & Ship picks it up.
     *
     * Before the label request below, because that one asks a store for a
     * label - and here the label is already waiting at the marketplace.
     */
    const arrivedForOrders = unfulfilledRecords.filter(
      (record) => asText(record.fields["Inbound Tracking Number"]) === trackingNumber
    );

    /*
     * NEW - an inbound box: the checklist comes first.
     *
     * A box holds several orders on one tracking (or one order that went in
     * a named batch). Nothing is received on the scan itself: the answer is
     * the list of pairs that should be in the box, and the warehouse ticks
     * each one off on Receive Parcels - in the box, missing, or in the box
     * with a problem (damaged, flawed, wrong size...). Only then does
     * POST /api/inbound-batch/check receive the pairs and fetch their labels.
     */
    if (arrivedForOrders.length > 1 || arrivedForOrders.some((r) => asText(r.fields["Inbound Batch"]))) {
      const open = arrivedForOrders.filter((r) => asText(r.fields["Inbound Status"]) !== "Received");

      if (!open.length) {
        return res.status(200).json({
          message: `Box ${trackingNumber} was already checked in: all ${arrivedForOrders.length} pair(s) are Received.`,
          exists: true
        });
      }

      return res.status(200).json({
        flow_type: "inbound_batch_checklist",
        exists: true,
        tracking_number: trackingNumber,
        batch: asText(arrivedForOrders[0].fields["Inbound Batch"]),
        items: arrivedForOrders.map((r) => ({
          order_record_id: r.id,
          order_id: asText(r.fields["Order ID"]),
          product_name: asText(r.fields["Product Name"]),
          sku: asText(r.fields["SKU"]),
          size: asText(r.fields["Size"]),
          channel: asText(r.fields["Marketplace"]) || asText(r.fields["Store Name"]),
          cancelled: ["Cancelled", "Returned"].includes(asText(r.fields["Fulfillment Status"])),
          received: asText(r.fields["Inbound Status"]) === "Received"
        }))
      });
    }
    const arrivedForOrder = arrivedForOrders[0];

    if (arrivedForOrder) {
      const orderId = asText(arrivedForOrder.fields["Order ID"]) || arrivedForOrder.id;

      matchedOrderRecordId = arrivedForOrder.id;
      matchedOrderId = orderId;

      /*
       * The order died while the pair was on its way: the buyer cancelled,
       * and we took the pair in anyway (order-decision take_in) or he had
       * already posted it. There is no buyer to fetch a label for - asking
       * the marketplace would print a label for a sale that no longer
       * exists. The pair is a return now, closed by the Returns scan.
       */
      const deadStatus = asText(arrivedForOrder.fields["Fulfillment Status"]);

      if (["Cancelled", "Returned"].includes(deadStatus)) {
        await airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE).update(arrivedForOrder.id, {
          "Inbound Status": "Received"
        });

        return res.status(200).json({
          message: `${orderId} is ${deadStatus}: no label to fetch. This pair is a return - scan it under Returns.`,
          exists: true,
          flow_type: "marketplace_inbound_cancelled",
          matched_unfulfilled_order: true,
          order_id: orderId,
          label_ready: false
        });
      }

      await airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE).update(arrivedForOrder.id, {
        "Inbound Status": "Received"
      });

      /*
       * The portal holds the marketplace tokens, so it runs the errand: it
       * fetches the label, hands it to this service to store, and the order
       * moves on. A failure here is worth saying out loud rather than
       * swallowing - the pair is on the table and somebody is waiting to
       * pack it.
       */
      const fetched = await callPortal("/api/internal/marketplace/label-after-arrival", {
        order_record_id: arrivedForOrder.id
      }).catch((error) => ({ ok: false, error: error.message }));

      return res.status(200).json({
        message: fetched?.ok === false
          ? `${orderId} received, but its shipping label could not be fetched: ${fetched.error || "unknown reason"}`
          : `${orderId} received - shipping label fetched, ready to pack`,
        exists: true,
        flow_type: "marketplace_inbound",
        matched_unfulfilled_order: true,
        order_id: orderId,
        label_ready: fetched?.ok !== false
      });
    }

    if (unfulfilledRecords.length > 0) {
      const nonAllowedStatusRecord = unfulfilledRecords.find((record) => {
        const fulfillmentStatus = asText(record.fields["Fulfillment Status"]);
        return !["Awaiting Label", "Allocated"].includes(fulfillmentStatus);
      });

      if (nonAllowedStatusRecord) {
        const orderId = asText(nonAllowedStatusRecord.fields["Order ID"]) || nonAllowedStatusRecord.id;
        const fulfillmentStatus = asText(nonAllowedStatusRecord.fields["Fulfillment Status"]);
      
        return res.status(400).json({
          error: `The Order ${orderId} has Fulfillment Status "${fulfillmentStatus}" and cannot request a label through this scan flow`
        });
      }

      // Only process first match safely
      const orderRecord = unfulfilledRecords[0];
      const orderFields = orderRecord.fields || {};
      const orderId = asText(orderFields["Order ID"]) || orderRecord.id;

      matchedOrderRecordId = orderRecord.id;
      matchedOrderId = orderId;

      const clientId = first(orderFields["Client"]);
      if (!clientId) {
        throw new Error(`The Order ${orderId} has no linked Client`);
      }

      const merchantRecord = await airtable(AIRTABLE_MERCHANTS_TABLE).find(clientId);
      const merchantFields = merchantRecord.fields || {};
      
      const labelsOnContract = !!merchantFields["Labels On Contract?"];
      const labelRequestChannelId = asText(merchantFields["Label Request Channel ID"]);

      if (!labelsOnContract) {
        if (!labelRequestChannelId) {
          throw new Error(`Missing Label Request Channel ID for merchant linked to order ${orderId}`);
        }
      
        if (!APP_PUBLIC_BASE_URL) {
          throw new Error("Missing APP_PUBLIC_BASE_URL");
        }
      
        const productName = asText(orderFields["Product Name"]);
        const sku = asText(orderFields["SKU"]);
        const size = asText(orderFields["Size"]);
        const shopifyOrderNumber = asText(orderFields["Shopify Order Number"]);
        const labelRequestUrl = `${asText(APP_PUBLIC_BASE_URL).replace(/\/$/, "")}/label-request.html?record_id=${encodeURIComponent(orderRecord.id)}`;
      
        await airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE).update(orderRecord.id, {
          "Fulfillment Status": "Requested Label",
          "Label Error Message": null
        });

        const sellerCountryCode = await getSellerCountryCodeFromOrderFields(orderFields);

        const { preferredCourier, instructionText } =
          await getPreferredCourierForCountryCode(sellerCountryCode);
        
        const courierInstruction =
          instructionText ||
          (preferredCourier ? `Please provide a ${preferredCourier} label.` : "");
        
        await postLabelRequestToDiscordBot({
          channelId: labelRequestChannelId,
          recordId: orderRecord.id,
          orderId,
          shopifyOrderNumber,
          productName,
          sku,
          size,
          storeName: asText(orderFields["Store Name"]) || asText(merchantFields["Store Name"]),
          labelRequestUrl,
          sellerCountryCode,
          preferredCourier,
          courierInstruction
        });
      
        return res.status(200).json({
          message: `Label request registered for ${orderId}`,
          exists: false,
          matched_unfulfilled_order: true,
          order_id: orderId,
          label_request_url: labelRequestUrl
        });
      }

      const { carrier, shopifyFulfillment } = await createContractStoreLabel({
        orderRecord,
        merchantFields
      });

      return res.status(200).json({
        message: `Label is requested for ${orderId} successfully`,
        exists: false,
        matched_unfulfilled_order: true,
        order_id: orderId,
        carrier,
        shopify: shopifyFulfillment
      });
    }

    // 3. Fallback: no direct Incoming Stock yet.
    // Let the user try Manual Stock Input first.
    return res.status(200).json({
      message: `No order found for tracking ${trackingNumber}. Scan the barcode on the shoe box, or use Manual Stock Input below.`,
      exists: false,
      no_match: true,
      tracking_number: trackingNumber
    });
  } catch (error) {
    console.error(error);

    if (matchedOrderRecordId) {
      try {
        await markUnfulfilledOrderLabelError(matchedOrderRecordId, error.message);
      } catch (updateError) {
        console.error("Failed to write label error back to Airtable:", updateError);
      }
    }

    return res.status(500).json({
      error: matchedOrderId
        ? `Label generation failed for ${matchedOrderId}`
        : "Failed to process parcel",
      details: error.message
    });
  }
});

/* The other open requests one label of this store may cover - sharedLabel.js. */
async function otherOpenLabelRequests(record) {
  if (asText(record.fields?.["Marketplace"]) || !first(record.fields?.["Linked Seller ID"])) return [];

  const rows = await airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE)
    .select({ filterByFormula: "AND({Fulfillment Status} = 'Requested Label', {Tracking Number} = '')" })
    .all();

  return labelCanAlsoCover(record, rows);
}

app.get("/api/label-request-order/:recordId", async (req, res) => {
  try {
    const recordId = asText(req.params?.recordId);

    if (!recordId) {
      return res.status(400).json({ error: "Missing recordId" });
    }

    const orderType = await resolveLabelRequestType(
      recordId,
      req.query?.type
    );

    if (orderType === "member_wtb") {
      const order = await fetchKickzMemberWtbLabelRequest(recordId);

      // Answered rather than assumed, so the page can lay itself out
      // for the right kind of order even when the link said nothing.
      return res.status(200).json({
        ok: true,
        order_type: orderType,
        order
      });
    }

    const record = await getUnfulfilledOrderRecordById(recordId);
    const fields = record.fields || {};

    // Nothing to offer is how the page always was, so a failed look is that.
    const others = await otherOpenLabelRequests(record).catch((error) => {
      console.error(`Could not look for other label requests next to ${recordId}:`, error.message);
      return [];
    });

    return res.status(200).json({
      ok: true,
      order_type: orderType,
      also_open: others.map((row) => ({
        record_id: row.id,
        order_id: asText(row.fields["Order ID"]) || row.id,
        shopify_order_number: asText(row.fields["Shopify Order Number"]),
        product_name: asText(row.fields["Product Name"]),
        sku: asText(row.fields["SKU"]),
        size: asText(row.fields["Size"])
      })),
      order: {
        record_id: record.id,
        order_id: asText(fields["Order ID"]),
        shopify_order_number: asText(fields["Shopify Order Number"]),
        product_name: asText(fields["Product Name"]),
        size: asText(fields["Size"]),
        sku: asText(fields["SKU"]),
        store_name: asText(fields["Store Name"]),
        fulfillment_status: asText(fields["Fulfillment Status"]),
        tracking_number: asText(fields["Tracking Number"])
      }
    });
  } catch (error) {
    console.error("label-request-order failed:", error);
    return res.status(500).json({
      error: "Failed to load label request order",
      details: error.message
    });
  }
});

// Whether this server can read and edit a label at all. Carries no data.
app.get("/api/label-sender/status", async (req, res) => {
  try {
    const pdf = await PDFDocument.create();
    pdf.addPage([288, 432]);
    let pages = 0;
    await renderPages(Buffer.from(await pdf.save()), () => { pages += 1; });

    return res.json({ ok: pages === 1, commit: (process.env.RENDER_GIT_COMMIT || "").slice(0, 7) });
  } catch (error) {
    console.error("label-sender status failed:", error);
    return res.status(500).json({ ok: false, error: error.message });
  }
});

/*
 * Wraps a route that makes or stores a label: requests for pairs of the same
 * box run one after the other - see parcelQueue.js. The route reads its order
 * again when its turn comes, so it sees the label the one before it made.
 */
const inParcelQueue = createParcelQueue();

function oneParcelAtATime(handler) {
  return async (req, res) => {
    const recordId = asText(req.body?.record_id);
    let key = "";

    if (/^rec[A-Za-z0-9]{14}$/.test(recordId)) {
      const record = await airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE).find(recordId).catch(() => null);
      const marketplace = asText(record?.fields?.["Marketplace"]).toLowerCase();

      // A claimed marketplace deal goes to the portal, which comes back here
      // with the label while this request is still open. Waiting on ourselves.
      const viaPortal =
        req.path === "/api/request-label" &&
        asText(req.body?.source) !== "marketplace" &&
        marketplace &&
        marketplace !== "bol";

      key = viaPortal ? "" : parcelKey(record?.fields);
    }

    return inParcelQueue(key, () => handler(req, res));
  };
}

app.post("/api/label-request-submit", oneParcelAtATime(async (req, res) => {
  // Read by the catch below, which must not write onto a record that
  // is not in this table. Set before anything can throw.
  let isMemberWtbRequest = asText(req.body?.type) === "member_wtb";

  try {
    const recordId = asText(req.body?.record_id);
    const trackingNumber = asText(req.body?.tracking_number);
    const fileName = asText(req.body?.file_name);
    const fileDataUrl = asText(req.body?.file_data_url);

    if (!recordId) {
      return res.status(400).json({ error: "Missing record_id" });
    }

    /*
     * Required, except where nobody has one to give.
     *
     * Every flow that reaches here through a store or a consignor produces
     * the label itself, so a missing tracking number means a caller made a
     * mistake and should be told - that guard stays exactly as it was.
     *
     * A marketplace label is the exception. Woovin books the parcel on its
     * own carrier account and exposes no tracking number anywhere: not in
     * the order, not in the webhook, not in their dashboard. We read what
     * we can off the label itself, and when the carrier draws the number
     * rather than writing it there is nothing to read. Refusing the label
     * over that would leave a consignor unable to ship at all, which is a
     * far worse outcome than a blank column.
     */
    const isMarketplaceLabel = asText(req.body?.type) === "marketplace";

    if (!trackingNumber && !isMarketplaceLabel) {
      return res.status(400).json({ error: "Missing tracking_number" });
    }

    if (!fileName) {
      return res.status(400).json({ error: "Missing file_name" });
    }

    if (!fileDataUrl) {
      return res.status(400).json({ error: "Missing file_data_url" });
    }

    const orderType = await resolveLabelRequestType(
      recordId,
      req.body?.type
    );

    isMemberWtbRequest = orderType === "member_wtb";

    if (isMemberWtbRequest) {
      await submitKickzMemberWtbLabel({
        recordId,
        trackingNumber,
        fileName,
        fileDataUrl,
        fileType: asText(req.body?.file_type)
      });

      // Kickz Caviar writes the label, the tracking number and the
      // timestamp; the automation on that timestamp then posts the label
      // to Discord. Nothing is written from here.
      return res.status(200).json({
        ok: true,
        message: "Label saved"
      });
    }

    const record = await getUnfulfilledOrderRecordById(recordId);
    const fields = record.fields || {};
    const orderId = asText(fields["Order ID"]) || record.id;

    const pdfBuffer = pdfBufferFromDataUrl(fileDataUrl);

    /*
      A marketplace that makes its own label makes one per order, for every
      pair in it. Shade #9613 was a hoodie and a pair of pants from Mikail:
      the label landed on the pants alone, and the hoodie sat on Allocated
      with no label and no word that it belonged in the same box. Same
      grouping as a label we buy ourselves (parcelSiblingOrders).
    */
    const siblings = isMarketplaceLabel
      ? await parcelSiblingOrders({ orderRecord: record, orderFields: fields })
      : [];

    // What the store ticked as travelling on this label too. Checked again
    // here: one of them may have got its own label since the page was opened.
    const ticked = isMarketplaceLabel || !Array.isArray(req.body?.also_record_ids)
      ? []
      : req.body.also_record_ids.map(asText).filter(Boolean);

    if (ticked.length) {
      const open = (await otherOpenLabelRequests(record)).filter((row) => ticked.includes(row.id));

      if (open.length !== new Set(ticked).size) {
        return res.status(409).json({
          error: "One of the ticked items no longer needs a label. Please reload the page and try again."
        });
      }

      siblings.push(...open);
    }

    await updateUnfulfilledOrderManualLabel({
      recordId,
      orderId,
      trackingNumber,
      pdfBuffer,
      originalFileName: fileName,
      siblingIds: siblings.map((row) => row.id)
    });

    return res.status(200).json({
      ok: true,
      message: siblings.length
        ? `Label saved for ${orderId} and ${siblings.map((row) => asText(row.fields?.["Order ID"]) || row.id).join(", ")}`
        : `Label saved for ${orderId}`
    });
  } catch (error) {
    console.error("label-request-submit failed:", error);

    const recordId = asText(req.body?.record_id);

    // A Member WTB id is not a row in Unfulfilled Orders Log, and an
    // Airtable record id resolves across the whole base - so without this
    // guard a failed manual upload would write its error onto whatever
    // that id happens to be.
    if (recordId && !isMemberWtbRequest) {
      try {
        await markUnfulfilledOrderLabelError(recordId, error.message);
      } catch (updateError) {
        console.error("Failed to save label request error:", updateError);
      }
    }

    return res.status(500).json({
      error: "Failed to submit manual label request",
      details: error.message
    });
  }
}));

app.get("/api/pack-ship-outbounds", async (_req, res) => {
  try {
    const outbounds = await getPackShipOutboundOptions();

    return res.status(200).json({
      ok: true,
      outbounds
    });
  } catch (error) {
    console.error("pack-ship-outbounds failed:", error);
    return res.status(500).json({
      error: "Failed to load pack & ship outbounds",
      details: error.message
    });
  }
});

app.get("/api/pack-ship-outbound/:id", async (req, res) => {
  try {
    const outboundId = asText(req.params?.id);
    const sourceTable = asText(req.query?.source_table);

    if (!outboundId) {
      return res.status(400).json({ error: "Missing outbound id" });
    }

    if (!sourceTable) {
      return res.status(400).json({ error: "Missing source_table" });
    }

    const outbound = await getPackShipOutboundDetails(outboundId, sourceTable);

    return res.status(200).json({
      ok: true,
      outbound
    });
  } catch (error) {
    console.error("pack-ship-outbound-details failed:", error);
    return res.status(500).json({
      error: "Failed to load outbound details",
      details: error.message
    });
  }
});

app.post("/api/submit-pack-ship", async (req, res) => {
  try {
    const outboundId = asText(req.body?.outbound_id);
    const sourceTable = asText(req.body?.source_table);
    const itemsPerParcel = asText(req.body?.items_per_parcel);
    const packedInventoryUnitIds = Array.isArray(req.body?.packed_inventory_unit_ids)
      ? req.body.packed_inventory_unit_ids.map((id) => asText(id)).filter(Boolean)
      : [];

    if (!outboundId) {
      return res.status(400).json({ error: "Missing outbound_id" });
    }

    if (!sourceTable) {
      return res.status(400).json({ error: "Missing source_table" });
    }

    if (!itemsPerParcel) {
      return res.status(400).json({ error: "Missing items_per_parcel" });
    }

    if (!packedInventoryUnitIds.length) {
      return res.status(400).json({ error: "No packed inventory unit ids provided" });
    }

    if (sourceTable === "unfulfilled_orders_log") {
      const [groupType, groupValue, storeName] = outboundId.split("||");
    
      if (!groupType || !groupValue) {
        return res.status(400).json({ error: "Invalid unfulfilled outbound_id" });
      }
    
      const groupFilter =
        groupType === "tracking"
          ? `TRIM({Tracking Number} & '') = '${escapeFormulaValue(groupValue)}'`
          : `TRIM({Shopify Order Number} & '') = '${escapeFormulaValue(groupValue)}'`;
    
      const records = await airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE)
        .select({
          fields: [
            "Shopify Order Number",
            "Tracking Number",
            "Store Name",
            "Fulfillment Status",
            "Shipping Status",
            "Linked Inventory Unit",
            "Inbound Status"
          ],
          filterByFormula: `AND(
            ${groupFilter},
            TRIM({Store Name} & '') = '${escapeFormulaValue(storeName || "")}',
            {Fulfillment Status} = 'Ready to Ship',
            OR(
              {Shipping Status} = BLANK(),
              TRIM({Shipping Status} & '') = '',
              {Shipping Status} = 'Pending'
            )
          )`
        })
        .all();
    
      const matchingRecordIds = [];
    
      for (const record of records) {
        const linkedIds = Array.isArray(record.fields["Linked Inventory Unit"])
          ? record.fields["Linked Inventory Unit"]
          : [];
    
        const inventoryUnitRecords = await Promise.all(
          linkedIds.map((id) => airtable(AIRTABLE_INVENTORY_UNITS_TABLE).find(id))
        );
    
        let hasWarehouseItem = arrivedAtWarehouse(record);
    
        for (const itemRecord of hasWarehouseItem ? [] : inventoryUnitRecords) {
          if (await isWarehouseItem(itemRecord)) {
            hasWarehouseItem = true;
            break;
          }
        }
    
        if (hasWarehouseItem) {
          matchingRecordIds.push(record.id);
        }
      }
    
      for (let i = 0; i < matchingRecordIds.length; i += 10) {
        const batch = matchingRecordIds.slice(i, i + 10);
    
        await airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE).update(
          batch.map((id) => ({
            id,
            fields: {
              "Fulfillment Status": "Fulfilled"
            }
          }))
        );
      }
    
      await updateInventoryUnitsToSold(packedInventoryUnitIds);
    
      return res.status(200).json({
        ok: true
      });
    }

    if (sourceTable === "member_wtbs") {
      const record = await airtable(MEMBER_WTBS_TABLE).find(outboundId);

      if (asText(record.fields["Fulfillment Status"]) !== "Ready to Ship") {
        return res.status(409).json({ error: `This Member WTB is ${asText(record.fields["Fulfillment Status"]) || "not Ready to Ship"}` });
      }

      // The same step a store order takes here: Fulfilled, and the pairs Sold.
      // Shipping Status is left to the tracking, as it is for store orders.
      await airtable(MEMBER_WTBS_TABLE).update(outboundId, { "Fulfillment Status": "Fulfilled" });
      await updateInventoryUnitsToSold(packedInventoryUnitIds);

      return res.status(200).json({ ok: true });
    }

    if (sourceTable === "external_sales") {
      const data = await callLojiq("/api/internal/external-sales/pack-ship/ship", {
        id: outboundId,
        items_per_parcel: itemsPerParcel
      }, { timeoutMs: 20000 });

      if (!data.ok) {
        return res.status(409).json({ error: data.error || "Could not ship this sale" });
      }

      await updateInventoryUnitsToSold(packedInventoryUnitIds);
      return res.status(200).json({ ok: true });
    }

    if (sourceTable === "forwarding_log") {
      const data = await callPortal("/api/internal/forwarding/ship", {
        id: outboundId,
        items_per_parcel: itemsPerParcel
      });

      if (!data?.ok) {
        return res.status(409).json({ error: (data?.errors || []).join(" ") || "Could not ship this forward" });
      }

      return res.status(200).json({ ok: true });
    }

    await airtable(AIRTABLE_FORWARDING_SERVICE_LOG_TABLE).update(outboundId, {
      "Items per Parcel": itemsPerParcel,
      "Shipping Status": "Shipped"
    });

    if (sourceTable === "forwarding_service_log") {
      const uniqueIds = [...new Set(packedInventoryUnitIds)];

      for (let i = 0; i < uniqueIds.length; i += 10) {
        const batch = uniqueIds.slice(i, i + 10);

        await airtable(AIRTABLE_INVENTORY_UNITS_TABLE).update(
          batch.map((id) => ({
            id,
            fields: {
              "Availability Status": "Forwarded"
            }
          }))
        );
      }
    } else {
      await updateInventoryUnitsToSold(packedInventoryUnitIds);
    }

    return res.status(200).json({
      ok: true
    });
  } catch (error) {
    console.error("submit-pack-ship failed:", error);
    return res.status(500).json({
      error: "Failed to submit pack & ship",
      details: error.message
    });
  }
});

app.get("/api/outbound-buyers", async (_req, res) => {
  try {
    const options = await getBuyerOptions();

    return res.status(200).json({
      ok: true,
      options
    });
  } catch (error) {
    console.error("outbound-buyers failed:", error);
    return res.status(500).json({
      error: "Failed to load buyers",
      details: error.message
    });
  }
});

app.get("/api/outbound-forwarding-sellers", async (_req, res) => {
  try {
    const options = await getForwardingSellerOptions();

    return res.status(200).json({
      ok: true,
      options
    });
  } catch (error) {
    console.error("outbound-forwarding-sellers failed:", error);
    return res.status(500).json({
      error: "Failed to load forwarding sellers",
      details: error.message
    });
  }
});

app.get("/api/outbound-buyer-country-options", async (_req, res) => {
  try {
    const options = await getBuyerCountryOptions();

    return res.status(200).json({
      ok: true,
      options
    });
  } catch (error) {
    console.error("outbound-buyer-country-options failed:", error);
    return res.status(500).json({
      error: "Failed to load buyer country options",
      details: error.message
    });
  }
});

app.post("/api/outbound-buyers", async (req, res) => {
  try {
    // The portal checks everything an invoice needs and refuses a second row
    // for a business that is already a buyer (same VAT ID or email).
    const data = await callPortal("/api/internal/buyers/create", {
      full_name: asText(req.body?.full_name),
      company_name: asText(req.body?.company_name),
      vat_id: asText(req.body?.vat_id),
      email: asText(req.body?.email),
      address: asText(req.body?.address),
      address_line_2: asText(req.body?.address_line_2),
      zipcode: asText(req.body?.zipcode),
      city: asText(req.body?.city),
      country: asText(req.body?.country)
    });

    if (!data?.ok) {
      return res.status(data?.httpStatus === 409 ? 409 : 400).json({
        error: (data?.errors || []).join(" ") || "The buyer could not be saved",
        existing: data?.existing || null
      });
    }

    return res.status(200).json({ ok: true, option: data.option });
  } catch (error) {
    console.error("create outbound buyer failed:", error);
    return res.status(500).json({
      error: "Failed to create buyer",
      details: error.message
    });
  }
});

app.post("/api/outbound-lookup-gtin", async (req, res) => {
  try {
    const gtin = asText(req.body?.gtin);
    const mode = asText(req.body?.mode) || "Selling";
    const sellerId = asText(req.body?.seller_id);

    if (!gtin) {
      return res.status(400).json({ error: "Missing gtin" });
    }

    const safeGtin = escapeFormulaValue(gtin);
    const statusToMatch = mode === "Forwarding" ? "Ready to Forward" : "Available";

    if (mode === "Forwarding" && !sellerId) {
      return res.status(400).json({ error: "Missing seller_id for forwarding lookup" });
    }

    const sellerCode = mode === "Forwarding"
      ? await getSellerCodeByRecordId(sellerId)
      : "";

    const partnerForGtin = mode === "Forwarding"
      ? await partnerForwardableLookup({ sellerRecordId: sellerId, barcode: gtin })
      : null;

    const records = await airtable(AIRTABLE_INVENTORY_UNITS_TABLE)
      .select({
        filterByFormula: mode === "Forwarding"
          ? `AND(
              TRIM({Product GTIN} & '') = '${safeGtin}',
              {Availability Status} = '${escapeFormulaValue(statusToMatch)}',
              FIND('${escapeFormulaValue(sellerCode)}', ARRAYJOIN({Seller ID})) > 0
            )`
          : `AND(
              TRIM({Product GTIN} & '') = '${safeGtin}',
              {Availability Status} = '${escapeFormulaValue(statusToMatch)}'
            )`
      })
      .all();

    const withPartnerPairsForGtin = mergePartnerPairs({
      partner: partnerForGtin,
      records,
      fallback: { gtin, sellerId }
    });

    if (withPartnerPairsForGtin) {
      return res.status(200).json(withPartnerPairsForGtin);
    }

    if (!records.length) {
      const anyMatch = await airtable(AIRTABLE_INVENTORY_UNITS_TABLE)
        .select({
          filterByFormula: `TRIM({Product GTIN} & '') = '${safeGtin}'`,
          maxRecords: 1
        })
        .firstPage();

      // A barcode the catalogue knows is a product, never a closed box: the
      // page takes an unknown scan in a forward as a box without asking.
      if (anyMatch.length > 0 || partnerForGtin?.sku) {
        return res.status(200).json({
          found: false,
          reason: "no_available_items"
        });
      }

      return res.status(200).json({
        found: false,
        reason: "unknown_gtin"
      });
    }

    const first = records[0];
    const productName = asText(first.fields["Product Name"]);
    const sku = asText(first.fields["SKU"]);
    const size = asText(first.fields["Size"]);
    const sellerIds = records
      .map((record) => Array.isArray(record.fields["Seller ID"]) ? record.fields["Seller ID"] : [])
      .flat();

    let averagePrice = 0;
    let totalPrice = 0;

    if (mode === "Forwarding") {
      averagePrice = await getAverageForwardingFeeForSellerIds(sellerIds);
      totalPrice = averagePrice * records.length;
    } else {
      const purchasePrices = records
        .map((r) => Number(r.fields["Purchase Price"]))
        .filter((n) => Number.isFinite(n));

      totalPrice = purchasePrices.reduce((sum, n) => sum + n, 0);
      averagePrice = purchasePrices.length ? totalPrice / purchasePrices.length : 0;
    }

    return res.status(200).json({
      found: true,
      gtin,
      product_name: productName,
      sku,
      size,
      available_quantity: records.length,
      unit_price: averagePrice,
      total_available_price: totalPrice,
      inventory_unit_ids: records.map((record) => record.id),
      seller_ids: sellerIds
    });
  } catch (error) {
    console.error("outbound-lookup-gtin failed:", error);
    return res.status(500).json({
      error: "Failed to lookup outbound GTIN",
      details: error.message
    });
  }
});

app.post("/api/outbound-search-sku-size", async (req, res) => {
  try {
    const sku = asText(req.body?.sku).toUpperCase();
    const size = asText(req.body?.size);
    const mode = asText(req.body?.mode) || "Selling";
    const sellerId = asText(req.body?.seller_id);

    if (!sku || !size) {
      return res.status(400).json({ error: "Missing sku or size" });
    }

    const safeSku = escapeFormulaValue(sku);
    const safeSize = escapeFormulaValue(size);
    const statusToMatch = mode === "Forwarding" ? "Ready to Forward" : "Available";

    if (mode === "Forwarding" && !sellerId) {
      return res.status(400).json({ error: "Missing seller_id for forwarding search" });
    }

    const sellerCode = mode === "Forwarding"
      ? await getSellerCodeByRecordId(sellerId)
      : "";

    const partnerForSku = mode === "Forwarding"
      ? await partnerForwardableLookup({ sellerRecordId: sellerId, sku, size })
      : null;

    const partnerForSale = mode === "Forwarding" ? [] : await partnerSellableGroups({ sku, size });

    const records = await airtable(AIRTABLE_INVENTORY_UNITS_TABLE)
      .select({
        filterByFormula: mode === "Forwarding"
          ? `AND(
              UPPER(TRIM({SKU} & '')) = '${safeSku}',
              TRIM({Size} & '') = '${safeSize}',
              {Availability Status} = '${escapeFormulaValue(statusToMatch)}',
              FIND('${escapeFormulaValue(sellerCode)}', ARRAYJOIN({Seller ID})) > 0
            )`
          : `AND(
              UPPER(TRIM({SKU} & '')) = '${safeSku}',
              TRIM({Size} & '') = '${safeSize}',
              {Availability Status} = '${escapeFormulaValue(statusToMatch)}'
            )`
      })
      .all();

    const withPartnerPairsForSku = mergePartnerPairs({
      partner: partnerForSku,
      records,
      fallback: { gtin: "", sellerId }
    });

    if (withPartnerPairsForSku) {
      return res.status(200).json(withPartnerPairsForSku);
    }

    if (!records.length && !partnerForSale.length) {
      return res.status(200).json({
        found: false,
        reason: "not_found"
      });
    }

    const groups = mode === "Forwarding" ? [] : sellingGroups(records, partnerForSale);
    const partnerFirst = partnerForSale[0] || null;
    const first = records[0] || { fields: {} };
    const gtin = asText(first.fields["Product GTIN"]);
    const productName = asText(first.fields["Product Name"]);
    const sellerIds = records
      .map((record) => Array.isArray(record.fields["Seller ID"]) ? record.fields["Seller ID"] : [])
      .flat();

    let averagePrice = 0;
    let totalPrice = 0;

    if (mode === "Forwarding") {
      averagePrice = await getAverageForwardingFeeForSellerIds(sellerIds);
      totalPrice = averagePrice * records.length;
    } else {
      const purchasePrices = records
        .map((r) => Number(r.fields["Purchase Price"]))
        .filter((n) => Number.isFinite(n));

      totalPrice = purchasePrices.reduce((sum, n) => sum + n, 0);
      averagePrice = purchasePrices.length ? totalPrice / purchasePrices.length : 0;
    }

    const partnerCount = partnerForSale.reduce((sum, group) => sum + (Number(group.available) || 0), 0);

    return res.status(200).json({
      found: true,
      gtin: gtin || asText(partnerFirst?.barcode),
      product_name: productName || asText(partnerFirst?.product_name),
      sku,
      size,
      available_quantity: records.length + partnerCount,
      unit_price: averagePrice,
      total_available_price: totalPrice,
      inventory_unit_ids: records.map((record) => record.id),
      seller_ids: sellerIds,
      unit_forwarding_fee: averagePrice,
      // What there is to choose from (block 10). One group is no choice.
      groups
    });
  } catch (error) {
    console.error("outbound-search-sku-size failed:", error);
    return res.status(500).json({
      error: "Failed to search outbound SKU/Size",
      details: error.message
    });
  }
});

// A Selling outbound always goes to Supabase through the portal.
app.get("/api/outbound-config", (_req, res) => {
  res.json({ ok: true, external_sales_in_supabase: true });
});

// The sale as the portal will make it: price per pair, VAT, profit, and
// everything that still blocks it. Nothing is written.
app.post("/api/outbound-preview", async (req, res) => {
  try {
    const items = Array.isArray(req.body?.items) ? req.body.items : [];
    const unitIds = items.flatMap((item) => {
      const quantity = Number(item?.quantity);
      const ids = Array.isArray(item?.inventory_unit_ids) ? item.inventory_unit_ids : [];
      return Number.isInteger(quantity) && quantity > 0 ? ids.slice(0, quantity) : [];
    });

    const data = await callLojiq("/api/internal/external-sales/preview", {
      buyer_id: asText(req.body?.buyer_id),
      unit_ids: unitIds.filter((id) => !String(id).startsWith(PARTNER_PAIR_PREFIX)),
      // A partner pair has no unit yet; the portal makes one when it is sold.
      partner_pair_ids: unitIds
        .filter((id) => String(id).startsWith(PARTNER_PAIR_PREFIX))
        .map((id) => String(id).slice(PARTNER_PAIR_PREFIX.length)),
      total_selling_price: Number(req.body?.total_selling_price) || 0,
      parcels: Array.isArray(req.body?.parcels) ? req.body.parcels : []
    }, { timeoutMs: 20000 });

    if (!data.ok) return res.status(502).json({ error: data.error || "No preview" });
    return res.json({ ok: true, preview: data.preview });
  } catch (error) {
    console.error("outbound-preview failed:", error);
    return res.status(500).json({ error: "No preview", details: error.message });
  }
});

app.post("/api/submit-outbound", async (req, res) => {
  try {
    const mode = asText(req.body?.mode);
    const buyerId = asText(req.body?.buyer_id);
    const sellerId = asText(req.body?.seller_id);
    const totalSellingPrice = Number(req.body?.total_selling_price) || 0;
    const shippingCosts = Number(req.body?.shipping_costs) || 0;
    const shippingLabels = Number(req.body?.shipping_labels) || 0;
    const items = Array.isArray(req.body?.items) ? req.body.items : [];
    const trackingNumbers = trackingList(req.body?.tracking_numbers);
    const labelFiles = Array.isArray(req.body?.label_files) ? req.body.label_files : [];

    if (mode !== "Selling" && mode !== "Forwarding") {
      return res.status(400).json({ error: "Invalid outbound mode" });
    }

    if (!items.length) {
      return res.status(400).json({ error: "No items submitted" });
    }

    const linkedInventoryUnitIds = items.flatMap((item) => {
      const quantity = Number(item?.quantity);
      const inventoryUnitIds = Array.isArray(item?.inventory_unit_ids) ? item.inventory_unit_ids : [];

      if (!Number.isInteger(quantity) || quantity < 1) {
        return [];
      }

      return inventoryUnitIds.slice(0, quantity);
    });

    if (!linkedInventoryUnitIds.length) {
      return res.status(400).json({ error: "No Inventory Unit record IDs found to submit" });
    }

    const partnerPairIds = linkedInventoryUnitIds
      .filter((id) => String(id).startsWith(PARTNER_PAIR_PREFIX))
      .map((id) => String(id).slice(PARTNER_PAIR_PREFIX.length));

    /*
      The forwarding fee as it was typed on each line, against the pairs of
      that line. One forward can hold several kinds of stock, and a hoodie is
      not agreed at the same fee as a pair of shoes. A line left empty sends
      nothing, and the pair keeps the fee it came in at.
    */
    const partnerPairFees = {};

    for (const item of items) {
      const typed = asText(item?.unit_forwarding_fee);

      if (!typed) continue;

      const fee = Number(typed.replace(",", "."));

      if (!Number.isFinite(fee)) continue;

      const quantity = Number(item?.quantity);
      const ids = Array.isArray(item?.inventory_unit_ids) ? item.inventory_unit_ids : [];

      if (!Number.isInteger(quantity) || quantity < 1) continue;

      for (const id of ids.slice(0, quantity)) {
        if (!String(id).startsWith(PARTNER_PAIR_PREFIX)) continue;

        partnerPairFees[String(id).slice(PARTNER_PAIR_PREFIX.length)] = fee;
      }
    }

    const airtableUnitIds = linkedInventoryUnitIds.filter(
      (id) => !String(id).startsWith(PARTNER_PAIR_PREFIX)
    );

    // A forward is either partner pairs (Supabase) or old Airtable units, not
    // both: they end up in two different logs. A sale may mix them - the
    // portal makes an Inventory Unit for every partner pair it sells.
    if (mode === "Forwarding" && partnerPairIds.length && airtableUnitIds.length) {
      return res.status(400).json({
        error: "Partner pairs and old Airtable units cannot go in one outbound. Submit them separately."
      });
    }

    // Tracking typed in now makes the outbound Ready to Ship straight away.
    const shippingFieldsFor = async (folder) => {
      const stored = await storeLabelFiles(labelFiles, folder);
      const fields = {};

      if (trackingNumbers.length) {
        fields["Tracking Numbers"] = trackingNumbers.join(", ");
      }

      if (stored.length) {
        fields["Shipping Labels"] = stored.map((file) => ({ url: file.url, filename: file.filename }));
      }

      // A label alone is something to ship with too - the same rule as the
      // admin's Forward Service and External Sales.
      if (trackingNumbers.length || stored.length) {
        fields["Shipping Status"] = "Ready to Ship";
      }

      return { fields, stored };
    };

    if (mode === "Selling") {
      if (!buyerId) {
        return res.status(400).json({ error: "Choose the buyer." });
      }

      // A label always has its tracking number: Aftership needs it.
      const labelWithoutTracking = labelFiles.findIndex((file) => !trackingList(file?.tracking).length);
      if (labelWithoutTracking >= 0) {
        return res.status(400).json({ error: `Label ${labelWithoutTracking + 1} has no tracking number.` });
      }

      const stored = await storeLabelFiles(labelFiles, "external-sales");
      const data = await callLojiq("/api/internal/external-sales/create", {
        buyer_id: buyerId,
        unit_ids: airtableUnitIds,
        partner_pair_ids: partnerPairIds,
        total_selling_price: totalSellingPrice,
        labels_needed: shippingLabels,
        parcels: parcelsFrom(stored, trackingNumbers),
        payment: req.body?.payment || { method: "bank_transfer" },
        mail: req.body?.mail !== false
      });

      if (!data.ok) {
        return res.status(data.httpStatus >= 500 ? 502 : 400).json({ error: data.error || "The sale could not be made" });
      }

      return res.status(200).json({
        ok: true,
        id: data.id,
        deal: data.deal,
        invoice_log: data.invoice_log || [],
        invoice_error: data.invoice_error || ""
      });
    }

    if (!sellerId) {
      return res.status(400).json({ error: "Missing seller_id for forwarding" });
    }

    if (shippingLabels > 0 && !buyerId) {
      return res.status(400).json({ error: "Buyer is required when labels are needed" });
    }

    let mainBuyerRecord = null;
    let buyerIdValue = "";
    let resolvedBuyer = null;

    if (buyerId) {
      resolvedBuyer = await resolveBuyer(buyerId);

      if (!resolvedBuyer?.recordId) {
        return res.status(400).json({ error: "Selected buyer not found" });
      }

      buyerIdValue = resolvedBuyer.buyerId;
      mainBuyerRecord = { id: resolvedBuyer.recordId };
    }

    /*
      Partner pairs: one forward in Supabase, no Inventory Units and no row in
      the Airtable Forwarding Service Log. The portal takes the pairs off the
      shelf and writes the forward in one go, or refuses and changes nothing.
    */
    if (partnerPairIds.length) {
      const stored = await storeLabelFiles(labelFiles, "forwarding");
      const buyerDetails = resolvedBuyer ? { name: resolvedBuyer.name, country: resolvedBuyer.country } : null;

      const data = await callPortal("/api/internal/forwarding/create", {
        seller_record_id: sellerId,
        pair_ids: partnerPairIds,
        fees: partnerPairFees,
        shipping_costs: shippingCosts,
        labels_needed: shippingLabels,
        tracking_numbers: trackingNumbers,
        labels: stored,
        buyer: mainBuyerRecord
          ? {
              record_id: mainBuyerRecord.id,
              buyer_id: buyerIdValue,
              name: buyerDetails?.name || "",
              country: buyerDetails?.country || ""
            }
          : null
      }, { timeoutMs: 60000 });

      if (!data?.ok) {
        return res.status(data?.httpStatus === 409 ? 409 : 400).json({
          error: (data?.errors || []).join(" ") || "The forward could not be created"
        });
      }

      return res.status(200).json({
        ok: true,
        id: data.forward.id,
        forwarding_id: data.forward.display_id,
        partner_pairs_forwarded: data.pairs.length,
        shipping_status: data.forward.shipping_status
      });
    }

    // Old Airtable units: the Forwarding Service Log, as before.
    const forwardingUnitFees = items
      .map((item) => Number(item?.unit_forwarding_fee))
      .filter((value) => Number.isFinite(value));

    const averageForwardingFee = forwardingUnitFees.length
      ? forwardingUnitFees.reduce((sum, value) => sum + value, 0) / forwardingUnitFees.length
      : 0;

    const { fields: forwardingShippingFields } = await shippingFieldsFor("forwarding");

    const createFields = {
      "Seller ID": [sellerId],
      "Linked Inventory Units": airtableUnitIds,
      "Shipping Costs": shippingCosts,
      "Amount of Labels": shippingLabels,
      "Unit Forwarding Fee": averageForwardingFee,
      "Forwarding Date": new Date().toISOString().split("T")[0],
      ...forwardingShippingFields
    };

    if (mainBuyerRecord) createFields["Buyer ID"] = [mainBuyerRecord.id];

    const createdRecord = await airtable(AIRTABLE_FORWARDING_SERVICE_LOG_TABLE).create(createFields);

    await updateInventoryUnitsToForwardPending(airtableUnitIds);

    return res.status(200).json({
      ok: true,
      id: createdRecord.id,
      linked_inventory_units_count: airtableUnitIds.length
    });
  } catch (error) {
    console.error("submit-outbound failed:", error);
    return res.status(error.statusCode || 500).json({
      error: error.statusCode ? error.message : "Failed to submit outbound",
      details: error.message
    });
  }
});

/*
 * Name and country of a main-base buyer, kept on the forward so the Admin
 * portal can show it without a round trip to Airtable.
 */
async function describeMainBuyer(recordId) {
  try {
    const record = await airtable(AIRTABLE_BUYERS_TABLE).find(recordId);
    const f = record.fields || {};
    const pick = (...names) => {
      for (const name of names) {
        const value = Array.isArray(f[name]) ? f[name][0] : f[name];
        if (asText(value)) return asText(value);
      }
      return "";
    };

    return {
      name: pick("Full Name", "Company Name", "Buyer Name", "Name"),
      country: pick("Country", "Buyer Country")
    };
  } catch (error) {
    console.error("describeMainBuyer failed:", recordId, error.message);
    return null;
  }
}

/*
 * A label for a marketplace sale, made by us.
 *
 * The three marketplaces differ in exactly one thing: who draws the label.
 * SneakerAsk hands us one, Woovin books it on their own account, and bol
 * does neither - their order is addressed to a private shopper and the
 * parcel is ours to ship. So this is the only one of the three where we go
 * to Sendcloud, and it is why it lives here rather than in the consignment
 * service: the keys, the R2 bucket and the Discord delivery are all here
 * already.
 *
 * The consignor never sees an address. He gets a finished label in his own
 * channel, exactly as he does for a store order.
 */
/*
 * The carrier contracts on the Sendcloud account, for choosing one by hand.
 *
 * Read-only and only ever shown on a dry run: which contract a label is paid
 * from is a decision, and seeing the ids is how it gets made.
 */
async function listSendcloudContracts(carrierCode) {
  const res = await fetch("https://panel.sendcloud.sc/api/v2/contracts", {
    headers: { Authorization: buildBasicAuthHeader(SENDCLOUD_PUBLIC_KEY, SENDCLOUD_SECRET_KEY) }
  });

  const body = await res.json().catch(() => ({}));

  if (!res.ok) return { error: `${res.status} ${JSON.stringify(body).slice(0, 300)}` };

  return (body.contracts || body.data || [])
    .filter((c) => !carrierCode || asText(c?.carrier?.code || c?.carrier).toLowerCase() === carrierCode.toLowerCase())
    .map((c) => ({
      id: c.id,
      carrier: c?.carrier?.code || c?.carrier || null,
      name: c.name || c.client_id || null,
      is_active: c.is_active ?? null,
      is_default: c.is_default ?? null,
      type: c.type || (c.is_sendcloud ? "sendcloud" : null),

      /*
       * Everything else Sendcloud says about it.
       *
       * The six fields above answered "which id do I pass". They do not
       * answer "why did it refuse this parcel", and that is the question
       * that actually comes up: a contract is tied to where a parcel starts
       * as well as who carries it, and a consignor in Spain on an account
       * with contracts for AT, FR and IT gets "No subbroker contract
       * found" with no way to see that from here.
       *
       * Dry run only, so this is read by a person looking for exactly that.
       */
      raw: c
    }));
}

/*
 * Where our parcels leave from, according to Sendcloud.
 *
 * Every label is made with our own sender address, so this is one country
 * and it does not move. Asked rather than written down: an address that is
 * changed in the panel would otherwise quietly keep billing the old
 * country's contract, and that is the kind of thing nobody notices for
 * months.
 *
 * Held for an hour. It is one number per account and the lookup is only
 * there so nothing has to be kept in step by hand.
 */
let senderCountryCache = { at: 0, byId: new Map() };

async function listSendcloudSenderAddresses() {
  const res = await fetch("https://panel.sendcloud.sc/api/v2/user/addresses/sender", {
    headers: { Authorization: buildBasicAuthHeader(SENDCLOUD_PUBLIC_KEY, SENDCLOUD_SECRET_KEY) }
  });

  const body = await res.json().catch(() => ({}));

  if (!res.ok) return { error: res.status + " " + JSON.stringify(body).slice(0, 200) };

  return (body.sender_addresses || body.data || []).map((a) => ({
    id: a.id,
    company: a.company_name || a.contact_name || null,
    country: a.country,
    city: a.city,
    postal: a.postal_code,
    raw: a
  }));
}

async function sendcloudSenderCountry(senderAddressId) {
  const id = asText(senderAddressId);

  if (!id) return "";

  if (Date.now() - senderCountryCache.at > 3_600_000) {
    senderCountryCache = { at: Date.now(), byId: new Map() };
  }

  if (senderCountryCache.byId.has(id)) return senderCountryCache.byId.get(id);

  const res = await fetch("https://panel.sendcloud.sc/api/v2/user/addresses/sender", {
    headers: { Authorization: buildBasicAuthHeader(SENDCLOUD_PUBLIC_KEY, SENDCLOUD_SECRET_KEY) }
  }).catch((error) => {
    console.warn("Could not read the Sendcloud sender addresses:", error.message);

    return null;
  });

  const body = res && res.ok ? await res.json().catch(() => ({})) : {};
  const addresses = body.sender_addresses || body.data || [];

  for (const address of addresses) {
    senderCountryCache.byId.set(String(address.id), asText(address.country).toUpperCase());
  }

  return senderCountryCache.byId.get(id) || "";
}

/*
 * The contract that pays for a parcel leaving this country.
 *
 * A Sendcloud contract is tied to where a parcel STARTS as well as to who
 * carries it: the account has one per origin - NL, BE, DE, ES, GB, AT, FR,
 * IT - and not one of them is marked as the default. Sending no contract at
 * all leaves Sendcloud to choose between eight, and it refuses rather than
 * guess: "No subbroker contract found. Please contact customer support."
 *
 * ORD-027542 was a consignor in Spain, and the Spanish contract was sitting
 * right there, active. Nothing was missing; nobody said which one.
 *
 * Null when there is none for that country, which is a real answer: then
 * the parcel genuinely cannot go on our rates and the error from Sendcloud
 * is the right one to see.
 */
/*
 * The carrier's own (direct) contract, when exactly one is active.
 *
 * Without a carrier name it still answers if the account has a single
 * active direct contract at all; with two or more it will not guess.
 */
async function directContractFor(carrier) {
  const contracts = await listSendcloudContracts(asText(carrier).toLowerCase())
    .catch(() => []);

  if (!Array.isArray(contracts)) return null;

  const direct = contracts.filter((c) => c.is_active && asText(c.type).toLowerCase() === "direct");

  return direct.length === 1 ? direct[0].id : null;
}

async function pickSendcloudContract(carrier, fromCountry) {
  const country = asText(fromCountry).toUpperCase();

  if (!country) return null;

  const contracts = await listSendcloudContracts(asText(carrier).toLowerCase())
    .catch((error) => {
      console.warn("Could not read the Sendcloud contracts:", error.message);

      return [];
    });

  if (!Array.isArray(contracts)) return null;

  const forHere = contracts.filter(
    (c) => c.is_active && asText(c?.raw?.country).toUpperCase() === country
  );

  /*
    Still the first one, but no longer in silence. A contract that is replaced
    stays on the account next to the one that replaced it, and taking the
    wrong one bills a parcel to a UPS account nobody meant to use - which the
    label itself never shows. So when there is more than one to choose from,
    the log names them all and says which one went on the parcel.
  */
  if (forHere.length > 1) {
    console.warn(
      `${carrier} has ${forHere.length} active contracts for ${country}: ` +
        `${forHere.map((c) => c.id).join(", ")}. Taking ${forHere[0].id}.`
    );
  }

  return forHere.length ? forHere[0].id : null;
}

/*
 * Our own warehouse, as an address to ship to.
 *
 * Same shape as a shopper's address so the rest of the label machinery does
 * not have to know the difference.
 */
function warehouseAddress() {
  return {
    name: asText(WAREHOUSE_NAME),
    company: asText(WAREHOUSE_NAME),
    address1: asText(WAREHOUSE_ADDRESS),
    houseNumber: asText(WAREHOUSE_HOUSE_NUMBER),
    address2: "",
    city: asText(WAREHOUSE_CITY),
    postalCode: asText(WAREHOUSE_POSTCODE),
    country: asText(WAREHOUSE_COUNTRY).toUpperCase(),
    // Sendcloud refuses a UPS return without an e-mail on our side
    // ("Email is required for this shipment", Rares 14-12-2026), and
    // WAREHOUSE_EMAIL is not set on Render.
    email:
      asText(WAREHOUSE_EMAIL) ||
      asText(process.env.SENDCLOUD_PARTNER_FALLBACK_EMAIL) ||
      "info@kickzcaviar.nl",
    phone: asText(WAREHOUSE_PHONE)
  };
}

/*
 * The other pairs that belong in the same box.
 *
 * A marketplace order can hold more than one pair, and when they come off
 * the same consignor's shelf he has one parcel to post, not two. Asked for
 * a label on each deal he was given two of them: two boxes, two trips, two
 * shipments we pay for, and a shopper who gets his order in instalments.
 * bol order C000HMW746 (07-10-2026) was two Fear of God pieces from one
 * seller, and that is exactly what happened.
 *
 * One parcel means one shopper at one address served from one shelf, so the
 * group is precisely that: the marketplace's own order number plus the
 * consignor. Rows that already carry a label are left out - their parcel was
 * made already, and a second label over it would send the shopper chasing a
 * tracking number that no longer covers his pair.
 *
 * A lookup that fails returns nothing rather than throwing. Two labels is a
 * poor outcome; no label at all, for a consignor standing in the post
 * office, is a worse one.
 */
const PARCEL_READY_STATUSES = new Set([
  "Allocated",
  "Requested Label",
  "Ready to Ship"
]);

/*
 * The orders that already travel on a tracking number.
 *
 * Read the other way round from parcelSiblingOrders: that one asks which
 * pairs should go in a box, this one asks which pairs are in a box already.
 */
async function ordersOnTracking(trackingNumber, excludeRecordId = "") {
  const number = asText(trackingNumber);

  if (!number) return [];

  const rows = await airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE)
    .select({
      filterByFormula: `{Tracking Number} = '${escapeFormulaValue(number)}'`,
      pageSize: 50
    })
    .firstPage()
    .catch(() => []);

  return rows.filter((row) => row.id !== excludeRecordId);
}

/*
 * Puts a pair on the label of another order's box. `tell` leaves it to the
 * automation on untold labels to post the embed, which names the whole box.
 */
async function putOnParcelLabel({ recordId, lead, tell }) {
  const lf = lead.fields || {};
  const leadOrderId = asText(lf["Order ID"]) || lead.id;
  const labelUrl = asText(lf["Shipping Label URL (Permanent)"]);

  await airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE).update(recordId, {
    "Fulfillment Status": asText(lf["Fulfillment Status"]) || "Requested Label",
    "Tracking Number": asText(lf["Tracking Number"]),
    "Shipping Carrier": asText(lf["Shipping Carrier"]) || null,
    "Shipping Label": [{ url: labelUrl, filename: `${sanitizeFileName(leadOrderId)}.pdf` }],
    "Shipping Label URL (Permanent)": labelUrl,
    "Label Error Message": null,
    ...(tell ? {} : { "Label Sent To Discord?": true })
  });

  return leadOrderId;
}

/* The box this consignor has open for the same order - see openParcel.js. */
async function openParcelFor({ orderRecord, orderFields }) {
  const orderNumber = asText(orderFields["Shopify Order Number"]);

  if (!orderNumber || !first(orderFields["Linked Seller ID"])) return null;

  try {
    const rows = await airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE)
      .select({ filterByFormula: `{Shopify Order Number} = '${escapeFormulaValue(orderNumber)}'`, pageSize: 50 })
      .firstPage();

    return await findOpenParcel({
      orderId: orderRecord.id,
      orderFields,
      rows,
      isOpen: async (unitId) => {
        const unit = await airtable(AIRTABLE_INVENTORY_UNITS_TABLE).find(unitId);

        return !unit.fields?.["Label Printed At"] && !(await isWarehouseItem(unit));
      }
    });
  } catch (error) {
    // A label of its own still ships the pair; no label does not.
    console.error(`Could not look for an open box for ${orderNumber}:`, error.message);
    return null;
  }
}

async function parcelSiblingOrders({ orderRecord, orderFields, toWarehouse = false }) {
  const orderNumber = asText(orderFields["Shopify Order Number"]);
  const sellerRecordId = first(orderFields["Linked Seller ID"]);
  const marketplace = asText(orderFields["Marketplace"]).toLowerCase();
  /*
    Whose order number it is, which matters more than it looks.

    A marketplace number is its own in the world; a shop's is only its own
    inside that shop, and plenty of them start counting at 1001. Two stores
    with an order 1001 each, filled from the same consignor's shelf, would
    look like one parcel and get one label - and one of the two shoppers
    would never see his order.
  */
  const clientRecordId = first(orderFields["Client"]) || "";

  // No order number, or a pair nobody holds yet: nothing to group on.
  if (!orderNumber || !sellerRecordId) return [];

  const rows = await airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE)
    .select({
      filterByFormula: `{Shopify Order Number} = '${escapeFormulaValue(orderNumber)}'`,
      pageSize: 50
    })
    .firstPage()
    .catch((error) => {
      console.error(
        `Could not look for the other pairs in ${orderNumber}:`,
        error.message
      );

      return [];
    });

  return rows.filter((row) => {
    if (row.id === orderRecord.id) return false;

    const f = row.fields || {};

    if (first(f["Linked Seller ID"]) !== sellerRecordId) return false;
    if (asText(f["Marketplace"]).toLowerCase() !== marketplace) return false;
    if ((first(f["Client"]) || "") !== clientRecordId) return false;
    if (!PARCEL_READY_STATUSES.has(asText(f["Fulfillment Status"]))) return false;

    const alreadyLabelled = toWarehouse
      ? asText(f["Inbound Tracking Number"]) || asText(f["Inbound Label URL"])
      : asText(f["Tracking Number"]) ||
        (Array.isArray(f["Shipping Label"]) && f["Shipping Label"].length > 0);

    return !alreadyLabelled;
  });
}

/*
 * What a label covers, said once for every road it travels.
 *
 * One pair reads exactly as it always did - the three lines, the order, the
 * tracking - because that is what nearly every label is. Two or more lead
 * with the instruction, because a consignor who reads it as two labels for
 * two pairs posts two boxes carrying the same number, and the second one is
 * lost the moment it leaves his hands.
 */
/*
 * NEW - the Discord label link goes through us.
 *
 * Ready to Ship on the dashboard splits into Unpacked and Packed, and a
 * label opened from Discord has to count as printed too. The link points
 * at /label-open with the tracking number; that marks the pairs and sends
 * the seller on to the PDF.
 */
function trackedLabelUrl(labelUrl, trackingNumber) {
  const base = asText(APP_PUBLIC_BASE_URL).replace(/\/+$/, "");
  if (!base || !asText(trackingNumber) || !asText(labelUrl)) return labelUrl;

  return `${base}/label-open?t=${encodeURIComponent(asText(trackingNumber))}&u=${encodeURIComponent(asText(labelUrl))}`;
}

function labelEmbedDescription({
  items,
  orderId,
  trackingNumber,
  labelUrl: rawLabelUrl,
  productName,
  sku,
  size
}) {
  const labelUrl = trackedLabelUrl(rawLabelUrl, trackingNumber);
  const pairs =
    Array.isArray(items) && items.length
      ? items
      : [{ orderId, productName, sku, size }];

  if (pairs.length === 1) {
    const only = pairs[0];

    return (
      `**Product:** ${only.productName || "-"}\n` +
      `**SKU:** ${only.sku || "-"}\n` +
      `**Size:** ${only.size || "-"}\n\n` +
      `**Order:** ${only.orderId || orderId || "-"}\n` +
      `**Tracking:** ${trackingNumber || "-"}\n\n` +
      `[📄 Download Label](${labelUrl})`
    );
  }

  const lines = pairs
    .map(
      (pair, index) =>
        `**${index + 1}.** ${pair.productName || "-"}\n` +
        `${pair.sku || "-"} · Size ${pair.size || "-"} · ${pair.orderId || "-"}`
    )
    .join("\n\n");

  return (
    `**${pairs.length} items, one parcel.**\n` +
    `Put them in ONE box. This label covers all of them - do not post them separately.\n\n` +
    `${lines}\n\n` +
    `**Tracking:** ${trackingNumber || "-"}\n\n` +
    `[📄 Download Label](${labelUrl})`
  );
}

async function createMarketplaceLabel({
  orderRecord,
  orderFields,
  orderId,
  dry = false,
  contractId = null,
  /*
    A parcel coming to us rather than going to the buyer.

    Woovin ships on DPD alone, so a consignor outside its reach cannot post
    their parcel at all and his shelf stayed off the biggest channel we
    sell through. He now sends the pair here with this label and we send it
    on with Woovin's, which is why the same order carries two of them.
  */
  toWarehouse = false,
  /*
    A cancelled order whose pair we take in after all (order-decision).

    Its own parcel, never bundled with his other orders; the courier from
    the routing table, because this consignor may well be reachable by DPD;
    and no "Shipping Label Ready" here - the caller says "new label" itself.
  */
  takeIn = false
}) {
  const customerAddress = toWarehouse ? warehouseAddress() : customerAddressFromOrderFields(orderFields);

  if (!customerAddress.country) {
    throw new Error(`Order ${orderId} has no customer country to ship to`);
  }

  if (!customerAddress.houseNumber) {
    throw new Error(
      `Customer address on ${orderId} has no detectable house number: ` +
        `"${asText(orderFields["Customer Address"])}"`
    );
  }

  const sellerCountryCode = await getSellerCountryCodeFromOrderFields(orderFields);

  /*
    Everything that travels in this parcel, this order first.

    Found before the carrier is picked, because the weight depends on it and
    the weight decides the price of the label we are about to buy.
  */
  // Accepted after the rest of its box got a label: into that box.
  const lead = takeIn || toWarehouse || dry ? null : await openParcelFor({ orderRecord, orderFields });

  if (lead) {
    const joined = await putOnParcelLabel({ recordId: orderRecord.id, lead, tell: true });
    const tracking = asText(lead.fields["Tracking Number"]);

    console.log(`${orderId}: into the box of ${joined}, label ${tracking}`);

    return {
      ok: true,
      message: `${orderId} goes in the same box as ${joined}. One label, tracking ${tracking}.`,
      carrier: asText(lead.fields["Shipping Carrier"]) || null,
      tracking_number: tracking,
      label_url: asText(lead.fields["Shipping Label URL (Permanent)"])
    };
  }

  const siblings = takeIn ? [] : await parcelSiblingOrders({ orderRecord, orderFields, toWarehouse });

  const parcel = [
    { recordId: orderRecord.id, fields: orderFields },
    ...siblings.map((row) => ({ recordId: row.id, fields: row.fields || {} }))
  ];

  const parcelItems = parcel.map((row) => ({
    orderId: asText(row.fields["Order ID"]) || row.recordId,
    productName: asText(row.fields["Product Name"]),
    sku: asText(row.fields["SKU (Soft)"]) || asText(row.fields["SKU"]),
    size: asText(row.fields["Size"])
  }));

  /*
    A box with two pairs in it weighs two pairs. The flat figure is what one
    pair costs us on the shelf; billed for one while shipping two is how a
    parcel gets held at the depot for the difference.
  */
  const parcelWeightKg = (
    Number(SENDCLOUD_MARKETPLACE_WEIGHT_KG) * parcel.length
  ).toFixed(2);

  if (parcel.length > 1) {
    console.log(
      `${orderId}: one parcel for ${parcel.length} items - ` +
        `${parcelItems.map((item) => item.orderId).join(", ")}`
    );
  }

  /*
    DPD where it reaches, UPS everywhere else, and UPS again if DPD turns
    out not to serve this destination after all.

    The routing table says which countries DPD can leave from against our
    Dutch sender; it says nothing about where it can arrive. Rather than
    refuse the label over that, the parcel goes UPS and the log says why.
    A pair that ships a few euros dearer beats a pair that does not ship.
  */
  /*
    UPS for a parcel coming to us, whatever the routing table says.

    The whole reason this consignor cannot post the sale himself is that DPD
    does not reach him, so asking DPD to collect it would fail for exactly
    the same reason.
  */
  let carrier = toWarehouse && !takeIn ? "UPS" : await pickMarketplaceCarrier(sellerCountryCode);

  let method = await findSendcloudShippingMethod({
    carrier,
    toCountry: customerAddress.country,
    senderAddressId: SENDCLOUD_MARKETPLACE_SENDER_ADDRESS_ID
  }).catch((error) => {
    if (carrier === "UPS") throw error;

    console.warn(`${orderId}: no DPD to ${customerAddress.country}, falling back to UPS`);

    carrier = "UPS";

    return null;
  });

  if (!method) {
    method = await findSendcloudShippingMethod({
      carrier,
      toCountry: customerAddress.country,
      senderAddressId: SENDCLOUD_MARKETPLACE_SENDER_ADDRESS_ID
    });
  }

  console.log(
    `${orderId}: consignor in ${sellerCountryCode || "?"} -> ${carrier} ` +
      `"${method.name}" (#${method.id}) to ${customerAddress.country}`
  );

  /*
    Everything decided, nothing spent.

    The two things that can only be answered by Sendcloud - does this method
    exist on this lane, and will they take this address - are split by the
    parcel call, and only the second one costs money. So a dry run answers
    the first, shows exactly what the second would be handed, and stops. It
    is also the only way to see whether the sender address is configured
    without opening a finished label to read the name off it.
  */
  if (dry) {
    return {
      ok: true,
      dry: true,
      order: orderId,
      consignorCountry: sellerCountryCode || null,
      carrier,
      method: `${method.name} (#${method.id})`,
      senderAddressId: SENDCLOUD_MARKETPLACE_SENDER_ADDRESS_ID || "NOT SET - would use the account default",
      parcel: parcelItems,
      weightKg: parcelWeightKg,
      shipTo: {
        ...customerAddress,
        phone: customerAddress.phone || SENDCLOUD_MARKETPLACE_FALLBACK_PHONE
      },
      senderCountry: await sendcloudSenderCountry(SENDCLOUD_MARKETPLACE_SENDER_ADDRESS_ID) || "unknown",

      /*
       * Everything Sendcloud says about the method we picked.
       *
       * A method belongs to a contract, and passing a contract that does
       * not own it is its own refusal. Only visible from here.
       */
      methodRaw: method,

      /*
       * The sender addresses on the account.
       *
       * A contract hangs off a sender address in Sendcloud. Every label that
       * works goes out on the account default; the marketplace ones name
       * 920004, and that is the one difference between a label that is made
       * and a label that comes back "No subbroker contract found".
       */
      senderAddresses: await listSendcloudSenderAddresses().catch((e) => ({ error: e.message })),
      contractId: contractId
        || await pickSendcloudContract(carrier, await sendcloudSenderCountry(SENDCLOUD_MARKETPLACE_SENDER_ADDRESS_ID))
        || "none for our sender country - Sendcloud would have to choose",
      contracts: await listSendcloudContracts(carrier.toLowerCase()).catch((error) => ({ error: error.message })),
      wouldDeliverTo:
        asText(orderFields["Claimed Channel ID"]) || "the consignor's own labels channel"
    };
  }

  /*
    Asked for by hand when somebody is overruling it; otherwise the one that
    belongs to the country the parcel leaves from - which is where OUR
    sender address is, not where the consignor sits.

    FIXED - this took the consignor's country, which is only ever used to
    decide the courier: DPD cannot collect in Spain and UPS can, so a
    Spanish consignor ships UPS. The parcel itself still leaves from our own
    address, so it is our country's contract that pays for it. Billing a
    Dutch parcel to the Spanish contract is wrong even when Sendcloud
    accepts it.
  */
  /*
    Which contract pays, named rather than left to Sendcloud.

    This worked for three weeks and broke in the first week of October. The
    account tells the story: five contracts with ids around 1000-17000, and
    two added since - 114067 UPS DAP FR and 114068 UPS DAP AT. Not one of
    the eight is marked as the default.

    While there was one UPS contract to choose, Sendcloud chose it. With
    several it refuses rather than guess, and says so in a sentence that
    reads like there is none at all: "No subbroker contract found. Please
    contact customer support."

    The country is the one the parcel LEAVES from - our own sender address -
    and not the consignor's. His country only decides the courier: DPD
    cannot collect in Spain and UPS can.

    Asked for by hand still wins. No contract for our sender country is a
    real answer and stays one: then Sendcloud's refusal is the right thing
    to see.
  */
  const fromCountry = await sendcloudSenderCountry(SENDCLOUD_MARKETPLACE_SENDER_ADDRESS_ID);
  const payingContract = contractId || await pickSendcloudContract(carrier, fromCountry);

  if (payingContract) {
    console.log(
      `${orderId}: ${carrier} on Sendcloud contract ${payingContract}` +
        `${contractId ? " (asked for)" : ` (sender ${fromCountry || "?"})`}.`
    );
  }

  const sendcloud = await createSendcloudLabel({
    customerAddress,
    shippingOptionCode: method.id,
    orderId,
    storeName: asText(orderFields["Marketplace"]) || asText(orderFields["Store Name"]),
    shopifyOrderNumber: asText(orderFields["Shopify Order Number"]),
    senderAddressId: SENDCLOUD_MARKETPLACE_SENDER_ADDRESS_ID,
    weightKg: parcelWeightKg,
    fallbackPhone: SENDCLOUD_MARKETPLACE_FALLBACK_PHONE,
    contractId: payingContract,
    carrier
  });

  const labelPdfBuffer = await fetchBuffer(sendcloud.labelUrl, {
    Authorization: buildBasicAuthHeader(SENDCLOUD_PUBLIC_KEY, SENDCLOUD_SECRET_KEY)
  });

  /*
   * CHANGED - the inbound leg gets his address too.
   *
   * It was left alone as "ours to ours", but the parcel leaves from him:
   * a Czech consignor posting a UPS label that names Huizen as the sender
   * is exactly what UPS holds in Vecses (ORD-037113, ORD-040081). A label
   * that cannot be edited still goes out - holding it would only send the
   * pair to the inbound batch it is already on its way to.
   */
  const edit = await withConsignorSender({
    recordId: orderRecord.id,
    orderId,
    trackingNumber: sendcloud.trackingNumber,
    pdfBuffer: labelPdfBuffer
  });
  const label = toWarehouse ? { ...edit, failed: "" } : edit;

  // A taken-in pair keeps its old label's file apart: a link already in
  // Discord must not quietly turn into the new label.
  const uploadedPdfUrl = await uploadPdfToR2({
    key: `shipping-labels/${sanitizeFileName(orderId)}${takeIn ? "-inbound" : ""}.pdf`,
    pdfBuffer: label.pdfBuffer
  });

  /*
    The inbound leg keeps its own three fields, and touches nothing else.

    Writing it into Shipping Label and Tracking Number would be overwritten
    an hour later by Woovin's own label, and then nothing would record how
    the pair reached us - or when the consignor actually sent it. The order
    stays Allocated as well: Fulfillment Status has twenty-five values read
    by six services, and a pair still in Italy is not Requested Label.
  */
  /*
    Every pair in the parcel gets the same label, the same tracking and the
    same status.

    A row left behind keeps a Request Label button under it, and the pair is
    already in the box - so the second click would buy a second label for a
    parcel that is on its way. It also leaves the marketplace with nothing
    to report for that item.
  */
  for (const row of parcel) {
    await airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE).update(
      row.recordId,
      toWarehouse
      ? {
        "Inbound Status": "Awaiting Shipment",
        "Inbound Tracking Number": sendcloud.trackingNumber,
        "Inbound Label URL": uploadedPdfUrl,
        "Label Error Message": null,
        ...label.fields
      }
      : {
        "Fulfillment Status": "Requested Label",
        "Tracking Number": sendcloud.trackingNumber,
        /*
          Recorded because a marketplace has to be told who is carrying it,
          and working it out again later gets it wrong in exactly the case
          the fallback above exists for: DPD chosen on the consignor's
          country, UPS actually used because DPD does not reach the shopper.
          Reported wrong, bol shows the buyer a courier that never had the
          parcel.
        */
        "Shipping Carrier": carrier,
        "Shipping Label": [
          { url: uploadedPdfUrl, filename: `${sanitizeFileName(orderId)}.pdf` }
        ],
        // Where a pair accepted later finds the label of its box.
        "Shipping Label URL (Permanent)": uploadedPdfUrl,
        /*
          FIXED - the consignor got the same label twice.

          sendShippingLabelToDiscord in the automation engine runs on any
          order that has a Shipping Label and has not been marked as told,
          and posts the Shipping Label Ready embed through
          /send-label-to-channel. This flow attaches the label AND posts that
          embed itself a few lines down, so the automation saw an untold
          label and sent a second, identical one. Two embeds, same order,
          same tracking, on every bol label a consignor asked for.

          Marked here rather than after posting, and in the same write as the
          label: the automation reads the record as the change leaves it, so
          anything written later is a race it can win.
        */
        "Label Sent To Discord?": true,
        "Label Error Message": null,
        ...label.fields
      }
    );
  }

  if (label.failed) {
    await holdLabelForWarehouse(parcel.map((row) => row.recordId), orderId, label.failed);

    return {
      ok: true,
      held: true,
      message: `${orderId} goes to our warehouse first: it was added to your Inbound batch on the dashboard.`,
      carrier,
      tracking_number: sendcloud.trackingNumber
    };
  }

  /*
    Delivered, not stored. A label nobody is told about is the same as no
    label at all, and this is the step that went missing when bol orders
    fell through to the store path.

    Whoever is actually shipping gets it, and that is not always the
    consignor. A deal nobody took becomes a quick deal, and then the claimer
    holds the pair and reads the deal channel - so that channel wins when it
    exists, exactly as it does for a store order.
  */
  if (takeIn) {
    return { ok: true, carrier, method: method.name, tracking_number: sendcloud.trackingNumber, label_url: uploadedPdfUrl };
  }

  const claimedChannelId = asText(orderFields["Claimed Channel ID"]);

  /*
    Our own pair: the label is ours, the same rule labelDestination keeps.

    The Seller ID on such a unit is where we once got the pair from, not
    somebody who still has to post it. ORD-039894 (17-12-2026): a held
    return with Own Stock? ticked still carried SE-00309, who has no labels
    channel and no Discord ID. The label was made and stored, then the DM
    fallback threw, the portal said "Failed to request label", and the next
    click would have made a second label for the same box. It goes to our
    own labels channel instead, and with none it simply waits in Pack & Ship.
  */
  const linkedUnitId = first(orderFields["Linked Inventory Unit"]);
  const linkedUnit = !claimedChannelId && linkedUnitId
    ? await airtable(AIRTABLE_INVENTORY_UNITS_TABLE).find(linkedUnitId).catch(() => null)
    : null;
  const ownStock = isOwnStockUnit(linkedUnit);

  const sellerRecord = claimedChannelId
    ? null
    : ownStock
      ? await sellerRecordIdForCode((process.env.KC_OWN_SELLER_ID || "SE-00001").trim().toUpperCase())
          .then((id) => (id ? airtable(AIRTABLE_SELLERS_TABLE).find(id) : null))
          .catch(() => null)
      : await getSellerRecordFromLinkedSellerValue(
          first(orderFields["Linked Seller ID"])
        ).catch(() => null);

  const channelId =
    claimedChannelId || asText(sellerRecord?.fields?.["Labels Channel ID"]);

  const delivery = {
    orderId,
    trackingNumber: sendcloud.trackingNumber,
    labelUrl: uploadedPdfUrl,
    productName: asText(orderFields["Product Name"]),
    sku: asText(orderFields["SKU (Soft)"]) || asText(orderFields["SKU"]),
    size: asText(orderFields["Size"]),
    /*
      One message for the parcel, not one per pair.

      Two embeds with the same tracking number on them read as two labels,
      and a consignor who believes that posts two boxes. The embed names
      every pair it covers instead.
    */
    items: parcelItems
  };

  if (!claimedChannelId && isStoreSellerRecord(sellerRecord)) {
    await sendLabelToLojiqStoreChannel({ channelId, ...delivery });
  } else if (channelId) {
    await sendFinalLabelToDiscordChannel({ channelId, ...delivery });
  } else if (ownStock && !asText(sellerRecord?.fields?.["Discord ID"])) {
    console.log(`📦 ${orderId}: own stock, label waits in Pack & Ship.`);
  } else {
    await sendFinalLabelToDiscordDM({
      discordUserId: asText(sellerRecord?.fields?.["Discord ID"]),
      ...delivery
    });
  }

  return {
    ok: true,
    message:
      parcel.length > 1
        ? `One label for ${parcel.length} items: ${parcelItems.map((item) => item.orderId).join(", ")}`
        : `Label created for ${orderId}`,
    carrier,
    method: method.name,
    tracking_number: sendcloud.trackingNumber,
    parcel: parcelItems.map((item) => item.orderId)
  };
}

/*
 * A parcel we already made, as Sendcloud holds it.
 *
 * Read-only, and there for one question: a label that worked and a label
 * that is refused differ somewhere, and the only place to see where is in
 * the parcel Sendcloud kept. Looked up by the order number we gave it.
 */
app.get("/api/sendcloud/parcel", async (req, res) => {
  try {
    const orderNumber = asText(req.query.order_number);

    if (!orderNumber) return res.status(400).json({ error: "Missing order_number" });

    const url = new URL("https://panel.sendcloud.sc/api/v2/parcels");
    url.searchParams.set("order_number", orderNumber);

    const r = await fetch(url, {
      headers: { Authorization: buildBasicAuthHeader(SENDCLOUD_PUBLIC_KEY, SENDCLOUD_SECRET_KEY) }
    });

    const body = await r.json().catch(() => ({}));

    if (!r.ok) return res.status(r.status).json({ error: JSON.stringify(body).slice(0, 400) });

    const parcels = body.parcels || [];

    return res.json({
      found: parcels.length,
      parcels: parcels.map((parcel) => ({
        id: parcel.id,
        order_number: parcel.order_number,
        status: parcel.status?.message,
        carrier: parcel.carrier?.code,
        method: parcel.shipment?.name,
        method_id: parcel.shipment?.id,
        contract: parcel.contract ?? null,
        brand_id: parcel.brand_id ?? null,
        sender_address: parcel.sender_address ?? null,
        country: parcel.country?.iso_2,
        date: parcel.date_created
      }))
    });
  } catch (err) {
    return res.status(500).json({ error: err.message });
  }
});

/*
 * Which other orders would travel in this one's parcel.
 *
 * Read-only, and asked before a label exists: the portal needs to know
 * which embeds to put on hold the moment a consignor presses Request Label,
 * and the rule for what belongs in one box lives here rather than in two
 * places that can drift apart.
 */
/*
 * The label for a Labels On Contract store's order whose pair is already
 * on our shelf, asked for by the portal.
 *
 * The portal's label request posted a Discord request in the store's label
 * channel for every store, so an own pair linked to a UNION order sat on
 * Requested Label waiting for a label UNION does not make (ORD-036161).
 * For a contract store it now asks here instead, and the label is made the
 * way the parcel scan makes it.
 */
/*
 * NEW - the label for one inbound batch box.
 *
 * Called by the KC portal when a consignor ships his inbound batch (see
 * routeOrderToInboundBatch there). One Sendcloud return from his own address
 * to our warehouse, so the label's sender is where the parcel really starts
 * - which is what UPS in Vecses wants to see. Every order in the box gets
 * the same tracking, label and batch name; the scan in Receive Parcels then
 * brings them all in at once.
 */
app.post("/api/inbound-batch/label", async (req, res) => {
  if (!serviceCallAllowed(req)) return res.status(401).json({ error: "Unauthorized" });

  try {
    const sellerRecordId = asText(req.body?.seller_record_id);
    const orderRecordIds = [...new Set((req.body?.order_record_ids || []).map(asText).filter(Boolean))];
    const batchCode = asText(req.body?.batch_code);
    const weightKg = Number(req.body?.weight_kg);

    if (!sellerRecordId || !orderRecordIds.length || !batchCode || !(weightKg > 0)) {
      return res.status(400).json({ error: "seller_record_id, order_record_ids, batch_code and weight_kg are required" });
    }

    const seller = await airtable(AIRTABLE_SELLERS_TABLE).find(sellerRecordId);

    const orders = await Promise.all(
      orderRecordIds.map((id) => airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE).find(id))
    );

    // Never a second label for a pair that already travels in a box.
    const taken = orders.filter(
      (o) => asText(o.fields["Inbound Batch"]) || asText(o.fields["Inbound Tracking Number"])
    );

    if (taken.length) {
      return res.status(409).json({
        error: `Already in a box: ${taken.map((o) => asText(o.fields["Order ID"]) || o.id).join(", ")}`
      });
    }

    const labels = createInboundBatchLabels({
      authHeader: buildBasicAuthHeader(SENDCLOUD_PUBLIC_KEY, SENDCLOUD_SECRET_KEY),
      optionCode: process.env.INBOUND_RETURN_SHIPPING_OPTION_CODE || ""
    });

    const made = await labels.createReturnLabel({
      from: sellerReturnAddress(seller.fields, warehouseAddress()),
      to: warehouseReturnAddress(warehouseAddress()),
      weightKg,
      orderNumber: batchCode,
      reference: `${batchCode}-${Date.now()}`,
      items: orders.map((o) => ({
        description: asText(o.fields["Product Name"]) || "Sneakers",
        sku: asText(o.fields["SKU"]) || undefined
      }))
    });

    const labelUrl = await uploadPdfToR2({
      key: `shipping-labels/${sanitizeFileName(batchCode)}-inbound.pdf`,
      pdfBuffer: made.pdf
    });

    for (const order of orders) {
      await airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE).update(
        order.id,
        {
          "Inbound Status": "Awaiting Shipment",
          "Inbound Tracking Number": made.trackingNumber,
          "Inbound Label URL": labelUrl,
          "Inbound Batch": batchCode
        },
        { typecast: true }
      );
    }

    console.log(
      `📦 inbound batch ${batchCode}: ${orders.length} pair(s), ${made.option}, ` +
        `tracking ${made.trackingNumber} (return ${made.returnId}).`
    );

    return res.json({
      ok: true,
      batch: batchCode,
      tracking_number: made.trackingNumber,
      label_url: labelUrl,
      return_id: made.returnId,
      parcel_id: made.parcelId
    });
  } catch (err) {
    console.error("inbound-batch label failed:", err);
    return res.status(err.statusCode || 500).json({ error: err.message });
  }
});

/*
 * NEW - the box checklist, ticked off.
 *
 * items: [{ order_record_id, result, note }], result one of
 *   "ok"       - in the box: Received, and the buyer's label is fetched
 *   "missing"  - not in the box: back in the seller's open batch for his
 *                next box, with a note on the order; not Lost, no label
 *   a problem  - in the box but not sellable as sold: Damaged, Flawed, Worn,
 *                Wrong SKU, Wrong Size, Incomplete, Fake. Received, NO label;
 *                the pair goes Troubled (Fake: Void) with the problem written
 *                into Item Condition.
 * A cancelled order's pair that is in the box is Received without a label:
 * it is the consignor's stock, in our warehouse.
 */
const INBOUND_PROBLEMS = ["Damaged", "Flawed", "Worn", "Wrong SKU", "Wrong Size", "Incomplete", "Fake"];

function inboundConditionWith(note, existing) {
  const before = asText(existing);
  if (!note) return before;
  if (before.startsWith(note)) return before;
  return before ? `${note} - ${before}` : note;
}

app.post("/api/inbound-batch/check", async (req, res) => {
  try {
    const trackingNumber = asText(req.body?.tracking_number);
    const items = Array.isArray(req.body?.items) ? req.body.items : [];
    const boxNote = asText(req.body?.box_note);

    if (!trackingNumber || !items.length) {
      return res.status(400).json({ error: "tracking_number and items are required" });
    }

    const today = new Date().toLocaleDateString("nl-NL", { timeZone: "Europe/Amsterdam" });
    const results = [];

    for (const item of items) {
      const recordId = asText(item.order_record_id);
      const result = asText(item.result);
      const note = asText(item.note);

      const record = await airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE).find(recordId);
      const f = record.fields || {};
      const orderId = asText(f["Order ID"]) || recordId;

      if (asText(f["Inbound Tracking Number"]) !== trackingNumber) {
        results.push({ order_id: orderId, ok: false, note: "not on this box's tracking - skipped" });
        continue;
      }

      const batch = asText(f["Inbound Batch"]) || trackingNumber;
      const cancelled = ["Cancelled", "Returned"].includes(asText(f["Fulfillment Status"]));
      const unitId = first(f["Linked Inventory Unit"]);
      const line = (what) =>
        `${today} ${batch}: ${what}${note ? ` - ${note}` : ""}${boxNote ? ` [box: ${boxNote}]` : ""}`;

      if (result === "missing") {
        // Not in the box, but not lost either: it may come in the seller's
        // next box. The order goes back to his open batch on the dashboard
        // (off this box's tracking, so a later box can carry it), and no
        // label is asked for. The note stays on the order.
        await airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE).update(record.id, {
          "Inbound Status": "In Batch",
          "Inbound Tracking Number": "",
          "Inbound Batch": "",
          "Inbound Label URL": null,
          "Inbound Check": line("MISSING from the box, back in the seller's batch")
        }, { typecast: true });

        results.push({ order_id: orderId, ok: true, note: "missing: back in the seller's batch for his next box" });
        continue;
      }

      const problem = INBOUND_PROBLEMS.find((p) => p.toLowerCase() === result.toLowerCase());

      if (result !== "ok" && !problem) {
        results.push({ order_id: orderId, ok: false, note: `unknown result "${result}"` });
        continue;
      }

      await airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE).update(record.id, {
        "Inbound Status": "Received",
        "Inbound Check": line(problem ? `in the box, ${problem.toUpperCase()}` : cancelled ? "in the box (order was cancelled)" : "OK")
      });

      if (problem) {
        if (unitId) {
          const unit = await airtable("Inventory Units").find(unitId).catch(() => null);
          await airtable("Inventory Units")
            .update(unitId, {
              "Issue Status": "Troubled",
              "Availability Status": problem === "Fake" ? "Void" : "Troubled",
              "Item Condition": inboundConditionWith(`${problem}${note ? `: ${note}` : ""} (inbound ${batch}, ${today})`, unit?.fields?.["Item Condition"])
            }, { typecast: true })
            .catch((e) => console.error(`unit ${unitId}:`, e.message));
        }

        results.push({ order_id: orderId, ok: true, note: `${problem}: held, no label` });
        continue;
      }

      if (cancelled) {
        results.push({ order_id: orderId, ok: true, note: "order cancelled: pair is consignor stock here, no label" });
        continue;
      }

      const fetched = await callPortal("/api/internal/marketplace/label-after-arrival", { order_record_id: record.id })
        .catch((error) => ({ ok: false, error: error.message }));

      results.push({
        order_id: orderId,
        ok: fetched?.ok !== false,
        note: fetched?.ok === false ? `received, label failed: ${fetched.error || "unknown"}` : fetched?.already ? "received, label already there" : "received, label ready"
      });
    }

    console.log(`📦 box ${trackingNumber} checked:`, results.map((r) => `${r.order_id} ${r.note}`).join("; "));

    return res.json({ ok: true, results });
  } catch (error) {
    console.error("inbound-batch check failed:", error);
    return res.status(500).json({ error: "Failed to check in the box", details: error.message });
  }
});

app.post("/api/contract-store-label", oneParcelAtATime(async (req, res) => {
  if (!serviceCallAllowed(req)) {
    return res.status(401).json({ error: "Not allowed" });
  }

  // Lets the portal see this build understands only_if_here before it
  // relies on it: an older one would make a label for any pair.
  if (req.body?.probe === true) {
    return res.status(200).json({ ok: true, supports: ["only_if_here"] });
  }

  const recordId = asText(req.body?.record_id);

  if (!/^rec[A-Za-z0-9]{14}$/.test(recordId)) {
    return res.status(400).json({ error: "Missing or invalid record_id" });
  }

  try {
    const orderRecord = await airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE).find(recordId);
    const orderFields = orderRecord.fields || {};
    const orderId = asText(orderFields["Order ID"]) || recordId;

    if (asText(orderFields["Tracking Number"])) {
      return res.status(200).json({ ok: true, already: true, order_id: orderId });
    }

    const clientId = first(orderFields["Client"]);
    if (!clientId) throw new Error(`The Order ${orderId} has no linked Client`);

    const merchantRecord = await airtable(AIRTABLE_MERCHANTS_TABLE).find(clientId);
    const merchantFields = merchantRecord.fields || {};

    if (!merchantFields["Labels On Contract?"]) {
      return res.status(400).json({ error: `${orderId}: store is not on Labels On Contract` });
    }

    /*
     * Here or not decides where the parcel leaves from.
     *
     * This side knows who keeps stock here - the same rule Receive Pairs and
     * the parcel scan go by. A Vinted pair (SE-00467) is on our shelf though
     * the portal only knows "Own Stock?" (ORD-034022, 03-12-2026).
     */
    const unitId = first(orderFields["Linked Inventory Unit"]);
    const unit = unitId
      ? await airtable(AIRTABLE_INVENTORY_UNITS_TABLE).find(unitId).catch(() => null)
      : null;

    const here = arrivedAtWarehouse(orderRecord) || (unit ? await isWarehouseItem(unit) : false);

    /*
     * Every label of a Labels On Contract store is on our contract, also for
     * a consignor shipping from home (Dario, 18-12-2026). only_if_here is no
     * longer honoured: Mikail asked a label for UNION #1070 and got a Discord
     * request nobody answers instead. Not here means it leaves from his
     * address, so the courier is picked for his country.
     */
    const fromCountry = here ? "NL" : await getSellerCountryCodeFromOrderFields(orderFields);

    /*
     * A pair that belongs in a box which already has its label: the same
     * label, and the shop told this item travels on it too. For a pair left
     * out of a parcel, without buying a second label.
     */
    const joinId = asText(req.body?.join_parcel_of);

    // Asked for by hand, or found: a pair accepted after the rest of its box
    // got a label goes into that box while the label is still unopened.
    const lead = joinId
      ? await airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE).find(joinId)
      : here ? null : await openParcelFor({ orderRecord, orderFields });

    if (lead) {
      const lf = lead.fields || {};
      const tracking = asText(lf["Tracking Number"]);

      if (!tracking || !asText(lf["Shipping Label URL (Permanent)"])) throw new Error(`${asText(lf["Order ID"]) || lead.id} has no label to join`);
      if (asText(lf["Shopify Order ID"]) !== asText(orderFields["Shopify Order ID"])) {
        throw new Error(`${orderId} is not in the same shop order as ${asText(lf["Order ID"]) || lead.id}`);
      }

      const joined = await putOnParcelLabel({ recordId, lead, tell: !joinId });
      console.log(`${orderId}: into the box of ${joined}, label ${tracking}`);

      const shopify = (asText(merchantFields["Shopify Fulfillment Mode"]) || "None") === "None"
        ? null
        : await fulfillShopifyOrderWithTracking({
            shopDomain: asText(merchantFields["Shopify Store URL"]).replace(/^https?:\/\//, "").replace(/\/$/, ""),
            accessToken: asText(merchantFields["Shopify Token"]),
            shopifyOrderId: asText(orderFields["Shopify Order ID"]),
            variantIds: [orderFields["Shopify Variant ID"]],
            trackingNumber: tracking,
            trackingUrl: asText(lf["Tracking URL"]),
            carrier: asText(lf["Shipping Carrier"])
          }).catch((error) => ({ error: error.message }));

      return res.status(200).json({ ok: true, order_id: orderId, carrier: asText(lf["Shipping Carrier"]) || null, joined, tracking, shopify });
    }

    // His own pairs leave from his address together; one on our table does not wait for them.
    const { carrier, shopifyFulfillment } = await createContractStoreLabel({ orderRecord, merchantFields, fromCountry, bundle: !here });

    return res.status(200).json({ ok: true, order_id: orderId, carrier, shopify: shopifyFulfillment });
  } catch (error) {
    console.error(`contract-store-label ${recordId} failed:`, error.message);
    await markUnfulfilledOrderLabelError(recordId, error.message).catch(() => {});
    return res.status(500).json({ error: error.message });
  }
}));

/*
 * A contract label that has to be made again from another country.
 *
 * The normal route makes it as if the pair leaves Huizen. When it turns out
 * to lie with the seller abroad, this draws a new one for the courier that
 * collects there, moves the order and the store's Shopify to the new number,
 * and cancels the old label - in that order, so the order is never without a
 * label. Not once the parcel moves, and not for a label that carries more
 * than this order. Posting it to the seller stays with /send-label-to-channel.
 */
const replacingLabels = new Set();

app.post("/api/internal/contract-label/replace", async (req, res) => {
  if (!serviceCallAllowed(req)) return res.status(401).json({ error: "Not allowed" });
  if (req.body?.probe === true) return res.json({ ok: true });

  const recordId = asText(req.body?.record_id);
  const expected = asText(req.body?.tracking_number);
  const fromCountry = asText(req.body?.from_country).toUpperCase();

  if (!/^rec[A-Za-z0-9]{14}$/.test(recordId)) return res.status(400).json({ error: "Missing or invalid record_id" });
  if (!expected) return res.status(400).json({ error: "Missing tracking_number of the label to replace" });
  if (!/^[A-Z]{2}$/.test(fromCountry)) return res.status(400).json({ error: "Missing or invalid from_country" });
  if (replacingLabels.has(recordId)) return res.status(409).json({ error: "Already being replaced" });

  replacingLabels.add(recordId);

  try {
    const orderRecord = await airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE).find(recordId);
    const fields = orderRecord.fields || {};
    const orderId = asText(fields["Order ID"]) || recordId;
    const current = asText(fields["Tracking Number"]);

    // The caller names the label it means, so a second call replaces nothing.
    if (current !== expected) {
      return res.status(409).json({ error: `${orderId} has tracking ${current || "none"}, not ${expected}` });
    }

    if (!["", "Pending"].includes(asText(fields["Shipping Status"]))) {
      return res.status(409).json({ error: `${orderId} is already ${asText(fields["Shipping Status"])}` });
    }

    const sharing = await airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE)
      .select({
        fields: ["Order ID"],
        filterByFormula: `TRIM({Tracking Number} & '') = '${escapeFormulaValue(current)}'`,
        maxRecords: 2
      })
      .all();

    if (sharing.length > 1) return res.status(409).json({ error: "This label carries more than one order" });

    const clientId = first(fields["Client"]);
    const merchantFields = clientId ? (await airtable(AIRTABLE_MERCHANTS_TABLE).find(clientId)).fields || {} : {};

    if (!merchantFields["Labels On Contract?"]) {
      return res.status(400).json({ error: `${orderId}: store is not on Labels On Contract` });
    }

    const label = await createContractStoreLabel({ orderRecord, merchantFields, fromCountry, replaceTracking: current });

    const cancelled = await cancelSendcloudLabel(current).catch((error) => ({ cancelled: false, error: error.message }));

    console.log(`${orderId}: label ${current} replaced by ${label.carrier} ${label.trackingNumber}`, JSON.stringify(cancelled));

    return res.json({
      ok: true,
      order_id: orderId,
      carrier: label.carrier,
      tracking_number: label.trackingNumber,
      label_url: label.labelUrl,
      shopify: label.shopifyFulfillment,
      old_label: cancelled
    });
  } catch (error) {
    console.error(`contract-label replace ${recordId} failed:`, error.message);
    return res.status(500).json({ error: error.message });
  } finally {
    replacingLabels.delete(recordId);
  }
});

app.get("/api/parcel-siblings", async (req, res) => {
  try {
    const recordId = asText(req.query.record_id);

    if (!recordId) return res.status(400).json({ error: "Missing record_id" });

    const orderRecord = await airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE).find(recordId);
    const orderFields = orderRecord.fields || {};

    /*
      Only where one label really does cover the lot.

      A marketplace sale and a store that has us draw labels on its contract
      both end in one parcel made here. A store that supplies its own labels
      does not: it is asked once per order and uploads one label per order,
      so the other item is still waiting for its own. Saying otherwise would
      take the button away from a pair that nobody has a label for.
    */
    const marketplaceOrder = !!asText(orderFields["Marketplace"]);

    const clientId = first(orderFields["Client"]);

    const merchant = !marketplaceOrder && clientId
      ? await airtable(AIRTABLE_MERCHANTS_TABLE).find(clientId).catch(() => null)
      : null;

    const bundles = marketplaceOrder || !!merchant?.fields?.["Labels On Contract?"];

    const siblings = bundles
      ? await parcelSiblingOrders({ orderRecord, orderFields })
      : [];

    return res.json({
      ok: true,
      order_id: asText(orderFields["Order ID"]) || recordId,
      bundles,
      siblings: siblings.map((row) => ({
        record_id: row.id,
        order_id: asText(row.fields?.["Order ID"]) || row.id
      }))
    });
  } catch (error) {
    console.error("parcel-siblings failed:", error.message);

    return res.status(500).json({ error: "Failed to read the parcel", details: error.message });
  }
});

/*
 * Turum: a wholesaler in Poland we reserve pairs from through their API.
 *
 * They ship on a label of their own, from Poland, so they need the buyer's
 * address at the moment we reserve - and that address exists here in only
 * two places: on a bol order, and in the Shopify of a store whose labels we
 * make on our contract. The portal asks this first; anything else is a sale
 * Turum may not fill.
 *
 * Behind COUNTER_OFFERS_SECRET, because the answer is a shopper's address.
 */
function turumCallRefused(req) {
  const secret = process.env.COUNTER_OFFERS_SECRET;

  return !secret || asText(req.headers["x-kc-secret"]) !== secret;
}

async function turumOrderContext(recordId) {
  const orderRecord = await airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE).find(recordId);
  const orderFields = orderRecord.fields || {};
  const marketplace = asText(orderFields["Marketplace"]).toLowerCase();

  if (marketplace) return { orderFields, channel: marketplace, merchantFields: null };

  const clientId = first(orderFields["Client"]);
  const merchant = clientId
    ? await airtable(AIRTABLE_MERCHANTS_TABLE).find(clientId).catch(() => null)
    : null;
  const merchantFields = merchant?.fields || {};

  return {
    orderFields,
    merchantFields,
    channel: merchantFields["Labels On Contract?"] ? "contract_store" : "store"
  };
}

function shopifyAccessFor(merchantFields) {
  return {
    shopDomain: asText(merchantFields["Shopify Store URL"])
      .replace(/^https?:\/\//, "")
      .replace(/\/$/, ""),
    accessToken: asText(merchantFields["Shopify Token"])
  };
}

app.post("/api/internal/turum/ship-to", async (req, res) => {
  if (turumCallRefused(req)) return res.status(401).json({ error: "Unauthorized" });

  try {
    const recordId = asText(req.body?.record_id);

    if (!recordId) return res.status(400).json({ error: "Missing record_id" });

    const { orderFields, merchantFields, channel } = await turumOrderContext(recordId);

    let address = null;

    if (channel === "bol") {
      address = customerAddressFromOrderFields(orderFields);
      address.phone = address.phone || SENDCLOUD_MARKETPLACE_FALLBACK_PHONE;
    } else if (channel === "contract_store") {
      const { shopDomain, accessToken } = shopifyAccessFor(merchantFields);
      const shopifyOrderId = asText(orderFields["Shopify Order ID"]);

      if (!shopDomain || !accessToken || !shopifyOrderId) {
        return res.status(409).json({ error: "No Shopify order to read the address from", channel });
      }

      const shopifyOrder = await getShopifyOrder({ shopDomain, accessToken, orderId: shopifyOrderId });

      address = extractCustomerAddress(shopifyOrder);
    } else {
      return res.status(409).json({ error: "Turum may not fill this sale", channel });
    }

    if (!address.name || !address.address1 || !address.city || !address.postalCode || !address.country) {
      return res.status(409).json({ error: "The address is incomplete", channel });
    }

    return res.json({
      ok: true,
      channel,
      order_id: asText(orderFields["Order ID"]),
      address: {
        name: address.name,
        street: [address.address1, address.houseNumber].filter(Boolean).join(" "),
        street_2: address.address2 || "",
        city: address.city,
        zip_code: address.postalCode,
        country: address.country.toUpperCase(),
        phone_number: address.phone || SENDCLOUD_MARKETPLACE_FALLBACK_PHONE,
        email: address.email || ""
      }
    });
  } catch (err) {
    console.error("[turum] ship-to failed:", err.message);

    return res.status(500).json({ error: err.message });
  }
});

/*
 * Turum's tracking, onto our order.
 *
 * Their parcel takes the place of a label we would have made: the tracking
 * number and URL go on the record the same way, the status goes to Ready to
 * Ship, and the tracking sync takes it from there - Shipped, the shopper's
 * mail, and on bol the shipment report. A store on our contract also gets
 * its Shopify order fulfilled with it, as the label route does.
 */
app.post("/api/internal/turum/tracking", async (req, res) => {
  if (turumCallRefused(req)) return res.status(401).json({ error: "Unauthorized" });

  try {
    const recordId = asText(req.body?.record_id);
    const trackingNumber = asText(req.body?.tracking_number);
    const carrier = asText(req.body?.carrier);
    const trackingUrl = asText(req.body?.tracking_url);

    if (!recordId || !trackingNumber) {
      return res.status(400).json({ error: "Missing record_id or tracking_number" });
    }

    const { orderFields, merchantFields, channel } = await turumOrderContext(recordId);

    await airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE).update(recordId, {
      "Fulfillment Status": "Ready to Ship",
      "Shipping Status": "Pending",
      "Tracking Number": trackingNumber,
      "Tracking URL": trackingUrl,
      "Shipping Carrier": carrier,
      // There is no label for the bot to post; Turum holds it.
      "Label Sent To Discord?": true,
      "Label Error Message": null
    });

    let shopifyFulfillment = null;

    if (
      channel === "contract_store" &&
      (asText(merchantFields["Shopify Fulfillment Mode"]) || "None") !== "None"
    ) {
      const { shopDomain, accessToken } = shopifyAccessFor(merchantFields);

      shopifyFulfillment = await fulfillShopifyOrderWithTracking({
        shopDomain,
        accessToken,
        shopifyOrderId: asText(orderFields["Shopify Order ID"]),
        variantIds: [orderFields["Shopify Variant ID"]],
        trackingNumber,
        trackingUrl,
        carrier
      }).catch((error) => {
        console.error(`[turum] ${recordId}: tracking written, Shopify not told:`, error.message);
        return { error: error.message };
      });
    }

    return res.json({ ok: true, channel, shopify: shopifyFulfillment });
  } catch (err) {
    console.error("[turum] tracking failed:", err.message);

    return res.status(500).json({ error: err.message });
  }
});

app.post("/api/request-label", oneParcelAtATime(async (req, res) => {
  try {
    const source = asText(req.body?.source);
    const recordId = asText(req.body?.record_id);

    if (!source) {
      return res.status(400).json({ error: "Missing source" });
    }

    if (!recordId) {
      return res.status(400).json({ error: "Missing record_id" });
    }

    if (!["quick_deal", "wtb_deal", "marketplace"].includes(source)) {
      return res.status(400).json({ error: "Unsupported source" });
    }

    const orderRecord = await airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE).find(recordId);
    const orderFields = orderRecord.fields || {};
    const orderId = asText(orderFields["Order ID"]) || orderRecord.id;

    const existingTrackingNumber = asText(orderFields["Tracking Number"]);
    const existingShippingLabel = Array.isArray(orderFields["Shipping Label"])
      ? orderFields["Shipping Label"]
      : [];
    
    if (existingTrackingNumber || existingShippingLabel.length > 0) {
      /*
        A pair that already travels in a parcel is not a mistake to report.

        Two pairs from one consignor in one marketplace order share a label,
        and both deals keep a Request Label button under them. Pressing the
        second one is the natural thing to do, and being told "a label
        already exists" reads like something went wrong - so he asks, or
        worse, goes looking for a second label that must not exist.
      */
      const sameParcel = await ordersOnTracking(existingTrackingNumber, orderRecord.id);

      if (sameParcel.length) {
        const others = sameParcel
          .map((row) => asText(row.fields?.["Order ID"]) || row.id)
          .join(", ");

        return res.status(200).json({
          ok: true,
          already_in_parcel: true,
          message:
            `${orderId} is already in the parcel with ${others}. ` +
            `One box, one label, tracking ${existingTrackingNumber}.`,
          tracking_number: existingTrackingNumber
        });
      }

      return res.status(400).json({
        error: `A label already exists for ${orderId}`
      });
    }

    /*
      Nothing below this line applies to a marketplace sale.

      The rest of the route asks a store for a label, or makes one from the
      store's own Shopify order. A bol sale has neither: no store to ask, no
      Shopify order to read, and the shopper's address already on our record.

      Decided on the order rather than on which button was pressed. A bol
      sale can arrive here twice over: the consignor presses Request Label
      on his own deal, or nobody took it, it became a quick deal and whoever
      claimed it presses the button in that channel instead. Same parcel to
      the same shopper either way, so trusting the caller's own word for it
      would only mean the second route fails on a Shopify order that was
      never there.
    */
    const isBolOrder = asText(orderFields["Marketplace"]).toLowerCase() === "bol";

    /*
      The other marketplaces, claimed as a quick deal or a want-to-buy deal.

      Woovin, SneakerAsk, Hypeneedz, Shade Studios and Nordic Sneakers each
      have their own label, and the portal is what knows how to get it -
      Woovin's sits behind a token only the consignment service holds, and a
      claimer outside DPD has to send the pair to us first. Below this line
      they fell through to the store path, found a marketplace "merchant"
      with no label channel and failed, so the claimer pressed Request Label
      and got nothing. ORD-034481 (Woovin, claimed from France).

      Handed to the same function the consignor's own Request Label runs, so
      a claimed deal ends exactly where an unclaimed one would. The label
      lands in the claim channel: the WMS delivers to "Claimed Channel ID"
      first.
    */
    const marketplace = asText(orderFields["Marketplace"]);

    if (source !== "marketplace" && marketplace && !isBolOrder) {
      const result = await callPortal(
        "/api/consignment/request-label",
        { order_record_id: orderRecord.id },
        { timeoutMs: 90000 }
      );

      return res.status(200).json({
        ok: true,
        ...result,
        message: `Label requested for ${orderId}. It will be posted in this channel.`
      });
    }

    if (source === "marketplace" || isBolOrder) {
      return res.status(200).json(
        await createMarketplaceLabel({
          orderRecord,
          orderFields,
          orderId,
          dry: req.body?.dry === true,
          contractId: /^\d+$/.test(asText(req.body?.contract_id)) ? asText(req.body.contract_id) : null,
          methodId: /^\d+$/.test(asText(req.body?.shipping_method_id)) ? asText(req.body.shipping_method_id) : null,
          toWarehouse: req.body?.to_warehouse === true
        })
      );
    }

    const clientId = first(orderFields["Client"]);
    if (!clientId) {
      throw new Error(`The Order ${orderId} has no linked Client`);
    }

    const dealChannelId =
      source === "wtb_deal"
        ? asText(orderFields["WTB Created Channel ID"])
        : asText(orderFields["Claimed Channel ID"]);
    
    if (!dealChannelId) {
      throw new Error(
        source === "wtb_deal"
          ? `Missing WTB Created Channel ID for order ${orderId}`
          : `Missing Claimed Channel ID for order ${orderId}`
      );
    }

    const merchantRecord = await airtable(AIRTABLE_MERCHANTS_TABLE).find(clientId);
    const merchantFields = merchantRecord.fields || {};

    const labelsOnContract = !!merchantFields["Labels On Contract?"];
    const labelRequestChannelId = asText(merchantFields["Label Request Channel ID"]);

    if (!labelsOnContract) {
      if (!labelRequestChannelId) {
        throw new Error(`Missing Label Request Channel ID for merchant linked to order ${orderId}`);
      }

      if (!APP_PUBLIC_BASE_URL) {
        throw new Error("Missing APP_PUBLIC_BASE_URL");
      }

      const labelRequestUrl =
        `${asText(APP_PUBLIC_BASE_URL).replace(/\/$/, "")}/label-request.html?record_id=${encodeURIComponent(orderRecord.id)}`;

      const shippingRoute = await shippingRouteForOrder(orderRecord.id);

      if (shippingRoute?.route === "via_warehouse") {
        await tellSellerToUseBatch(orderRecord.id);

        return res.status(200).json({
          ok: true,
          batched: true,
          message:
            `${orderId} goes to our warehouse first: it was added to your Inbound batch on the dashboard. ` +
            `Ship it there together with your other pairs, in one box.`
        });
      }

      await airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE).update(orderRecord.id, {
        "Fulfillment Status": "Requested Label",
        "Label Error Message": null
      });

      const sellerCountryCode = await getSellerCountryCodeFromOrderFields(orderFields);

      const { preferredCourier, instructionText } = courierFromRoute(
        shippingRoute,
        await getPreferredCourierForCountryCode(sellerCountryCode)
      );
      
      const courierInstruction =
        instructionText ||
        (preferredCourier ? `Please provide a ${preferredCourier} label.` : "");

      await postLabelRequestToDiscordBot({
        channelId: labelRequestChannelId,
        recordId: orderRecord.id,
        orderId,
        shopifyOrderNumber: asText(orderFields["Shopify Order Number"]),
        productName: asText(orderFields["Product Name"]),
        sku: asText(orderFields["SKU"]),
        size: asText(orderFields["Size"]),
        storeName: asText(orderFields["Store Name"]) || asText(merchantFields["Store Name"]),
        labelRequestUrl,
        sellerCountryCode,
        preferredCourier,
        courierInstruction
      });

      return res.status(200).json({
        ok: true,
        message: `Manual label request sent for ${orderId}`
      });
    }

    const shopDomain = asText(merchantFields["Shopify Store URL"])
      .replace(/^https?:\/\//, "")
      .replace(/\/$/, "");

    const accessToken = asText(merchantFields["Shopify Token"]);
    const shopifyOrderId = asText(orderFields["Shopify Order ID"]);
    const storeName = asText(orderFields["Store Name"]) || asText(merchantFields["Store Name"]);
    const shopifyOrderNumber = asText(orderFields["Shopify Order Number"]);

    if (!shopDomain) throw new Error(`Missing Shopify Store URL for merchant linked to order ${orderId}`);
    if (!accessToken) throw new Error(`Missing Shopify Token for merchant linked to order ${orderId}`);
    if (!shopifyOrderId) throw new Error(`Missing Shopify Order ID on order ${orderId}`);

    const shopifyOrder = await getShopifyOrder({
      shopDomain,
      accessToken,
      orderId: shopifyOrderId
    });

    const customerAddress = extractCustomerAddress(shopifyOrder);

    if (!customerAddress.houseNumber) {
      throw new Error(`Customer address is missing a detectable house number for order ${orderId}`);
    }

    /*
      A store order can hold two items from one consignor just as a
      marketplace order can, and they travel the same way: one box, one
      label. Same grouping, same reason - he is asked for one parcel and
      billed for one.
    */
    const storeSiblings = await parcelSiblingOrders({ orderRecord, orderFields });

    const storeParcel = [
      { recordId: orderRecord.id, fields: orderFields },
      ...storeSiblings.map((row) => ({ recordId: row.id, fields: row.fields || {} }))
    ];

    const storeParcelItems = storeParcel.map((row) => ({
      orderId: asText(row.fields["Order ID"]) || row.recordId,
      productName: asText(row.fields["Product Name"]),
      sku: asText(row.fields["SKU (Soft)"]) || asText(row.fields["SKU"]),
      size: asText(row.fields["Size"])
    }));

    if (storeParcel.length > 1) {
      console.log(
        `${orderId}: one parcel for ${storeParcel.length} items - ` +
          `${storeParcelItems.map((item) => item.orderId).join(", ")}`
      );
    }

    /*
      The courier is decided by where the consignor sits, as for a
      marketplace sale: DPD where it can collect, UPS everywhere else, and
      UPS again when DPD does not reach the shopper.

      FIXED - this read one shipping option per destination from Outbound
      Shipping Codes, which knows nothing about the consignor. A consignor in
      Poland was handed a DPD label he cannot hand in, and a shopper in any
      country but NL, BE and DE got no label at all: the table has no row
      for them.
    */
    const sellerCountryCode = await getSellerCountryCodeFromOrderFields(orderFields);
    const storeParcelWeightKg = (Number(SENDCLOUD_MARKETPLACE_WEIGHT_KG) * storeParcel.length).toFixed(2);

    // A shopper who chose a pick-up point gets it, on UPS - see pickStoreShipping.
    const { carrier, method, servicePoint } = await pickStoreShipping({
      orderId,
      fromCountry: sellerCountryCode,
      customerAddress,
      weightKg: Number(storeParcelWeightKg),
      shopDomain,
      accessToken,
      shopifyOrder
    });

    if (req.body?.dry === true) {
      return res.status(200).json({
        ok: true,
        dry: true,
        order: orderId,
        store: storeName,
        consignorCountry: sellerCountryCode || null,
        carrier,
        method: `${method.name} (#${method.id})`,
        parcel: storeParcelItems,
        weightKg: storeParcelWeightKg,
        shipTo: customerAddress.country,
        servicePoint: describeServicePoint(servicePoint),
        shopifyShipping: (shopifyOrder.shipping_lines || []).map((line) => asText(line.title)),
        shopifyNoteAttributes: shopifyOrder.note_attributes || [],
        shopifyFulfillmentMode: asText(merchantFields["Shopify Fulfillment Mode"]) || "None"
      });
    }

    const sendcloud = await createSendcloudLabelAsStore({
      customerAddress,
      shippingOptionCode: method.id,
      orderId,
      storeName,
      shopifyOrderNumber,
      weightKg: storeParcelWeightKg,
      contractId: /^\d+$/.test(asText(req.body?.contract_id)) ? asText(req.body.contract_id) : null,
      servicePointId: servicePoint?.point?.id || null
    }, { merchantRecordId: clientId, merchantFields });

    const labelPdfBuffer = await fetchBuffer(sendcloud.labelUrl, {
      Authorization: buildBasicAuthHeader(SENDCLOUD_PUBLIC_KEY, SENDCLOUD_SECRET_KEY)
    });

    const r2Key = `shipping-labels/${sanitizeFileName(orderId)}.pdf`;
    const label = await withConsignorSender({
      recordId: orderRecord.id,
      orderId,
      trackingNumber: sendcloud.trackingNumber,
      pdfBuffer: labelPdfBuffer
    });
    const uploadedPdfUrl = await uploadPdfToR2({
      key: r2Key,
      pdfBuffer: label.pdfBuffer
    });

    for (const row of storeParcel) {
      const isTheOneAsked = row.recordId === orderRecord.id;

      await airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE).update(row.recordId, {
        "Fulfillment Status": "Requested Label",
        "Tracking Number": sendcloud.trackingNumber,
        "Shipping Carrier": carrier,
        "Shipping Label": [
          {
            url: uploadedPdfUrl,
            filename: `${sanitizeFileName(orderId)}.pdf`
          }
        ],
        /*
          The others were told about in the embed below, which names every
          item in the box. Without this the automation on untold labels
          would post one more for each of them, and a second embed with the
          same tracking number on it reads as a second parcel.
        */
        ...(isTheOneAsked && !label.failed ? {} : { "Label Sent To Discord?": true }),
        "Label Error Message": null,
        ...label.fields
      });
    }

    if (label.failed) {
      await holdLabelForWarehouse(storeParcel.map((row) => row.recordId), orderId, label.failed);
    } else {
      await sendFinalLabelToDiscordChannel({
        channelId: dealChannelId,
        orderId,
        trackingNumber: sendcloud.trackingNumber,
        labelUrl: uploadedPdfUrl,
        items: storeParcelItems
      });
    }

    /*
      After the records say Requested Label, never before: the store
      fulfillment sync reads a closed Shopify line under a record that is
      still Confirmed as "the store sent it itself" and marks it Store
      Fulfilled. Requested Label is outside what it watches.

      None means the store keeps its Shopify to itself.
    */
    let shopifyFulfillment = null;

    if ((asText(merchantFields["Shopify Fulfillment Mode"]) || "None") !== "None") {
      shopifyFulfillment = await fulfillShopifyOrderWithTracking({
        shopDomain,
        accessToken,
        shopifyOrderId,
        variantIds: storeParcel.map((row) => row.fields["Shopify Variant ID"]),
        trackingNumber: sendcloud.trackingNumber,
        trackingUrl: sendcloud.trackingUrl,
        carrier
      }).catch((error) => {
        console.error(`${orderId}: label made, Shopify not told:`, error.message);
        return { error: error.message };
      });

      if (shopifyFulfillment?.missing?.length) {
        console.warn(
          `${orderId}: no open Shopify line for variant ${shopifyFulfillment.missing.join(", ")} - ` +
            "already fulfilled or cancelled in the store"
        );
      }
    }

    return res.status(200).json({
      ok: true,
      message:
        storeParcel.length > 1
          ? `One label for ${storeParcel.length} items: ${storeParcelItems.map((item) => item.orderId).join(", ")}`
          : `Label created for ${orderId}`,
      parcel: storeParcelItems.map((item) => item.orderId),
      carrier,
      servicePoint: describeServicePoint(servicePoint),
      shopify: shopifyFulfillment
    });
  } catch (error) {
    console.error("request-label failed:", error);
    return res.status(500).json({
      error: "Failed to request label",
      details: error.message
    });
  }
}));

/*
 * Where an order's label goes: the claimed channel, the WTB channel, the
 * seller's labels channel, or a DM - and for a Lojiq store, through the
 * Lojiq bot. One answer for the label and for the notice that cancels it,
 * so the "do not post this" lands next to the label it is about.
 *
 * Returns { skipped } when the label is for us and goes nowhere.
 */
async function labelDestination(record, { skipOrderChannel = false, forNotice = false } = {}) {
  const fields = record.fields || {};

  /*
   * Nobody to send it to: the label is for us.
   *
   * A pair that was sent to the warehouse first gets the marketplace's
   * own label the moment it is scanned in, and that lands on this order
   * like any other label. Posting it to the consignor told them to ship a
   * pair they had already handed over - ORD-028065 (15-10-2026), where
   * SE-00930 got the Woovin label after the pair was on our table. We
   * pack it in Pack & Ship, so it is marked sent and goes nowhere.
   */
  if (arrivedAtWarehouse(record)) {
    return { skipped: "pair arrived at the warehouse" };
  }

  /*
   * NEW - a label the consignor cannot post.
   *
   * Madonnina saw "UPS/DPD" for a Hungarian seller, could only make UPS,
   * and the label went to the seller - a parcel for Vecses. Before posting,
   * the portal is asked whether this consignor can post this carrier; if
   * not, the label stays here for Huizen and the pair joins his inbound
   * batch (the portal marks it).
   */
  const labelCarrier = carrierFromTracking(fields["Tracking Number"]);

  /*
   * NEW - a notice about the order is not a label.
   *
   * The carrier check holds the label here, but the consignor still has the
   * pair and is sending it in his inbound batch. A cancel notice must reach
   * him all the same: BTB1151 (ORD-036798, 11-12-2026) was cancelled by
   * Nordic, the UPS label had been held for SE-00734, and "nobody to tell"
   * left him packing a pair for an order that no longer existed. So for a
   * notice (forNotice) the check is skipped; only a pair already on our
   * table means there is nobody to tell.
   */
  if (labelCarrier && !forNotice && !arrivedAtWarehouse(record)) {
    const check = await callPortal(
      "/api/internal/shipping-route",
      { order_record_id: record.id, label_carrier: labelCarrier },
      { timeoutMs: 15000 }
    ).catch((error) => {
      console.error(`label carrier check for ${record.id} failed, label goes out:`, error.message);
      return null;
    });

    if (check?.hold) {
      await airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE)
        .update(record.id, {
          "Label Error Message":
            `${labelCarrier} label held: ${check.seller_id || "this consignor"} cannot post it from his country. ` +
            `The pair comes to Huizen in his inbound batch; ship it from here on this label.`
        })
        .catch(() => {});

      return { skipped: `${labelCarrier} label held for the warehouse (consignor cannot post it)`, held: true };
    }
  }

  const claimedChannelId = asText(fields["Claimed Channel ID"]);
  const wtbChannelId = asText(fields["WTB Created Channel ID"]);

  const targetChannelId = skipOrderChannel ? "" : claimedChannelId || wtbChannelId;

  if (targetChannelId) {
    return { channelId: targetChannelId, discordUserId: "", storeSeller: false, markLabelOk: true };
  }

  const linkedInventoryUnitIds = Array.isArray(fields["Linked Inventory Unit"])
    ? fields["Linked Inventory Unit"]
    : [];

  if (!linkedInventoryUnitIds.length) {
    throw new Error("No channel ID found and no linked inventory unit found");
  }

  const inventoryRecord = await airtable(AIRTABLE_INVENTORY_UNITS_TABLE)
    .find(linkedInventoryUnitIds[0]);

  /*
   * Our own pair: the label is ours, so it goes to our own labels channel.
   *
   * The Seller ID on such a unit is where we once bought the pair, not
   * somebody who still has to post it. Reading it as a destination is how
   * KicksbyMattie (SE-00879) was handed four Woovin labels in November 2026
   * for pairs that were on our own shelf, and posted two of them
   * (ORD-033734, ORD-033784). Our own seller record carries a Labels
   * Channel ID like any consignor's, so we read our own deals exactly the
   * way they read theirs; with no channel and no DM on it the label simply
   * waits in Pack & Ship.
   */
  const ownSellerCode = (process.env.KC_OWN_SELLER_ID || "SE-00001").trim().toUpperCase();

  const sellerRecordId = isOwnStockUnit(inventoryRecord)
    ? await sellerRecordIdForCode(ownSellerCode)
    : Array.isArray(inventoryRecord.fields["Seller ID"])
      ? inventoryRecord.fields["Seller ID"][0]
      : "";

  if (!sellerRecordId) {
    if (isOwnStockUnit(inventoryRecord)) {
      return { skipped: `own stock, ${ownSellerCode} is not in Sellers Database` };
    }

    throw new Error("No seller linked to inventory unit");
  }

  const sellerRecord = await airtable(AIRTABLE_SELLERS_TABLE).find(sellerRecordId);
  const channelId = asText(sellerRecord.fields["Labels Channel ID"]);
  const discordUserId = asText(sellerRecord.fields["Discord ID"]);

  if (!channelId && !discordUserId) {
    const sellerCode = asText(sellerRecord.fields["Seller ID"]).trim().toUpperCase();

    // StockX, GOAT: stock that lives here, so nobody to post it to.
    if (MANUAL_STOCK_SELLER_CODES.includes(sellerCode)) {
      return { skipped: `${sellerCode} ships from the warehouse` };
    }

    if (isOwnStockUnit(inventoryRecord)) {
      return { skipped: "own stock, ships from the warehouse" };
    }

    throw new Error("No channel ID found and seller has no Labels Channel ID or Discord ID");
  }

  return { channelId, discordUserId, storeSeller: isStoreSellerRecord(sellerRecord), markLabelOk: false };
}

/*
 * NEW - a seller opened his label from Discord.
 *
 * Every pair on that tracking number gets Label Printed At (once), so it
 * shows under Packed. The PDF it sends him to is the one on the order; the
 * u parameter is only used when it is one of our own R2 files, so this is
 * no open redirect.
 */
app.get("/label-open", async (req, res) => {
  const tracking = asText(req.query.t);
  const given = asText(req.query.u);
  let target = "";

  try {
    if (tracking) {
      const orders = await airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE)
        .select({
          fields: ["Shipping Label URL (Permanent)", "Shipping Label", "Linked Inventory Unit"],
          filterByFormula: `TRIM({Tracking Number} & '') = '${escapeFormulaValue(tracking)}'`,
          maxRecords: 20
        })
        .all();

      for (const order of orders) {
        const f = order.fields || {};
        const url =
          asText(f["Shipping Label URL (Permanent)"]) ||
          (Array.isArray(f["Shipping Label"]) && f["Shipping Label"][0]?.url) ||
          "";
        if (!target && url && (!given || url === given)) target = url;
      }

      if (!target && orders.length) {
        const f = orders[0].fields || {};
        target = asText(f["Shipping Label URL (Permanent)"]) || "";
      }

      const unitIds = [...new Set(orders.flatMap((o) => o.fields?.["Linked Inventory Unit"] || []))];
      const now = new Date().toISOString();

      for (const unitId of unitIds) {
        const unit = await airtable(AIRTABLE_INVENTORY_UNITS_TABLE).find(unitId).catch(() => null);
        if (unit && !unit.fields?.["Label Printed At"]) {
          await airtable(AIRTABLE_INVENTORY_UNITS_TABLE)
            .update(unitId, { "Label Printed At": now })
            .catch((error) => console.error(`label-open: could not mark ${unitId}:`, error.message));
        }
      }
    }
  } catch (error) {
    console.error("label-open failed:", error.message);
  }

  if (!target && given && R2_PUBLIC_BASE_URL && given.startsWith(`${R2_PUBLIC_BASE_URL}/`)) {
    target = given;
  }

  if (!target) return res.status(404).send("Label not found");

  return res.redirect(302, target);
});

app.post("/send-label-to-channel", async (req, res) => {
  try {
    const recordId = req.body?.recordId;

    if (!recordId) {
      return res.status(400).json({ error: "Missing recordId" });
    }

    const record = await airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE).find(recordId);
    const fields = record.fields || {};

    const destination = await labelDestination(record);

    if (destination.skipped) {
      await airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE).update(recordId, {
        "Label Sent To Discord?": true
      });

      if (destination.held) await tellSellerToUseBatch(recordId);

      return res.json({ ok: true, skipped: destination.skipped });
    }

    const {
      channelId: targetChannelId,
      discordUserId: sellerDiscordId,
      storeSeller,
      markLabelOk
    } = destination;

    const permanentLabelUrl = asText(fields["Shipping Label URL (Permanent)"]);
    const labelField = fields["Shipping Label"];
    
    const labelUrl = permanentLabelUrl || (
      Array.isArray(labelField) && labelField.length > 0
        ? labelField[0].url
        : null
    );

    const trackingNumber = asText(fields["Tracking Number"]);

    if (!labelUrl) {
      throw new Error("No label URL found");
    }

    /*
      Every pair this label covers, so the one embed says they go in one box.

      Only when there is more than this one: a single pair keeps the message
      it always had.
    */
    const parcelRows = [
      record,
      ...(await ordersOnTracking(trackingNumber, record.id)).filter((row) => sameConsignor(fields, row.fields))
    ];
    const items = parcelRows.length > 1
      ? parcelRows.map((row) => ({
          orderId: asText(row.fields?.["Order ID"]) || row.id,
          productName: asText(row.fields?.["Product Name"]),
          sku: asText(row.fields?.["SKU (Soft)"]) || asText(row.fields?.["SKU"]),
          size: asText(row.fields?.["Size"])
        }))
      : [];

    // 👇 gebruik je bestaande functie
    if (storeSeller) {
      await sendLabelToLojiqStoreChannel({
        channelId: targetChannelId,
        orderId: asText(fields["Order ID"]) || record.id,
        trackingNumber,
        labelUrl,
        productName: asText(fields["Product Name"]),
        sku: asText(fields["SKU"]),
        size: asText(fields["Size"]),
        items
      });
    } else if (targetChannelId) {
      await sendFinalLabelToDiscordChannel({
        channelId: targetChannelId,
        orderId: asText(fields["Order ID"]) || record.id,
        trackingNumber,
        labelUrl,
        productName: asText(fields["Product Name"]),
        sku: asText(fields["SKU"]),
        size: asText(fields["Size"]),
        markLabelOk,
        items
      });
    } else {
      await sendFinalLabelToDiscordDM({
        discordUserId: sellerDiscordId,
        orderId: asText(fields["Order ID"]) || record.id,
        trackingNumber,
        labelUrl,
        productName: asText(fields["Product Name"]),
        sku: asText(fields["SKU"]),
        size: asText(fields["Size"]),
        items
      });
    }

    // 👇 voorkom dubbele sends
    await airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE).update(recordId, {
      "Label Sent To Discord?": true
    });

    return res.json({ ok: true });

  } catch (error) {
    console.error("send-label-to-channel failed:", error);
    return res.status(500).json({
      error: "Failed to send label",
      details: error.message
    });
  }
});

/* ---------------- a cancelled order, towards its consignor ---------------- */

/*
 * When an order dies before it ships (the shopper cancelled at bol or
 * Woovin, or we cancelled it in the admin), whoever holds its label must not
 * post the parcel, and a label we paid for must not stay live. Three steps,
 * each sent where the label went (labelDestination):
 *
 *   hold       /send-label-void-to-channel - "please don't ship yet", and
 *              the label to the buyer cancelled in Sendcloud: the buyer is
 *              gone, whatever we decide about the pair
 *   decision   /api/internal/order-decision, from the admin's choice:
 *                cancelled   the seller keeps the pair - "order cancelled",
 *                            every label of ours on the order cancelled
 *                take_in     we take the pair - "you can now ship" with the
 *                            label to us he already has (Mads, Pearl), or a
 *                            fresh label to us
 *                void        the pair is not with the consignor - only the
 *                            labels cancelled, nobody told
 *   ping       /api/internal/cancel-ping - us, so somebody decides
 *
 * The wording never names the marketplace or the reason (Dario, 04-11-2026).
 * Behind COUNTER_OFFERS_SECRET, like every other service call that posts to
 * a consignor.
 */
function serviceCallAllowed(req) {
  const secret = process.env.COUNTER_OFFERS_SECRET;

  return Boolean(secret) && asText(req.headers["x-kc-secret"]) === secret;
}

/*
 * Cancel one of our Sendcloud labels, found by its tracking number.
 *
 * No parcel id is kept on the order, and none is needed: Sendcloud finds
 * its own parcel by tracking. Not found means it was never our label - a
 * Woovin label, or one a store made itself - and there is nothing to pay
 * for. Sendcloud refuses once the carrier has the parcel; that comes back
 * as the reason, for a person to look at.
 */
async function cancelSendcloudLabel(trackingNumber) {
  const tracking = asText(trackingNumber);

  if (!tracking) return { tracking, cancelled: false, skipped: "no tracking" };

  const auth = { Authorization: buildBasicAuthHeader(SENDCLOUD_PUBLIC_KEY, SENDCLOUD_SECRET_KEY) };

  const found = await fetch(`${SENDCLOUD_PARCELS_URL}?tracking_number=${encodeURIComponent(tracking)}`, { headers: auth });
  const foundBody = await found.json().catch(() => ({}));

  if (!found.ok) return { tracking, cancelled: false, error: `Sendcloud lookup ${found.status}: ${JSON.stringify(foundBody).slice(0, 200)}` };

  const parcel = (foundBody.parcels || [])[0];

  if (!parcel) return { tracking, cancelled: false, skipped: "not a Sendcloud label of ours" };

  if (/cancel/i.test(asText(parcel.status?.message))) {
    return { tracking, cancelled: true, already: true, parcel: parcel.id };
  }

  const res = await fetch(`${SENDCLOUD_PARCELS_URL}/${parcel.id}/cancel`, { method: "POST", headers: auth });
  const body = await res.json().catch(() => ({}));

  if (!res.ok) {
    return {
      tracking,
      cancelled: false,
      parcel: parcel.id,
      error: asText(body?.message || body?.error?.message) || `Sendcloud answered ${res.status}`
    };
  }

  return { tracking, cancelled: true, parcel: parcel.id, status: asText(body?.status) };
}

// Product, SKU, size and order, the way every one of these embeds opens.
function orderEmbedLines(fields, orderId) {
  return [
    asText(fields["Product Name"]) || "-",
    `SKU: ${asText(fields["SKU"]) || asText(fields["SKU (Soft)"]) || "-"}`,
    `Size: ${asText(fields["Size"]) || "-"}`,
    "",
    `Order: ${orderId}`
  ];
}

const linkButton = (label, url) => ({ type: 1, components: [{ type: 2, style: 5, label, url }] });

/*
 * One message to wherever labelDestination says: the Lojiq bot for a store,
 * the channel, or a DM.
 */
async function postToLabelDestination(destination, { embed, components = [] }, orderId) {
  embed.footer = { text: destination.storeSeller ? "Lojiq" : "Kickz Caviar" };
  embed.timestamp = new Date().toISOString();

  if (destination.storeSeller) {
    if (!destination.channelId) throw new Error(`Store consignor has no Labels Channel ID for ${orderId}`);

    const response = await fetch(`${LOJIQ_BOT_URL.replace(/\/$/, "")}/post-member-wtb-store-message`, {
      method: "POST",
      headers: { "Content-Type": "application/json", "x-kc-secret": process.env.COUNTER_OFFERS_SECRET || "" },
      body: JSON.stringify({ channel_id: destination.channelId, content: "", embeds: [embed], components })
    });

    const data = await response.json().catch(() => ({}));

    if (!response.ok) throw new Error(`Lojiq bot refused the message for ${orderId}: ${data.error || response.status}`);

    return "lojiq-bot";
  }

  if (!process.env.DISCORD_TOKEN) throw new Error("Missing DISCORD_TOKEN");

  const discord = (path, body) =>
    fetch(`https://discord.com/api/v10${path}`, {
      method: "POST",
      headers: { "Authorization": `Bot ${process.env.DISCORD_TOKEN}`, "Content-Type": "application/json" },
      body: JSON.stringify(body)
    });

  let channelId = destination.channelId;

  if (!channelId) {
    const dm = await discord("/users/@me/channels", { recipient_id: destination.discordUserId });
    const dmData = await dm.json().catch(() => ({}));

    if (!dm.ok || !dmData.id) throw new Error(`Failed to create DM: ${dm.status} ${JSON.stringify(dmData)}`);

    channelId = dmData.id;
  }

  const sent = await discord(`/channels/${channelId}/messages`, { embeds: [embed], components });

  if (!sent.ok) throw new Error(`Discord API error: ${sent.status} ${await sent.text().catch(() => "")}`);

  return destination.channelId ? "channel" : "dm";
}

/*
 * A cancel message that must reach the consignor. The order's own channel
 * (the claim or WTB channel) can be gone by the time an order is cancelled -
 * ORD-031106 (11-11-2026) could not be posted there, and Jiri was never
 * told. Then it goes to the seller himself: his Labels Channel, or a DM.
 */
async function postCancelMessage(record, destination, message, orderId) {
  try {
    return await postToLabelDestination(destination, message, orderId);
  } catch (error) {
    if (!destination.channelId || destination.storeSeller) throw error;

    const seller = await labelDestination(record, { skipOrderChannel: true, forNotice: true }).catch(() => null);
    if (!seller || seller.skipped || (!seller.channelId && !seller.discordUserId)) throw error;

    console.warn(`Cancel message for ${orderId} could not go to channel ${destination.channelId} (${error.message}); sending it to the seller instead.`);
    const via = await postToLabelDestination(seller, message, orderId);
    return `${via} (order channel failed: ${error.message.slice(0, 120)})`;
  }
}

app.post("/send-label-void-to-channel", async (req, res) => {
  try {
    if (!serviceCallAllowed(req)) return res.status(401).json({ error: "Not allowed" });

    const recordId = asText(req.body?.recordId);

    if (!recordId) return res.status(400).json({ error: "Missing recordId" });

    const record = await airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE).find(recordId);
    const fields = record.fields || {};
    const orderId = asText(fields["Order ID"]) || record.id;

    // The label to the buyer is dead whatever happens next.
    const sendcloud = await cancelSendcloudLabel(fields["Tracking Number"]).catch((error) => ({ cancelled: false, error: error.message }));

    const destination = await labelDestination(record, { forNotice: true });

    if (destination.skipped) {
      return res.json({ ok: true, told: false, skipped: destination.skipped, sendcloud });
    }

    const via = await postCancelMessage(record, destination, {
      embed: {
        title: "🚫 PLEASE DON’T SHIP YET",
        color: 0xe74c3c,
        description: [...orderEmbedLines(fields, orderId), "", "The order is troubled and we are currently reviewing what to do."].join("\n")
      }
    }, orderId);

    return res.json({ ok: true, told: true, via, sendcloud });
  } catch (error) {
    console.error("send-label-void-to-channel failed:", error);
    return res.status(500).json({ error: "Failed to send the label void notice", details: error.message });
  }
});

/*
 * Cancel a label that no order carries any more: the second one of a box
 * (UNION #1073, 18-12-2026), or one whose pair moved to another parcel.
 * Refuses as long as an order still has the number.
 */
app.post("/api/internal/label/cancel-unused", async (req, res) => {
  if (!serviceCallAllowed(req)) return res.status(401).json({ error: "Not allowed" });

  const tracking = asText(req.body?.tracking_number);

  if (!/^[A-Za-z0-9]{8,40}$/.test(tracking)) return res.status(400).json({ error: "Missing or invalid tracking_number" });

  try {
    // Not ordersOnTracking: that answers "none" when the lookup fails.
    const using = await airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE)
      .select({ fields: ["Order ID"], filterByFormula: `TRIM({Tracking Number} & '') = '${escapeFormulaValue(tracking)}'`, maxRecords: 5 })
      .all();

    if (using.length) {
      return res.status(409).json({ error: `Still the label of ${using.map((row) => asText(row.fields?.["Order ID"]) || row.id).join(", ")}` });
    }

    return res.json({ ok: true, sendcloud: await cancelSendcloudLabel(tracking) });
  } catch (error) {
    console.error(`cancel-unused ${tracking} failed:`, error.message);
    return res.status(500).json({ error: error.message });
  }
});

app.post("/api/internal/order-decision", async (req, res) => {
  try {
    if (!serviceCallAllowed(req)) return res.status(401).json({ error: "Not allowed" });

    const recordId = asText(req.body?.recordId);
    const decision = asText(req.body?.decision);

    if (!recordId) return res.status(400).json({ error: "Missing recordId" });
    if (!["cancelled", "take_in", "void"].includes(decision)) return res.status(400).json({ error: "Unknown decision" });

    const record = await airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE).find(recordId);
    const fields = record.fields || {};
    const orderId = asText(fields["Order ID"]) || record.id;
    const inboundLabel = asText(fields["Inbound Label URL"]);
    const sendcloud = [];

    const cancel = async (tracking) => {
      if (!asText(tracking)) return;
      sendcloud.push(await cancelSendcloudLabel(tracking).catch((error) => ({ tracking, cancelled: false, error: error.message })));
    };

    // The label to the buyer never counts again; the one to us only when we
    // take the pair.
    await cancel(fields["Tracking Number"]);
    // A label to us that already carried the pair cannot be cancelled and
    // needs no cancelling.
    if (decision !== "take_in" && asText(fields["Inbound Status"]) === "Awaiting Shipment") await cancel(fields["Inbound Tracking Number"]);

    if (decision === "void") return res.json({ ok: true, told: false, sendcloud });

    let message;
    let label = null;

    if (decision === "cancelled") {
      message = {
        embed: {
          title: "❌ ORDER CANCELLED",
          color: 0x95a5a6,
          description: [...orderEmbedLines(fields, orderId), "", "This order has been cancelled. Please don't ship this pair - you can keep it."].join("\n")
        }
      };
    } else if (inboundLabel) {
      // He already has a label to our warehouse (Mads, Pearl): that one goes.
      message = {
        embed: {
          title: "✅ YOU CAN NOW SHIP",
          color: 0x00b894,
          description: [
            ...orderEmbedLines(fields, orderId),
            ...(asText(fields["Inbound Tracking Number"]) ? [`Tracking: ${asText(fields["Inbound Tracking Number"])}`] : []),
            "",
            "Please ship the pair to our warehouse with the label you already have."
          ].join("\n")
        },
        components: [linkButton("📄 Download label", inboundLabel)]
      };
    } else {
      label = await createMarketplaceLabel({ orderRecord: record, orderFields: fields, orderId, toWarehouse: true, takeIn: true });

      message = {
        embed: {
          title: "📦 NEW SHIPPING LABEL",
          color: 0x2f80ed,
          description: [
            ...orderEmbedLines(fields, orderId),
            `Tracking: ${label.tracking_number || "-"}`,
            "",
            "This is a new label, so please download the fresh one.",
            "Please ship the pair to our warehouse with this label."
          ].join("\n")
        },
        components: [linkButton("📄 Download new label", label.label_url)]
      };
    }

    const destination = await labelDestination(record, { forNotice: true });

    if (destination.skipped) {
      return res.json({ ok: true, told: false, skipped: destination.skipped, sendcloud, label });
    }

    const via = await postCancelMessage(record, destination, message, orderId);

    return res.json({ ok: true, told: true, via, sendcloud, label });
  } catch (error) {
    console.error("order-decision failed:", error);
    return res.status(500).json({ error: "Failed to carry out the decision", details: error.message });
  }
});

/*
 * Us, so somebody decides. A cancelled order with a pair on it waits on the
 * Returns tab, and a tab nobody opens decides nothing.
 * CANCEL_ALERT_CHANNEL_ID picks the channel; without it, the internal
 * fallback channel the labels use.
 */
app.post("/api/internal/cancel-ping", async (req, res) => {
  try {
    if (!serviceCallAllowed(req)) return res.status(401).json({ error: "Not allowed" });
    if (!process.env.DISCORD_TOKEN) throw new Error("Missing DISCORD_TOKEN");

    const recordId = asText(req.body?.recordId);
    const returnNumber = asText(req.body?.return_number);
    const notes = (Array.isArray(req.body?.notes) ? req.body.notes : []).map(asText).filter(Boolean);

    if (!recordId) return res.status(400).json({ error: "Missing recordId" });

    const record = await airtable(AIRTABLE_UNFULFILLED_ORDERS_LOG_TABLE).find(recordId);
    const fields = record.fields || {};
    const orderId = asText(fields["Order ID"]) || record.id;
    const channelId = asText(process.env.CANCEL_ALERT_CHANNEL_ID) || "1506989427183058996";
    const returnsUrl = `${LOJIQ_PORTAL_BASE_URL}/admin/returns`;

    const sent = await fetch(`https://discord.com/api/v10/channels/${channelId}/messages`, {
      method: "POST",
      headers: { "Authorization": `Bot ${process.env.DISCORD_TOKEN}`, "Content-Type": "application/json" },
      body: JSON.stringify({
        embeds: [{
          title: `⚠️ Cancelled order to decide${returnNumber ? `: RET-${returnNumber}` : ""}`,
          color: 0xf39c12,
          description: [
            ...orderEmbedLines(fields, orderId),
            `Marketplace: ${asText(fields["Marketplace"]) || asText(first(fields["Store Name"])) || "-"}`,
            "",
            "The buyer cancelled before it shipped. Decide on the Returns tab what happens to the pair.",
            ...(notes.length ? ["", ...notes] : [])
          ].join("\n"),
          timestamp: new Date().toISOString()
        }],
        components: [linkButton("Open Returns", returnsUrl)]
      })
    });

    if (!sent.ok) throw new Error(`Discord API error: ${sent.status} ${await sent.text().catch(() => "")}`);

    return res.json({ ok: true });
  } catch (error) {
    console.error("cancel-ping failed:", error);
    return res.status(500).json({ error: "Failed to ping", details: error.message });
  }
});

/*
 * Whether the carrier really has these parcels, from Sendcloud.
 *
 * A label made is not a parcel sent. Only statuses that follow a scan count
 * as moving; anything unknown is not proof and reads as false. A number
 * Sendcloud does not know, or a lookup that failed, is null: nobody can say.
 */
const SENDCLOUD_MOVING_STATUSES = new Set([
  "shipment picked up by driver",
  "en route to sorting center",
  "at sorting centre",
  "being sorted",
  "sorted",
  "at customs",
  "parcel en route",
  "driver en route",
  "delivery attempt failed",
  "awaiting customer pickup",
  "delivered"
]);

app.post("/api/internal/parcel-status", async (req, res) => {
  if (!serviceCallAllowed(req)) return res.status(401).json({ error: "Not allowed" });

  const numbers = [...new Set((Array.isArray(req.body?.tracking_numbers) ? req.body.tracking_numbers : []).map(asText).filter(Boolean))];

  if (!numbers.length || numbers.length > 100) return res.status(400).json({ error: "1 to 100 tracking_numbers" });

  const parcels = [];

  for (const tracking of numbers) {
    try {
      const found = await fetch(`${SENDCLOUD_PARCELS_URL}?tracking_number=${encodeURIComponent(tracking)}`, {
        headers: { Authorization: buildBasicAuthHeader(SENDCLOUD_PUBLIC_KEY, SENDCLOUD_SECRET_KEY) },
        signal: AbortSignal.timeout(15_000)
      });
      const body = await found.json().catch(() => ({}));

      if (!found.ok) throw new Error(`Sendcloud lookup ${found.status}`);

      const status = asText((body.parcels || [])[0]?.status?.message);

      parcels.push({
        tracking,
        moving: status ? SENDCLOUD_MOVING_STATUSES.has(status.toLowerCase()) : null,
        status
      });
    } catch (error) {
      parcels.push({ tracking, moving: null, error: error.message });
    }
  }

  console.log("parcel-status:", parcels.map((p) => `${p.tracking} ${p.status || p.error || "unknown"}`).join(", "));

  return res.json({ ok: true, parcels });
});

/*
 * Us, with a short list of things to look at. Same channel as cancel-ping.
 * sections: [{ title, lines }], button: { label, url } when there is a page.
 */
app.post("/api/internal/ops-ping", async (req, res) => {
  try {
    if (!serviceCallAllowed(req)) return res.status(401).json({ error: "Not allowed" });
    if (!process.env.DISCORD_TOKEN) throw new Error("Missing DISCORD_TOKEN");

    const title = asText(req.body?.title);
    const sections = Array.isArray(req.body?.sections) ? req.body.sections : [];

    const button = /^https:\/\//.test(asText(req.body?.button?.url)) ? asText(req.body.button.url) : "";

    if (!title || !sections.length) return res.status(400).json({ error: "title and sections are required" });

    const text = sections
      .map((s) => [`**${asText(s.title)}**`, ...(Array.isArray(s.lines) ? s.lines : []).map((l) => `- ${asText(l)}`)].join("\n"))
      .join("\n\n");
    const channelId = asText(process.env.CANCEL_ALERT_CHANNEL_ID) || "1506989427183058996";

    const sent = await fetch(`https://discord.com/api/v10/channels/${channelId}/messages`, {
      method: "POST",
      headers: { "Authorization": `Bot ${process.env.DISCORD_TOKEN}`, "Content-Type": "application/json" },
      body: JSON.stringify({
        embeds: [{
          title: title.slice(0, 250),
          color: 0xf39c12,
          description: text.length > 4000 ? `${text.slice(0, 3990)}\n...` : text,
          timestamp: new Date().toISOString()
        }],
        ...(button ? { components: [linkButton(asText(req.body.button.label) || "Open", button)] } : {})
      })
    });

    if (!sent.ok) throw new Error(`Discord API error: ${sent.status} ${await sent.text().catch(() => "")}`);

    return res.json({ ok: true });
  } catch (error) {
    console.error("ops-ping failed:", error);
    return res.status(500).json({ error: error.message });
  }
});

app.use("/api/returns", returnsRouter);

app.listen(PORT, () => {
  console.log(`Lojiq WMS running on port ${PORT}`);
});
