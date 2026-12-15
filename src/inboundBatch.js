/*
 * Inbound batch: one box from a consignor to our warehouse, on one label
 * with HIS address as the sender.
 *
 * UPS holds parcels from Romania, Hungary and the Czech Republic in Vecses
 * when the label names a sender from another country, and our ordinary
 * labels say Kickz Caviar, Huizen. Sendcloud cannot ship FROM Romania on our
 * account, but it can make a return: from any address, to ours. That is
 * exactly the label that came through for Rares on 07-12-2026 (UPS Standard
 * Return Service), made by hand until now. This makes it from the API.
 *
 * Sendcloud API v3: POST /returns (from_address, to_address, ship_with,
 * weight) answers a return_id and a parcel_id; the parcel's tracking number
 * and label appear once the carrier has announced it, read back with v2
 * GET /parcels/{id}.
 */

const V3 = "https://panel.sendcloud.sc/api/v3";
const V2 = "https://panel.sendcloud.sc/api/v2";

function text(value) {
  if (Array.isArray(value)) return text(value[0]);
  return value === undefined || value === null ? "" : String(value).trim();
}

/*
 * "Georgevici Vasile 8" -> street "Georgevici Vasile", number "8".
 * The Sellers Database keeps the address on one line; a number at either
 * end is the house number, anything else stays whole on the first line.
 */
export function splitStreet(line) {
  const value = text(line).replace(/\s+/g, " ");
  const tail = /^(.*?)[\s,]+(\d+[A-Za-z]?(?:\s?[-/]\s?\w+)?)$/.exec(value);
  if (tail && tail[1]) return { street: tail[1].replace(/,$/, ""), number: tail[2] };

  const head = /^(\d+[A-Za-z]?)[\s,]+(.+)$/.exec(value);
  if (head) return { street: head[2], number: head[1] };

  return { street: value, number: "" };
}

export function phoneE164(raw, country) {
  const digits = text(raw).replace(/[^\d+]/g, "");
  if (!digits) return undefined;
  if (digits.startsWith("+")) return digits;
  if (digits.startsWith("00")) return `+${digits.slice(2)}`;

  const prefix = { RO: "40", HU: "36", CZ: "420", SK: "421", NL: "31", DE: "49", BE: "32" }[country];
  return prefix ? `+${prefix}${digits.replace(/^0/, "")}` : digits;
}

/*
 * The seller's address as sender, with OUR phone number and e-mail: we have
 * no phone number for most sellers and UPS wants one, and questions about
 * the parcel should come to us anyway. `contact` is the warehouse address.
 */
export function sellerReturnAddress(fields, contact = {}) {
  const country = text(fields["Country Code"]).toUpperCase();
  const { street, number } = splitStreet(fields["Address"]);
  const name = text(fields["Full Name"]) || text(fields["Company Name"]);

  const missing = [
    !name && "name",
    !street && "address",
    !text(fields["Zipcode"]) && "postal code",
    !text(fields["City"]) && "city",
    !country && "country"
  ].filter(Boolean);

  if (missing.length) {
    const err = new Error(`The seller's address is incomplete in the Sellers Database (missing ${missing.join(", ")})`);
    err.statusCode = 422;
    throw err;
  }

  return {
    name,
    company_name: text(fields["Company Name"]) || undefined,
    address_line_1: street,
    house_number: number || undefined,
    postal_code: text(fields["Zipcode"]),
    city: text(fields["City"]),
    country_code: country,
    phone_number: phoneE164(contact.phone, contact.country || "NL") || phoneE164(fields["Phone"], country),
    email: text(contact.email) || text(fields["Email"]) || undefined
  };
}

export function warehouseReturnAddress(w) {
  return {
    name: w.name,
    company_name: w.company || undefined,
    address_line_1: w.address1,
    house_number: w.houseNumber || undefined,
    postal_code: w.postalCode,
    city: w.city,
    country_code: w.country,
    phone_number: phoneE164(w.phone, w.country),
    email: w.email || undefined
  };
}

/*
 * Which return option to buy: only a label the seller prints himself.
 *
 * Sendcloud sells variants that look alike and give no label: "labelless"
 * (a barcode for a UPS Access Point, Rares and Levi 14-12-2026) and
 * "pickup_return" (the driver brings the label, Rares and Domi 15-12-2026).
 * So the variants are a list of what is known to print, and anything else in
 * the code is refused. Standard over express, and live_rates first: that is
 * the one our hand-made labels use.
 */
const PRINTABLE_RETURN_PARTS = new Set(["return", "live_rates", "print_label", "direct_contract_only"]);

export function pickReturnOption(options = []) {
  const partsOf = (o) => text(o.code).toLowerCase().split("/").slice(1).join("/").split(",").filter(Boolean);

  const usable = options.filter((o) => {
    if (!o || o.functionalities?.returns === false || o.functionalities?.labelless === true) return false;
    const parts = partsOf(o);
    return parts.includes("return") && parts.every((part) => PRINTABLE_RETURN_PARTS.has(part) || part.startsWith("kg="));
  });

  const score = (o) =>
    (/standard/i.test(`${o.code} ${o.name}`) ? 4 : 0) +
    (partsOf(o).includes("live_rates") ? 2 : 0) +
    (partsOf(o).includes("print_label") ? 1 : 0);

  return usable.sort((x, y) => score(y) - score(x))[0] || null;
}

export function createInboundBatchLabels({ authHeader, fetchImpl = fetch, sleep = (ms) => new Promise((r) => setTimeout(r, ms)), optionCode = "" }) {
  async function call(method, url, body) {
    const res = await fetchImpl(url, {
      method,
      headers: { Authorization: authHeader, "Content-Type": "application/json", Accept: "application/json" },
      body: body === undefined ? undefined : JSON.stringify(body)
    });
    const data = await res.json().catch(() => ({}));

    if (!res.ok) {
      const err = new Error(`Sendcloud ${method} ${url.replace(/^https:\/\/[^/]+/, "")} ${res.status}: ${JSON.stringify(data).slice(0, 600)}`);
      err.sendcloud = data;
      throw err;
    }

    return data;
  }

  /*
   * The UPS return option for this lane, asked of Sendcloud rather than
   * written down: contracts get renamed (see the ® in findSendcloudShippingMethod).
   * INBOUND_RETURN_SHIPPING_OPTION_CODE overrides it when set.
   */
  async function returnOption(fromCountry, toCountry, weightKg, carrier = "ups") {
    if (optionCode) return { code: optionCode, contract: null };

    const data = await call("POST", `${V3}/shipping-options`, {
      from_address: { country_code: fromCountry },
      to_address: { country_code: toCountry },
      carrier_code: carrier,
      functionalities: { returns: true },
      parcels: [{ weight: { value: String(weightKg), unit: "kg" } }]
    });

    const pick = pickReturnOption(data.data || []);

    if (!pick) {
      throw new Error(`Sendcloud offers no printable ${carrier.toUpperCase()} return label from ${fromCountry} to ${toCountry}`);
    }

    return { code: pick.code, contract: pick.contract?.id ?? null, name: pick.name };
  }

  async function createReturnLabel({ from, to, weightKg, orderNumber, reference, items = [] }) {
    const option = await returnOption(from.country_code, to.country_code, weightKg);

    const created = await call("POST", `${V3}/returns`, {
      from_address: from,
      to_address: to,
      ship_with: {
        type: "shipping_option_code",
        shipping_option_code: option.code,
        ...(option.contract ? { contract: option.contract } : {})
      },
      weight: { value: Number(weightKg), unit: "kg" },
      collo_count: 1,
      order_number: orderNumber,
      external_reference: reference,
      send_tracking_emails: false,
      parcel_items: items.map((it) => ({
        description: String(it.description || "Sneakers").slice(0, 255),
        quantity: 1,
        weight: { value: Number((Number(weightKg) / Math.max(items.length, 1)).toFixed(2)), unit: "kg" },
        value: { value: Number(it.value || 100), currency: "EUR" },
        sku: it.sku || undefined
      }))
    });

    const parcelId = created.parcel_id;

    if (!parcelId) throw new Error(`Sendcloud made return ${created.return_id || "?"} without a parcel`);

    // The tracking number and label exist once UPS has the announcement.
    let parcel = null;

    for (let attempt = 0; attempt < 10; attempt += 1) {
      const data = await call("GET", `${V2}/parcels/${parcelId}`);
      parcel = data.parcel || data;

      if (parcel?.tracking_number && parcel?.label?.label_printer) break;
      if (/cancel|error|failed/i.test(String(parcel?.status?.message || ""))) break;

      await sleep(2000);
    }

    if (!parcel?.tracking_number || !parcel?.label?.label_printer) {
      throw new Error(
        `Return ${created.return_id} (parcel ${parcelId}) has no label yet: ${parcel?.status?.message || "not announced"}`
      );
    }

    const pdfRes = await fetchImpl(parcel.label.label_printer, { headers: { Authorization: authHeader } });

    if (!pdfRes.ok) throw new Error(`Label download failed for parcel ${parcelId}: ${pdfRes.status}`);

    return {
      returnId: created.return_id,
      parcelId,
      trackingNumber: parcel.tracking_number,
      option: option.name || option.code,
      pdf: Buffer.from(await pdfRes.arrayBuffer())
    };
  }

  return { createReturnLabel, returnOption };
}
