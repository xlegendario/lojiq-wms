import test from "node:test";
import assert from "node:assert/strict";
import { splitStreet, phoneE164, sellerReturnAddress, createInboundBatchLabels, pickReturnOption } from "../src/inboundBatch.js";

test("street and house number from the one-line address", () => {
  assert.deepEqual(splitStreet("Georgevici Vasile 8"), { street: "Georgevici Vasile", number: "8" });
  assert.deepEqual(splitStreet("Havenstraat 74D"), { street: "Havenstraat", number: "74D" });
  assert.deepEqual(splitStreet("12 Main Street"), { street: "Main Street", number: "12" });
  assert.deepEqual(splitStreet("Strada Fara Numar"), { street: "Strada Fara Numar", number: "" });
});

test("phone numbers become E.164", () => {
  assert.equal(phoneE164("0040756021263", "RO"), "+40756021263");
  assert.equal(phoneE164("0756 021 263", "RO"), "+40756021263");
  assert.equal(phoneE164("", "RO"), undefined);
});

test("an incomplete seller address is refused before Sendcloud is asked", () => {
  assert.throws(() => sellerReturnAddress({ "Full Name": "X", "Country Code": "RO" }), /incomplete/);
  assert.equal(
    sellerReturnAddress({ "Full Name": "Rares Manescu", Address: "Georgevici Vasile 8", Zipcode: "300524", City: "Timisoara", "Country Code": "RO" }).house_number,
    "8"
  );
});

test("one return, then the parcel's tracking and label", async () => {
  const calls = [];
  const fetchImpl = async (url, opts = {}) => {
    calls.push([opts.method || "GET", url]);
    const json = (body) => ({ ok: true, json: async () => body, arrayBuffer: async () => new ArrayBuffer(4) });
    if (url.endsWith("/shipping-options")) return json({ data: [{ code: "ups:standard/return", name: "UPS Standard Return", contract: { id: 7 } }] });
    if (url.endsWith("/returns")) {
      const body = JSON.parse(opts.body);
      assert.equal(body.from_address.country_code, "RO");
      assert.deepEqual(body.ship_with, { type: "shipping_option_code", shipping_option_code: "ups:standard/return", contract: 7 });
      return json({ return_id: 1, parcel_id: 99 });
    }
    if (url.includes("/parcels/99")) return json({ parcel: { tracking_number: "1ZTEST", label: { label_printer: "https://x/label.pdf" } } });
    return json({});
  };
  const labels = createInboundBatchLabels({ authHeader: "Basic x", fetchImpl, sleep: async () => {} });
  const made = await labels.createReturnLabel({
    from: { country_code: "RO" }, to: { country_code: "NL" }, weightKg: 3, orderNumber: "IB-1", reference: "r", items: [{ description: "Dunk" }]
  });
  assert.equal(made.trackingNumber, "1ZTEST");
  assert.equal(made.pdf.length, 4);
});

test("a labelless return is never picked", () => {
  const options = [
    { code: "ups:standard/return,kg=0-70,labelless", name: "UPS Standard Return - labelless" },
    { code: "ups:express/return,kg=0-70,print_label", name: "UPS Express Return" },
    { code: "ups:standard/return,kg=0-70,print_label", name: "UPS Standard Return" }
  ];
  assert.equal(pickReturnOption(options).code, "ups:standard/return,kg=0-70,print_label");
  assert.equal(pickReturnOption([{ code: "x", name: "y", functionalities: { labelless: true } }]), null);
  assert.equal(pickReturnOption([options[0]]), null);
});

test("a return whose label the driver brings is never picked", () => {
  const options = [
    { code: "ups:standard/live_rates,return,pickup_return", name: "UPS Standard Return" },
    { code: "ups:standard/return,kg=0-70,print_label,direct_contract_only", name: "UPS Standard Return" },
    { code: "ups:standard/live_rates,return", name: "UPS Standard Return" },
    { code: "ups:standard/return,something_new", name: "UPS Standard Return" }
  ];
  assert.equal(pickReturnOption(options).code, "ups:standard/live_rates,return");
  assert.equal(pickReturnOption([options[0], options[3]]), null);
  assert.equal(pickReturnOption([options[0], options[1]]).code, options[1].code);
});
