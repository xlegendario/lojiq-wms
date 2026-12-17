import test from "node:test";
import assert from "node:assert/strict";
import { PDFDocument, StandardFonts, rgb } from "pdf-lib";
import { findLabel, plainUpper, putSenderOnUpsLabel, renderPages, rowIsDigits, senderLines } from "../src/labelSender.js";

const black = rgb(0, 0, 0);

// A UPS label as everyone prints it, drawn here: 800 units wide, 4x6 inch.
async function fakeLabel({ rows, rule = true, shipTo = true, coverPage = false }) {
  const pdf = await PDFDocument.create();
  const font = await pdf.embedFont(StandardFonts.HelveticaBold);
  if (coverPage) pdf.addPage([595, 842]).drawText("ATTENZIONE", { x: 200, y: 700, size: 30, font });

  const page = pdf.addPage([288, 432]);
  const u = 288 / 800;
  const bar = (top, height) => page.drawRectangle({ x: 0, y: 432 - (top + height) * u, width: 288, height: height * u, color: black });
  const write = (text, x, top, size = 8) => page.drawText(text, { x: x * u, y: 432 - (top + 16) * u, size, font });

  bar(0, 2);
  if (rule) bar(417, 4);
  bar(638, 13);
  rows.forEach((row, i) => {
    const top = [7, 26, 46, 65, 85, 104][i];
    // UPS prints its digits on one fixed pitch.
    if (/^\d+$/.test(row)) [...row].forEach((digit, n) => write(digit, 17 + n * 11.5, top, 6));
    else write(row, 17, top, 7);
  });
  write("1 KG", 450, 9);
  if (shipTo) write("SHIP TO:", 17, 143, 9);
  write("1Z NOT A LABEL", 100, 500, 14);

  return Buffer.from(await pdf.save());
}

const rares = { Address: "Strada Exemplu 8, ", Zipcode: "300524", City: "Timișoara", "Country Code": "RO" };
const rows = ["EXAMPLE STORE", "0031612345678", "EXAMPLE BV", "HAVENSTRAAT 1", "1271AA  HUIZEN", "NETHERLANDS"];

test("the address is written the way the label font can, and an incomplete one is none", () => {
  assert.deepEqual(senderLines(rares), { street: "STRADA EXEMPLU 8", place: "300524  TIMISOARA", country: "ROMANIA" });
  assert.equal(plainUpper("Táncsics Mihály út 16., Łódź"), "TANCSICS MIHALY UT 16., LODZ");
  assert.equal(senderLines({ ...rares, Zipcode: "" }), null);
});

test("name, phone and company stay; the address lines change and nothing else does", async () => {
  const before = await fakeLabel({ rows, coverPage: true });
  const after = await putSenderOnUpsLabel(before, senderLines(rares));
  const look = [];

  for (const pdf of [before, after]) {
    await renderPages(pdf, (page) => {
      const label = findLabel(page);
      if (label) look.push({ page, label });
    });
  }

  assert.equal(look.length, 2);
  assert.equal(rowIsDigits(look[1].page, look[1].label, 1), true);
  assert.equal(rowIsDigits(look[1].page, look[1].label, 2), false);

  const changed = [];
  look[0].page.dark.forEach((v, i) => {
    if (v !== look[1].page.dark[i]) changed.push(Math.floor(i / look[0].page.width) / look[0].label.scaleY);
  });

  assert.ok(changed.length > 200);
  assert.ok(Math.min(...changed.slice(0, 1)) > 60 && changed.at(-1) < 138);
});

test("without a phone only the name stays, so no old address line can be left", async () => {
  const before = await fakeLabel({ rows: ["EXAMPLE STORE", "EXAMPLE BV", "HAVENSTRAAT 1", "1271AA  HUIZEN", "NETHERLANDS"] });
  const after = await putSenderOnUpsLabel(before, senderLines(rares));
  let left = null;

  await renderPages(after, (page) => {
    const label = findLabel(page);
    const y = Math.round(label.top + 95 * label.scaleY);
    left = page.dark.slice(y * page.width, (y + 8) * page.width).some(Boolean);
  });

  // The old fifth row is empty: the new address ends on the fourth.
  assert.equal(left, false);
});

test("anything that is not a UPS label is refused, and a broken file does not crash", async () => {
  await assert.rejects(putSenderOnUpsLabel(await fakeLabel({ rows, rule: false }), senderLines(rares)));
  await assert.rejects(putSenderOnUpsLabel(await fakeLabel({ rows, shipTo: false }), senderLines(rares)));
  await assert.rejects(putSenderOnUpsLabel(Buffer.from("not a pdf"), senderLines(rares)));
  await assert.rejects(
    putSenderOnUpsLabel(await fakeLabel({ rows }), senderLines({ ...rares, City: "A CITY NAME THAT GOES ON AND ON AND ON WITHOUT AN END" }))
  );
});
