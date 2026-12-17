import { PDFiumLibrary } from "@hyzyla/pdfium";
import { PDFDocument, StandardFonts, rgb } from "pdf-lib";

/*
 * The consignor's own address as the sender on a UPS label.
 *
 * UPS stops parcels from Romania, Hungary and the Czech Republic in Vecses
 * when the label names a sender in another country. A label on which only the
 * printed sender address was changed came through (ORD-039560 and ORD-038577,
 * 16-12-2026), so this does that for those consignors, and for every other
 * country as well before UPS starts the same there.
 *
 * Every UPS label is the same drawing, whoever made it: a frame, the sender
 * in the top left corner, SHIP TO under it, then a rule across. Shops scale
 * and place it differently, and it is nearly always a picture without text,
 * so the frame and the rule are looked up on the rendered page and everything
 * is measured from those two. Units below are the label's own: 800 wide, 417
 * from the top of the frame to the rule.
 *
 * Nothing is guessed. A page that does not measure up throws, and so does an
 * edit that changed anything outside the sender block; the caller then keeps
 * the label away from the consignor.
 */
const RENDER_SCALE = 300 / 72;
const LABEL_WIDTH = 800;
const RULE_AT = 417;
const ROW_AT = [7, 26, 46, 65, 85, 104, 124];
const ROW_HEIGHT = 16;
const SHIP_TO_AT = 139;
// The weight starts at 440 on the first row, SHP# at 501 on the rows below.
const BLOCK = { left: 8, right: 430, bottom: 136.5 };

const COUNTRY_NAMES = {
  RO: "ROMANIA", HU: "HUNGARY", CZ: "CZECH REPUBLIC", SK: "SLOVAKIA", BG: "BULGARIA",
  PL: "POLAND", SI: "SLOVENIA", HR: "CROATIA", AT: "AUSTRIA", DE: "GERMANY", NL: "NETHERLANDS",
  BE: "BELGIUM", FR: "FRANCE", IT: "ITALY", ES: "SPAIN", PT: "PORTUGAL", GR: "GREECE", LV: "LATVIA", LT: "LITHUANIA",
  EE: "ESTONIA", DK: "DENMARK", SE: "SWEDEN", FI: "FINLAND", IE: "IRELAND", LU: "LUXEMBOURG"
};

const SPECIAL = { ß: "ss", ł: "l", Ł: "L", ø: "o", Ø: "O", đ: "d", Đ: "D", æ: "ae", Æ: "AE", ı: "i" };

export function plainUpper(value) {
  return String(value ?? "")
    .replace(/[ßłŁøØđĐæÆı]/g, (c) => SPECIAL[c])
    .normalize("NFD")
    .replace(/[̀-ͯ]/g, "")
    .replace(/[^\x20-\x7e]/g, " ")
    .replace(/\s+/g, " ")
    .replace(/[\s,-]+$/, "")
    .trim()
    .toUpperCase();
}

/*
 * The lines that replace the old address, from a Sellers Database record.
 * Null when the address is not complete: half an address is no sender.
 */
export function senderLines(sellerFields) {
  const text = (value) => plainUpper(Array.isArray(value) ? value[0] : value);
  const street = text(sellerFields?.["Address"]);
  const zip = text(sellerFields?.["Zipcode"]);
  const city = text(sellerFields?.["City"]);
  const code = text(sellerFields?.["Country Code"]);
  const country = COUNTRY_NAMES[code] || text(sellerFields?.["Country"]);

  if (!street || !zip || !city || !country) return null;

  return { street, place: `${zip}  ${city}`, country };
}

// PDFium as WebAssembly: a broken PDF throws here instead of taking the WMS
// down with it, which the native canvas builds did.
let library = null;

export async function renderPages(buffer, onPage) {
  library ||= PDFiumLibrary.init();
  const doc = await (await library).loadDocument(new Uint8Array(buffer));

  try {
    for (let index = 0; index < doc.getPageCount(); index += 1) {
      const page = doc.getPage(index);
      const size = page.getOriginalSize();

      // A label page is at most A4 or letter; this only stops a poster.
      if (size.originalWidth * size.originalHeight > 900 * 1300) {
        page.close();
        continue;
      }

      const { data, width, height } = await page.render({ scale: RENDER_SCALE, render: "bitmap" });
      page.close();

      const dark = new Uint8Array(width * height);
      for (let i = 0; i < dark.length; i += 1) {
        dark[i] = data[i * 4] + data[i * 4 + 1] + data[i * 4 + 2] < 384 ? 1 : 0;
      }

      onPage({ index, dark, width, height });
    }
  } finally {
    doc.destroy();
  }
}

function longestRun(dark, width, y) {
  let best = 0;
  let bestStart = 0;
  let start = -1;

  for (let x = 0; x <= width; x += 1) {
    const on = x < width && dark[y * width + x];
    if (on && start < 0) start = x;
    if (!on && start >= 0) {
      if (x - start > best) {
        best = x - start;
        bestStart = start;
      }
      start = -1;
    }
  }

  return { length: best, start: bestStart };
}

/*
 * The frame's top edge and the rule under the addresses, or null. The rule
 * has to be followed by the two bars around "UPS STANDARD" at their own
 * distances, so another carrier's label is never taken for this one.
 */
export function findLabel({ dark, width, height }) {
  const runs = Array.from({ length: height }, (_, y) => longestRun(dark, width, y));
  const full = runs.reduce((max, run) => Math.max(max, run.length), 0);

  if (full < 600) return null;

  const rows = runs.flatMap((run, y) => (run.length > full * 0.97 ? [y] : []));
  const top = rows[0];
  const rule = rows.find((y) => y > top + 60);

  if (rule === undefined) return null;

  const scaleY = (rule - top) / RULE_AT;
  const near = (target) => rows.some((y) => Math.abs((y - top) / scaleY - target) <= 5);

  if (!near(640)) return null;

  return { left: runs[top].start, top, scaleX: full / LABEL_WIDTH, scaleY };
}

function inkIn({ dark, width }, label, left, right, top, bottom) {
  const x0 = Math.round(label.left + left * label.scaleX);
  const x1 = Math.round(label.left + right * label.scaleX);
  const y0 = Math.round(label.top + top * label.scaleY);
  const y1 = Math.round(label.top + bottom * label.scaleY);
  const columns = new Uint8Array(x1 - x0);
  let count = 0;

  for (let y = y0; y < y1; y += 1) {
    for (let x = x0; x < x1; x += 1) {
      if (dark[y * width + x]) {
        columns[x - x0] = 1;
        count += 1;
      }
    }
  }

  return { columns, count };
}

/*
 * Whether a row is a telephone number. The rows are name, phone, company,
 * then the address - but without a phone the company moves up and so does the
 * address. Digits all stand on one pitch, letters do not. Two digits can
 * touch and be read as one shape, so a shape counts for as many digits as it
 * is wide and has to sit in the middle of exactly those places.
 */
const DIGIT_PITCH = 11.5;

export function rowIsDigits(page, label, row) {
  const { columns } = inkIn(page, label, 10, BLOCK.right, ROW_AT[row], ROW_AT[row] + ROW_HEIGHT);
  const shapes = [];
  let start = -1;

  for (let x = 0; x <= columns.length; x += 1) {
    if (columns[x] && start < 0) start = x;
    if (!columns[x] && start >= 0) {
      shapes.push({ from: start / label.scaleX, to: x / label.scaleX });
      start = -1;
    }
  }

  let place = null;
  let digits = 0;

  for (const { from, to } of shapes) {
    const wide = Math.max(1, Math.round((to - from + 1.5) / DIGIT_PITCH));
    const center = (from + to) / 2;

    place ??= center - (wide * DIGIT_PITCH) / 2;
    if (Math.abs(center - (place + (digits + wide / 2) * DIGIT_PITCH)) > 2.2) return false;

    digits += wide;
  }

  return digits >= 8 && digits <= 16;
}

function checkSenderBlock(page, label) {
  const shipTo = inkIn(page, label, 14, 130, SHIP_TO_AT - 1, SHIP_TO_AT + 25).count;
  const gap = inkIn(page, label, BLOCK.left, BLOCK.right, BLOCK.bottom, SHIP_TO_AT - 1.5).count;
  const firstRow = inkIn(page, label, 10, BLOCK.right, ROW_AT[0] - 2, ROW_AT[0] + ROW_HEIGHT).count;

  if (!shipTo || gap || !firstRow) {
    throw new Error("the sender and SHIP TO are not where a UPS label has them");
  }
}

function splitStreet(street, fits) {
  if (fits(street)) return [street];

  const words = street.split(" ");
  let first = "";

  while (words.length && fits(`${first} ${words[0]}`.trim())) first = `${first} ${words.shift()}`.trim();

  const second = words.join(" ");

  return first && fits(second) ? [first, second] : null;
}

/*
 * The PDF with the consignor's address as the sender, for a label that is on
 * one of its pages. `sender` comes from senderLines.
 */
export async function putSenderOnUpsLabel(pdfBuffer, sender) {
  const before = new Map();

  await renderPages(pdfBuffer, (page) => before.set(page.index, { ...page, label: findLabel(page) }));

  const labels = [...before.values()].filter((page) => page.label);

  if (!labels.length) throw new Error("no UPS label was recognised in this PDF");

  const pdf = await PDFDocument.load(pdfBuffer);
  const font = await pdf.embedFont(StandardFonts.Helvetica);

  for (const page of labels) {
    const { label } = page;
    checkSenderBlock(page, label);

    const target = pdf.getPage(page.index);
    if (target.getRotation().angle % 360) throw new Error("the label page is rotated");

    const keep = rowIsDigits(page, label, 1) ? 3 : 1;
    const box = target.getCropBox();
    const unitX = (label.scaleX / page.width) * box.width;
    const unitY = (label.scaleY / page.height) * box.height;
    const originX = box.x + (label.left / page.width) * box.width;
    const originY = box.y + box.height - (label.top / page.height) * box.height;
    const point = (x, y) => [originX + x * unitX, originY - y * unitY];
    const maxWidth = (BLOCK.right - 18) * unitX;

    // As large as the label's own lettering, smaller for a long address.
    const unit = Math.min(unitX, unitY);
    let size = 22 * unit;
    let street = null;

    while (!street) {
      if (size < 15 * unit) throw new Error("the consignor's address does not fit on the label");

      const fits = (line) => font.widthOfTextAtSize(line, size) <= maxWidth;
      street = fits(sender.place) && fits(sender.country) ? splitStreet(sender.street, fits) : null;
      if (!street) size -= 0.5 * unit;
    }

    const lines = [...street, sender.place, sender.country];
    const pitch = Math.min(19.6, (BLOCK.bottom - ROW_AT[keep] - ROW_HEIGHT) / (lines.length - 1));
    const [x0, yTop] = point(BLOCK.left, ROW_AT[keep] - 1.8);
    const [x1, yBottom] = point(BLOCK.right, BLOCK.bottom);

    target.drawRectangle({ x: x0, y: yBottom, width: x1 - x0, height: yTop - yBottom, color: rgb(1, 1, 1) });

    lines.forEach((line, i) => {
      const [x, y] = point(17, ROW_AT[keep] + ROW_HEIGHT - 0.5 + i * pitch);
      target.drawText(line, { x, y, size, font, color: rgb(0, 0, 0) });
    });

    page.keep = keep;
  }

  const edited = Buffer.from(await pdf.save());

  await renderPages(edited, (page) => {
    const was = before.get(page.index);
    const { label } = was;
    const inBlock = (x, y) => {
      if (!label) return false;
      const lx = (x - label.left) / label.scaleX;
      const ly = (y - label.top) / label.scaleY;

      return lx > BLOCK.left - 2 && lx < BLOCK.right + 2 && ly > ROW_AT[was.keep] - 4 && ly < BLOCK.bottom + 2;
    };

    let changed = 0;

    for (let i = 0; i < page.dark.length; i += 1) {
      if (page.dark[i] !== was.dark[i] && !inBlock(i % page.width, Math.floor(i / page.width))) changed += 1;
    }

    if (changed) throw new Error(`the edit changed ${changed} pixel(s) outside the sender block`);
    if (label && !inkIn(page, label, 14, 130, ROW_AT[was.keep], BLOCK.bottom).count) {
      throw new Error("the new sender address did not show on the label");
    }
  });

  return edited;
}
