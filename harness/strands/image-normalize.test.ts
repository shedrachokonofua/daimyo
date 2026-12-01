import { describe, expect, test } from "bun:test";
import { ImageBlock, Message, TextBlock, ToolResultBlock } from "@strands-agents/sdk";
import sharp from "sharp";
import {
  MAX_INPUT_BYTES,
  MAX_OUTPUT_BYTES,
  normalizeImageBlock,
  normalizeImageBytes,
  normalizeMessagesImages,
  normalizeToolResultImages,
  PASSTHROUGH_MAX_BYTES,
} from "./image-normalize.ts";

async function makePng(width: number, height: number, noisy: boolean): Promise<Uint8Array> {
  const raw = Buffer.allocUnsafe(width * height * 3);
  for (let y = 0; y < height; y++) {
    for (let x = 0; x < width; x++) {
      const idx = (y * width + x) * 3;
      if (noisy) {
        const v = (Math.imul(x, 2654435761) + Math.imul(y, 2246822519)) >>> 0;
        raw[idx] = (v >>> 16) & 0xff;
        raw[idx + 1] = (v >>> 8) & 0xff;
        raw[idx + 2] = v & 0xff;
      } else {
        raw[idx] = x & 0xff;
        raw[idx + 1] = y & 0xff;
        raw[idx + 2] = 128;
      }
    }
  }
  const buf = await sharp(raw, { raw: { width, height, channels: 3 } }).png().toBuffer();
  return new Uint8Array(buf.buffer, buf.byteOffset, buf.byteLength);
}

describe("image-normalize", () => {
  test("small PNG passes through losslessly without re-encoding", async () => {
    const png = await makePng(640, 480, false);
    expect(png.byteLength).toBeLessThanOrEqual(PASSTHROUGH_MAX_BYTES);

    const out = await normalizeImageBytes("png", png);
    expect(out.format).toBe("png");
    expect(out.bytes).toBe(png);
  });

  test("large noisy PNG downscales to <= 1568px WebP within 2 MiB budget", async () => {
    const png = await makePng(2400, 1600, true);
    expect(png.byteLength).toBeGreaterThan(PASSTHROUGH_MAX_BYTES);
    expect(png.byteLength).toBeLessThanOrEqual(MAX_INPUT_BYTES);

    const out = await normalizeImageBytes("png", png);
    expect(out.format).toBe("webp");
    expect(out.bytes.byteLength).toBeLessThan(png.byteLength / 2);
    expect(out.bytes.byteLength).toBeLessThanOrEqual(MAX_OUTPUT_BYTES);

    const meta = await sharp(out.bytes).metadata();
    expect(meta.format).toBe("webp");
    expect(meta.width).toBe(1568);
    expect(meta.height).toBeGreaterThanOrEqual(1044);
    expect(meta.height).toBeLessThanOrEqual(1046);
  });

  test("minimal synthetic image stub passes through untouched", async () => {
    const stub = new Uint8Array([1, 2, 3]);
    const block = new ImageBlock({ format: "png", source: { bytes: stub } });
    const out = await normalizeImageBlock(block);
    expect(out).toBe(block);
  });

  test("oversized input exceeding 20 MiB degrades cleanly to omitted text block", async () => {
    const huge = new Uint8Array(MAX_INPUT_BYTES + 1);
    const block = new ImageBlock({ format: "png", source: { bytes: huge } });
    const out = await normalizeImageBlock(block);
    expect(out.type).toBe("textBlock");
    expect((out as TextBlock).text).toContain("image omitted");
  });

  test("normalizeToolResultImages and normalizeMessagesImages memoize normalized outputs", async () => {
    const png = await makePng(2400, 1600, true);
    const tr = new ToolResultBlock({
      toolUseId: "tool-1",
      status: "success",
      content: [
        new TextBlock("screenshot captured"),
        new ImageBlock({ format: "png", source: { bytes: png } }),
      ],
    });

    const normalized = await normalizeToolResultImages(tr);
    const img = normalized.content[1] as ImageBlock;
    expect(img.type).toBe("imageBlock");
    expect(img.format).toBe("webp");

    // Subsequent model-stage normalization hits the WeakMap cache without recreating the message.
    const msgs = [new Message({ role: "user", content: [normalized] })];
    const secondPass = await normalizeMessagesImages(msgs);
    expect(secondPass[0]).toBe(msgs[0]);
  });
});
