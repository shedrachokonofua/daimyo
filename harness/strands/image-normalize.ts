/**
 * Vision-optimal image normalization for the Strands harness.
 *
 * Matches Molecule's host normalization rules so large photos and high-DPI
 * screenshots stay compact in both Strands session files and model API calls:
 * - Images already <= 1568 px on the long edge AND <= 512 KiB pass through
 *   losslessly without decoding pixels.
 * - Animated GIFs <= 2 MiB pass through untouched.
 * - Larger images have EXIF orientation applied, are downscaled to fit within
 *   1568 px on the long edge, and are encoded as lossy WebP (q82, stepping down
 *   quality/size if needed to stay <= 2 MiB raw).
 *
 * A `WeakMap` keyed by the source `Uint8Array` memoizes normalized blocks so
 * repeated turns in `InvokeModelStage.Input` pay O(1) lookup cost.
 */

import {
  ImageBlock,
  Message,
  TextBlock,
  ToolResultBlock,
  type ContentBlock,
  type ImageFormat,
  type ToolResultContent,
} from "@strands-agents/sdk";
import sharp, { type Metadata } from "sharp";

export const MAX_INPUT_BYTES = 20 * 1024 * 1024;
export const MAX_LONG_EDGE_PX = 1568;
export const PASSTHROUGH_MAX_BYTES = 512 * 1024;
export const MAX_OUTPUT_BYTES = 2 * 1024 * 1024;

const MAX_INPUT_PIXELS = 16_384 * 16_384;
const WEBP_QUALITY_STEPS = [82, 65, 50] as const;
const FALLBACK_LONG_EDGE_PX = 1024;

const normalizedCache = new WeakMap<Uint8Array, ImageBlock | TextBlock>();

export interface NormalizedImageResult {
  format: ImageFormat;
  bytes: Uint8Array;
}

export async function normalizeImageBytes(
  format: ImageFormat,
  bytes: Uint8Array,
): Promise<NormalizedImageResult> {
  if (bytes.byteLength === 0) {
    throw new Error("image is empty");
  }
  if (bytes.byteLength > MAX_INPUT_BYTES) {
    throw new Error(`image is ${bytes.byteLength} bytes, exceeding the ${MAX_INPUT_BYTES}-byte limit`);
  }

  let metadata: Metadata;
  try {
    metadata = await sharp(bytes, { limitInputPixels: MAX_INPUT_PIXELS }).metadata();
  } catch (err) {
    if (bytes.byteLength <= MAX_OUTPUT_BYTES) {
      return { format, bytes };
    }
    throw new Error(`failed to decode oversized image: ${err instanceof Error ? err.message : String(err)}`);
  }

  const width = metadata.width ?? 0;
  const height = metadata.height ?? 0;
  if (width === 0 || height === 0) {
    if (bytes.byteLength <= MAX_OUTPUT_BYTES) {
      return { format, bytes };
    }
    throw new Error("image has zero width or height");
  }

  if (Math.max(width, height) <= MAX_LONG_EDGE_PX && bytes.byteLength <= PASSTHROUGH_MAX_BYTES) {
    return { format, bytes };
  }

  if ((format === "gif" || metadata.format === "gif") && (metadata.pages ?? 1) > 1 && bytes.byteLength <= MAX_OUTPUT_BYTES) {
    return { format: "gif", bytes };
  }

  const needsResize = Math.max(width, height) > MAX_LONG_EDGE_PX;
  const encodeAt = async (edgePx: number | null, quality: number): Promise<Uint8Array> => {
    let pipeline = sharp(bytes, { limitInputPixels: MAX_INPUT_PIXELS }).rotate();
    if (edgePx !== null) {
      pipeline = pipeline.resize({
        width: edgePx,
        height: edgePx,
        fit: "inside",
        withoutEnlargement: true,
      });
    }
    const buf = await pipeline.webp({ quality }).toBuffer();
    return new Uint8Array(buf.buffer, buf.byteOffset, buf.byteLength);
  };

  let best: Uint8Array | undefined;
  try {
    for (const quality of WEBP_QUALITY_STEPS) {
      const encoded = await encodeAt(needsResize ? MAX_LONG_EDGE_PX : null, quality);
      best = encoded;
      if (encoded.byteLength <= MAX_OUTPUT_BYTES) {
        break;
      }
    }
    if (best !== undefined && best.byteLength > MAX_OUTPUT_BYTES) {
      for (const quality of [60, 40] as const) {
        const encoded = await encodeAt(FALLBACK_LONG_EDGE_PX, quality);
        best = encoded;
        if (encoded.byteLength <= MAX_OUTPUT_BYTES) {
          break;
        }
      }
    }
  } catch (err) {
    if (bytes.byteLength <= MAX_OUTPUT_BYTES) {
      return { format, bytes };
    }
    throw new Error(`failed to normalize image: ${err instanceof Error ? err.message : String(err)}`);
  }

  if (best === undefined) {
    return { format, bytes };
  }
  if (!needsResize && bytes.byteLength <= MAX_OUTPUT_BYTES && best.byteLength >= bytes.byteLength) {
    return { format, bytes };
  }
  if (best.byteLength > MAX_OUTPUT_BYTES) {
    throw new Error(`normalized image is ${best.byteLength} bytes, exceeding the ${MAX_OUTPUT_BYTES}-byte budget`);
  }

  return { format: "webp", bytes: best };
}

/**
 * Normalizes a single Strands `ImageBlock`, memoizing the output by the source
 * `Uint8Array` identity so subsequent model calls skip re-encoding.
 */
export async function normalizeImageBlock(block: ImageBlock): Promise<ImageBlock | TextBlock> {
  if (!("bytes" in block.source) || !(block.source.bytes instanceof Uint8Array)) {
    return block;
  }
  const sourceBytes = block.source.bytes;
  const cached = normalizedCache.get(sourceBytes);
  if (cached !== undefined) {
    return cached;
  }

  let out: ImageBlock | TextBlock;
  try {
    const normalized = await normalizeImageBytes(block.format, sourceBytes);
    if (normalized.format === block.format && normalized.bytes === sourceBytes) {
      out = block;
    } else {
      out = new ImageBlock({
        format: normalized.format,
        source: { bytes: normalized.bytes },
      });
      normalizedCache.set(normalized.bytes, out);
    }
  } catch (err) {
    const reason = err instanceof Error ? err.message : String(err);
    out = new TextBlock(`[image omitted: ${reason}]`);
  }
  normalizedCache.set(sourceBytes, out);
  return out;
}

/** Normalizes any `ImageBlock`s carried inside a `ToolResultBlock`. */
export async function normalizeToolResultImages(result: ToolResultBlock): Promise<ToolResultBlock> {
  if (!result.content.some((item) => item.type === "imageBlock")) {
    return result;
  }
  let changed = false;
  const nextContent: ToolResultContent[] = [];
  for (const item of result.content) {
    if (item.type === "imageBlock") {
      const normalized = await normalizeImageBlock(item as ImageBlock);
      if (normalized !== item) changed = true;
      nextContent.push(normalized);
    } else {
      nextContent.push(item);
    }
  }
  if (!changed) return result;
  return new ToolResultBlock({
    toolUseId: result.toolUseId,
    status: result.status,
    content: nextContent,
    ...(result.error !== undefined ? { error: result.error } : {}),
  });
}

/** Normalizes any un-normalized `ImageBlock`s across a conversation history. */
export async function normalizeMessagesImages(messages: readonly Message[]): Promise<Message[]> {
  let anyChanged = false;
  const out: Message[] = [];
  for (const msg of messages) {
    let msgChanged = false;
    const nextContent: ContentBlock[] = [];
    for (const block of msg.content) {
      if (block.type === "imageBlock") {
        const normalized = await normalizeImageBlock(block as ImageBlock);
        if (normalized !== block) msgChanged = true;
        nextContent.push(normalized);
      } else if (block.type === "toolResultBlock") {
        const normalized = await normalizeToolResultImages(block as ToolResultBlock);
        if (normalized !== block) msgChanged = true;
        nextContent.push(normalized);
      } else {
        nextContent.push(block);
      }
    }
    if (msgChanged) {
      anyChanged = true;
      out.push(new Message({ role: msg.role, content: nextContent }));
    } else {
      out.push(msg);
    }
  }
  return anyChanged ? out : [...messages];
}
