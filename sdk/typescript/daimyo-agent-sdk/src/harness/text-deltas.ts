type Event = Record<string, unknown>;
type Pending = { event: Event; bytes: number; timer: NodeJS.Timeout };

/** First fragments are live immediately; the rest share a bounded per-block buffer. */
export class TextDeltaBatcher {
  private readonly seen = new Set<string>();
  private readonly pending = new Map<string, Pending>();
  private delivery: Promise<void> = Promise.resolve();
  private failure: unknown;
  private failed = false;

  constructor(private readonly emit: (event: Event) => Promise<void>) {}

  private deliver(event: Event): void {
    this.delivery = this.delivery.then(() => this.emit(event)).catch((error: unknown) => {
      if (!this.failed) {
        this.failed = true;
        this.failure = error;
      }
    });
  }

  private flush(key: string): void {
    const pending = this.pending.get(key);
    if (pending === undefined) return;
    clearTimeout(pending.timer);
    this.pending.delete(key);
    this.deliver(pending.event);
  }

  private async drain(): Promise<void> {
    await this.delivery;
    if (this.failed) throw this.failure;
  }

  async push(event: Event): Promise<void> {
    const type = event["type"];
    if (type !== "text_delta") {
      if (type === "text" || type === "reasoning") this.flush(JSON.stringify([event["msg"], event["block"]]));
      if (type === "tool_call" || type === "tool_result") {
        // Tool finals do not carry a message/block address.
        for (const key of this.pending.keys()) this.flush(key);
      }
      this.deliver(event);
      return this.drain();
    }
    const key = JSON.stringify([event["msg"], event["block"]]);
    if (!this.seen.has(key)) {
      this.seen.add(key);
      this.deliver(event);
      return this.drain();
    }
    const text = event["text"] as string;
    const bytes = Buffer.byteLength(text, "utf8");
    const pending = this.pending.get(key);
    if (pending === undefined) {
      this.pending.set(key, {
        event: { ...event },
        bytes,
        timer: setTimeout(() => this.flush(key), 50),
      });
    } else {
      pending.event["text"] = (pending.event["text"] as string) + text;
      pending.bytes += bytes;
    }
    if (this.pending.get(key)!.bytes >= 1024) this.flush(key);
    return this.drain();
  }

  /** Called even when adapter iteration throws, before the turn's terminal event. */
  async finish(): Promise<void> {
    for (const key of this.pending.keys()) this.flush(key);
    await this.drain();
  }
}
