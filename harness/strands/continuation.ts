// The last completed model invocation is sufficient. Strands owns the next
// step (including permission checks), so resume through its normal loop.
import { Message, TextBlock, ToolResultBlock, type StopReason } from "@strands-agents/sdk";
import { readFile, writeFile, rename } from "node:fs/promises";
import { randomUUID } from "node:crypto";

type WireMessage = ReturnType<Message["toJSON"]>;
type Boundary = {
  version: 1;
  task: string;
  model: string;
  turns: number;
  before: WireMessage[];
  answer: WireMessage;
  stopReason: StopReason;
  tools: Array<{ id: string; output?: ReturnType<ToolResultBlock["toJSON"]> }>;
};

export class Continuation {
  private current?: Boundary;
  private restoring = false;
  private tail = Promise.resolve();

  constructor(private path: string, private task: string, private model: string,
              private sync: () => Promise<void>) {}

  async load(): Promise<number> {
    let raw: string;
    try {
      raw = await readFile(this.path, "utf8");
    } catch (e) {
      if ((e as NodeJS.ErrnoException).code === "ENOENT") return 0;
      throw e;
    }
    const saved = JSON.parse(raw) as Boundary;
    if (saved.task !== this.task) return 0;
    if (saved.version !== 1 || saved.model !== this.model || !Number.isSafeInteger(saved.turns)
        || saved.turns < 1 || !Array.isArray(saved.tools)) throw new Error("Incompatible Strands checkpoint");
    this.current = saved;
    this.restoring = true;
    return saved.turns - 1;
  }

  resume(messages: Message[]) {
    if (!this.restoring || !this.current) return;
    const saved = this.current;
    const message = Message.fromJSON(saved.answer);
    if (message.role !== "assistant") throw new Error("Invalid saved model role");
    // Replace the SDK's newly appended prompt, including any partial disk
    // session. Do not submit that prompt to the model a second time.
    messages.splice(0, messages.length, ...saved.before.map(m => Message.fromJSON(m)));
    this.restoring = false;
    return { result: { message, stopReason: saved.stopReason } };
  }

  async response(messages: Message[], message: Message, stopReason: StopReason, turns: number) {
    this.current = { version: 1, task: this.task, model: this.model, turns,
      before: messages.map(m => m.toJSON()), answer: message.toJSON(), stopReason, tools: [] };
    await this.commit();
  }

  async begin(id: string): Promise<ToolResultBlock | undefined> {
    if (!this.current) throw new Error("Tool dispatched before model checkpoint");
    const previous = this.current.tools.find(t => t.id === id);
    if (previous?.output) {
      const block = Message.fromJSON({ role: "user", content: [previous.output] }).content[0];
      if (block?.type !== "toolResultBlock" || block.toolUseId !== id) throw new Error("Invalid saved tool result");
      return block;
    }
    if (previous) return new ToolResultBlock({toolUseId: id, status: "error",
      content: [new TextBlock("tool_interrupted: verify the outcome before attempting another mutation")]});
    this.current.tools.push({ id });
    await this.commit();
  }

  async complete(result: ToolResultBlock) {
    const tool = this.current?.tools.find(t => t.id === result.toolUseId);
    if (!tool) throw new Error("Missing durable tool intent");
    tool.output = result.toJSON();
    await this.commit();
  }

  private commit() {
    // Snapshot synchronously. Concurrent tools must not publish out of order.
    const body = JSON.stringify(this.current);
    this.tail = this.tail.then(async () => {
      const tmp = this.path + "." + randomUUID();
      await writeFile(tmp, body, { flag: "wx", mode: 0o600 });
      await rename(tmp, this.path);
      await this.sync();
    });
    return this.tail;
  }
}
