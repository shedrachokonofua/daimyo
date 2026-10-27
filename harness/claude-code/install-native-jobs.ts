#!/usr/bin/env bun
/** Extract and patch the pinned CLI's own bundled code; keep its native addons. */
import { createHash } from "node:crypto";
import { chmodSync, mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { basename, join, resolve } from "node:path";

const SOURCE_SHA256 = "6992e5f0bf7410ce9dc5eee1a26b132f3257bbed0f3a7f9433ff01c656ac91fc";
const [binary, destination, launcher] = process.argv.slice(2);
if (!binary || !destination || !launcher) throw new Error("usage: install-native-jobs.ts NATIVE_BINARY DESTINATION LAUNCHER");
const bytes = readFileSync(binary);
const prefix = Buffer.from("// @bun @bytecode @bun-cjs\n(function(exports, require, module, __filename, __dirname) {// Claude Code");
let embedded: Buffer | undefined;
for (let offset = bytes.indexOf(prefix); offset >= 0; offset = bytes.indexOf(prefix, offset + prefix.length)) {
  const end = bytes.indexOf(0, offset);
  if (end < 0) continue;
  const candidate = bytes.subarray(offset, end);
  if (createHash("sha256").update(candidate).digest("hex") === SOURCE_SHA256) { embedded = candidate; break; }
}
if (embedded === undefined) throw new Error("Claude 2.1.123 native source checksum mismatch; refusing to patch");
const wrapper = "// @bun @bytecode @bun-cjs\n(function(exports, require, module, __filename, __dirname) {";
let source = embedded.toString("utf8");
if (!source.startsWith(wrapper) || !source.endsWith("})\n")) throw new Error("pinned Claude source wrapper changed");
source = source.slice(wrapper.length, -3);
const patch = (before: string, after: string): void => {
  if (source.split(before).length !== 2) throw new Error(`pinned Claude patch anchor changed: ${before}`);
  source = source.replace(before, () => after);
};
patch("function ZQ(){return u3K.getStore()}", "function ZQ(){return u3K.getStore()}");
// Automatic detachment has no pre-execution registration hook. Leave ordinary
// foreground commands foreground; explicitly requested native tasks still run.
patch("let S=!jw$&&Og_(w),R=await Is(", "let S=!process.env.DAIMYO_JOB_GENERATION&&!jw$&&Og_(w),R=await Is(");
patch("if(!jw$&&v===void 0&&l>=iF7/1000)", "if(!process.env.DAIMYO_JOB_GENERATION&&!jw$&&v===void 0&&l>=iF7/1000)");
patch("autoBackgroundMs:lZ_()||void 0", "autoBackgroundMs:process.env.DAIMYO_JOB_GENERATION?void 0:lZ_()||void 0");
patch("backgroundTaskId:J.backgroundTaskId,backgroundedByUser:J.backgroundedByUser", "backgroundTaskId:J.backgroundTaskId,rawOutputPath:J.backgroundTaskId?df(J.backgroundTaskId):void 0,backgroundedByUser:J.backgroundedByUser");
patch('subtype:"init",cwd:v$()', `subtype:"init",daimyo_native_jobs:${JSON.stringify(SOURCE_SHA256)},cwd:v$()`);
patch('$H={agentId:a,parentSessionId:Lp()', '$H={agentId:a,daimyoJobId:a,parentSessionId:Lp()');
patch('s={agentId:a,parentSessionId:Lp()', 's={agentId:a,daimyoJobId:ZQ()?.daimyoJobId,parentSessionId:Lp()');
patch('zD$(x,H.agentType,PH.signal,void 0,q.getAppState)', 'zD$(x,H.agentType,PH.signal,void 0,q.getAppState,q.toolUseId)');
patch('async function*zD$(H,$,q,K=i1,_){let A={...R1(void 0),hook_event_name:"SubagentStart",agent_id:H,agent_type:$}', 'async function*zD$(H,$,q,K=i1,_,daimyoParentTool){let A={...R1(void 0),hook_event_name:"SubagentStart",agent_id:H,agent_type:$,parent_tool_use_id:daimyoParentTool}');
patch('return{data:"Structured output provided successfully",structured_output:_}', 'if(process.env.DAIMYO_JOB_GENERATION&&!ZQ()?.agentId)process.stdout.write(JSON.stringify({type:"system",subtype:"daimyo_structured_output",structured_output:_})+"\\n");return{data:"Structured output provided successfully",structured_output:_}');
patch('uuid:Kw.randomUUID()})}let SH=DH.value;', 'uuid:Kw.randomUUID()});if(process.env.DAIMYO_JOB_GENERATION)continue}let SH=DH.value;');
const backgroundSchema = 'run_in_background:j2(E.boolean().optional()).describe("Set to true to run this command in the background. Use Read to read the output later.")';
if (source.split(backgroundSchema).length !== 3) throw new Error("pinned native Bash schemas changed");
source = source.replaceAll(backgroundSchema, 'name:E.string().optional().describe("Unique live service name; requires run_in_background and ready.log."),ready:E.object({log:E.string().min(1).describe("Literal native output substring that marks the service ready.")}).optional(),' + backgroundSchema);
// End a validated structured reply only after persisting its native tool_result.
// This leaves a complete conversation and avoids the otherwise-required model follow-up.
patch('}if(M!==void 0&&cL()>=M){', '}if(process.env.DAIMYO_JOB_GENERATION&&FH!==void 0&&DH.type==="user"&&Array.isArray(DH.message.content)&&this.mutableMessages.some(m=>m.type==="assistant"&&m.message.content.some(b=>b.type==="tool_use"&&b.name===VG&&DH.message.content.some(r=>r.type==="tool_result"&&r.tool_use_id===b.id))))break;if(M!==void 0&&cL()>=M){');
patch('if(!N67(U$,M$)){', 'if(!N67(U$,M$)&&!(process.env.DAIMYO_JOB_GENERATION&&FH!==void 0)){');
// Queue listeners can fire synchronously inside a completed child's ALS store.
patch('a8H(()=>{if(!X&&!W&&rPH(v)!==void 0)f$()})', 'a8H(()=>{if(!X&&!W&&rPH(v)!==void 0)pp(void 0,f$)})');
// Active SDK turns must not consume completions without an engine receipt.
patch('if(gH)return xH.agentId===void 0;', 'if(gH)return(!process.env.DAIMYO_JOB_GENERATION||xH.mode!=="task-notification")&&xH.agentId===void 0;');
// Native child-owned shells do not forward their notification to the root.
patch('if(z!==A&&z!==void 0)q.is_backgrounded=z;return Object.keys(q).length>0?q:null}', 'if(z!==A&&z!==void 0)q.is_backgrounded=z;if(process.env.DAIMYO_JOB_GENERATION&&$.type==="local_bash"&&$.result!==H.result&&typeof $.result?.code==="number")q.exit_code=$.result.code;return Object.keys(q).length>0?q:null}');
// Foreground cancellation/results cannot wait for independent background agents.
patch('else if(Ga$(jq).some((R6)=>(R6.type==="local_agent"||R6.type==="local_workflow")&&wM(R6)))V=N8;', 'else if(!process.env.DAIMYO_JOB_GENERATION&&Ga$(jq).some((R6)=>(R6.type==="local_agent"||R6.type==="local_workflow")&&wM(R6)))V=N8;');
// Bash's native normalizer explicitly projects input keys after schema parsing.
patch('...O!==void 0&&{run_in_background:O},..."dangerouslyDisableSandbox"in K', '...O!==void 0&&{run_in_background:O},...process.env.DAIMYO_JOB_GENERATION&&K.name!==void 0&&{name:K.name},...process.env.DAIMYO_JOB_GENERATION&&K.ready!==void 0&&{ready:K.ready},..."dangerouslyDisableSandbox"in K');
const preamble = `
const daimyoNativeFetch=globalThis.fetch;
globalThis.fetch=function(request,init){
  const headers=new Headers(init?.headers??(request instanceof Request?request.headers:undefined));
  const url=new URL(request instanceof Request?request.url:String(request));
  if(["127.0.0.1","localhost","[::1]"].includes(url.hostname)){
    headers.delete("X-Daimyo-Background-Job");
    const context=typeof u3K==="undefined"?undefined:ZQ();
    if(context?.daimyoJobId&&process.env.DAIMYO_JOB_GENERATION)headers.set("X-Daimyo-Background-Job",process.env.DAIMYO_JOB_GENERATION+" "+context.daimyoJobId);
  }
  return daimyoNativeFetch(request,{...init,headers});
};
`;
const root = resolve(destination);
mkdirSync(root, { recursive: true });
for (const name of ["image-processor.node", "audio-capture.node"]) {
  const marker = Buffer.from(`/$bunfs/root/${name}\0\x7fELF`);
  const found = bytes.lastIndexOf(marker);
  if (found < 0) throw new Error(`pinned native addon is missing: ${name}`);
  const start = found + marker.length - 4;
  if (bytes[start + 4] !== 2 || bytes[start + 5] !== 1) throw new Error("expected ELF64 little-endian native addon");
  const sectionOffset = Number(bytes.readBigUInt64LE(start + 40));
  const size = sectionOffset + bytes.readUInt16LE(start + 58) * bytes.readUInt16LE(start + 60);
  if (size < 64 || start + size > bytes.length) throw new Error("invalid pinned native addon bounds");
  writeFileSync(join(root, name), bytes.subarray(start, start + size));
}
writeFileSync(join(root, "cli-source.cjs"), preamble + source);
// new Function preserves Bun's original CommonJS module wrapper expectations.
// Only bundled native-addon paths are remapped; every other require stays native.
writeFileSync(join(root, "cli.cjs"), `const fs=require("node:fs"),path=require("node:path");
const nativeRequire=require;
const bridge=Object.assign(function(name){return nativeRequire(name.startsWith("/$bunfs/root/")?path.join(__dirname,path.basename(name)):name)},nativeRequire);
new Function("exports","require","module","__filename","__dirname",fs.readFileSync(path.join(__dirname,"cli-source.cjs"),"utf8"))(exports,bridge,module,__filename,__dirname);
`);
writeFileSync(join(root, "native-jobs-version"), `2.1.123\n${SOURCE_SHA256}\n`);
const shellQuote = (value: string) => `'${value.replaceAll("'", "'\\''")}'`;
rmSync(launcher, { force: true });
writeFileSync(launcher, `#!/usr/bin/env sh\nUSE_BUILTIN_RIPGREP=0 exec bun ${shellQuote(join(root, "cli.cjs"))} "$@"\n`);
chmodSync(launcher, 0o755);
console.log(`installed pinned native Claude jobs patch: ${basename(launcher)}`);
