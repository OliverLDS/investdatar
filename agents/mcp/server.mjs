import { execFile } from "node:child_process";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { McpServer } from "@modelcontextprotocol/server";
import { StdioServerTransport } from "@modelcontextprotocol/server/stdio";
import * as z from "zod/v4";

const bridge = fileURLToPath(new URL("./bridge.R", import.meta.url));
const exec = promisify(execFile);
const server = new McpServer({ name: "investdatar", version: "0.1.0" });
const instrument = z.string().min(1).max(80);
const date = z.iso.date();

function tool(name, description, shape) {
  server.registerTool(name, {
    description,
    inputSchema: z.strictObject(shape),
    annotations: { readOnlyHint: true, openWorldHint: false },
  }, async (args) => {
    try {
      const { stdout } = await exec(process.env.INVESTDATAR_RSCRIPT || "Rscript",
        ["--no-init-file", "--no-site-file", bridge, name, JSON.stringify(args)],
        { timeout: 15000, maxBuffer: 1024 * 1024, windowsHide: true });
      const result = JSON.parse(stdout);
      return {
        content: [{ type: "text", text: JSON.stringify(result) }],
        structuredContent: result,
        ...(result.error ? { isError: true } : {}),
      };
    } catch {
      return {
        isError: true,
        content: [{ type: "text", text: "Investdatar could not read local data. Check the R installation and runtime configuration." }],
      };
    }
  });
}

tool("lookup_instrument", "Look up a catalog instrument by exact canonical symbol or stable instrument ID.", {
  instrument,
});
tool("sync_status", "Read the latest local batch log for a supported provider. Does not check remote freshness.", {
  source: z.enum(["rss", "yahoofinance", "fred", "treasury", "sdmx", "nyfed",
    "ofr", "alfred", "tic", "boj", "hkma", "fdic", "census_trade", "qeds", "comtrade"]),
});
tool("read_completed_daily_bars", "Read up to 250 completed daily Yahoo bars from the local cache. Dates use UTC.", {
  instrument,
  from: date.optional(),
  to: date.optional(),
  as_of: date.optional(),
  limit: z.number().int().min(1).max(250).optional(),
});

await server.connect(new StdioServerTransport());
