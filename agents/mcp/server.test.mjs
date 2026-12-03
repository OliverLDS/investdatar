import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { Client } from "@modelcontextprotocol/client";
import { StdioClientTransport } from "@modelcontextprotocol/client/stdio";

test("stdio tools are read-only, bounded, and return cache provenance", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "investdatar-mcp-"));
  const client = new Client({ name: "investdatar-test", version: "1.0.0" });
  t.after(async () => {
    await client.close();
    await rm(root, { recursive: true, force: true });
  });
  const rscript = process.env.INVESTDATAR_RSCRIPT || "Rscript";
  execFileSync(rscript, ["--no-init-file", "--no-site-file", "-e", `
    root <- commandArgs(trailingOnly = TRUE)[[1L]]
    dir.create(file.path(root, "_sync_runs"))
    date <- as.Date(c("2025-01-02", "2025-01-03", "2025-01-04"))
    rows <- data.table::data.table(date = date, datetime = as.POSIXct(date, tz = "UTC"),
      open = c(1, 2, 3), high = c(2, 3, 4), low = c(1, 2, 3),
      close = c(2, 3, 4), source = c("yahoo", "eastmoney", "yahoo"))
    saveRDS(rows, file.path(root, "SPY__yahoo__1d.rds"))
    saveRDS(list(run_finished_at = as.POSIXct("2025-01-04", tz = "UTC"),
      summary = data.frame(status = "degraded_cache"), params = list(key = "do-not-return")),
      file.path(root, "_sync_runs", "yahoofinance__20250104T000000Z.rds"))
    writeLines(c("YahooFinance:", "  data_path: '.'", "QEDS:", "  data_path: ./missing"),
      file.path(root, "config.yaml"))
  `, root], { timeout: 15000 });
  const file = join(root, "SPY__yahoo__1d.rds");
  const before = await readFile(file);

  await client.connect(new StdioClientTransport({
    command: process.execPath,
    args: [fileURLToPath(new URL("./server.mjs", import.meta.url))],
    env: {
      ...Object.fromEntries(Object.entries(process.env).filter(([name]) => name.startsWith("R_LIBS"))),
      INVESTDATAR_RSCRIPT: rscript,
      INVESTDATAR_MCP_CONFIG: join(root, "config.yaml"),
    },
  }));
  const { tools } = await client.listTools();
  assert.deepEqual(tools.map(({ name }) => name).sort(),
    ["lookup_instrument", "read_completed_daily_bars", "sync_status"]);
  assert.ok(tools.every(({ annotations }) => annotations.readOnlyHint));
  const call = (name, args) => client.callTool({ name, arguments: args });

  const lookup = await call("lookup_instrument", { instrument: "EUR/USD" });
  assert.equal(lookup.structuredContent.instruments[0].canonical_symbol, "EUR/USD");
  const status = await call("sync_status", { source: "yahoofinance" });
  assert.equal(status.structuredContent.status, "degraded", JSON.stringify(status));
  assert.doesNotMatch(JSON.stringify(status), /do-not-return/);
  assert.equal((await call("sync_status", { source: "qeds" })).structuredContent.status,
    "cache_directory_missing");
  assert.equal((await call("sync_status", { source: "sdmx" })).structuredContent.status,
    "not_configured");

  const bars = await call("read_completed_daily_bars", {
    instrument: "SPY", as_of: "2025-01-04", limit: 1,
  });
  assert.ok(!bars.isError, JSON.stringify(bars));
  assert.equal(bars.structuredContent.truncated, true);
  assert.deepEqual(bars.structuredContent.rows.map(({ date, source }) => [date, source]),
    [["2025-01-03", "eastmoney"]]);
  const empty = await call("read_completed_daily_bars", {
    instrument: "SPY", as_of: "2025-01-02",
  });
  assert.deepEqual(empty.structuredContent.rows, []);
  assert.equal((await call("read_completed_daily_bars", {
    instrument: "SPY", as_of: "9999-01-01",
  })).isError, true);
  assert.equal((await call("read_completed_daily_bars", {
    instrument: "../../private", limit: 1,
  })).isError, true);
  assert.deepEqual(await readFile(file), before);
});
