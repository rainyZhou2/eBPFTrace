"use strict";
const { after, before, test } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs/promises");
const path = require("node:path");
const { chromium } = require("playwright");

const ui = path.resolve(__dirname, "../../src/query/ui");
const revision = "9007199254740993";
const start = 1723000000000000009n;
const event = { source_instance: "node-A", sequence: "9007199254740992" };
const target = { source_instance: "node-A", sequence: "9007199254740993" };
const remote = { source_instance: "node-B", sequence: "9007199254740992" };
const stamp = ns => ({ normalized_ns: String(start + BigInt(ns)), raw_ns: String(ns + 500),
  domain: "monotonic", calibration_epoch: "8", uncertainty_ns: "2" });
const nodes = [
  { event, host: "a", provider: "scheduler", operation: "CPU_RUNNABLE", kind: "execution",
    cpu: 0, slack_ns: "0", begin: stamp(0), end: stamp(60),
    resources: [{ kind: "queue", generation: "4", scope: "a", opaque_id: "QUJD" }] },
  { event: target, host: "a", provider: "scheduler", operation: "CPU_EXECUTION",
    kind: "execution", cpu: 0, begin: stamp(60), end: stamp(100) },
  { event: remote, host: "b", provider: "framework", operation: "HOST_ARRIVAL",
    kind: "collective", rank: 0, begin: stamp(50) }
];
const edges = [
  { prerequisite: event, dependent: target, relation: "THREAD_ORDER", grade: "SEMANTIC",
    reason: "ordered", rule: "R-CPU", evidence_refs: [event, target], separation: { lower_ns: "0" } },
  { prerequisite: remote, dependent: target, relation: "OBSERVED_ASSOCIATION",
    grade: "OBSERVED", reason: "association_only", evidence_refs: [remote] }
];
const collectives = [{ group_uuid: "G", sequence: "0", membership_epoch: "1", sequence_namespace: "global",
  phases: [{ rank: 0, phase: "HOST_ARRIVAL", evidence: remote }], incomplete: true,
  missing_ranks: [1], device_ready_skew: { lower_ns: "0", upper_ns: "0" }, propagation: [edges[1]] }];
const report = { graph_revision: revision, status: "PARTIAL", job_id: "job-a", target,
  coverage: { accepted_events: 3, sources_with_gaps: 1 }, unknown_reasons: ["missing_phase", "<img src=x onerror=alert(1)>"],
  clock_quality: "BOUNDED", critical_path_delay_ns: null, peer_gpu_impact_ns: null, thread_blocked_ns: "0",
  critical_path: { duration: { lower_ns: "100" }, critical_nodes: [event, target], branches: [{ nodes: [event, target] }] },
  ranked_causes: [{ event, grade: "SEMANTIC", path: [event, target], reason: "ready", attributable_ns: "60" }],
  boundaries: [{ event: remote, reason: "no_transfer" }], root_candidates: [event],
  probe_plans: [{ host: "a", provider: "scheduler", sources: ["wakeup"], covered_gaps: ["missing_phase"],
    ttl_seconds: 30, estimated_events_per_second: 75 }] };

let browser;
before(async () => {
  browser = await chromium.launch({ executablePath: process.env.ETRACE_CHROMIUM, chromiumSandbox: true });
});
after(async () => browser?.close());

async function inspect(t, options = {}) {
  const page = await browser.newPage();
  page.setDefaultTimeout(2000);
  const errors = [], requests = [];
  page.on("pageerror", e => errors.push(e.message));
  page.on("console", msg => { if (/content security policy/i.test(msg.text())) errors.push(msg.text()); });
  t.after(async () => { await page.close(); assert.deepEqual(errors, []); });
  await page.route("**/*", async route => {
    const req = route.request(), url = new URL(req.url());
    if (url.origin !== "https://etrace.test") {
      errors.push(url.origin);
      return route.abort();
    }
    if (url.pathname === "/" || /^\/ui\/[a-z]+\.(js|css)$/.test(url.pathname)) {
      const file = url.pathname === "/" ? "index.html" : path.basename(url.pathname);
      return route.fulfill({ path: path.join(ui, file), headers: {
        "Content-Security-Policy": "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'"
      } });
    }
    const q = url.searchParams, endpoint = url.pathname.split("/").pop();
    const recorded = { endpoint, params: Object.fromEntries(q), method: req.method(),
      key: req.headers()["idempotency-key"], body: req.postDataJSON() };
    requests.push(recorded);
    const custom = await options.respond?.(recorded);
    if (custom) return route.fulfill(custom);
    switch (endpoint) {
    case "graph": {
      const list = q.get("type"), offset = +q.get("offset");
      const rows = list === "aggregate_edges" ? [{ aggregate_id: "group1" }] : list === "edges" ? edges : nodes;
      const limit = options.split && list === "nodes" ? 2 : +q.get("limit");
      return route.fulfill({ json: { graph_revision: revision, [list]: rows.slice(offset, offset + limit),
        next_offset: offset + limit < rows.length ? offset + limit : null } });
    }
    case "collectives": return route.fulfill({ json: { graph_revision: revision, collectives } });
    case "followups": return route.fulfill({ json: { round: 0, children: [{ id: "child", round: 1 }] } });
    case "capabilities": return route.fulfill({ json: { status: "OBSERVED", node: "a",
      observations: [{ event, provider: "scheduler", capabilities: { telemetry: {
        policy_state: "TARGETED", cpu_ratio: 0.02, queue_saturation: 0.1, clock_synced: false },
        sources: [{ name: "wakeup", active: false, unavailable_reason: "unavailable" }] } }] } });
    case "simulate": return route.fulfill({ json: { status: "model_unvalidated", benefit_ns: null, graph_revision: revision } });
    case "a": return route.fulfill({ json: { ...report, ...options.report } });
    default: errors.push(url.pathname); return route.abort();
    }
  });
  await page.goto("https://etrace.test/#tab=causality&diagnosis=a");
  await page.locator("#diag-report:not([hidden]), #diag-error:not(:empty)").first().waitFor();
  return { page, requests, click: name => page.getByRole("button", { name, exact: true }).first().click(),
    content: id => page.locator("#diag-" + id).innerText() };
}

test("normalized timeline aligns sub-microsecond intervals and distinguishes adjacent uint64 identities", async t => {
  const { page, click, content } = await inspect(t);
  await click("Timeline");
  const bars = page.locator("#diag-timeline button");
  assert.equal(await bars.count(), 3);
  const first = await bars.filter({ hasText: "CPU_RUNNABLE" }).boundingBox();
  const second = await bars.filter({ hasText: "CPU_EXECUTION" }).boundingBox();
  assert.ok(Math.abs(first.width / second.width - 1.5) < 0.05);
  assert.ok(Math.abs(first.x + first.width - second.x) < 2);
  await bars.filter({ hasText: "CPU_RUNNABLE" }).click();
  assert.match(await content("inspector"), /node-A#9007199254740992/);
  assert.match(await content("inspector"), /1723000000000000009/);
  assert.match(await content("inspector"), /±2 ns/);
  for (const [group, expected] of [["cpu", /CPU 0/], ["resource", /queue/], ["rank", /Rank 0/]]) {
    await page.getByLabel("Group by").selectOption(group);
    assert.match(await content("timeline"), expected);
  }
  await click("Zoom in");
  const zoomed = await bars.filter({ hasText: "CPU_RUNNABLE" }).boundingBox();
  assert.ok(Math.abs(zoomed.width / (first.width + second.width) - 0.7) < 0.02);
  await page.setViewportSize({ width: 390, height: 820 });
  assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
});

test("evidence keeps unknown impact distinct from zero and allows graph and rank drill-down", async t => {
  const { page, click, content } = await inspect(t);
  assert.match(await content("impact"), /0 ns/);
  assert.match(await content("impact"), /unknown/i);
  assert.match(await content("roots"), /60 ns/);
  assert.match(await content("unknowns"), /no_transfer/);
  assert.equal(await page.locator("#causality img").count(), 0);
  await click("Causal graph");
  assert.match(await content("paths"), /node-A#9007199254740993/);
  assert.match(await content("graph"), /Confirmed/);
  assert.match(await content("graph"), /Candidate/);
  await page.getByLabel("Evidence grade").selectOption("SEMANTIC");
  assert.doesNotMatch(await content("graph"), /OBSERVED_ASSOCIATION/);
  await page.locator("#diag-graph button").filter({ hasText: "THREAD_ORDER" }).first().click();
  assert.match(await content("inspector"), /R-CPU/);
  assert.match(await content("inspector"), /ordered/);
  await click("Rank matrix");
  assert.match(await content("collectives"), /Missing/);
  assert.match(await content("collectives"), /0 ns/);
  await page.locator("#diag-collectives button").filter({ hasText: /node-B/ }).first().click();
  assert.match(await content("inspector"), /node-B#9007199254740992/);
});

test("Linux overlap shows both intervals, evidence limits and host-specific collection options", async t => {
  const association = { prerequisite: event, dependent: target, relation: "OBSERVED_ASSOCIATION",
    grade: "OBSERVED", reason: "verified_bio_overlap", rule: "R-BIO-01/1", evidence_refs: [target, event] };
  const { page, click, content } = await inspect(t, {
    report: { unknown_reasons: ["incomplete_wait_predicate", "missing_io_wait"],
      probe_plans: [{ host: "a", sources: ["bio_wait"], covered_gaps: ["missing_io_wait"], ttl_seconds: 30 }] },
    respond: ({ endpoint, params }) => {
      if (endpoint !== "graph") return;
      const rows = params.type === "edges" ? [association] : [
        { ...nodes[0], operation: "RESOURCE_SERVICE", begin: stamp(30), end: stamp(50) },
        { ...nodes[1], kind: "wait", operation: "SATISFIED", begin: stamp(20), end: stamp(60) }
      ];
      return { json: { graph_revision: revision, [params.type]: rows, next_offset: null } };
    }
  });
  assert.match(await content("unknowns"), /missing_io_wait/);
  await click("Causal graph");
  await page.locator("#diag-graph button").filter({ hasText: "OBSERVED_ASSOCIATION" }).first().click();
  const detail = await content("inspector");
  assert.match(detail, /R-BIO-01\/1/);
  assert.match(detail, /completion token/i);
  assert.match(detail, /serial work/i);
  assert.match(detail, /1723000000000000039/);
  assert.match(detail, /1723000000000000069/);
  assert.match(detail, /node-A#9007199254740992/);
  assert.match(detail, /node-A#9007199254740993/);
  assert.match(detail, /bio_wait/);
});

test("server cursors advance independently on a pinned revision and preserve back navigation", async t => {
  const { page, click, requests, content } = await inspect(t, { split: true });
  await click("Timeline");
  await click("Next page");
  await page.getByText(/Graph page 2/).waitFor();
  assert.match(await content("timeline"), /HOST_ARRIVAL/);
  assert.deepEqual(requests.filter(r => r.endpoint === "graph").map(r => r.params.offset).sort(), ["0", "0", "2"]);
  assert.ok(requests.filter(r => ["graph", "collectives"].includes(r.endpoint)).every(r => r.params.revision === revision));
  await click("Previous page");
  await page.getByText(/Graph page 1/).waitFor();
  assert.match(await content("timeline"), /CPU_RUNNABLE/);
});

test("simulation sends exact joint interventions, rejects invalid units and withholds unvalidated predictions", async t => {
  const { page, click, requests, content } = await inspect(t);
  await click("What-if");
  await page.getByLabel("Reduction (ns)").fill("1e2");
  await click("Add intervention");
  assert.match(await content("scenario"), /integer/i);
  await page.getByLabel("Reduction (ns)").fill("20");
  await page.getByLabel("Minimum (ns)").fill("0");
  await page.getByLabel("Maximum (ns)").fill("30");
  await click("Add intervention");
  await page.getByLabel("Intervention event").selectOption({ label: "node-A#9007199254740992" });
  await page.getByLabel("Change").selectOption("capacity");
  await page.getByRole("textbox", { name: "Capacity" }).fill("4");
  await click("Add intervention");
  await click("Run simulation");
  await page.getByText(/model_unvalidated/).first().waitFor();
  assert.deepEqual(requests.find(r => r.endpoint === "simulate").body, { graph_revision: revision, interventions: [
    { event: target, reduction_ns: "20", minimum_reduction_ns: "0", maximum_reduction_ns: "30" },
    { event, capacity: 4 }
  ] });
  assert.doesNotMatch(await content("prediction"), /0 ns/);
  assert.match(await content("prediction"), /unknown/i);
});

test("comparison retains exact revision, missing values and signed differences; telemetry stays read-only", async t => {
  const { page, click, requests, content } = await inspect(t, { respond: r => {
    if (r.endpoint === "a" && r.params.revision === "9007199254740992")
      return { json: { ...report, graph_revision: "9007199254740992", thread_blocked_ns: "17" } };
  } });
  await click("Compare");
  await page.getByLabel("Baseline revision").fill("9007199254740992");
  await click("Compare reports");
  await page.getByText(/-17 ns/).first().waitFor();
  assert.match(await content("comparison"), /unknown/i);
  await click("Collection");
  assert.match(await content("plans"), /wakeup/);
  await click("Check node");
  await page.getByText("TARGETED").first().waitFor();
  assert.match(await content("telemetry"), /unavailable/);
  assert.match(await content("telemetry"), /10%/);
  assert.equal(requests.find(r => r.endpoint === "capabilities").params.job_id, "job-a");
  assert.ok(requests.every(r => r.method === "GET"));
  assert.match(await content("followups"), /child/);
});

test("diagnosis and heartbeat guidance preserve exact timestamps and remain read-only", async t => {
  const { page, click, content, requests } = await inspect(t, {
    report: { evidence_health: { state: "TARGET_MISSING", summary: "Target was not observed.", action: "Review the time window." } },
    respond: r => r.endpoint === "capabilities" && { json: { node: "a", status: "OBSERVED",
      observations: [{ job_id: "job-a", event, provider: "scheduler", stamp: stamp(0),
        health: { state: "STALE", summary: "Heartbeat is stale.", action: "Check delivery." } }] } }
  });
  assert.match(await content("summary"), /Target was not observed/);
  assert.match(await content("unknowns"), /Review the time window/);
  await click("Collection");
  await click("Check node");
  await page.getByText(/scheduler · node-A#/).first().waitFor();
  assert.match(await content("telemetry"), /Heartbeat is stale/);
  assert.match(await content("telemetry"), /1723000000000000009/);
  assert.match(await content("telemetry"), /Check delivery/);
  assert.ok(requests.every(r => r.method === "GET"));
});

test("JSON and offline HTML downloads retain evidence without executable trace markup", async t => {
  const { page, click } = await inspect(t);
  for (const type of ["JSON", "HTML"]) {
    const pending = page.waitForEvent("download");
    await click("Export " + type);
    const file = await pending, text = await fs.readFile(await file.path(), "utf8");
    if (type === "JSON") {
      const data = JSON.parse(text);
      assert.equal(data.report.graph_revision, revision);
      assert.deepEqual(data.nodes, nodes);
      assert.deepEqual(data.edges, edges);
      assert.deepEqual(data.collectives, collectives);
    } else {
      assert.match(text, /&lt;img/);
      assert.doesNotMatch(text, /<script|<img|<iframe/i);
      assert.match(text, /node-A/);
      assert.match(text, /R-CPU/);
    }
  }
});

test("mismatched revisions fail closed and a read-only diagnosis never enables mutation", async t => {
  const { page, click, requests } = await inspect(t, { report: { read_only: true }, respond: r => {
    if (r.endpoint === "graph") return { json: { graph_revision: "1", nodes } };
  } });
  await page.getByText(/revision mismatch/i).first().waitFor();
  assert.ok(await page.locator("#diag-cancel").isDisabled());
  assert.ok(!(await page.locator("#diag-run").isEnabled()));
  assert.equal(await page.locator("#diag-timeline button").count(), 0);
  assert.ok(requests.every(r => r.method === "GET"));
});

test("calibrated replay exposes bounds, assumptions and effects and invalidates the result on edits", async t => {
  const { page, click, content } = await inspect(t, { respond: r => {
    if (r.endpoint === "simulate") return { json: { graph_revision: revision, status: "fixed_dag_prediction",
      benefit_ns: "9", benefit_bounds: { lower_ns: "2", upper_ns: "11" },
      assumptions: ["fixed order"], calibration_scope: "window-A",
      effects: [{ event: target, standalone_benefit_ns: "10", marginal_benefit_ns: "9" }] } };
  } });
  await click("What-if");
  await page.getByLabel("Reduction (ns)").fill("10");
  await click("Add intervention");
  await click("Run simulation");
  await page.getByText(/fixed order/).first().waitFor();
  for (const field of [/11 ns/, /2 ns/, /10 ns/, /9 ns/, /window-A/]) assert.match(await content("prediction"), field);
  await click("Remove");
  assert.doesNotMatch(await content("prediction"), /9 ns/);
});

test("a stale comparison and pending graph page never overwrite a newly loaded diagnosis", async t => {
  let release;
  const wait = new Promise(resolve => { release = resolve; });
  const { page, click, requests, content } = await inspect(t, { split: true, respond: async r => {
    if (r.endpoint === "b") return { json: { ...report, status: "COMPLETE", job_id: "job-b" } };
    if (r.endpoint === "old" || r.params.offset === "2") {
      await wait;
      return { status: 409, json: { error: "old_failure" } };
    }
  } });
  await click("Compare");
  await page.getByLabel("Baseline diagnosis").fill("old");
  await click("Compare reports");
  await click("Timeline");
  await click("Next page");
  await page.locator("#diag-id").fill("b");
  await click("Load");
  await page.getByText(/COMPLETE/).first().waitFor();
  release();
  await page.waitForLoadState("networkidle");
  assert.ok(requests.some(r => r.endpoint === "old"));
  assert.ok(requests.some(r => r.params.offset === "2"));
  assert.doesNotMatch(await page.locator("body").innerText(), /old_failure/);
  assert.match(await content("summary"), /COMPLETE/);
});

test("recent automatic diagnoses can be opened by job in read-only mode", async t => {
  const { page, click } = await inspect(t, { respond: r => {
    if (r.endpoint === "diagnoses") return { json: {read_only: true, items: [{id: "captured", automatic: true}]} };
    if (r.endpoint === "captured") return { json: {...report, read_only: true} };
  } });
  await page.getByLabel("Job attempt").fill("job-a");
  await click("Recent diagnoses");
  await click("Automatic · captured");
  await page.waitForFunction(() => document.getElementById("diag-id").value === "captured");
  assert.ok(await page.locator("#diag-create").isDisabled());
});

test("creation preserves uint64 target and server window, then exposes cancellation only for that diagnosis", async t => {
  const { page, click, requests } = await inspect(t, { respond: r => {
    if (r.endpoint === "targets") return { json: { begin_ns: String(start), end_ns: String(start + 100n),
      targets: [{ event: target, host: "a", provider: "scheduler", kind: "execution", time_ns: String(start + 60n) }] } };
    if (r.endpoint === "diagnoses") return { json: { id: "queued" } };
    if (r.endpoint === "queued") return { json: { status: "QUEUED", graph_revision: "0" } };
    if (r.endpoint === "cancel") return { json: { status: "CANCELLED" } };
  } });
  await page.getByLabel("Job attempt").fill("job-a");
  await click("Find recent events");
  await click("Diagnose");
  await page.getByText(/QUEUED/).first().waitFor();
  const request = requests.find(r => r.endpoint === "diagnoses");
  assert.match(request.key, /^web-[a-f0-9-]+$/);
  assert.deepEqual(request.body, { job_id: "job-a", begin_ns: String(start), end_ns: String(start + 100n), target });
  await click("Cancel diagnosis");
  await page.getByText(/CANCELLED/).first().waitFor();
  assert.ok(await page.locator("#diag-cancel").isDisabled());
});

test("revoked simulations remain auditable on the pinned revision", async t => {
  const key = "c".repeat(64);
  const { page, click, content } = await inspect(t, { respond: r => {
    if (r.endpoint === key) return { json: { graph_revision: revision, scenario_key: key,
      predictions: [{ invalidated: true, invalidation_reason: "calibration_revoked", benefit_ns: "12" }] } };
  } });
  await click("What-if");
  assert.equal(await page.locator("#diag-scenario-key").count(), 1);
  await page.locator("#diag-scenario-key").fill(key);
  await click("Read history");
  await page.getByText(/calibration_revoked/).first().waitFor();
  assert.match(await content("simulation-history"), /Invalidated/);
});

test("all-page export follows the server cursor without mutating the current view", async t => {
  const { page, click, requests, content } = await inspect(t, { split: true });
  await click("Timeline");
  await page.getByLabel("Export scope").selectOption("all");
  const [file] = await Promise.all([page.waitForEvent("download"), click("Export JSON")]);
  const data = JSON.parse(await fs.readFile(await file.path(), "utf8"));
  assert.deepEqual(data.nodes, nodes);
  assert.deepEqual(data.edges, edges);
  assert.deepEqual(data.aggregate_edges, [{ aggregate_id: "group1" }]);
  assert.match(await content("page"), /Graph page 1/);
  assert.ok(requests.some(r => r.params.offset === "2" && r.params.revision === revision));
});

test("excludes incomparable clocks from the axis and flags missing calibration without losing the raw evidence", async t => {
  const { page, click, content } = await inspect(t, { respond: r => {
    if (r.params.type === "nodes") return { json: { graph_revision: revision, nodes: [
      { ...nodes[0], begin: { raw_ns: "5", domain: "monotonic", calibration_epoch: "2" } },
      { ...nodes[1], end: { ...stamp(100), calibration_epoch: "9" } },
      { ...nodes[2], begin: { ...stamp(50), uncertainty_ns: undefined } }
    ] } };
  } });
  await click("Timeline");
  assert.equal(await page.locator("#diag-timeline button").count(), 1);
  assert.match(await content("unaligned"), /node-A#9007199254740992/);
  assert.match(await content("unaligned"), /node-A#9007199254740993/);
  assert.match(await content("unaligned"), /uncertainty/i);
  await page.locator("#diag-unaligned button").first().click();
  assert.match(await content("inspector"), /Unknown/);
});

test("restricted reports disable writes while telemetry and legacy tab navigation remain available", async t => {
  const { page, click, requests } = await inspect(t, { report: { read_only: true }, respond: r => {
    if (r.endpoint === "flamegraph") return { json: { name: "root", value: 0 } };
  } });
  const views = ["Evidence", "Timeline", "Causal graph", "Rank matrix", "What-if", "Compare", "Collection"];
  for (const view of views) {
    await click(view);
    if (process.env.ETRACE_UI_CAPTURE) {
      await page.screenshot({ path: path.join(process.env.ETRACE_UI_CAPTURE, view + ".png"), fullPage: true });
    }
    await page.setViewportSize({ width: 390, height: 820 });
    assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), view);
    await page.setViewportSize({ width: 1280, height: 820 });
  }
  await click("What-if");
  assert.ok(await page.locator("#diag-add").isDisabled());
  assert.ok(await page.locator("#diag-cancel").isDisabled());
  await click("Collection");
  await click("Check node");
  await page.getByText("TARGETED").first().waitFor();
  await click("Flame graph");
  await page.getByText(/No off-CPU data/).waitFor();
  assert.ok(requests.every(r => r.method === "GET"));
});

test("focused graph pivots from a fan-in to the selected prerequisite and back to target", async t => {
  const { page, click, content } = await inspect(t);
  await click("Trace links");
  const parents = page.getByRole("group", { name: "Prerequisites" });
  const children = page.getByRole("group", { name: "Dependents" });
  assert.equal(await parents.getByRole("button", { name: /^node-/ }).count(), 2);
  await parents.getByRole("button", { name: "node-A#9007199254740992" }).click();
  assert.equal(await children.getByRole("button", { name: /^node-/ }).count(), 1);
  assert.match(await content("inspector"), /CPU_RUNNABLE/);
  await click("Return to target");
  assert.match(await content("inspector"), /CPU_EXECUTION/);
  await page.getByLabel("Evidence grade").selectOption("SEMANTIC");
  assert.equal(await parents.getByRole("button", { name: /^node-/ }).count(), 1);
});

test("shows separate exposure and skew evidence with the reason for missing coverage", async t => {
  const { page } = await inspect(t, { report: { metric_semantics_version: 2, claims: [
    { level: "L1", kind: "peer_arrival_delay_ns", target, state: "VERIFIED", bounds: { lower_ns: "80", upper_ns: "80" } },
    { level: "L1", kind: "exposed_wait_ns", target, state: "UNKNOWN", reason_codes: ["missing_end_manifest"] }
  ] } });
  const text = await page.locator("#diag-impact").innerText();
  assert.match(text, /peer_arrival_delay_ns/);
  assert.match(text, /80 ns/);
  assert.match(text, /missing_end_manifest/);
});

test("keeps physical GPU bounds separate from MIG and reports next-run evidence", async t => {
  const { content } = await inspect(t, { report: {
    peer_gpu_impact_ns: "17", peer_gpu_impact_upper_ns: "31", peer_partition_impact_ns: "0",
    probe_recommendations: [{ action: "MANUAL_NEXT_RUN", gap: "device_clock", reason: "startup_only" }]
  } });
  const impact = await content("impact");
  assert.match(impact, /upper bound\s+31 ns/i);
  assert.match(impact, /MIG partition wait\s+≥ 0 ns · upper unknown/i);
  assert.match(await content("unknowns"), /MANUAL_NEXT_RUN[\s\S]*device_clock[\s\S]*startup_only/);
});

test("shows coverage gaps and pins the probe receipt to the loaded revision", async t => {
  const { page, click, requests } = await inspect(t, {
    report: { coverage_assessments: [{ target, state: "PARTIAL", reason_codes: ["missing_activity_tail"] }] },
    respond: req => req.endpoint === "plans" ? { json: { graph_revision: revision, outcomes: [
      { host: "a", state: "APPLIED", reason: "activation_verified", active_probes: ["wakeup"], losses: "0",
        revocation_epoch: revision, policy_epoch: "7", closed_gaps: 1, incremental_cost: { user_cpu_ppm: "0" } }
    ] } } : null
  });
  await page.locator("#diag-coverage").getByText(/missing_activity_tail/).waitFor();
  await click("Collection");
  await click("Check plan outcomes");
  await page.locator("#diag-outcomes").getByText("APPLIED").waitFor();
  const receipt = await page.locator("#diag-outcomes").innerText();
  for (const part of [revision, "7", "User CPU 0 ppm"]) assert.ok(receipt.includes(part), receipt);
  assert.equal(requests.find(r => r.endpoint === "plans").params.revision, revision);
});

test("downstream lookup preserves resource generation, job scope and the frozen cursor", async t => {
  const id = "a".repeat(64), cursor = "b".repeat(64);
  const { page, click, requests } = await inspect(t, { respond: req => {
    if (req.endpoint === "impacts") return { status: 202, json: { impact_id: id } };
    if (req.endpoint === id) return { json: { impact_id: id, status: "PARTIAL", input_cutoff_ns: String(start),
      next_cursor: req.params.cursor ? "" : cursor, boundaries: ["coverage_gap"],
      targets: [{ strongest_claim: req.params.cursor ? "L1" : "L0", job_id: "job-a", target,
        witness_refs: [{ event }, { event: target }] }] } };
  } });
  await click("Timeline");
  await page.locator("#diag-timeline button").filter({ hasText: "CPU_RUNNABLE" }).click();
  await click("Find downstream targets");
  await click("Next targets");
  await page.locator("#diag-inspector").getByText(/L1/).first().waitFor();
  const submitted = requests.find(r => r.endpoint === "impacts").body;
  assert.deepEqual(submitted.resource, nodes[0].resources[0]);
  assert.deepEqual(submitted.job_ids, ["job-a"]);
  assert.equal(submitted.direction, "downstream");
  assert.equal(requests.filter(r => r.endpoint === id).at(-1).params.cursor, cursor);
});

test("downstream lookup displays a rejected request beside the resource", async t => {
  const { page, click } = await inspect(t, { respond: req => {
    if (req.endpoint === "impacts") return { status: 403, json: { error: "Lookup denied" } };
  } });
  await click("Timeline");
  await page.locator("#diag-timeline button").filter({ hasText: "CPU_RUNNABLE" }).click();
  await click("Find downstream targets");
  const output = page.locator("#diag-inspector [role=status]");
  await output.filter({ hasText: "Lookup denied" }).waitFor({ timeout: 2000 });
  assert.equal(await output.textContent(), "Lookup denied");
});

test("coverage slices preserve nanoseconds and gate members stay pinned across pages", async t => {
  const id = "d".repeat(64);
  const interval = (kind, a, b) => ({ kind, begin_ns: String(start + a), end_ns: String(start + b) });
  const { page, click, requests } = await inspect(t, { report: {
    coverage_assessments: [{ target, state: "VERIFIED", intervals: [
      interval("CANDIDATE", 2n, 8n), interval("EXPOSED", 4n, 5n), interval("MASKED", 5n, 6n)] }],
    aggregate_nodes: [{ aggregate_id: id, predicate: "ALL", complete: true, latest_ranks: [100] }]
  }, respond: req => {
    if (req.endpoint === "collectives") return { json: { graph_revision: revision,
      collectives: [{ ...collectives[0], aggregate_ids: [id] }] } };
    if (req.endpoint === id) {
      const offset = Number(req.params.offset);
      return { json: { graph_revision: revision, aggregate_id: id, member_count: 101,
        next_offset: offset ? null : 100, members: Array.from({ length: offset ? 1 : 100 }, (_, i) =>
          ({ rank: offset+i, evidence: remote, earliest_ns: String(start), latest_ns: String(start + 1n) })) } };
    }
  } });
  await click("Evidence");
  const coverage = page.locator("#diag-coverage");
  assert.match(await coverage.textContent(), /Exposed.*1 ns/);
  await click("Rank matrix");
  await click("View members");
  await click("Next members");
  const row = page.locator("#diag-collectives tr").filter({ hasText: String(start + 1n) });
  await row.first().waitFor();
  assert.equal(await row.count(), 1);
  assert.match(await row.first().innerText(), /^100/);
  assert.deepEqual(requests.filter(r => r.endpoint === id).map(r => [r.params.offset, r.params.revision]),
    [["0", revision], ["100", revision]]);
});

test("cross-job lookup accepts explicit job IDs and separates delay from validated benefit", async t => {
  const id = "a".repeat(64);
  const { page, click, requests } = await inspect(t, { respond: req => {
    if (req.endpoint === "impacts") return { status: 202, json: { impact_id: id } };
    if (req.endpoint === id) return { json: { impact_id: id, status: "COMPLETE", input_cutoff_ns: String(start),
      index_status: { used_fallback: true, processed_until_ns: "0", missing_shards: [0, 5], boundaries: ["index_gap"],
        physical_shards: [{id: 0, processed_until_ns: String(start), responded: false, missing_salts: [3, 11]}] },
      topology_refs: ["topology-7"], targets: [{ strongest_claim: "L3", job_id: "job-b", target,
        delay_ns: { lower_ns: "27", upper_ns: "38" }, benefit_ns: { lower_ns: "10", upper_ns: "20" },
        validation_ref: "validation-5", witness_refs: [{ event }], contradicting_refs: [remote],
        paths: [{ refs: [{ event }, { aggregate_id: "gate-3" }], delay_ns: { lower_ns: "19" }, control_refs: [target] },
          { refs: [{ event: remote }], competing_refs: [event], blockers: ["clock_overlap"] }] }] } };
  } });
  await click("Timeline");
  await page.locator("#diag-timeline button").filter({ hasText: "CPU_RUNNABLE" }).click();
  await page.getByLabel("Additional authorized jobs").fill("job-b, job-b", { timeout: 2000 });
  await click("Find downstream targets");
  await page.locator("#diag-inspector").getByText(/validation-5/).waitFor({ timeout: 2000 });
  assert.deepEqual(requests.find(r => r.endpoint === "impacts").body.job_ids, ["job-a", "job-b"]);
  const text = await page.locator("#diag-inspector").innerText();
  for (const part of ["topology-7", "27 ns", "38 ns", "10 ns", "20 ns", "Fallback scan", "index_gap",
    "0, 5", "Physical shard", "3, 11", "No response", "Gate gate-3", "19 ns", "clock_overlap", "node-B#9007199254740992", "node-A#9007199254740993"])
    assert.ok(text.includes(part), text);
  assert.match(text, /Index watermark\s+Unknown/i);
});

test("aggregate dependencies use pinned pages, gate evidence and raw clock stamps", async t => {
  const id = "a".repeat(64), gate = { aggregate_id: id }, relation = "COLLECTIVE_READY";
  const { page, click, content, requests } = await inspect(t, { split: true, report: {
    aggregate_nodes: [{ ...gate, predicate: "ALL", reason: "missing_peer", membership_refs: [remote] }],
    critical_path: { branches: [{ node_refs: [{ event }, gate, { event: target }] }] },
    evidence_refs: [event, target, remote]
  }, respond: ({ endpoint, params }) => {
    if (endpoint === "graph" && params.type === "aggregate_edges") {
      const first = params.offset === "0";
      return { json: { graph_revision: revision, next_offset: first ? 1 : null, aggregate_edges: [
        { prerequisite: first ? {event} : gate, dependent: first ? gate : {event: target},
          relation: first ? relation : "COLLECTIVE_DONE", rule: "R-AGG", grade: "OBSERVED" }] } };
    }
  } });
  await click("Causal graph");
  assert.match(await content("paths"), /Gate/);
  await page.locator("#diag-graph button").filter({ hasText: relation }).click();
  assert.match(await content("inspector"), /R-AGG/);
  assert.match(await content("inspector"), /missing_peer/);
  await page.locator("#diag-inspector button").filter({ hasText: "node-B#" }).first().click();
  await page.locator("#diag-inspector").getByText(/550 ns/).first().waitFor();
  assert.match(await content("inspector"), /monotonic/);
  await click("Next page");
  await page.locator("#diag-graph").getByText(/COLLECTIVE_DONE/).first().waitFor();
  assert.deepEqual(requests.filter(r => r.params.type === "aggregate_edges").map(r => [r.params.offset, r.params.revision]),
    [["0", revision], ["1", revision]]);
  await click("Map all graph pages");
  const map = page.locator("#diag-map svg");
  await map.waitFor();
  assert.equal(await map.getByRole("button", {name: "Gate " + id, exact: true}).count(), 1);
  await map.getByRole("button", {name: /COLLECTIVE_DONE/}).focus();
  await page.keyboard.press("Enter");
  assert.match(await content("inspector"), /R-AGG/);
});

test("revision comparison finds withdrawn and upgraded evidence beyond the first page", async t => {
  const baseline = "5001", withdrawn = { ...edges[0], relation: "LOCK_RELEASE", rule: "R-LOCK" };
  const { page, click, content } = await inspect(t, { respond: ({ endpoint, params }) => {
    if (params.revision !== baseline) return;
    if (endpoint === "a") return { json: { ...report, graph_revision: baseline } };
    if (endpoint === "graph") {
      const first = params.type === "edges" && params.offset === "0";
      return { json: { graph_revision: baseline, next_offset: first ? 1 : null,
        [params.type]: params.type === "nodes" ? nodes : params.type !== "edges" ? [] :
          first ? [{ ...edges[0], grade: "OBSERVED" }] : [withdrawn] } };
    }
    if (endpoint === "collectives") return { json: { graph_revision: baseline, collectives } };
  } });
  await click("Compare");
  await page.getByLabel("Baseline revision").fill(baseline);
  await click("Compare reports");
  await page.locator("#diag-comparison").getByText(/Withdrawn/).first().waitFor();
  for (const term of [/Upgraded/, /R-LOCK/, /LOCK_RELEASE/, /node-A#9007199254740992/])
    assert.match(await content("comparison"), term);
});

test("follow-up compares parent-pinned stage timings without claiming revision withdrawals", async t => {
  const parentRevision = "789";
  const { page, click, content, requests } = await inspect(t, { report: {
    parent_id: "parent", parent_revision: parentRevision, round: 1
  }, respond: ({ endpoint, params }) => {
    if (endpoint === "followups") return { json: { parent_id: "parent", round: 1 } };
    if (endpoint === "parent") return { json: { ...report, graph_revision: parentRevision, target: remote } };
    if (params.revision !== parentRevision) return;
    if (endpoint === "graph") return { json: { graph_revision: parentRevision, next_offset: null,
      [params.type]: params.type === "nodes" ? [{...nodes[0], end: stamp(15)}] : [] } };
    if (endpoint === "collectives") return { json: { graph_revision: parentRevision, collectives: [] } };
  } });
  await click("Collection");
  await click("Compare with parent");
  await page.locator("#diag-comparison").getByText(/CPU_RUNNABLE/).first().waitFor();
  const view = await content("comparison");
  assert.match(view, /\+45 ns/);
  assert.match(view, /HOST_ARRIVAL/);
  assert.doesNotMatch(view, /Withdrawn/);
  assert.equal(requests.find(r => r.endpoint === "parent").params.revision, parentRevision);
  assert.ok(requests.every(r => r.method === "GET"));
});

test("stage comparison pairs stable identities and keeps inserted and deleted repeats unmatched", async t => {
  const baseline = "6001";
  const step = (sequence, begin, stage_key = "repeated") => ({ ...nodes[0], stage_key,
    event: { source_instance: "step", sequence }, begin: stamp(begin), end: stamp(begin + 10) });
  const before = [step("10", 0), step("20", 20), step("30", 40, "unique"), step("40", 60, "")];
  const after = [step("50", 0), step("10", 20), step("60", 40, "unique"), step("70", 60, "")];
  const { page, click } = await inspect(t, { respond: ({endpoint, params}) => {
    const prior = params.revision === baseline;
    if (endpoint === "a" && prior) return { json: { ...report, graph_revision: baseline } };
    if (endpoint === "graph") return { json: { graph_revision: prior ? baseline : revision,
      [params.type]: params.type === "nodes" ? (prior ? before : after) : [], next_offset: null } };
  } });
  await click("Compare");
  await page.getByLabel("Baseline revision").fill(baseline);
  await click("Compare reports");
  const box = page.locator("#diag-comparison");
  await box.getByText(/Stage differences/).waitFor();
  const rows = await box.locator("details dl").allTextContents();
  assert.equal(rows.length, 6);
  for (const re of [/Event ID.*step#10.*step#10/, /Baseline only.*step#20/, /Current only.*step#50/,
    /Stage key.*step#30.*step#60/, /Baseline only.*step#40/, /Current only.*step#70/])
    assert.ok(rows.some(row => re.test(row)), JSON.stringify(rows));
});

test("graph traverses off-screen aggregate boundaries from a stable target across backend pages", async t => {
  const id = "g".repeat(64);
  const node = i => i ? i === 128 ? { aggregate_id: id } : { source_instance: "chain", sequence: String(i) } : target;
  const links = Array.from({ length: 140 }, (_, k) => ({ prerequisite: node(k + 1), dependent: node(k),
    relation: "step-" + (k + 1), grade: "SEMANTIC" })).reverse();
  const aggregate = e => e.prerequisite.aggregate_id || e.dependent.aggregate_id;
  const { page, click } = await inspect(t, { report: { aggregate_nodes: [{aggregate_id: id}] },
    respond: ({endpoint, params}) => {
      if (endpoint !== "graph" || params.type === "nodes") return;
      const all = links.filter(e => Boolean(aggregate(e)) === (params.type === "aggregate_edges"));
      const offset = Number(params.offset), cap = Math.min(70, Number(params.limit));
      return { json: {graph_revision: revision, [params.type]: all.slice(offset, offset + cap),
        next_offset: offset + cap < all.length ? offset + cap : null} };
    } });
  await click("Causal graph");
  await click("Map all graph pages");
  const map = page.locator("#diag-map");
  await map.locator("svg").waitFor();
  assert.equal(await map.getByRole("button", {name: /step-1 ·/}).count(), 1);
  assert.equal(await map.locator("svg g path:first-of-type").count(), 128);
  const anchor = await map.locator(".map-anchor rect").boundingBox();
  const viewport = await map.locator(".dependency-map").boundingBox();
  assert.ok(anchor.x >= viewport.x && anchor.x + anchor.width <= viewport.x + viewport.width);
  await click("Continue via Gate " + id);
  assert.equal(await map.getByRole("button", {name: /step-129 ·/}).count(), 1);
  assert.equal(await map.getByRole("button", {name: /step-140 ·/}).count(), 1);
  await click("Back in graph");
  assert.equal(await map.getByRole("button", {name: /step-1 ·/}).count(), 1);
});

test("probe recommendations and bounded replay slices retain capability and precision", async t => {
  const { page, content } = await inspect(t, { report: {
    probe_recommendations: [{ action: "check", gap: "gap", reason: "why", host: "worker-7",
      source: "gpu", version: "cuda-13", permission: "ops-only", prerequisites: ["driver"],
      conflicts: ["profiling"], capability_evidence: event }],
    stage_read: { fallback_reason: "stage_budget", slices: Array.from({length: 60}, (_, i) => ({
      begin_ns: String(start), end_ns: String(start + 1n), events: "22", bytes: "47", digest: "slice-" + i })) }
  } });
  const view = await content("unknowns");
  for (const part of ["worker-7", "gpu", "cuda-13", "ops-only", "driver", "profiling", "node-A#9007199254740992"])
    assert.ok(view.includes(part), view);
  const coverage = page.locator("#diag-coverage");
  assert.match(await coverage.textContent(), /stage_budget/);
  assert.match(await coverage.textContent(), /1723000000000000010 ns/);
  assert.doesNotMatch(await coverage.textContent(), /slice-59/);
});

test("high-degree dependencies remain reachable without merging disconnected components", async t => {
  const links = Array.from({ length: 129 }, (_, i) => ({ ...edges[0], prerequisite: {
    source_instance: "rank", sequence: String(i + 1).padStart(3, "0") } }));
  links.unshift({ ...edges[0], dependent: remote, relation: "SEPARATE" });
  const { page, click } = await inspect(t, {respond: ({endpoint, params}) => {
    if (endpoint !== "graph" || params.type !== "edges") return;
    const offset = Number(params.offset), limit = Number(params.limit);
    return { json: { graph_revision: revision, edges: links.slice(offset, offset + limit),
      next_offset: offset + limit < links.length ? offset + limit : null } };
  }});
  await click("Causal graph");
  await click("Map all graph pages");
  const map = page.locator("#diag-map");
  await map.locator("svg").waitFor();
  assert.equal(await map.getByRole("button", { name: /SEPARATE/ }).count(), 0);
  await click("Next connections");
  assert.equal(await map.getByRole("button", { name: "rank#129", exact: true }).count(), 1);
  await click("Next component");
  assert.equal(await map.getByRole("button", { name: /SEPARATE/ }).count(), 1);
  await click("Previous component");
  assert.equal(await map.getByRole("button", { name: "rank#001", exact: true }).count(), 1);
});

test("raw wait evidence is requested only on demand and pinned to the graph revision", async t => {
  const ref = "a".repeat(64);
  let status = "AVAILABLE";
  const { page, click, requests } = await inspect(t, { respond(r) {
    if (r.endpoint === "graph" && r.params.type === "nodes")
      return { json: { graph_revision: revision, nodes: nodes.map(n => n.event === target ?
        { ...n, provider: "etrace.offcpu", evidence_ref: ref } : n) } };
    if (r.endpoint === "evidence")
      return { json: { graph_revision: revision, evidence_ref: ref, status,
        event: status === "AVAILABLE" ? { stack: ["<img src=x>"], chain: [{ wake_stack: ["wake_here"] }] } : null } };
  } });
  assert.equal(requests.some(r => r.endpoint === "evidence"), false);
  await click("Original wait");
  const inspector = page.locator("#diag-inspector");
  await inspector.getByText(/wake_here/).waitFor();
  assert.deepEqual(requests.find(r => r.endpoint === "evidence").params, { revision, ref });
  assert.equal(await inspector.locator("img").count(), 0);
  status = "EXPIRED";
  await click("Original wait");
  await inspector.getByText(/expired/i).waitFor();
  assert.doesNotMatch(await inspector.innerText(), /wake_here/);
});

const trace = { trace_id: "4bf92f3577b34da6a3ce929d0e0e4736", span_id: "00f067aa0ba902b7" };
const wait = { ...trace, node: "node + A", tid: 2, pid: 1, start_ns: String(start), stack: ["blocked"],
  start: "2024-08-07T03:06:40Z", end: "2024-08-07T03:06:40.010Z", comm: "infer", reason: "blocked" };
const ref = "b".repeat(64);
function connectedGraph(r) {
  if (r.endpoint === "graph" && r.params.type === "nodes")
    return { json: { graph_revision: revision, nodes: nodes.map(n => n.event === event ?
      { ...n, ...trace, provider: "etrace.offcpu", evidence_ref: ref } : n) } };
}

test("timeline and event links preserve the exact span, wait and return revision", async t => {
  const { page, click, requests } = await inspect(t, { report: { trace_access: true }, respond(r) {
    if (r.endpoint === "offcpu") return { json: { trace_status: "PARTIAL", profile_status: "AVAILABLE",
      correlation_status: "LINKED", offcpu_total_ns: 1e7, spans: [{ ...trace, name: "inference", events: [wait] }] } };
    if (r.endpoint === "profile") return { json: { events: [wait] } };
    return connectedGraph(r);
  } });
  await click("Timeline");
  await page.locator("#diag-timeline button").filter({ hasText: "CPU_RUNNABLE" }).click();
  const inspector = page.locator("#diag-inspector");
  const profile = inspector.getByRole("link", { name: "Wait profile" });
  assert.equal(await profile.getAttribute("href"), "/api/v1/diagnoses/a/evidence?" + new URLSearchParams({ revision, ref, format: "pprof" }));
  await inspector.getByRole("link", { name: "Open span" }).click();
  await page.locator("#trace tbody").getByText(/inference/).click();
  assert.match(page.url(), /span_id=00f067aa0ba902b7/);
  await page.getByRole("link", { name: "Open event" }).click();
  await page.locator("#events tbody").getByText(/infer/).click();
  assert.deepEqual(requests.find(r => r.endpoint === "profile").params,
    { node: wait.node, pid: "1", tid: "2", at_ns: String(start), format: "json" });
  await page.locator("#detail").getByRole("link", { name: "Open trace" }).click();
  await page.getByRole("link", { name: "Back to graph" }).click();
  await inspector.getByText(/node-A#9007199254740992/).first().waitFor();
  assert.match(page.url(), new RegExp("revision=" + revision));
});

test("scoped trace references stay inside the authorized graph", async t => {
  const { page, click, requests } = await inspect(t, { report: { trace_access: false }, respond: connectedGraph });
  await click("Timeline");
  await page.locator("#diag-timeline button").filter({ hasText: "CPU_RUNNABLE" }).click();
  const inspector = page.locator("#diag-inspector");
  assert.equal(await inspector.getByRole("link", { name: "Open trace" }).count(), 0);
  assert.match(await inspector.innerText(), /00f067aa0ba902b7/);
  assert.equal(requests.some(r => r.endpoint === "offcpu"), false);
});
