import { profileLink, traceLinks } from "./links.js";

export const diag = name => document.getElementById("diag-" + name);
const value = name => diag(name).value.trim();
const unknown = "Unknown";
const eventName = id => id ? id.source_instance + "#" + id.sequence : unknown;
const refName = ref => ref?.aggregate_id ? "Gate " + ref.aggregate_id : eventName(ref?.event || ref);
const operation = node => node.operation || node.kind || unknown;
const ns = number => number == null ? unknown : number + " ns";
const stamp = time => time ? [ns(time.normalized_ns), "±" + ns(time.uncertainty_ns)].join(" ") : "Point / open";
const overlapEvidence = new Map([
  ["verified_bio_overlap", "Local intervals share a BIO identity and completion token. The request explains only the observed service interval."],
  ["socket_retransmit_overlap", "The same local socket retransmitted during this wait. Remote congestion and request identity remain unknown."],
  ["nested_memory_service", "The same thread performed this memory service inside the parent interval. The parent duration already includes it."],
  ["runnable_irq_overlap", "An interrupt ran on the recorded CPU during queueing. Its duration cannot be charged to this thread."],
  ["runnable_migration", "The runnable thread migrated during this interval. The migration alone cannot establish the cause of queueing."],
  ["verified_cfs_rq_overlap", "The recorded CPU and cgroup match a throttled runqueue during this interval."]
]);
const percentage = number => number == null ? unknown : Number((100 * number).toFixed(2)) + "%";
const bounds = interval => {
  if (interval?.lower_ns == null) return unknown;
  if (interval.upper_ns == null) return "≥ " + ns(interval.lower_ns) + " · upper unknown";
  if (interval.upper_ns === interval.lower_ns) return ns(interval.lower_ns);
  return ns(interval.lower_ns) + " – " + ns(interval.upper_ns);
};
const measures = [
  ["Thread blocked", "thread_blocked_ns"], ["Critical delay", "critical_path_delay_ns"],
  ["Exposed peer wait · lower bound", "peer_gpu_impact_ns"], ["Reference baseline", "reference_baseline_ns"]
];

function element(tag, text, cls) {
  const item = document.createElement(tag);
  if (text != null) item.textContent = text;
  if (cls) item.className = cls;
  return item;
}

function button(text, action, cls) {
  const item = element("button", text, cls);
  item.type = "button";
  item.addEventListener("click", action);
  return item;
}

function facts(entries, cls = "facts") {
  const list = element("dl", null, cls);
  for (const [name, value] of entries) {
    const pair = element("div");
    pair.append(element("dt", name), element("dd", value ?? unknown));
    list.append(pair);
  }
  return list;
}

function table(headings, rows) {
  const result = element("table"), head = result.createTHead().insertRow(), body = result.createTBody();
  for (const heading of headings) head.append(element("th", heading));
  for (const cells of rows) {
    const tr = body.insertRow();
    for (const cell of cells) tr.insertCell().append(cell ?? unknown);
  }
  return result;
}

function limited(items, render, empty = "None reported", pageSize = 50) {
  if (!items?.length) return element("p", empty, "meta");
  const box = element("div", null, "batch");
  function show(offset) {
    box.replaceChildren(...items.slice(offset, offset + pageSize).map((item, i) => render(item, offset + i)));
    if (items.length <= pageSize) return;
    const controls = element("div", null, "toolbar");
    const back = button("Previous", () => show(offset - pageSize));
    const next = button("Next", () => show(offset + pageSize));
    back.disabled = !offset;
    next.disabled = offset + pageSize >= items.length;
    controls.append(back, (offset + 1) + "–" + Math.min(offset + pageSize, items.length) + " / " + items.length, next);
    box.append(controls);
  }
  show(0);
  return box;
}

function impactPath(refs) {
  return refs?.map(ref => ref.event ? eventName(ref.event) : "Gate " + ref.aggregate_id).join(" → ") || unknown;
}

function impactBranch(branch, index) {
  const entries = [["Path " + (index + 1), impactPath(branch.refs)], ["Delay", bounds(branch.delay_ns)]];
  if (branch.control_refs?.length) entries.push(["Matched controls", branch.control_refs.map(eventName).join(", ")]);
  if (branch.competing_refs?.length) entries.push(["Competing events", branch.competing_refs.map(eventName).join(", ")]);
  if (branch.blockers?.length) entries.push(["Blockers", branch.blockers.join(", ")]);
  return facts(entries);
}

function probeCost(cost) {
  if (!cost) return unknown;
  const dimensions = [
    ["User CPU", "user_cpu_ppm", "ppm"], ["BPF CPU", "bpf_cpu_ppm", "ppm"], ["RSS", "rss_bytes", "B"],
    ["Map", "map_bytes", "B"], ["Export", "export_bytes_per_second", "B/s"],
    ["Queue", "queue_ppm", "ppm"], ["Latency", "latency_ns", "ns"]
  ];
  return dimensions.filter(([, key]) => cost[key] != null)
    .map(([name, key, unit]) => [name, cost[key], unit].join(" ")).join(", ") || unknown;
}

function gradeBadge(grade) {
  const kind = { SEMANTIC: "Confirmed", OBSERVED: "Candidate", INFERRED: "Candidate", CONFLICT: "Conflict" }[grade] || unknown;
  return element("span", kind + (grade ? " · " + grade : ""), "badge " + kind.toLowerCase());
}

function exactInteger(text, label, min = 1n, max = 18446744073709551615n) {
  if (!/^(0|[1-9]\d{0,19})$/.test(text) || BigInt(text) < min || BigInt(text) > max)
    throw new Error(label + " must be an integer from " + min + " to " + max + ".");
  return text;
}

const diagnoses = "/api/v1/diagnoses";
function reportURL(id) {
  if (!/^[a-zA-Z0-9_-]{1,128}$/.test(id)) throw new Error("Invalid diagnosis ID.");
  return diagnoses + "/" + id;
}

async function request(signal, path, params = {}, body, key) {
  const options = { signal, cache: "no-store" };
  if (body) {
    options.method = "POST";
    options.headers = { "Content-Type": "application/json" };
    if (key) options.headers["Idempotency-Key"] = key;
    options.body = JSON.stringify(body);
  }
  const query = new URLSearchParams(params).toString();
  const response = await fetch(path + (query ? "?" + query : ""), options);
  let data;
  try { data = await response.json(); }
  catch { throw new Error("Invalid diagnosis response (HTTP " + response.status + ")."); }
  signal.throwIfAborted();
  if (!response.ok) throw new Error(data?.error || "HTTP " + response.status);
  if (!data || typeof data !== "object") throw new Error("Empty diagnosis response.");
  return data;
}

function pinned(data, rev) {
  if (data.graph_revision !== rev) throw new Error("Revision mismatch. Reload the diagnosis.");
  return data;
}

async function summary(signal, id, revision) {
  const params = revision ? { revision: exactInteger(revision, "Revision") } : {};
  const report = await request(signal, reportURL(id), params);
  if (revision) pinned(report, revision);
  if (typeof report.graph_revision !== "string") throw new Error("Missing or imprecise graph revision.");
  exactInteger(report.graph_revision, "Revision", 0n);
  return report;
}

async function readPart(signal, state, type, offset, limit = 200) {
  if (offset == null) return { data: [], next: null };
  const revision = state.report.graph_revision;
  const params = { revision, type, offset, limit };
  if (state.report.snapshot_ref) params.snapshot_ref = state.report.snapshot_ref;
  const data = pinned(await request(signal, state.base + "/graph", params), revision);
  if (data.snapshot_ref && data.snapshot_ref !== state.report.snapshot_ref) {
    throw new Error("Snapshot changed. Reload the diagnosis.");
  }
  const rows = data[type], next = data.next_offset;
  if (!Array.isArray(rows) || rows.length > limit ||
      (next != null && (!Number.isSafeInteger(next) || !rows.length || next !== offset + rows.length || next > 100000))) {
    throw new Error("Invalid graph pagination.");
  }
  return { data: rows, next };
}

async function readGraph(signal, snapshot, type) {
  const rows = [];
  let offset = 0;
  for (let page = 0; offset != null; ++page) {
    if (page >= 20) throw new Error("Graph exceeds 20 pages per type. Inspect individual pages instead.");
    const part = await readPart(signal, snapshot, type, offset, 500);
    rows.push(...part.data);
    offset = part.next;
  }
  return rows;
}

const identity = resource => resource
  ? [resource.kind, resource.scope, resource.opaque_id, "g" + resource.generation,
     resource.partial ? "partial" : ""].filter(Boolean).join(" · ") : unknown;

function laneNames(node, group, ranks) {
  const host = node.host || unknown;
  if (group === "cpu") return [host + " · CPU " + (node.cpu ?? "?")];
  if (group === "rank") return [host + " · Rank " + (node.rank ?? ranks.get(eventName(node.event)) ?? "?")];
  if (group === "resource") return node.resources?.length
    ? [...new Set(node.resources.slice(0, 16).map(identity))] : ["No resource recorded"];
  return [host];
}

function coverageTimeline(assessment) {
  const panel = element("div", null, "device-coverage");
  const intervals = assessment.intervals || [];
  const candidate = intervals.find(part => part.kind === "CANDIDATE");
  if (!candidate) return panel;
  const origin = BigInt(candidate.begin_ns), width = BigInt(candidate.end_ns) - origin;
  if (width <= 0n) return panel;
  const percent = delta => Number(delta * 1000000n / width) / 10000 + "%";
  panel.append(element("p", "Candidate starts at " + ns(origin) + " · normalized time", "meta"));
  for (const [kind, label] of [["CANDIDATE", "Candidate"], ["COVERED", "Covered"], ["BLOCKED", "Blocked"],
    ["MASKED", "Masked"], ["EXPOSED", "Exposed"], ["UNVERIFIED", "Unverified"]]) {
    const slices = intervals.filter(part => part.kind === kind);
    if (!slices.length) continue;
    const row = element("div", null, "lane"), track = element("div", null, "track");
    let total = 0n;
    for (const slice of slices) {
      const start = BigInt(slice.begin_ns), end = BigInt(slice.end_ns);
      if (start < origin || end <= start || end > origin + width) continue;
      const bar = element("span", null, "coverage-slice");
      bar.dataset.kind = kind;
      bar.style.left = percent(start - origin);
      bar.style.width = percent(end - start);
      bar.title = label + " [" + start + ", " + end + ") ns";
      total += end - start;
      track.append(bar);
    }
    row.append(element("strong", label + (assessment.intervals_truncated ? "" : " · " + ns(total))), track);
    panel.append(row);
  }
  if (assessment.intervals_truncated)
    panel.append(element("p", "Interval display truncated. See the measured bounds above.", "warning"));
  const details = element("details");
  details.append(element("summary", "Interval boundaries"), limited(intervals,
    part => element("div", part.kind + " [" + part.begin_ns + ", " + part.end_ns + ") ns", "mono"), "", 12));
  panel.append(details);
  return panel;
}

function timeline(state, select) {
  const lanes = new Map(), unaligned = [], view = state.time;
  for (const node of state.nodes) {
    const start = node.begin?.normalized_ns, end = node.end?.normalized_ns;
    if (start == null || (node.end && (end == null || BigInt(end) < BigInt(start) ||
        node.begin.calibration_epoch !== node.end.calibration_epoch || node.begin.domain !== node.end.domain))) {
      unaligned.push(node);
      continue;
    }
    const item = { node, start: BigInt(start), end: BigInt(end ?? start), point: end == null || end === start };
    for (const group of laneNames(node, value("group"), state.ranks)) {
      if (!lanes.has(group)) lanes.set(group, []);
      lanes.get(group).push(item);
    }
  }
  const all = [...lanes.values()].flat();
  const box = diag("timeline");
  box.replaceChildren();
  diag("unaligned").replaceChildren();
  if (state.nodes.some(node => node.begin?.uncertainty_ns == null || (node.end && node.end.uncertainty_ns == null))) {
    diag("unaligned").append(element("p", "Some stamps lack uncertainty bounds. Alignment alone cannot establish order.", "warning"));
  }
  if (unaligned.length) {
    diag("unaligned").append(element("p", "No comparable normalized interval", "warning"),
      limited(unaligned, n => button(eventName(n.event), () => select(n.event))));
  }
  if (state.nodes.some(node => node.resources?.length > 16) && value("group") === "resource")
    diag("unaligned").append(element("p", "Showing the first 16 resources per event.", "warning"));
  if (!all.length) {
    box.textContent = "No aligned events on this page.";
    diag("origin").textContent = "";
    for (const name of ["earlier", "out", "in", "later", "fit"]) diag(name).disabled = true;
    return;
  }
  const origin = all.reduce((min, e) => e.start < min ? e.start : min, all[0].start);
  const last = all.reduce((max, e) => e.end > max ? e.end : max, origin);
  const span = last - origin || 1n;
  const width = view.width && view.width <= span ? view.width : span;
  const left = view.start < origin ? origin : view.start + width > origin + span ? origin + span - width : view.start;
  const right = left + width;
  state.time = { start: left, width };
  diag("origin").textContent = "Origin " + ns(origin) + " · normalized";
  diag("earlier").disabled = left === origin;
  diag("later").disabled = right >= origin + span;
  diag("out").disabled = diag("fit").disabled = width === span;
  diag("in").disabled = width === 1n;
  const scale = n => Number((n - left) * 1000000n / width) / 10000;
  const ticks = element("div", null, "ticks");
  for (let i = 0n; i <= 4n; ++i) ticks.append(element("span", ns(left - origin + width * i / 4n)));
  const axis = element("div", null, "lane axis");
  axis.append(element("strong", "Offset"), ticks);
  box.append(axis);
  for (const [name, items] of lanes) {
    const row = element("div", null, "lane"), track = element("div", null, "track");
    const title = element("strong", name);
    title.title = name;
    const occupied = [];
    items.sort((a, b) => a.start < b.start ? -1 : a.start > b.start ? 1 : 0);
    for (const { node, start, end, point } of items) {
      if (start > right || end < left) continue;
      const x = Math.min(98.5, Math.max(0, scale(start))), finish = Math.min(100, Math.max(x + 1.5, scale(end)));
      let line = occupied.findIndex(stop => stop <= x);
      if (line < 0) line = occupied.length;
      occupied[line] = finish;
      const id = eventName(node.event);
      const bar = button(operation(node), () => select(node.event), "interval");
      bar.classList.toggle("point", point);
      bar.classList.toggle("critical", state.critical.has(id));
      bar.classList.toggle("selected", eventName(state.selected) === id);
      bar.style.left = x + "%";
      bar.style.width = (finish - x) + "%";
      bar.style.top = (line * 30 + 4) + "px";
      bar.title = [id, operation(node), ns(start), point ? "Point / open" : ns(end), node.host].join(" · ");
      bar.setAttribute("aria-label", bar.title);
      track.append(bar);
    }
    track.style.height = Math.max(1, occupied.length) * 30 + 8 + "px";
    row.append(title, track);
    box.append(row);
  }
}

function intervention(event) {
  if (!event) throw new Error("Select an event first.");
  if (value("change") === "capacity")
    return { event, capacity: Number(exactInteger(value("capacity"), "Capacity", 1n, 4294967295n)) };
  const reduction_ns = exactInteger(value("reduction"), "Reduction");
  const result = { event, reduction_ns };
  if (value("min")) result.minimum_reduction_ns = exactInteger(value("min"), "Minimum", 0n, BigInt(reduction_ns));
  if (value("max")) result.maximum_reduction_ns = exactInteger(value("max"), "Maximum", BigInt(reduction_ns));
  return result;
}

function prediction(result) {
  const box = diag("prediction");
  box.replaceChildren(element("h3", result.status));
  box.append(facts([["Predicted benefit", ns(result.benefit_ns)], ["Benefit bounds", bounds(result.benefit_bounds)],
    ["Predicted baseline", ns(result.predicted_baseline_ns)], ["Observed baseline", ns(result.observed_baseline_ns)],
    ["Scenario", ns(result.scenario_ns)], ["Calibration scope", result.calibration_scope || unknown]]));
  if (result.gpu_allocated_delta_ns != null || result.partition_allocated_delta_ns != null)
    box.append(facts([["GPU allocation change", ns(result.gpu_allocated_delta_ns)],
      ["Partition allocation change", ns(result.partition_allocated_delta_ns)]]));
  if (result.gpu_busy_delta_ns != null)
    box.append(facts([["Modeled GPU busy time change", result.gpu_busy_delta_ns + " GPU·ns"]]));
  if (result.signed_delta_ns != null) box.append(facts([["Signed change", ns(result.signed_delta_ns)],
    ["Validation", result.validation_ref], ["Model", result.model_digest]]));
  for (const reason of result.rejection_reasons || []) box.append(element("p", reason, "warning"));
  if (result.benefit_ns == null && result.signed_delta_ns == null) box.append(element("p", "No quantified benefit was published.", "warning"));
  for (const text of result.assumptions || []) box.append(element("p", text, "meta"));
  if (result.effects?.length) box.append(table(["Event", "Standalone", "Marginal"],
    result.effects.map(e => [eventName(e.event), ns(e.standalone_benefit_ns), ns(e.marginal_benefit_ns)])));
}

function compare(report, base) {
  const box = diag("comparison");
  box.replaceChildren();
  if (report.job_id !== base.job_id || eventName(report.target) !== eventName(base.target))
    box.append(element("p", "Job or target differs. Deltas describe these two observations only.", "warning"));
  function field(name, fn) { return [name, fn(base), fn(report), "—"]; }
  const rows = [field("Revision", r => r.graph_revision), field("Job", r => r.job_id), field("Target", r => eventName(r.target)),
    field("Status", r => r.status), field("Clock", r => r.clock_quality), field("Critical path", r => bounds(r.critical_path?.duration))];
  for (const [label, key] of measures) {
    const a = base[key], b = report[key];
    const comparable = key !== "peer_gpu_impact_ns" || (base.metric_semantics_version === 2 && report.metric_semantics_version === 2);
    const delta = !comparable || a == null || b == null ? null : BigInt(b) - BigInt(a);
    rows.push([label, ns(a), ns(b), delta > 0n ? "+" + ns(delta) : ns(delta)]);
  }
  rows.push(field("First cause", r => eventName(r.ranked_causes?.[0]?.event ?? r.root_candidates?.[0])),
    field("Reference model", r => r.reference_model || unknown), field("Amplification", r => r.amplification),
    field("Accepted", r => r.coverage?.accepted_events), field("Gapped sources", r => r.coverage?.sources_with_gaps),
    field("Unknowns", r => r.unknown_reasons?.join(", ") || "None reported"));
  box.append(table(["Measure", "Baseline", "Current", "Current − baseline"], rows));
}

function stages(nodes) {
  const rows = new Map();
  for (const node of nodes) {
    const key = JSON.stringify([node.host, node.provider, node.kind, node.rank, operation(node), node.stage_key]);
    if (!rows.has(key)) rows.set(key, { stage: node.stage_key, label: [node.host, node.provider, node.kind,
      node.rank == null ? "" : "Rank " + node.rank, operation(node), node.stage_key && "Stage " + node.stage_key].filter(Boolean).join(" · "), count: 0, total: 0n, instances: [] });
    const row = rows.get(key);
    ++row.count;
    const begin = node.begin?.normalized_ns, end = node.end?.normalized_ns;
    row.instances.push({ id: node.event?.source_instance && node.event.sequence != null ? eventName(node.event) : null,
      duration: begin == null || end == null || BigInt(end) < BigInt(begin) ? null : BigInt(end) - BigInt(begin) });
    if (begin == null || end == null || BigInt(end) < BigInt(begin)) row.total = null;
    else if (row.total != null) row.total += BigInt(end) - BigInt(begin);
  }
  return rows;
}

function alignExecutions(a, b) {
  const before = a?.instances || [], after = b?.instances || [];
  function unique(items) {
    const index = new Map();
    for (const item of items) if (item.id) index.set(item.id, index.has(item.id) ? null : item);
    return index;
  }
  const left = unique(before), right = unique(after), matched = new Set();
  const single = a?.stage && before.length === 1 && after.length === 1;
  const pairs = before.map(x => {
    const same = left.get(x.id) === x && right.get(x.id);
    const y = same || (single ? after[0] : null);
    if (y) matched.add(y);
    return { x, y, basis: same ? "Event ID" : y ? "Stage key" : "Baseline only" };
  });
  for (const y of after) if (!matched.has(y)) pairs.push({ y, basis: "Current only" });
  return pairs;
}

function stageComparison(before, after) {
  const left = stages(before), right = stages(after);
  const keys = [...new Set([...left.keys(), ...right.keys()])].sort();
  return limited(keys, key => {
    const a = left.get(key), b = right.get(key);
    const change = a?.total == null || b?.total == null ? null : b.total - a.total;
    const row = element("div");
    row.append(element("strong", (a || b).label), facts([
      ["Baseline events", a?.count ?? 0], ["Current events", b?.count ?? 0],
      ["Baseline sum", ns(a?.total)], ["Current sum", ns(b?.total)],
      ["Sum difference", change > 0n ? "+" + ns(change) : ns(change)]]));
    const pairs = alignExecutions(a, b);
    const details = element("details");
    details.append(element("summary", "Execution matches · " + pairs.filter(p => !p.x || !p.y).length + " unmatched"));
    const describe = item => item ? (item.id || unknown) + " · " + ns(item.duration) : "—";
    details.append(limited(pairs, ({x, y, basis}) => {
      const delta = x?.duration == null || y?.duration == null ? null : y.duration - x.duration;
      return facts([["Match", basis], ["Baseline", describe(x)], ["Current", describe(y)],
        ["Duration change", delta > 0n ? "+" + ns(delta) : ns(delta)]]);
    }, "", 12));
    row.append(details);
    return row;
  }, "No stage evidence.", 20);
}

const mapLimit = 128;

function dependencyIndex(edges, target) {
  const nodes = new Map();
  function endpoint(ref) {
    const id = refName(ref);
    if (!nodes.has(id)) nodes.set(id, { ref, id, links: [], pending: 0, layer: 0 });
    return nodes.get(id);
  }
  const links = edges.map(edge => {
    const a = endpoint(edge.prerequisite), b = endpoint(edge.dependent);
    const key = JSON.stringify([a.id, b.id, edge.relation, edge.grade, edge.rule, edge.reason]);
    return {a, b, edge, key};
  }).sort((x, y) => x.key < y.key ? -1 : x.key > y.key ? 1 : 0);
  for (const link of links) {
    link.a.links.push(link);
    if (link.a !== link.b) link.b.links.push(link);
    ++link.b.pending;
  }
  const ids = [...nodes.keys()].sort();
  const queue = ids.map(id => nodes.get(id)).filter(n => !n.pending);
  for (let i = 0; i < queue.length; ++i) {
    const node = queue[i];
    for (const {a, b} of node.links) {
      if (a !== node) continue;
      b.layer = Math.max(b.layer, a.layer + 1);
      if (!--b.pending) queue.push(b);
    }
  }
  const roots = [], seen = new Set();
  for (const id of [refName(target), ...ids]) {
    const root = nodes.get(id);
    if (!root || seen.has(root)) continue;
    roots.push(root);
    const component = [root];
    seen.add(root);
    for (let i = 0; i < component.length; ++i) {
      const node = component[i];
      for (const {a, b} of node.links) {
        const peer = a === node ? b : a;
        if (!seen.has(peer)) {
          seen.add(peer);
          component.push(peer);
        }
      }
    }
  }
  return roots;
}

function neighborhood(anchor, offset) {
  const nodes = new Set([anchor]), links = new Set();
  // Keep each view connected. Page high-degree anchors before following their neighbors.
  for (const node of nodes) {
    for (let i = node === anchor ? offset : 0; i < node.links.length; ++i) {
      const link = node.links[i];
      if (node !== anchor && (link.a === anchor || link.b === anchor)) continue;
      nodes.add(link.a);
      nodes.add(link.b);
      links.add(link);
      if (links.size === mapLimit) return {nodes, links};
    }
  }
  return {nodes, links};
}

function edgeComparison(before, after) {
  const groups = new Map();
  for (const [side, rows] of [["before", before], ["after", after]]) {
    for (const edge of rows) {
      const key = JSON.stringify([refName(edge.prerequisite), edge.relation, refName(edge.dependent)]);
      if (!groups.has(key)) groups.set(key, { before: [], after: [] });
      groups.get(key)[side].push(edge);
    }
  }
  const changes = [];
  for (const {before, after} of groups.values()) {
    const a = before.some(e => e.grade === "SEMANTIC"), b = after.some(e => e.grade === "SEMANTIC");
    if (a === b) continue;
    changes.push({ change: a ? "Withdrawn" : before.length ? "Upgraded" : "Added", before, after });
  }
  return changes;
}

function edgeChange({change, before, after}) {
  const edge = before[0] || after[0], item = element("div");
  item.append(element("strong", change + " · " + edge.relation),
    element("p", refName(edge.prerequisite) + " → " + refName(edge.dependent), "mono"));
  for (const [name, rows] of [["Baseline", before], ["Current", after]]) {
    item.append(element("strong", name), limited(rows, row =>
      element("p", [row.grade, row.rule, row.reason, row.evidence_refs?.map(eventName).join(", ")].filter(Boolean).join(" · ")),
    "Absent"));
  }
  return item;
}

function telemetry(data) {
  const box = diag("telemetry");
  box.replaceChildren(element("p", data.node + " · " + data.status));
  if (data.health) box.append(element("p", data.health.summary, "warning"), element("p", data.health.action));
  if (data.observation_limit_reached) box.append(element("p", "Heartbeat history reached the retrieval limit. Earlier observations may be missing.", "warning"));
  box.append(limited(data.observations, row => {
    const section = element("div"), t = row.capabilities?.telemetry;
    section.append(element("h3", row.provider + " · " + eventName(row.event)));
    if (row.health) section.append(element("strong", row.health.summary),
      facts([["Job", row.job_id], ["Heartbeat", stamp(row.stamp)], ["Next check", row.health.action]]));
    if (t) section.append(facts([["Policy", t.policy_state], ["Active probes", t.active_probes?.join(", ") || "None reported"],
      ["CPU", percentage(t.cpu_ratio)], ["BPF CPU", t.bpf_cpu_ratio < 0 ? unknown : percentage(t.bpf_cpu_ratio)], ["Queue", percentage(t.queue_saturation)],
      ["RSS bytes", t.rss_bytes], ["BPF map bytes", t.map_bytes], ["Spool bytes", t.spool_bytes],
      ["Events / s", t.event_rate], ["History", t.history_events], ["Gaps", t.total_gaps], ["Lost", t.lost_records],
      ["Clock", t.clock_source || unknown], ["Synced", t.clock_synced], ["Error", ns(t.clock_error_ns)],
      ["Offset", ns(t.clock_offset_ns)], ["Epoch", t.calibration_epoch]]));
    else section.append(element("p", "Telemetry unavailable.", "meta"));
    section.append(table(["Source", "Version", "State", "Reason"], (row.capabilities?.sources || []).map(source =>
      [source.name, source.version, source.active ? "Active" : "Inactive", source.unavailable_reason || "—"])));
    return section;
  }, data.health ? "" : "No observations for this job and node.", 8));
}

function offlineReport(data) {
  const doc = document.implementation.createHTMLDocument("eTrace diagnosis " + data.id);
  const policy = doc.createElement("meta");
  policy.httpEquiv = "Content-Security-Policy";
  policy.content = "default-src 'none'; style-src 'unsafe-inline'; base-uri 'none'; form-action 'none'";
  const charset = doc.createElement("meta");
  charset.setAttribute("charset", "utf-8");
  doc.head.prepend(charset, policy);
  const style = "<style>body{font:15px/1.5 system-ui;margin:3em auto;max-width:80em;padding:0 2em;color:#16283c}h1,h2{color:#00665e}pre,td{white-space:pre-wrap;overflow-wrap:anywhere}table{border-collapse:collapse;width:100%}th,td{text-align:left;border-bottom:1px solid #ddd;padding:7px}</style>";
  const report = data.report;
  doc.body.append(element("h1", "eTrace · " + report.status),
    element("p", [data.id, "Revision " + report.graph_revision, data.scope, report.truncated ? "Input truncated" : ""].filter(Boolean).join(" · ")),
    element("p", "Target " + eventName(report.target) + " · " + report.job_id),
    table(["Measure", "Reported"], measures.map(([label, key]) => [label, ns(report[key])])),
    element("h2", "Ranked causes"),
    table(["Event", "Grade", "Attributable", "Reason"], (report.ranked_causes || []).map(c =>
      [eventName(c.event), c.grade, ns(c.attributable_ns), c.reason])),
    element("h2", "Unknowns"), element("p", report.unknown_reasons?.join(" · ") || "None reported"),
    element("h2", "Snapshot evidence"), element("pre", JSON.stringify(data, null, 2)));
  return "<!doctype html>\n" + doc.documentElement.outerHTML.replace("</head>", style + "</head>");
}

async function download(signal, state, format) {
  const all = value("scope") === "all";
  const data = { id: state.id, report: state.report, collectives: state.collectives,
    scope: all ? "All graph pages" : "Graph page " + state.pages.length,
    simulation: state.simulation, simulation_history: state.simulationHistory, comparison: state.comparison };
  if (all) {
    for (const type of ["nodes", "edges", "aggregate_edges"]) {
      data[type] = await readGraph(signal, state, type);
    }
  } else {
    Object.assign(data, { nodes: state.nodes, edges: state.edges, aggregate_edges: state.aggregate_edges,
      offsets: state.pages.at(-1), next: state.next });
  }
  signal.throwIfAborted();
  const html = format === "html";
  const blob = new Blob([html ? offlineReport(data) : JSON.stringify(data)], {
    type: html ? "text/html;charset=utf-8" : "application/json"
  });
  const link = element("a");
  link.download = "etrace-" + state.id + "-r" + state.report.graph_revision + "." + format;
  link.href = URL.createObjectURL(blob);
  link.click();
  setTimeout(() => URL.revokeObjectURL(link.href), 10000);
}

export function installCausality({ refresh, saveState }) {
  const pending = new Map();
  let state, found, timer, readOnly = false, view = "overview";

  function controls() {
    const busy = name => pending.has(name);
    const loaded = !!state?.pages.length;
    const canPage = loaded && !busy("page");
    diag("prev").disabled = !canPage || state.pages.length <= 1;
    diag("next").disabled = !canPage || Object.values(state.next).every(offset => offset == null);
    diag("find").disabled = busy("find");
    diag("create").disabled = readOnly || !found?.targets.length || busy("create");
    diag("cancel").disabled = readOnly || !state || busy("cancel") || ["CANCELLED", "FAILED"].includes(state.report.status);
    diag("access").textContent = readOnly ? "Read-only access" : "";
    diag("add").disabled = readOnly || !loaded || busy("simulation");
    diag("run").disabled = diag("add").disabled || !state?.changes.size;
    diag("compare").disabled = busy("compare");
    diag("check").disabled = busy("telemetry");
    diag("exports").hidden = !loaded;
    diag("json").disabled = diag("html").disabled = busy("download") || !canPage;
  }

  function stop(name) {
    pending.get(name)?.abort();
    pending.delete(name);
  }

  async function task(name, work, destination = "error") {
    stop(name);
    const controller = new AbortController();
    pending.set(name, controller);
    const timeout = setTimeout(() => controller.abort(new Error("Request timed out. Try again.")), 30000);
    const sink = typeof destination === "string" ? diag(destination) : destination;
    sink.replaceChildren();
    controls();
    try {
      await work(controller.signal);
    } catch (error) {
      if (pending.get(name) === controller) {
        sink.textContent = controller.signal.aborted ? controller.signal.reason.message : error.message;
      }
    } finally {
      clearTimeout(timeout);
      if (pending.get(name) === controller) pending.delete(name);
      controls();
    }
  }

  function leave() {
    clearTimeout(timer);
    for (const name of pending.keys()) stop(name);
    state = null;
    diag("report").hidden = true;
    for (const name of ["summary", "error", "comparison", "map", "telemetry", "prediction", "scenario", "followups"]) {
      diag(name).replaceChildren();
    }
    controls();
  }

  function show(name) {
    view = name;
    for (const panel of document.querySelectorAll("#causality [data-panel]")) panel.hidden = panel.dataset.panel !== name;
    for (const tab of diag("views").children) tab.setAttribute("aria-pressed", tab.dataset.view === name);
    diag("pager").hidden = !["timeline", "graph", "scenario"].includes(name);
    if (name === "collection" && !diag("followups").hasChildNodes() && !pending.has("followups")) {
      task("followups", showFollowups, "followups");
    }
  }

  function reference(id) {
    if (!id) return element("span", unknown);
    if (id.aggregate_id) return button(refName(id), () => {
      stop("detail");
      stop("downstream");
      diag("inspector").replaceChildren(element("h2", "Gate detail"), gateEvidence(id.aggregate_id));
      diag("inspector").focus();
    }, "event-link");
    if (id.event) return reference(id.event);
    const link = button(eventName(id), () => select(id), "event-link");
    link.title = eventName(id);
    return link;
  }

  function path(ids, ordered = true) {
    const row = element("div", null, "path");
    for (const [i, id] of (ids || []).slice(0, 64).entries()) {
      if (ordered && i) row.append(" → ");
      row.append(reference(id));
    }
    if (ids?.length > 64) row.append(" … " + (ids.length - 64) + " more in export");
    return row;
  }

  function resourceLookup(node) {
    const resources = (node.resources || []).filter(r => !r.partial && r.opaque_id && r.scope && r.generation !== "0");
    const panel = element("div", null, "boundary");
    if (readOnly || !resources.length || node.begin?.normalized_ns == null) return panel;
    const picker = element("select"), output = element("div"), jobs = element("input");
    jobs.setAttribute("aria-label", "Additional authorized jobs");
    jobs.placeholder = "Additional job IDs, comma separated";
    jobs.maxLength = 2048;
    picker.setAttribute("aria-label", "Stable resource");
    picker.replaceChildren(...resources.map((r, i) => new Option(identity(r), i)));
    output.setAttribute("role", "status");
    const time = BigInt(node.begin.normalized_ns);
    const windowStart = time > 1000000000n ? time - 1000000000n : 1n;
    const now = BigInt(Date.now()) * 1000000n;
    const windowEnd = time + 60000000000n < now ? time + 60000000000n : now;
    const job = state.report.job_id;
    let id, cutoff;
    const find = button("Find downstream targets", () => { id = cutoff = null; read(); });
    function read(cursor) {
      find.disabled = picker.disabled = jobs.disabled = true;
      task("downstream", async signal => {
        output.textContent = "Looking up downstream targets…";
        if (!id) {
          const job_ids = [...new Set([job, ...jobs.value.split(",").map(s => s.trim()).filter(Boolean)])];
          if (job_ids.length > 8) throw new Error("Select up to eight jobs including the current job.");
          const result = await request(signal, "/api/v1/impacts", {}, {
            job_ids, resource: resources[picker.selectedIndex], direction: "downstream",
            include_exposures: true, max_targets: 20, begin_ns: String(windowStart), end_ns: String(windowEnd)
          });
          if (!/^[0-9a-f]{64}$/.test(result.impact_id)) throw new Error("Invalid impact ID.");
          id = result.impact_id;
        }
        const page = await request(signal, "/api/v1/impacts/" + id, cursor ? { cursor } : {});
        if (page.impact_id !== id || (cutoff && cutoff !== page.input_cutoff_ns))
          throw new Error("Impact snapshot changed. Start a new lookup.");
        cutoff = page.input_cutoff_ns;
        output.replaceChildren(facts([["Status", page.status], ["Cutoff", ns(cutoff)]]));
        const index = page.index_status;
        if (index) {
          const watermark = index.processed_until_ns;
          const entries = [["Index watermark", watermark && watermark !== "0" ? ns(watermark) : unknown],
            ["Index coverage", index.used_fallback ? "Fallback scan" : "Indexed"]];
          if (index.missing_shards?.length) entries.push(["Missing shards", index.missing_shards.join(", ")]);
          if (index.boundaries?.length) entries.push(["Index limits", index.boundaries.join(", ")]);
          output.append(facts(entries));
          if (index.physical_shards?.length) output.append(limited(index.physical_shards, shard => facts([
            ["Physical shard", shard.id],
            ["Response", shard.responded ? "Received" : "No response"],
            ["Shard watermark", shard.processed_until_ns && shard.processed_until_ns !== "0" ? ns(shard.processed_until_ns) : unknown],
            ["Missing salts", shard.missing_salts?.join(", ") || "None reported"]
          ]), "", 8));
        }
        if (page.topology_refs?.length) output.append(facts([["Topology", page.topology_refs.join(", ")]]));
        if (["ACCEPTED", "RUNNING", "RETRYING"].includes(page.status)) {
          output.append(button("Check progress", () => read()));
          return;
        }
        output.append(limited(page.targets, row => {
          const item = element("div", null, "boundary");
          item.append(element("strong", row.strongest_claim + " · " + row.job_id),
            element("p", eventName(row.target)), element("p", impactPath(row.witness_refs), "mono"));
          if (row.delay_ns) item.append(facts([["Attributable delay", bounds(row.delay_ns)]]));
          if (row.benefit_ns && row.validation_ref) item.append(facts([
            ["Validated benefit", bounds(row.benefit_ns)], ["Validation", row.validation_ref]]));
          if (row.paths?.length) item.append(limited(row.paths, impactBranch, "", 4));
          if (row.contradicting_refs?.length)
            item.append(facts([["Contradicting events", row.contradicting_refs.map(eventName).join(", ")]]));
          if (row.redundancy) item.append(facts([["Redundancy", row.redundancy]]));
          if (row.next_steps?.length) item.append(facts([["Next steps", row.next_steps.join(", ")]]));
          if (row.missing_evidence?.length) item.append(element("p", row.missing_evidence.join(", "), "meta"));
          return item;
        }, "No verified targets in this window.", 5));
        if (page.boundaries?.length) output.append(element("p", page.boundaries.join(", "), "warning"));
        if (page.next_cursor) output.append(button("Next targets", () => read(page.next_cursor)));
      }, output).finally(() => { find.disabled = picker.disabled = jobs.disabled = false; });
    }
    jobs.oninput = picker.onchange = () => { id = cutoff = null; output.replaceChildren(); };
    panel.append(element("h3", "Resource exposure"), picker, jobs,
      element("p", "Current job and selected jobs, from 1 s before this event to 60 s after it or now. L0 marks exposure. L1 requires a dependency.", "meta"),
      find, output);
    return panel;
  }

  function inspectNode(node) {
    const box = diag("inspector");
    box.replaceChildren(element("h2", "Event detail"), element("strong", eventName(state.selected), "mono"));
    if (!node) {
      box.append(element("p", "Event details unavailable on this graph page.", "meta"));
      return;
    }
    const raw = time => time ? [ns(time.raw_ns), time.domain, "epoch " + (time.calibration_epoch ?? unknown)].join(" · ") : unknown;
    box.append(element("p", operation(node), "badge"),
      facts([["Host", node.host], ["Provider", node.provider], ["Kind", node.kind],
        ["CPU", node.cpu], ["Rank", node.rank ?? state.ranks.get(eventName(node.event))],
        ["Begin", stamp(node.begin)], ["End", stamp(node.end)], ["Slack", ns(node.slack_ns)],
        ["Raw begin", raw(node.begin)], ["Raw end", raw(node.end)],
        ["Actor", identity(node.actor)], ["Critical", state.critical.has(eventName(node.event)) ? "Yes" : "Not marked"]]));
    const controls = element("div", null, "toolbar");
    controls.append(button("Trace links", () => {
      diag("near").checked = true;
      diag("grade").value = "";
      renderGraph();
      show("graph");
    }));
    if (!readOnly) controls.append(button("Model change", () => show("scenario")));
    const details = element("details");
    details.append(element("summary", "Clock stamps & resources"), element("pre", JSON.stringify(node, null, 2)));
    box.append(controls, details, resourceLookup(node));
    const back = { diagnosis: state.id, revision: state.report.graph_revision,
      source: node.event.source_instance, sequence: node.event.sequence };
    const permitted = state.report.trace_access === true;
    if (node.trace_id) {
      box.append(facts([["Trace", node.trace_id], ["Span", node.span_id]]));
      if (permitted) traceLinks(controls, node, back);
      else controls.append(button("Find in job", () => {
        diag("job").value = state.report.job_id;
        diag("trace").value = node.trace_id;
        diag("find").click();
        diag("target").focus();
      }));
    }
    if (node.provider === "etrace.offcpu" && node.evidence_ref) {
      const output = element("div");
      const ref = node.evidence_ref, revision = state.report.graph_revision;
      profileLink(controls, state.base + "/evidence", { revision, ref });
      controls.append(button("Original wait", () => task("detail", async signal => {
        const data = pinned(await request(signal, state.base + "/evidence", { revision, ref }), revision);
        if (data.evidence_ref !== ref) throw new Error("Evidence reference mismatch.");
        if (data.status === "AVAILABLE" && data.event) {
          if (!node.trace_id && permitted) traceLinks(output, data.event, back);
          output.append(element("h3", "Original wait"), element("pre", JSON.stringify(data.event, null, 2)));
          return;
        }
        const reason = { EXPIRED: "Original wait expired under the storage retention policy.",
          CONFLICT: "Conflicting original records. The wait stack cannot be verified.",
          MISSING: "Original wait unavailable. Check delivery, replica lag and retention." };
        output.append(element("p", reason[data.status] || "Unverified original wait.", "warning"));
      }, output)));
      box.append(output);
    } else if (node.provider === "etrace.offcpu") {
      box.append(element("p", "No original wait reference was recorded.", "meta"));
    }
  }

  function gateEvidence(id) {
    const gate = state.gates.get(id), item = element("div");
    item.append(element("strong", "Gate " + id, "mono"));
    if (!gate) {
      item.append(element("p", "Gate details unavailable.", "warning"));
      return item;
    }
    item.append(facts([["Predicate", gate.predicate], ["State", gate.complete ? "Complete" : "Partial"],
      ["Reason", gate.reason || "—"], ["Latest ranks", gate.latest_ranks?.join(", ") || unknown],
      ["Missing ranks", gate.missing_ranks?.join(", ") || "—"], ["Failed ranks", gate.failed_ranks?.join(", ") || "—"],
      ["Latest ready", ns(gate.maximum_ready_ns)], ["Upper ready", ns(gate.upper_ready_ns)]]));
    if (gate.membership_refs?.length) item.append(element("h3", "Membership evidence"), limited(gate.membership_refs, reference));
    if (/^[0-9a-f]{64}$/.test(id)) item.append(memberLookup(id));
    return item;
  }

  function inspectEdge(edge) {
    stop("downstream");
    stop("detail");
    const box = diag("inspector");
    box.replaceChildren(element("h2", "Edge detail"), gradeBadge(edge.grade),
      path([edge.prerequisite, edge.dependent]),
      facts([["Relation", edge.relation], ["Rule", edge.rule || unknown], ["Reason", edge.reason || unknown],
        ["Separation", bounds(edge.separation)]]),
      element("h3", "Evidence references"), limited(edge.evidence_refs, reference, "Use the endpoints for event evidence."));
    for (const ref of [edge.prerequisite, edge.dependent]) {
      if (ref?.aggregate_id) box.append(gateEvidence(ref.aggregate_id));
    }
    const explanation = overlapEvidence.get(edge.reason);
    if (edge.grade === "OBSERVED" && explanation) {
      const node = id => state.nodes.find(n => eventName(n.event) === eventName(id));
      const interval = n => n ? [stamp(n.begin), n.end && stamp(n.end)].filter(Boolean).join(" – ") : unknown;
      const observation = node(edge.prerequisite), dependent = node(edge.dependent);
      const host = dependent?.host || observation?.host;
      box.append(element("h3", "Observed overlap"), element("p", explanation),
        element("p", "Overlap adds no serial work to the critical path.", "meta"),
        facts([["Observation", interval(observation)], ["Context", interval(dependent)]]));
      const gaps = state.report.unknown_reasons || [];
      const plans = state.report.probe_plans?.length ? state.report.probe_plans : [state.report.suggested_probe_plan];
      const relevant = plans.filter(p => host && p?.host === host && p.covered_gaps?.some(g => gaps.includes(g)));
      if (relevant.length) box.append(element("h3", "Suggested collection on " + host),
        limited(relevant, p => facts([["Sources", p.sources?.join(", ")], ["Covered gaps", p.covered_gaps.join(", ")]])));
    }
    box.focus({ preventScroll: box.getBoundingClientRect().top >= 0 && box.getBoundingClientRect().top < innerHeight });
  }

  function select(id, focus = true) {
    stop("downstream");
    stop("detail");
    state.selected = id;
    const key = eventName(id);
    const node = state.nodes.find(n => eventName(n.event) === key);
    inspectNode(node);
    if (focus && !node) {
      const index = state.report.evidence_refs?.findIndex(r => eventName(r) === key);
      task("detail", async signal => {
        const hint = index >= 0 ? (await readPart(signal, state, "nodes", index, 1)).data[0] : null;
        const match = eventName(hint?.event) === key ? hint :
          (await readGraph(signal, state, "nodes")).find(n => eventName(n.event) === key);
        signal.throwIfAborted();
        if (match) inspectNode(match);
      });
    }
    const events = new Map(state.nodes.map(n => [eventName(n.event), n.event]));
    if (id) events.set(key, id);
    state.events = events;
    diag("event").replaceChildren(...[...events.keys()].map(label => new Option(label, label)));
    if (id) diag("event").value = key;
    timeline(state, select);
    if (diag("near").checked) renderGraph();
    if (focus && matchMedia("(max-width: 860px)").matches) diag("inspector").focus();
  }

  function renderOverview() {
    const report = state.report;
    const entries = measures.map(([title, key]) => [title, ns(report[key])]);
    if (report.peer_gpu_impact_upper_ns != null)
      entries.push(["Exposed peer wait · upper bound", ns(report.peer_gpu_impact_upper_ns)]);
    if (report.peer_partition_impact_ns != null || report.peer_partition_impact_upper_ns != null)
      entries.push(["MIG partition wait", bounds({
        lower_ns: report.peer_partition_impact_ns, upper_ns: report.peer_partition_impact_upper_ns
      })]);
    entries.unshift(["Critical path", bounds(report.critical_path?.duration)]);
    entries.push(["Amplification", report.amplification == null ? unknown : report.amplification + "×"]);
    diag("impact").replaceChildren(facts(entries, "metrics"));
    if (report.legacy_candidate != null)
      diag("impact").append(element("p", "Legacy candidate · " + ns(report.legacy_candidate) + " · excluded from comparisons", "warning"));
    if (report.claims?.length) diag("impact").append(limited(report.claims, claim => {
      const item = element("div", null, "boundary");
      const label = claim.state === "UNKNOWN" ? "Unknown" : claim.level || claim.state || unknown;
      item.append(reference(claim.target), " · " + label + " · " + claim.kind + " · " + bounds(claim.bounds));
      if (claim.kind === "host_wait_ns")
        item.append(" · Host observation only. Device blocking and overlap require separate evidence.");
      if (claim.reason_codes?.length) item.append(" · " + claim.reason_codes.join(", "));
      return item;
    }, "", 10));
    const ranked = report.ranked_causes?.length ? report.ranked_causes :
      (report.root_candidates || []).map(event => ({ event, reason: "Unranked candidate" }));
    diag("roots").replaceChildren(limited(ranked, (cause, i) => {
      const row = element("div", null, "root-cause");
      row.append(element("strong", "#" + (i + 1)), reference(cause.event), gradeBadge(cause.grade),
        element("strong", ns(cause.attributable_ns), "amount"), element("span", cause.reason));
      if (cause.path_refs?.length || cause.path?.length) row.append(path(cause.path_refs?.length ? cause.path_refs : cause.path));
      return row;
    }, "No root cause reported."));
    const gaps = diag("unknowns");
    gaps.replaceChildren(limited(report.unknown_reasons, reason => element("span", reason, "badge candidate")));
    if (report.evidence_health?.action) gaps.prepend(element("p", report.evidence_health.action));
    if (report.evidence_gaps?.length) gaps.append(limited(report.evidence_gaps, gap => facts([
      ["Evidence gap", gap.code], ["Recovery", gap.recoverability],
      ["Providers", gap.required_providers?.join(", ") || unknown]
    ])));
    if (report.probe_recommendations?.length) gaps.append(limited(report.probe_recommendations, entry => {
      const row = element("div", null, "boundary");
      const entries = [["Action", entry.action], ["Evidence gap", entry.gap], ["Reason", entry.reason],
        ["Host", entry.host], ["Source", entry.source], ["Version", entry.version], ["Permission", entry.permission],
        ["Prerequisites", entry.prerequisites?.join(", ")], ["Conflicts", entry.conflicts?.join(", ")]];
      row.append(facts(entries.filter(([, value]) => value)));
      if (entry.capability_evidence) row.append("Capability evidence · ", reference(entry.capability_evidence));
      return row;
    }, "", 8));
    if (report.boundaries?.length) gaps.append(limited(report.boundaries, item => {
      const row = element("div", null, "boundary");
      row.append(reference(item.event), " · " + item.reason);
      return row;
    }));
    const coverage = report.coverage || {};
    diag("coverage").replaceChildren(facts([["Accepted", coverage.accepted_events], ["Duplicates", coverage.duplicate_events],
      ["Conflicts", coverage.conflicting_ids], ["Rejected", coverage.rejected_events], ["Sources with gaps", coverage.sources_with_gaps],
      ["Reference model", report.reference_model || unknown]]));
    const read = report.stage_read;
    if (read) {
      const box = diag("coverage");
      box.append(element("h3", "Replay input · " + (read.slices?.length || 0) + " slices"));
      if (read.fallback_reason) box.append(element("p", "Fallback · " + read.fallback_reason, "warning"));
      if (read.slices?.length) box.append(limited(read.slices, (slice, i) => facts([
        ["Slice", i + 1], ["Begin", ns(slice.begin_ns)], ["End", ns(slice.end_ns)],
        ["Events", slice.events], ["Bytes", slice.bytes], ["Digest", slice.digest]
      ]), "", 8));
    }
    if (report.coverage_assessments?.length)
      diag("coverage").append(limited(report.coverage_assessments, item => {
        const row = element("div", null, "boundary");
        row.append(reference(item.target), " · " + item.state, element("p", identity(item.scope), "mono"));
        if (item.reason_codes?.length) row.append(element("p", item.reason_codes.join(", "), "warning"));
        if (item.intervals?.length) row.append(coverageTimeline(item));
        if (item.evidence_refs?.length) row.append(path(item.evidence_refs, false));
        return row;
      }, "", 8));
    const critical = report.critical_path;
    const paths = diag("paths");
    paths.replaceChildren(element("strong", bounds(critical?.duration)));
    if (critical?.branches?.length) paths.append(limited(critical.branches, branch =>
      path(branch.node_refs?.length ? branch.node_refs : branch.nodes), "", 8));
    else if (critical?.critical_node_refs?.length) paths.append(element("p", "Critical nodes · order unavailable", "meta"),
      path(critical.critical_node_refs, false));
    else if (critical?.critical_nodes?.length) paths.append(element("p", "Critical nodes · order unavailable", "meta"),
      path(critical.critical_nodes, false));
    else paths.append(element("p", "No critical path published.", "meta"));
    if (critical?.branches_truncated) paths.append(element("p", "Branch list truncated.", "warning"));
    diag("cycles").replaceChildren(limited(report.wait_cycles, cycle => {
      const row = element("div");
      row.append(element("strong", cycle.reason), path(cycle.evidence_refs, false));
      return row;
    }));
  }

  function topology(nodes, links, anchor) {
    const frame = element("div", null, "dependency-map");
    const columns = new Map();
    for (const node of nodes.values()) {
      if (!columns.has(node.layer)) columns.set(node.layer, []);
      columns.get(node.layer).push(node);
    }
    const height = Math.max(1, ...[...columns.values()].map(c => c.length)) * 68 + 48;
    const width = Math.max(1, columns.size) * 392;
    const svg = (tag, attrs) => {
      const n = document.createElementNS("http://www.w3.org/2000/svg", tag);
      for (const [key, val] of Object.entries(attrs)) n.setAttribute(key, val);
      return n;
    };
    const graph = svg("svg", {width, height, role: "group", "aria-label": "Execution dependencies"});
    frame.append(graph);
    const layers = [...columns.keys()].sort((a, b) => a - b);
    layers.forEach((level, layer) => columns.get(level).forEach((n, i, group) => {
      n.x = layer * 392 + 16;
      n.y = (height - (group.length - 1) * 68) / 2 + i * 68;
    }));
    function interactive(label, activate) {
      const g = svg("g", {tabindex: 0, role: "button", "aria-label": label});
      const title = svg("title", {});
      title.textContent = label;
      g.append(title);
      g.onclick = activate;
      g.onkeydown = event => {
        if (event.key === "Enter" || event.key === " ") {
          event.preventDefault();
          activate();
        }
      };
      graph.append(g);
      return g;
    }
    for (const {a, b, edge} of links) {
      const x = a.x + 184, y = a.y, end = b.x - 6;
      const g = interactive([a.id, edge.relation, edge.grade, b.id].join(" · "), () => inspectEdge(edge));
      const forward = end > x;
      const d = forward ? ("M " + x + " " + y + " C " + (x+90) + " " + y + " " +
        (end-90) + " " + b.y + " " + end + " " + b.y) :
        ("M " + x + " " + y + " v -28 H " + end + " V " + b.y);
      const stroke = edge.grade === "SEMANTIC" ? "#006353" : edge.grade === "CONFLICT" ? "#a32443" : "#80560c";
      g.append(svg("path", {d, fill:"none", stroke, "stroke-width":2,
        "stroke-dasharray":edge.grade === "SEMANTIC" ? "none" : edge.grade === "OBSERVED" ? "3 5" : "9 5"}));
      g.append(svg("path", {d:"M " + end + " " + b.y + " l -7 -4 v 8 Z", fill:stroke}));
      const text = svg("text", {x:(x+end)/2, y:(y+b.y)/2 - (forward ? 5 : 28), fill:stroke, "text-anchor":"middle"});
      text.textContent = edge.grade;
      g.append(text);
    }
    for (const n of nodes.values()) {
      const g = interactive(n.id, () => reference(n.ref).click());
      if (n === anchor) g.classList.add("map-anchor");
      const gate = n.ref.aggregate_id;
      g.append(svg("rect", {x:n.x, y:n.y-20, width:184, height:40, rx:gate ? 18 : 4,
        fill:gate ? "#d6efe7" : "#f7fafc", stroke:gate ? "#006353" : "#54748f"}));
      const name = svg("text", {x:n.x+92, y:n.y+4, "text-anchor":"middle"});
      name.textContent = n.id.length > 24 ? n.id.slice(0,12) + "…" + n.id.slice(-10) : n.id;
      g.append(name);
    }
    return frame;
  }

  function exploreDependencies(panel, edges, target) {
    const roots = dependencyIndex(edges, target);
    if (!roots.length) return panel.append(element("p", "No matching dependencies.", "meta"));
    const history = [];
    function show(view) {
      const {component, anchor, offset} = view;
      function go(node, start = 0, group = component) {
        history.push(view);
        if (history.length > 64) history.shift();
        show({component: group, anchor: node, offset: start});
      }
      const {nodes, links} = neighborhood(anchor, offset);
      const bar = element("div", null, "toolbar");
      if (history.length) bar.append(button("Back in graph", () => show(history.pop())));
      if (roots.length > 1) {
        if (component) bar.append(button("Previous component", () => go(roots[component - 1], 0, component - 1)));
        bar.append("Component " + (component + 1) + " / " + roots.length);
        if (component + 1 < roots.length)
          bar.append(button("Next component", () => go(roots[component + 1], 0, component + 1)));
      }
      if (anchor.links.length > mapLimit) {
        if (offset) bar.append(button("Previous connections", () => go(anchor, offset - mapLimit)));
        bar.append("Connections " + (offset + 1) + "–" + Math.min(offset + mapLimit, anchor.links.length) + " / " + anchor.links.length);
        if (offset + mapLimit < anchor.links.length)
          bar.append(button("Next connections", () => go(anchor, offset + mapLimit)));
      }
      const frame = topology(nodes, links, anchor);
      panel.replaceChildren(bar, element("p", "Centered on " + anchor.id + " · " + links.size + " visible edges", "meta"), frame);
      const boundary = [...nodes].filter(n => n !== anchor && n.links.some(link => !links.has(link)));
      if (boundary.length) panel.append(limited(boundary, node =>
        button("Continue via " + node.id, () => go(node), "map-continue"), "", 8));
      frame.scrollLeft = anchor.x + 92 - frame.clientWidth / 2;
      frame.scrollTop = anchor.y - frame.clientHeight / 2;
    }
    show({component: 0, anchor: roots[0], offset: 0});
  }

  diag("map-open").onclick = () => task("map", async signal => {
    const current = state;
    const edges = await readGraph(signal, current, "edges");
    if (current.gates.size) edges.push(...await readGraph(signal, current, "aggregate_edges"));
    signal.throwIfAborted();
    const box = diag("map");
    const filtered = edges.filter(e => !value("grade") || e.grade === value("grade"));
    const panel = element("div");
    box.append(element("p", "Revision " + current.report.graph_revision + " · " + filtered.length +
      " edges · Solid SEMANTIC, dotted OBSERVED, dashed other grades", "meta"), panel);
    exploreDependencies(panel, filtered, current.report.target);
  }, "map");

  function edgeRow(edge) {
    const row = element("div", null, "dependency");
    const link = button(edge.relation || unknown, () => inspectEdge(edge), "relation");
    link.append(gradeBadge(edge.grade));
    row.append(reference(edge.prerequisite), link, reference(edge.dependent));
    return row;
  }

  function renderGraph() {
    const selected = eventName(state.selected);
    const edges = [...state.edges, ...state.aggregate_edges].filter(edge => !value("grade") || edge.grade === value("grade"));
    if (!diag("near").checked) {
      diag("graph").replaceChildren(limited(edges, edgeRow, "No matching edges on this graph page."));
      return;
    }
    function neighbors(title, from, to) {
      const group = element("div", null, "neighbors");
      group.setAttribute("role", "group");
      group.setAttribute("aria-label", title);
      const links = edges.filter(edge => refName(edge[from]) === selected);
      group.append(element("strong", title + " · " + links.length), limited(links, edge => {
        const item = element("div", null, "neighbor");
        const link = button(edge.relation || unknown, () => inspectEdge(edge), "relation");
        link.append(gradeBadge(edge.grade));
        item.append(reference(edge[to]), link);
        return item;
      }, "None on this page.", 12));
      return group;
    }
    const focus = element("div", null, "focus-node");
    focus.append(element("span", "Selected event"), reference(state.selected));
    if (state.report.target && selected !== eventName(state.report.target)) {
      focus.append(button("Return to target", () => select(state.report.target)));
    }
    const graph = element("div", null, "neighborhood");
    graph.append(neighbors("Prerequisites", "dependent", "prerequisite"), focus,
      neighbors("Dependents", "prerequisite", "dependent"));
    diag("graph").replaceChildren(graph);
  }

  function memberLookup(id) {
    const box = element("div"), output = element("div", null, "scroll");
    const revision = state.report.graph_revision, base = state.base;
    const limit = 100;
    function load(offset) {
      task("members-" + id, async signal => {
        const data = pinned(await request(signal, base + "/aggregates/" + id, { revision, offset, limit }), revision);
        const members = data.members || [], next = offset + members.length;
        if (data.aggregate_id !== id || !Number.isSafeInteger(data.member_count) || next > data.member_count ||
            members.length > limit || (next < data.member_count ? data.next_offset !== next || !members.length
              : data.next_offset != null)) throw new Error("Invalid membership page.");
        output.append(element("p", data.member_count + " recorded members", "meta"),
          table(["Rank", "Earliest ready", "Latest ready", "Evidence"], members.map(member =>
            [member.rank ?? 0, ns(member.earliest_ns), ns(member.latest_ns), reference(member.evidence)])));
        if (offset) output.append(button("Previous members", () => load(Math.max(0, offset - limit))));
        if (next < data.member_count) output.append(button("Next members", () => load(next)));
      }, output);
    }
    box.append(button("View members", () => load(0)), output);
    return box;
  }

  function matrix() {
    const box = diag("collectives"), group = state.collectives[diag("group-id").selectedIndex];
    box.replaceChildren();
    if (!group) {
      box.textContent = "No collective phases reported.";
      return;
    }
    const phases = ["HOST_ARRIVAL", "ENQUEUED", "DEVICE_READY", "TRANSFER", "DEVICE_COMPLETE"];
    const missing = new Set(group.missing_ranks), rows = new Map();
    for (const rank of missing) rows.set(rank, new Map());
    for (const item of group.phases || []) {
      if (!rows.has(item.rank)) rows.set(item.rank, new Map());
      const cells = rows.get(item.rank);
      if (!cells.has(item.phase)) cells.set(item.phase, []);
      cells.get(item.phase).push(item.evidence);
    }
    if (group.incomplete) box.append(element("p", "Incomplete membership or phase coverage.", "warning"));
    if (group.descriptor_conflict) box.append(element("p", "Operation descriptor conflict.", "warning"));
    box.append(facts([["Host arrival skew", bounds(group.host_arrival_skew)], ["Device ready skew", bounds(group.device_ready_skew)],
      ["Transfer skew", bounds(group.transfer_skew)], ["Completion skew", bounds(group.device_complete_skew)]]));
    const ordered = [...rows.keys()].sort((a, b) => a - b);
    function render(offset) {
      const grid = element("div", null, "scroll");
      const data = ordered.slice(offset, offset + 100).map(rank =>
        [missing.has(rank) ? rank + " · Missing" : rank, ...phases.map(phase => {
          const refs = rows.get(rank).get(phase);
          return refs ? path(refs, false) : "—";
        })]);
      grid.append(table(["Rank", ...phases.map(p => p.replaceAll("_", " "))], data));
      if (offset > 0) grid.append(button("Previous ranks", () => grid.replaceWith(render(offset - 100))));
      if (offset + 100 < ordered.length) grid.append(button("Next ranks", () => grid.replaceWith(render(offset + 100))));
      return grid;
    }
    const ids = new Set(group.aggregate_ids || []);
    const gates = (state.report.aggregate_nodes || []).filter(node => ids.has(node.aggregate_id));
    if (gates.length) box.append(limited(gates, gate => gateEvidence(gate.aggregate_id)));
    box.append(render(0), element("h3", "Propagation"), limited(group.propagation, edgeRow, "No propagation evidence."));
  }

  function renderPlans() {
    const report = state.report;
    const plans = report.probe_plans?.length ? report.probe_plans : [report.suggested_probe_plan].filter(Boolean);
    diag("outcomes").replaceChildren();
    diag("receipts").hidden = !plans.length;
    diag("receipts").onclick = () => task("receipts", async signal => {
      const revision = report.graph_revision;
      const data = pinned(await request(signal, state.base + "/plans", { revision }), revision);
      const box = diag("outcomes");
      box.append(limited(data.outcomes, entry => facts([["Host", entry.host], ["State", entry.state],
        ["Reason", entry.reason], ["Probes", entry.active_probes?.join(", ") || "—"],
        ["Observed", ns(entry.observed_ns)], ["Duration", ns(entry.duration_ns)], ["Fence", entry.fence],
        ["Policy epoch", entry.policy_epoch], ["Revocation epoch", entry.revocation_epoch],
        ["Gaps closed", entry.closed_gaps], ["Estimated cost", probeCost(entry.estimated_cost)],
        ["Incremental cost", probeCost(entry.incremental_cost)],
        ["Events", entry.event_count], ["Exported bytes", entry.exported_bytes], ["Losses", entry.losses], ["Plan ID", entry.plan_id]]),
        "No confirmed outcomes for this revision.", 5));
      if (data.outcomes_truncated) box.append(element("p", "Outcome list truncated.", "warning"));
    }, "outcomes");
    diag("plans").replaceChildren(limited(plans, plan => {
      const row = element("div");
      row.append(facts([["Host", plan.host], ["Host role", plan.host_role], ["Provider", plan.provider], ["Sources", plan.sources?.join(", ")],
        ["Covered gaps", plan.covered_gaps?.join(", ")], ["Events / s", plan.estimated_events_per_second],
        ["TTL", plan.ttl_seconds + " s"], ["Planner", plan.planner_version || "v1"],
        ["Cost profile", plan.cost_version || "Heuristic"], ["Gaps closed", report.closed_gaps],
        ["Rounds without progress", report.unproductive_rounds], ["Decision", plan.decision_reasons?.join(", ") || unknown]]));
      if (plan.capability_evidence) row.append(reference(plan.capability_evidence));
      return row;
    }, "No additional probes suggested."));
    diag("node").value = plans[0]?.host || state.nodes[0]?.host || "";
  }

  async function showFollowups(signal) {
    const result = await request(signal, state.base + "/followups", { revision: state.report.graph_revision });
    function link(id) {
      return button(id, () => {
        diag("id").value = id;
        diag("revision").value = "";
        refresh();
      }, "event-link");
    }
    diag("followups").append(element("span", "Round " + result.round + " · ", "meta"));
    if (result.parent_id) diag("followups").append("Parent ", link(result.parent_id));
    if (state.report.parent_id && state.report.parent_revision && state.report.parent_revision !== "0") {
      diag("followups").append(button("Compare with parent", () => {
        diag("baseline").value = state.report.parent_id;
        diag("baseline-rev").value = state.report.parent_revision;
        show("compare");
        diag("compare").click();
      }));
    }
    diag("followups").append(limited(result.children, item => link(item.id), "No child diagnoses."));
  }

  function resetPrediction() {
    stop("simulation");
    delete state.simulation;
    diag("prediction").replaceChildren();
    diag("scenario").replaceChildren();
    const changes = [...state.changes.values()];
    const box = diag("interventions");
    box.replaceChildren();
    if (changes.length) box.append(table(["Event", "Reduction or capacity", "Sensitivity", ""], changes.map(change => {
      const key = eventName(change.event);
      const remove = button("Remove", () => {
        state.changes.delete(key);
        resetPrediction();
      });
      const range = change.minimum_reduction_ns != null || change.maximum_reduction_ns != null
        ? ns(change.minimum_reduction_ns ?? change.reduction_ns) + " – " + ns(change.maximum_reduction_ns ?? change.reduction_ns) : "—";
      return [key, change.capacity ? "Capacity " + change.capacity : ns(change.reduction_ns), range, remove];
    })));
    controls();
  }

  async function page(signal, pages) {
    const offsets = pages.at(-1);
    const [nodes, edges, gates] = await Promise.all([
      readPart(signal, state, "nodes", offsets.nodes), readPart(signal, state, "edges", offsets.edges),
      readPart(signal, state, "aggregate_edges", offsets.aggregate_edges)
    ]);
    signal.throwIfAborted();
    Object.assign(state, { pages, nodes: nodes.data, edges: edges.data, aggregate_edges: gates.data,
      next: { nodes: nodes.next, edges: edges.next, aggregate_edges: gates.next },
      time: { start: -(1n << 63n), width: 0n } });
    diag("page").textContent = "Graph page " + pages.length + " · " + nodes.data.length + " events · " + edges.data.length + " edges";
    if (gates.data.length) diag("page").append(" · " + gates.data.length + " aggregate edges");
    const hosts = new Set(state.nodes.map(n => n.host).filter(Boolean));
    diag("hosts").replaceChildren(...[...hosts].map(host => new Option(host, host)));
    select(state.selected || state.report.target || state.nodes[0]?.event, false);
    renderGraph();
  }

  function load(attempt = 0) {
    leave();
    const id = value("id"), revision = value("revision");
    if (!id) {
      diag("summary").textContent = "Find a recent event or load a diagnosis.";
      return Promise.resolve();
    }
    diag("summary").textContent = "Loading…";
    return task("report", async signal => {
      let report;
      try { report = await summary(signal, id, revision); }
      catch (error) {
        if (!signal.aborted) diag("summary").textContent = "Load failed";
        throw error;
      }
      signal.throwIfAborted();
      readOnly = report.read_only === true;
      const rev = report.graph_revision;
      diag("simulation-history").replaceChildren();
      diag("scenario-key").value = "";
      diag("summary").textContent = [report.status, report.snapshot_state, report.job_id, rev === "0" ? "" : "Revision " + rev,
        report.clock_quality && "Clock " + report.clock_quality, report.truncated && "Truncated",
        report.evidence_health?.summary].filter(Boolean).join(" · ");
      state = { id, base: reportURL(id), report, pages: [], changes: new Map(), ranks: new Map(),
        gates: new Map((report.aggregate_nodes || []).map(gate => [gate.aggregate_id, gate])),
        critical: new Set((report.critical_path?.critical_nodes || []).map(eventName)) };
      controls();
      if (!revision && ["QUEUED", "RUNNING", "RETRYING"].includes(report.status)) {
        if (attempt < 20) timer = setTimeout(() => load(attempt + 1), 1000);
        else diag("summary").append(" · Auto-refresh paused. Load to check again.");
      }
      if (rev === "0" || ["CANCELLED", "FAILED", "QUEUED", "RUNNING", "RETRYING"].includes(report.status)) {
        const reason = report.unknown_reasons?.join(", ");
        for (const part of [reason, report.evidence_health?.action]) if (part) diag("summary").append(" · " + part);
        return;
      }
      const data = pinned(await request(signal, state.base + "/collectives", { revision: rev }), rev);
      state.collectives = data.collectives || [];
      for (const group of state.collectives) {
        for (const phase of group.phases || []) state.ranks.set(eventName(phase.evidence), phase.rank);
      }
      diag("group-id").replaceChildren(...state.collectives.map((group, i) =>
        new Option([group.group_uuid, group.sequence_namespace, "Epoch " + group.membership_epoch, "#" + group.sequence].join(" · "), i)));
      diag("grade").value = "";
      diag("near").checked = false;
      for (const name of ["baseline", "baseline-rev", "reduction", "min", "max", "capacity"]) diag(name).value = "";
      await page(signal, [{ nodes: 0, edges: 0, aggregate_edges: state.gates.size ? 0 : null }]);
      signal.throwIfAborted();
      const route = new URLSearchParams(location.hash.slice(1));
      if (route.get("diagnosis") === id && route.get("revision") === rev) {
        const ref = route.get("ref");
        if (/^[a-f0-9]{64}$/.test(ref)) {
          const matches = n => n.evidence_ref === ref;
          const node = state.nodes.find(matches) || (await readGraph(signal, state, "nodes")).find(matches);
          signal.throwIfAborted();
          if (!node) throw new Error("Wait reference unavailable in this revision.");
          select(node.event);
        } else if (route.get("source") && /^\d{1,20}$/.test(route.get("sequence"))) {
          select({ source_instance: route.get("source"), sequence: route.get("sequence") });
        }
      }
      renderOverview();
      renderPlans();
      matrix();
      resetPrediction();
      show(view);
      diag("report").hidden = false;
    });
  }

  function resetTargets() {
    stop("find");
    stop("recent");
    diag("history").replaceChildren();
    stop("create");
    found = null;
    diag("target").replaceChildren();
    diag("window").replaceChildren();
    controls();
  }

  diag("recent").onclick = () => task("recent", async signal => {
    const job_id = value("job");
    if (!job_id) throw new Error("Enter a job attempt.");
    const data = await request(signal, diagnoses, { job_id });
    readOnly = data.read_only === true;
    diag("history").replaceChildren(limited(data.items, item =>
      button((item.automatic ? "Automatic" : "Manual") + " · " + item.id, () => {
        diag("id").value = item.id;
        diag("revision").value = "";
        refresh();
      }, "event-link"), "No recent diagnoses.", 5));
  }, "history");

  diag("find").onclick = () => {
    resetTargets();
    task("find", async signal => {
      const job_id = value("job"), trace_id = value("trace");
      if (!job_id) throw new Error("Enter a job attempt.");
      const data = await request(signal, "/api/v1/targets", { job_id, trace_id });
      readOnly = data.read_only === true;
      found = { ...data, job_id };
      diag("target").replaceChildren(...data.targets.map((target, i) => {
        const detail = target.phase ? target.operation + " " + target.phase + " rank " + target.rank :
          target.work || target.relation || target.kind;
        const when = new Date(Number(BigInt(target.time_ns) / 1000000n)).toISOString();
        return new Option([when, target.host, target.provider, detail, eventName(target.event)].join(" · "), i);
      }));
      diag("window").textContent = data.targets.length + " events in the last minute" + (data.truncated ? " · partial" : "");
    }, "window");
  };

  for (const name of ["job", "trace"]) diag(name).oninput = resetTargets;
  diag("target").onchange = () => {
    stop("create");
    if (found) delete found.key;
    controls();
  };
  diag("create").onclick = () => task("create", async signal => {
    if (readOnly || !found) throw new Error("No writable target.");
    const { job_id, begin_ns, end_ns, targets } = found;
    const target = targets[diag("target").selectedIndex]?.event;
    if (!target) throw new Error("Find recent events first.");
    found.key ??= "web-" + Array.from(crypto.getRandomValues(new Uint8Array(16)), b => b.toString(16).padStart(2, "0")).join("");
    const result = await request(signal, diagnoses, {}, { job_id, begin_ns, end_ns, target }, found.key);
    diag("id").value = result.id;
    diag("revision").value = "";
    refresh();
  }, "window");
  diag("cancel").onclick = () => {
    if (readOnly || !state) return;
    clearTimeout(timer);
    task("cancel", async signal => {
      const result = await request(signal, state.base + "/cancel", {}, {});
      leave();
      diag("summary").textContent = result.status;
    });
  };
  for (const name of ["id", "revision"]) {
    diag(name).oninput = () => { leave(); saveState(); };
    diag(name).onkeydown = event => { if (event.key === "Enter") refresh(); };
  }
  diag("views").onclick = event => { if (event.target.dataset.view) show(event.target.dataset.view); };
  diag("next").onclick = () => task("page", signal => page(signal, [...state.pages, state.next]));
  diag("prev").onclick = () => task("page", signal => page(signal, state.pages.slice(0, -1)));
  diag("grade").onchange = diag("near").onchange = () => {
    stop("map");
    diag("map").replaceChildren();
    renderGraph();
  };
  diag("group-id").onchange = matrix;
  diag("group").onchange = () => timeline(state, select);
  for (const control of ["earlier", "later", "fit", "out", "in"]) {
    diag(control).onclick = () => {
      const { start, width } = state.time;
      const step = width / 2n || 1n;
      if (control === "fit") state.time = { start: -(1n << 63n), width: 0n };
      if (control === "in") state.time = { start: start + width / 4n, width: step };
      if (control === "out") state.time = { start: start - step, width: width * 2n };
      if (control === "earlier") state.time.start -= step;
      if (control === "later") state.time.start += step;
      timeline(state, select);
    };
  }
  diag("change").onchange = () => {
    const capacity = value("change") === "capacity";
    for (const name of ["reduction", "min", "max"]) diag(name).parentElement.hidden = capacity;
    diag("capacity").parentElement.hidden = !capacity;
  };
  diag("add").onclick = () => {
    try {
      const key = diag("event").value;
      const change = intervention(state.events.get(key));
      if (state.changes.has(key)) throw new Error("Remove the existing intervention for this event first.");
      if (state.changes.size >= 128) throw new Error("Limit reached (128 interventions).");
      state.changes.set(key, change);
      resetPrediction();
    } catch (error) { diag("scenario").textContent = error.message; }
  };
  diag("scenario-key").oninput = () => {
    stop("simulation-history");
    diag("simulation-history").replaceChildren();
    if (state) delete state.simulationHistory;
  };
  diag("history-read").onclick = () => task("simulation-history", async signal => {
    const key = value("scenario-key");
    if (!/^[0-9a-f]{64}$/.test(key)) throw new Error("Enter a 64-character scenario key.");
    const revision = state.report.graph_revision;
    const data = pinned(await request(signal, state.base + "/simulations/" + key, { revision }), revision);
    if (data.scenario_key !== key || !Array.isArray(data.predictions) || data.predictions.length > 256)
      throw new Error("Invalid simulation history.");
    signal.throwIfAborted();
    state.simulationHistory = data;
    diag("simulation-history").replaceChildren(...data.predictions.map(item =>
      facts([["Validation", item.invalidated ? "Invalidated · " + (item.invalidation_reason || unknown) : "Current"],
        ["Historical benefit", ns(item.benefit_ns)], ["Validation ref", item.validation_ref || unknown]])));
  }, "simulation-history");
  diag("run").onclick = () => task("simulation", async signal => {
    if (readOnly) throw new Error("Read-only access.");
    delete state.simulation;
    diag("scenario").replaceChildren();
    const scenario = { graph_revision: state.report.graph_revision, interventions: [...state.changes.values()] };
    const result = pinned(await request(signal, state.base + "/simulate", {}, scenario), scenario.graph_revision);
    diag("scenario-key").oninput();
    diag("scenario-key").value = result.scenario_key || "";
    state.simulation = { scenario, result };
    prediction(result);
  }, "prediction");
  for (const name of ["baseline", "baseline-rev"]) diag(name).oninput = () => {
    stop("compare");
    delete state.comparison;
    diag("comparison").replaceChildren();
    controls();
  };
  diag("compare").onclick = () => task("compare", async signal => {
    delete state.comparison;
    const id = value("baseline") || state.id;
    const base = await summary(signal, id, value("baseline-rev"));
    signal.throwIfAborted();
    state.comparison = { id, report: base };
    compare(state.report, base);
    const box = diag("comparison");
    if (state.report.job_id !== base.job_id || base.graph_revision === "0") return;
    const same = id === state.id && eventName(state.report.target) === eventName(base.target);
    const parent = state.report.parent_id === id && state.report.parent_revision === base.graph_revision;
    const child = base.parent_id === state.id && base.parent_revision === state.report.graph_revision;
    if (!same && !parent && !child) {
      box.append(element("p", "Stage comparison requires the same target revision history or a pinned parent and follow-up.", "meta"));
      return;
    }
    if (state.report.truncated || base.truncated) {
      box.append(element("p", "Incomplete graph. Changes cannot be determined from a truncated report.", "warning"));
      return;
    }
    const previous = { base: reportURL(id), report: base };
    try {
      if (same) {
        const edges = async snapshot => {
          const rows = await readGraph(signal, snapshot, "edges");
          if (snapshot.report.aggregate_nodes?.length) rows.push(...await readGraph(signal, snapshot, "aggregate_edges"));
          return rows;
        };
        const changes = edgeComparison(await edges(previous), await edges(state));
        signal.throwIfAborted();
        state.comparison.edge_changes = changes;
        box.append(element("h3", "Semantic dependencies"), limited(changes, edgeChange, "No changes in confirmed dependencies."));
      } else {
        box.append(element("p", "Parent and follow-up observe different windows. Each keeps its own evidence.", "meta"));
      }
      const before = await readGraph(signal, previous, "nodes"), after = await readGraph(signal, state, "nodes");
      signal.throwIfAborted();
      box.append(element("h3", "Stage differences"),
        element("p", "Sums of normalized intervals by host, provider, rank and operation. Overlaps count separately. Open intervals have unknown duration. Individual executions match by event ID or a unique stage key.", "meta"),
        stageComparison(before, after));
    } catch (error) {
      signal.throwIfAborted();
      box.append(element("p", "Incomplete comparison. " + error.message, "warning"));
    }
  }, "comparison");
  diag("node").oninput = () => {
    stop("telemetry");
    diag("telemetry").replaceChildren();
    controls();
  };
  diag("check").onclick = () => task("telemetry", async signal => {
    const node = value("node"), job_id = state.report.job_id;
    if (!node || !job_id) throw new Error("A node and job ID are required.");
    const result = await request(signal, "/api/v1/capabilities", { node, job_id });
    if (result.node !== node) throw new Error("Unexpected collection node.");
    readOnly ||= result.read_only === true;
    telemetry(result);
  }, "telemetry");
  for (const type of ["html", "json"]) diag(type).onclick = () => task("download", signal => download(signal, state, type));
  return { load, leave };
}
