export function origin(params) {
  const fields = {};
  for (const key of ["diagnosis", "revision", "source", "sequence", "ref"]) {
    if (params.has(key)) fields[key] = params.get(key);
  }
  return fields;
}

export function waitKey(event) {
  if (!event.node || !event.tid || !event.pid || !/^[1-9]\d{0,18}$/.test(event.start_ns)) return null;
  return { node: event.node, pid: event.pid, tid: event.tid, at_ns: event.start_ns };
}

export function link(box, title, params) {
  const a = document.createElement("a");
  a.href = "#" + new URLSearchParams(params);
  a.textContent = title;
  box.append(a);
}

export function profileLink(box, path, key) {
  const a = document.createElement("a");
  a.href = path + "?" + new URLSearchParams({ ...key, format: "pprof" });
  a.textContent = "Wait profile";
  a.download = "wait.pb.gz";
  box.append(a);
}

export function traceLinks(box, event, back) {
  if (!/^(?!0+$)[a-f0-9]{32}$/.test(event.trace_id)) return;
  const params = { tab: "trace", trace_id: event.trace_id, ...back };
  link(box, "Open trace", params);
  if (/^(?!0+$)[a-f0-9]{16}$/.test(event.span_id))
    link(box, "Open span", { ...params, span_id: event.span_id });
}

export function traceSummary(report, ms) {
  const labels = {
    NOT_CONFIGURED: "Trace backend not configured", NOT_FOUND: "Trace not found",
    PERMISSION_DENIED: "Trace permission denied", TRACE_BACKEND_UNAVAILABLE: "Trace backend unavailable",
    PARTIAL: "Partial trace", AVAILABLE: "Trace available"
  };
  const notes = [labels[report.trace_status]];
  if (report.profile_status === "PROFILE_BACKEND_UNAVAILABLE") notes.push("Profile backend unavailable");
  else if (report.profile_status === "NOT_FOUND") notes.push("No matching profile");
  else if (report.offcpu_total_ns != null) notes.push("off-CPU total " + ms(report.offcpu_total_ns));
  if (report.correlation_status === "UNLINKED") notes.push("No matching span");
  if (report.correlation_status === "PARTIAL") notes.push("Some waits unattributed");
  if (report.details_truncated) notes.push("Event details truncated");
  return [...notes, report.partial].filter(Boolean).join(" · ");
}
