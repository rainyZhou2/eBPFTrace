#include "report/result.h"

#include <sstream>

namespace etrace::report {
namespace {
std::string escape(std::string_view value) {
	std::string html;
	for (char c : value) {
		if (c == '&')
			html += "&amp;";
		else if (c == '<')
			html += "&lt;";
		else if (c == '>')
			html += "&gt;";
		else
			html += c;
	}
	return html;
}
std::string display(const Json& value) {
	if (value.is_null())
		return "Unknown";
	return escape(value.is_string() ? value.get<std::string>() : value.dump());
}
std::string milliseconds(const Json& value) {
	if (!value.is_string())
		return "Unknown";
	auto ns = value.get<std::string>();
	if (ns.size() < 7)
		ns.insert(0, 7 - ns.size(), '0');
	ns.insert(ns.size() - 6, ".");
	while (ns.back() == '0')
		ns.pop_back();
	if (ns.back() == '.')
		ns.pop_back();
	return escape(ns) + " ms";
}
void coverage(std::ostream& out, const Json& merge) {
	out << "<section><h2>Common coverage</h2>";
	if (!merge.contains("coverage")) {
		out << "<p>No independent receipt supplied.</p></section>";
		return;
	}
	const auto& c = merge.at("coverage");
	out << "<p>Declared streams only · " << display(c.at("matched_streams")) << " of "
	    << display(c.at("required_streams")) << " matched. Observer " << display(c.at("observer"))
	    << " · receipt cutoff " << display(c.at("received_cutoff_ns")) << " ns.</p>";
	if (!c.at("blockers").empty())
		out << "<p>No verified intersection. " << display(c.at("blockers")) << "</p>";
	else {
		out << "<table><tr><th>Start (ns, inclusive)</th><th>End (ns, exclusive)</th></tr>";
		for (const auto& interval : c.at("intervals"))
			out << "<tr><td>" << display(interval.at("begin_ns")) << "</td><td>"
			    << display(interval.at("end_ns")) << "</td></tr>";
		out << "</table>";
	}
	out << "<p>Source authority and the run-wide watermark remain unverified.</p></section>";
}
void overview(std::ostream& out, const Json& result) {
	out << "<section><h2>Selected observation</h2>";
	if (result.at("observations").empty())
		out << "<p>No closed target interval in this view.</p>";
	else {
		const auto& obs = result.at("observations").front();
		out << "<strong>" << milliseconds(obs.at("duration_ns")) << "</strong><p>" << display(obs.at("type"))
		    << " · " << display(obs.at("host_id")) << " · " << display(obs.at("actor")) << "</p>";
		if (obs.contains("original_wait")) {
			auto& wait = obs.at("original_wait");
			out << "<p>Wakeup chain</p><ol><li>" << display(wait.at("comm")) << " · waiting thread</li>";
			for (const auto& hop : wait.at("hops"))
				out << "<li>" << display(hop.at("comm")) << " · " << display(hop.at("grade"))
				    << "</li>";
			out << "</ol>";
			if (wait.at("hop_limit_reached").get<bool>())
				out << "<p>Four-hop display limit reached.</p>";
		}
	}
	out << "<h2>Competing evidence</h2>";
	const Json* alternative = nullptr;
	if (result.contains("explanations"))
		for (const auto& e : result.at("explanations")) {
			if (e.at("decision") == "disputed") {
				alternative = &e;
				break;
			}
			if (!alternative && e.at("decision") == "candidate")
				alternative = &e;
		}
	if (alternative)
		out << "<p>" << display(alternative->at("predicate")) << " · " << display(alternative->at("grade"))
		    << " · " << display(alternative->at("reason")) << "</p>";
	else
		out << "<p>No competing edge in the displayed evidence.</p>";
	out << "<h2>Missing evidence</h2><p>";
	auto& gaps = result.at("missing_evidence");
	if (gaps.empty())
		out << "No reported gaps";
	for (size_t i = 0; i < gaps.size() && i < 6; i++)
		out << (i ? " · " : "") << display(gaps[i]);
	if (gaps.size() > 6)
		out << " · " << gaps.size() - 6 << " more";
	out << "</p><h2>Next check</h2><p>";
	if (result.at("next_actions").empty())
		out << "Check the original evidence and scope before acting.";
	else {
		auto& action = result.at("next_actions").front();
		if (action.is_object() && action.contains("code")) {
			out << display(action.at("code"));
			if (action.contains("required_providers"))
				for (auto& source : action.at("required_providers"))
					out << " · " << display(source);
		} else
			out << display(action);
	}
	out << "</p></section>";
}
}  // namespace

std::string offline_html(const Json& result) {
	std::ostringstream html;
	html << R"(<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'unsafe-inline'">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>eTrace | Offline analysis</title>
<style>
body{margin:0;background:#f6f7f9;color:#172836;font:16px/1.55 system-ui}
main{max-width:1000px;padding:32px 5%;margin:auto}h1{letter-spacing:-.04em;line-height:1.2}
header{border-bottom:3px solid #0d726d;padding-bottom:18px}b{color:#0d726d}
section,details{margin:24px 0;background:white;padding:1em 1.4em;border:1px solid #dee5ea;border-radius:8px}
h2{font-size:1em;margin:1em 0 .2em}h2:first-child{margin-top:0}strong{font-size:2.2em;color:#0d726d}p{margin:.35em 0 .9em}ol{padding-left:1.3em}td,th{text-align:left;padding:6px 20px 6px 0;border-bottom:1px solid #e8e9ea}
pre,code,main{white-space:normal;overflow-wrap:anywhere}pre{white-space:pre-wrap}summary{cursor:pointer}
</style></head><body><main><header><b>eTrace / OFFLINE</b><h1>)"
	     << escape(result.at("job_id").get<std::string>()) << "</h1>"
	     << escape(result.at("status").get<std::string>()) << " · Source authority unverified</header>";
	overview(html, result);
	if (result.contains("merge"))
		coverage(html, result.at("merge"));
	html << "<section><h2>Impact</h2><table><tr><th>Metric</th><th>Nanoseconds</th></tr>";
	for (auto& [key, value] : result.at("metrics").items())
		html << "<tr><td>" << escape(key) << "</td><td>"
		     << (value.is_null() ? "Unknown" : escape(value.get<std::string>())) << "</td></tr>";
	html << "</table></section>";
	for (auto key : {"target", "observations", "explanations", "claims", "missing_evidence", "next_actions",
	                 "profile", "probe_shadow"})
		if (result.contains(key))
			html << "<details><summary>" << key << "</summary><pre>" << escape(result.at(key).dump(2))
			     << "</pre></details>";
	html << "<details><summary>All windows and evidence</summary><pre>" << escape(result.dump(2))
	     << "</pre></details></main></body></html>\n";
	return html.str();
}
}  // namespace etrace::report
