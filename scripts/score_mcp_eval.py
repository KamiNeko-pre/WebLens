#!/usr/bin/env python3
"""
Deterministic audit & scoring script for GoRelay native MCP self-ablation runs.

Audits subagent transcript logs (transcript_full.jsonl) + eval-mcp trace exports:
  1. Strict read-only isolation audit (0 workspace file reads under repo path)
  2. Exact Pass@1 verification against scripts/mcp_eval_tasks.json ground truth
  3. Separated accounting:
     - Host model billed tokens (input_tokens, output_tokens, cache_read_tokens)
     - Planner turns & MCP tool call counts (including by-tool breakdown)
     - MCP tool request/response payload bytes (summed from eval-mcp traces)
     - Upstream HTTP hits on shared /_replay origin (app + remote lua-runner -child)

Usage:
  python scripts/score_mcp_eval.py --config <run_manifest.json> --out <report.json>
"""

import argparse
import json
import os


SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
TASKS_PATH = os.path.join(SCRIPT_DIR, "mcp_eval_tasks.json")


def audit_transcript(transcript_path):
    """Parse Antigravity transcript_full.jsonl for exact billed tokens, tool calls, peeks, and answers."""
    planner_turns = 0
    tool_call_count = 0
    workspace_peeks = []
    non_mcp_tools = set()
    final_texts = []
    usage = {
        "input_tokens": 0,
        "output_tokens": 0,
        "cache_read_tokens": 0,
    }
    models = set()
    first_ts = ""
    last_ts = ""

    with open(transcript_path, encoding="utf-8") as f:
        for raw in f:
            raw = raw.strip()
            if not raw:
                continue
            ev = json.loads(raw)
            ts = ev.get("created_at", "")
            if ts:
                if not first_ts:
                    first_ts = ts
                last_ts = ts
            if ev.get("type") != "PLANNER_RESPONSE":
                continue

            planner_turns += 1
            if ev.get("model"):
                models.add(ev["model"])
            usage["input_tokens"] += int(ev.get("input_tokens") or 0)
            usage["output_tokens"] += int(ev.get("output_tokens") or 0)
            usage["cache_read_tokens"] += int(ev.get("cache_read_tokens") or 0)

            txt = ev.get("content") or ""
            if isinstance(txt, str) and txt.strip():
                final_texts.append(txt)

            for tc in ev.get("tool_calls") or []:
                tool_call_count += 1
                tname = str(tc.get("name") or "")
                low = tname.lower()
                args = tc.get("args") or tc.get("arguments") or {}
                args_str = json.dumps(args, ensure_ascii=False) if isinstance(args, (dict, list)) else str(args)

                if low == "send_message":
                    non_mcp_tools.add(tname)
                    if isinstance(args, dict) and args.get("Message"):
                        final_texts.append(str(args["Message"]))
                    else:
                        final_texts.append(args_str)
                elif low == "call_mcp_tool":
                    srv = args.get("ServerName", "") if isinstance(args, dict) else ""
                    if "gorelay" not in str(srv).lower():
                        non_mcp_tools.add(f"{tname}:{srv}")
                elif "gorelay" in low:
                    pass
                else:
                    non_mcp_tools.add(tname)
                    # Allowed: reading the assigned MCP server's instructions/schema under .gemini/antigravity/mcp/gorelay_*
                    # Disallowed: reading/searching any repository or workspace path
                    low_args = args_str.lower()
                    if any(marker in low_args for marker in ("lua_spider", "go-lua-crawler", "internal\\", "internal/", "cmd\\", "cmd/", "scripts\\", "scripts/")):
                        workspace_peeks.append({"step": ev.get("step_index"), "tool": tname, "args": args_str[:240]})

    usage["fresh_tokens"] = usage["input_tokens"] + usage["output_tokens"]
    usage["total_with_cache_read"] = usage["fresh_tokens"] + usage["cache_read_tokens"]
    return {
        "models": sorted(models),
        "planner_turns": planner_turns,
        "tool_call_count": tool_call_count,
        "workspace_peeks": workspace_peeks,
        "non_mcp_tools": sorted(non_mcp_tools),
        "first_ts": first_ts,
        "last_ts": last_ts,
        "usage": usage,
        "combined_text": "\n".join(final_texts),
    }


def summarize_traces(traces):
    req_b = 0
    resp_b = 0
    by_tool = {}
    for tr in traces or []:
        req_b += int(tr.get("request_bytes") or 0)
        resp_b += int(tr.get("response_bytes") or 0)
        tl = str(tr.get("tool") or "unknown")
        by_tool[tl] = by_tool.get(tl, 0) + 1
    return {
        "total_calls": len(traces or []),
        "total_request_bytes": req_b,
        "total_response_bytes": resp_b,
        "total_payload_bytes": req_b + resp_b,
        "by_tool": by_tool,
    }


def score_session_tasks(combined_text, tasks):
    results = []
    passed = 0
    for task in tasks:
        missing = [fact for fact in task["required_facts"] if fact not in combined_text]
        ok = len(missing) == 0
        if ok:
            passed += 1
        results.append({
            "id": task["id"],
            "name": task["name"],
            "passed": ok,
            "missing_facts": missing,
        })
    return passed, len(tasks), results


def pct_reduction(base_val, new_val):
    if base_val <= 0:
        return 0.0
    return round(100.0 * (1.0 - float(new_val) / float(base_val)), 2)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", required=True, help="JSON manifest pointing to transcripts and eval-mcp stats files")
    ap.add_argument("--out", required=True, help="Output scored JSON report path")
    args = ap.parse_args()

    with open(TASKS_PATH, encoding="utf-8") as f:
        task_spec = json.load(f)
    with open(args.config, encoding="utf-8") as f:
        manifest = json.load(f)

    report = {
        "suite_name": task_spec["suite_name"],
        "sessions": {},
        "task_scores": {},
        "comparison": {},
    }

    for key, session_type, trace_key in [
        ("full_s1", "session_1_cold", "mcp_full_traces"),
        ("full_s2", "session_2_warm", "mcp_full_traces"),
        ("abl_s1", "session_1_cold", "mcp_ablation_traces"),
        ("abl_s2", "session_2_warm", "mcp_ablation_traces"),
    ]:
        entry = manifest["sessions"][key]
        audited = audit_transcript(entry["transcript"])
        text = audited.pop("combined_text")
        with open(entry["stats_file"], encoding="utf-8") as sf:
            st = json.load(sf)
        trace_stats = summarize_traces(st.get(trace_key, []))
        passed, total, details = score_session_tasks(text, task_spec["sessions"][session_type]["tasks"])
        audited["conv_id"] = entry.get("conv_id", "")
        audited["mcp_trace"] = trace_stats
        audited["upstream_hits"] = int(st.get("upstream_hits") or 0)
        audited["upstream_by_path"] = st.get("by_path") or {}
        report["sessions"][key] = audited
        report["task_scores"][key] = {"passed": passed, "total": total, "tasks": details}

    def sum_pair(a, b, fn):
        return fn(report["sessions"][a]) + fn(report["sessions"][b])

    full_turns = sum_pair("full_s1", "full_s2", lambda s: s["planner_turns"])
    abl_turns = sum_pair("abl_s1", "abl_s2", lambda s: s["planner_turns"])
    full_calls = sum_pair("full_s1", "full_s2", lambda s: s["mcp_trace"]["total_calls"])
    abl_calls = sum_pair("abl_s1", "abl_s2", lambda s: s["mcp_trace"]["total_calls"])
    full_req_b = sum_pair("full_s1", "full_s2", lambda s: s["mcp_trace"]["total_request_bytes"])
    abl_req_b = sum_pair("abl_s1", "abl_s2", lambda s: s["mcp_trace"]["total_request_bytes"])
    full_resp_b = sum_pair("full_s1", "full_s2", lambda s: s["mcp_trace"]["total_response_bytes"])
    abl_resp_b = sum_pair("abl_s1", "abl_s2", lambda s: s["mcp_trace"]["total_response_bytes"])
    full_in = sum_pair("full_s1", "full_s2", lambda s: s["usage"]["input_tokens"])
    abl_in = sum_pair("abl_s1", "abl_s2", lambda s: s["usage"]["input_tokens"])
    full_out = sum_pair("full_s1", "full_s2", lambda s: s["usage"]["output_tokens"])
    abl_out = sum_pair("abl_s1", "abl_s2", lambda s: s["usage"]["output_tokens"])
    full_fresh = sum_pair("full_s1", "full_s2", lambda s: s["usage"]["fresh_tokens"])
    abl_fresh = sum_pair("abl_s1", "abl_s2", lambda s: s["usage"]["fresh_tokens"])
    full_cache = sum_pair("full_s1", "full_s2", lambda s: s["usage"]["cache_read_tokens"])
    abl_cache = sum_pair("abl_s1", "abl_s2", lambda s: s["usage"]["cache_read_tokens"])
    full_up = sum_pair("full_s1", "full_s2", lambda s: s["upstream_hits"])
    abl_up = sum_pair("abl_s1", "abl_s2", lambda s: s["upstream_hits"])

    report["comparison"] = {
        "full_passed": report["task_scores"]["full_s1"]["passed"] + report["task_scores"]["full_s2"]["passed"],
        "full_total": report["task_scores"]["full_s1"]["total"] + report["task_scores"]["full_s2"]["total"],
        "abl_passed": report["task_scores"]["abl_s1"]["passed"] + report["task_scores"]["abl_s2"]["passed"],
        "abl_total": report["task_scores"]["abl_s1"]["total"] + report["task_scores"]["abl_s2"]["total"],
        "zero_workspace_peeks": all(len(report["sessions"][k]["workspace_peeks"]) == 0 for k in ("full_s1", "full_s2", "abl_s1", "abl_s2")),
        "planner_turns_full": full_turns,
        "planner_turns_abl": abl_turns,
        "planner_turns_reduction_pct": pct_reduction(abl_turns, full_turns),
        "mcp_calls_full": full_calls,
        "mcp_calls_abl": abl_calls,
        "mcp_calls_reduction_pct": pct_reduction(abl_calls, full_calls),
        "mcp_request_bytes_full": full_req_b,
        "mcp_request_bytes_abl": abl_req_b,
        "mcp_response_bytes_full": full_resp_b,
        "mcp_response_bytes_abl": abl_resp_b,
        "mcp_total_payload_bytes_full": full_req_b + full_resp_b,
        "mcp_total_payload_bytes_abl": abl_req_b + abl_resp_b,
        "mcp_response_bytes_reduction_pct": pct_reduction(abl_resp_b, full_resp_b),
        "mcp_total_payload_reduction_pct": pct_reduction(abl_req_b + abl_resp_b, full_req_b + full_resp_b),
        "host_input_tokens_full": full_in,
        "host_input_tokens_abl": abl_in,
        "host_output_tokens_full": full_out,
        "host_output_tokens_abl": abl_out,
        "host_fresh_tokens_full": full_fresh,
        "host_fresh_tokens_abl": abl_fresh,
        "host_fresh_tokens_reduction_pct": pct_reduction(abl_fresh, full_fresh),
        "host_cache_read_tokens_full": full_cache,
        "host_cache_read_tokens_abl": abl_cache,
        "host_cache_read_reduction_pct": pct_reduction(abl_cache, full_cache),
        "upstream_hits_full": full_up,
        "upstream_hits_abl": abl_up,
    }

    with open(args.out, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2, ensure_ascii=False)
    print(json.dumps(report["comparison"], indent=2))


if __name__ == "__main__":
    main()
