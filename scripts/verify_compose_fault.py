#!/usr/bin/env python3
"""
Real 6-container Docker Compose B2 fault-injection verification script.

Verifies two distinct crash/freeze boundaries across the full production stack
(app / publisher / worker / lua-runner(-child) / redis / mysql — zero InlineExec):

  Case 1 (Pre-commit SIGKILL):
    4-page Lua task receives page 2 HTTP 200, then worker-1 is SIGKILL'd BEFORE
    page 2's MySQL checkpoint commits. After restart, XAUTOCLAIM resumes from
    page 1's committed cursor (allowing page 2 refetch), yielding 40/40 unique
    business rows, PEL=0, and 4/4 decompressed .gz snapshots matching SHA-256.

  Case 2 (Post-commit pause + backup worker-2 takeover + live zombie CAS reject):
    Pages 1-2 commit (cursor={"page":3}), then worker-1 is paused with
    `docker pause` while blocked on page 3 (with 4s heartbeat lease & 45s exec
    timeout). Backup worker-2 reclaims via XAUTOCLAIM (rotating run_token),
    completes pages 3-4 with 0 refetches of pages 1-2, 40/40 unique rows, PEL=0,
    and 4/4 .gz SHA-256 verified. Live worker-1 is then unpaused BEFORE its 45s
    execution deadline expires and released on page 3 -> live worker-1 hits
    server-side CAS `task transition conflict` with 0 DB pollution.
"""

import gzip
import hashlib
import http.server
import json
import os
import subprocess
import sys
import threading
import time
import urllib.parse
import urllib.request


SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
REPO_ROOT = os.path.dirname(SCRIPT_DIR)
LEGACY_COMPOSE_YML = os.path.join(REPO_ROOT, "docker-compose.legacy.yml")
OVERRIDE_YML = os.path.join(SCRIPT_DIR, "compose.b2.override.yml")
WORKER2_NAME = "gorelay-b2-worker2"


def load_env_file():
    env_vals = {}
    for candidate in (os.path.join(REPO_ROOT, ".env"), os.path.join(REPO_ROOT, ".env.example")):
        if os.path.exists(candidate):
            with open(candidate, encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if not line or line.startswith("#") or "=" not in line:
                        continue
                    k, v = line.split("=", 1)
                    env_vals.setdefault(k.strip(), v.strip())
    return env_vals


ENV_CFG = load_env_file()
ADMIN_TOKEN = os.environ.get("GORELAY_ADMIN_TOKEN", ENV_CFG.get("GORELAY_ADMIN_TOKEN", "local-dev-admin-token"))
RUNNER_TOKEN = os.environ.get("GORELAY_RUNNER_TOKEN", ENV_CFG.get("GORELAY_RUNNER_TOKEN", "local-dev-runner-token"))
MYSQL_PWD = os.environ.get("MYSQL_ROOT_PASSWORD", ENV_CFG.get("MYSQL_ROOT_PASSWORD", "change-this-local-password"))
MCP_URL = os.environ.get("GORELAY_MCP_URL", "http://127.0.0.1:8080/mcp")
REPORT_PATH = os.environ.get("B2_REPORT_PATH", os.path.join(REPO_ROOT, "b2_compose_fault_report.json"))


class FaultState:
    def __init__(self):
        self.lock = threading.Lock()
        self.mode = "clean"
        self.hits = {}
        self.hold_precommit_arrived = threading.Event()
        self.hold_precommit_release = threading.Event()
        self.page3_arrived = threading.Event()
        self.page3_release = threading.Event()

    def reset(self, mode):
        with self.lock:
            self.mode = mode
            self.hits = {}
            self.hold_precommit_arrived.clear()
            self.hold_precommit_release.clear()
            self.page3_arrived.clear()
            self.page3_release.clear()

    def hit(self, key):
        with self.lock:
            self.hits[key] = self.hits.get(key, 0) + 1
            return self.mode, dict(self.hits)


STATE = FaultState()


class ReplayHandler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, format, *args):
        pass

    def do_GET(self):
        qs = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
        target = qs.get("url", [""])[0]
        u = urllib.parse.urlparse(target)
        tqs = urllib.parse.parse_qs(u.query)

        if "hold_precommit" in tqs:
            STATE.hit("hold_precommit")
            STATE.hold_precommit_arrived.set()
            STATE.hold_precommit_release.wait(timeout=30.0)
            body = json.dumps({"ok": True}).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return

        page = int(tqs.get("page", ["1"])[0])
        run_tag = tqs.get("run", ["base"])[0]
        key = f"page={page}"
        mode, _ = STATE.hit(key)

        if mode == "post_commit" and page == 3:
            STATE.page3_arrived.set()
            STATE.page3_release.wait(timeout=40.0)

        items = [
            {
                "id": f"b2-{run_tag}-p{page}-i{i}",
                "title": f"Go Backend Engineer Page {page} Item {i}",
                "salary_k": 20 + page * 5 + i,
            }
            for i in range(10)
        ]
        hold_detail = mode == "pre_commit" and page == 2
        body = json.dumps({"page": page, "hold_detail": hold_detail, "items": items}).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def run_cmd(cmd, cwd=REPO_ROOT, check=True):
    res = subprocess.run(cmd, cwd=cwd, capture_output=True, text=True)
    if check and res.returncode != 0:
        raise RuntimeError(f"cmd failed ({res.returncode}): {' '.join(cmd)}\nstdout={res.stdout}\nstderr={res.stderr}")
    return res


def compose_container(service_name):
    res = run_cmd(["docker", "compose", "-f", LEGACY_COMPOSE_YML, "ps", "-q", service_name])
    cid = (res.stdout.strip().splitlines() or [""])[0]
    if not cid:
        raise RuntimeError(f"no running container found for compose service {service_name}")
    return cid


def mysql_query(sql):
    mysql_cid = compose_container("mysql")
    res = run_cmd([
        "docker", "exec", "-e", f"MYSQL_PWD={MYSQL_PWD}",
        mysql_cid, "mysql", "-N", "-B", "-uroot", "gorelay", "-e", sql
    ])
    return res.stdout.strip()


def wait_http_health(timeout=45):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with urllib.request.urlopen("http://127.0.0.1:8080/healthz", timeout=2) as r:
                if r.status == 200:
                    return
        except Exception:
            pass
        time.sleep(0.5)
    raise RuntimeError("app healthz timeout")


class MCPClient:
    def __init__(self, url, token):
        self.url = url
        self.token = token
        self.session_id = ""
        self.seq = 0

    def _post(self, payload):
        body = json.dumps(payload).encode("utf-8")
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
            "Authorization": f"Bearer {self.token}",
        }
        if self.session_id:
            headers["Mcp-Session-Id"] = self.session_id
        req = urllib.request.Request(self.url, data=body, headers=headers, method="POST")
        with urllib.request.urlopen(req, timeout=45) as resp:
            sid = resp.headers.get("Mcp-Session-Id")
            if sid:
                self.session_id = sid
            raw = resp.read().decode("utf-8", errors="replace")
            if "text/event-stream" in resp.headers.get("Content-Type", ""):
                for line in raw.splitlines():
                    if line.startswith("data:"):
                        return json.loads(line[5:].strip())
            if raw.strip():
                return json.loads(raw)
        return {}

    def initialize(self):
        self.seq += 1
        r = self._post({
            "jsonrpc": "2.0",
            "id": self.seq,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-03-26",
                "capabilities": {},
                "clientInfo": {"name": "b2-fault-driver", "version": "2.0"},
            },
        })
        self._post({"jsonrpc": "2.0", "method": "notifications/initialized"})
        return r

    def call(self, name, args):
        self.seq += 1
        r = self._post({
            "jsonrpc": "2.0",
            "id": self.seq,
            "method": "tools/call",
            "params": {"name": name, "arguments": args},
        })
        res = r.get("result", {})
        if "structuredContent" in res:
            return res["structuredContent"]
        text = res.get("content", [{}])[0].get("text", "{}")
        return json.loads(text)


LUA_SCRIPT = r"""
local cp = checkpoint.get()
local start_page = (cp and cp.page) or 1
local run_tag = (PARAMS and PARAMS.run) or "init"
local base = "https://jobs.b2.gorelay.test/board"
local all = {}
for p = start_page, 4 do
  local page_url = base .. "?page=" .. tostring(p) .. "&run=" .. tostring(run_tag)
  local body, err = http_get(page_url)
  if not body then return false, err or "fetch failed" end
  local data, derr = json_decode(body)
  if not data or type(data.items) ~= "table" then return false, derr or "bad json" end
  if data.hold_detail then
    local _, herr = http_get(base .. "?hold_precommit=" .. tostring(p) .. "&run=" .. tostring(run_tag))
    if herr then return false, herr end
  end
  for _, row in ipairs(data.items) do
    row._evidence_url = page_url
    all[#all + 1] = row
  end
  if p == 4 then
    checkpoint.save(nil, data.items)
  else
    checkpoint.save({page = p + 1}, data.items)
  end
end
return true, {items = all}
"""


def verify_job_snapshots_and_integrity(job_id, run_tag):
    app_cid = compose_container("app")
    out = mysql_query(
        f"SELECT h.seq, h.snapshot_ref, b.gzip_path, sr.payload_json "
        f"FROM job_record_hits h "
        f"JOIN source_records sr ON sr.id = h.record_id "
        f"LEFT JOIN snapshot_blobs b ON b.snapshot_ref = h.snapshot_ref "
        f"WHERE h.job_id = {job_id} ORDER BY h.seq ASC"
    )
    rows = [line.split("\t") for line in out.splitlines() if line.strip()]
    if len(rows) != 40:
        raise AssertionError(f"job {job_id}: expected 40 job_record_hits rows, got {len(rows)}")
    seen_ids = set()
    gz_checked = {}
    for seq, sref, gz_path, payload in rows:
        p = json.loads(payload)
        rid = p.get("id", "")
        if not rid.startswith(f"b2-{run_tag}-"):
            raise AssertionError(f"job {job_id}: unexpected id {rid} for run_tag={run_tag}")
        seen_ids.add(rid)
        if not sref or not gz_path:
            raise AssertionError(f"job {job_id}: missing snapshot_ref/gzip_path on seq={seq}")
        if sref not in gz_checked:
            cat_res = subprocess.run(["docker", "exec", app_cid, "cat", gz_path], capture_output=True)
            if cat_res.returncode != 0:
                raise AssertionError(f"failed reading {gz_path} from {app_cid}: {cat_res.stderr}")
            plain = gzip.decompress(cat_res.stdout).decode("utf-8", errors="replace")
            digest = hashlib.sha256(plain.encode("utf-8")).hexdigest()
            if digest != sref:
                raise AssertionError(f"gzip SHA-256 mismatch for {gz_path}: got {digest}, want {sref}")
            gz_checked[sref] = {"gzip_path": gz_path, "gz_bytes": len(cat_res.stdout), "plain_bytes": len(plain)}
    if len(seen_ids) != 40:
        raise AssertionError(f"job {job_id}: duplicate business IDs found ({len(seen_ids)}/40 unique)")
    return {"hits": len(rows), "unique_ids": len(seen_ids), "gz_verified": len(gz_checked), "gz_samples": list(gz_checked.values())[:2]}


def wait_pel_zero(timeout=25):
    redis_cid = compose_container("redis")
    deadline = time.time() + timeout
    while time.time() < deadline:
        res = run_cmd(["docker", "exec", redis_cid, "redis-cli", "XPENDING", "gorelay:tasks", "gorelay-workers"])
        first_num = int((res.stdout.strip().splitlines() or ["0"])[0])
        if first_num == 0:
            return 0
        time.sleep(0.3)
    raise AssertionError("Redis XPENDING did not drain to 0")


def wait_task_succeeded(task_id, timeout=65):
    deadline = time.time() + timeout
    while time.time() < deadline:
        row = mysql_query(
            f"SELECT id, status, checkpoint_json, records_saved, run_token "
            f"FROM crawl_tasks WHERE id = {task_id} LIMIT 1"
        )
        if row:
            parts = row.split("\t")
            tid, st = int(parts[0]), parts[1]
            if st == "succeeded":
                return {
                    "task_id": tid,
                    "status": st,
                    "checkpoint": parts[2] if len(parts) > 2 else "",
                    "records_saved": int(parts[3]),
                    "run_token": parts[4] if len(parts) > 4 else "",
                }
            if st == "failed":
                raise AssertionError(f"task {tid} unexpectedly failed")
        time.sleep(0.5)
    raise AssertionError(f"timeout waiting for task {task_id} to succeed")


def start_backup_worker2(worker_cid):
    inspect_net = run_cmd(["docker", "inspect", "-f", "{{range $k,$v := .NetworkSettings.Networks}}{{$k}}{{end}}", worker_cid]).stdout.strip()
    inspect_vol = run_cmd(["docker", "inspect", "-f", "{{range .Mounts}}{{if eq .Destination \"/app/data/snapshots\"}}{{.Name}}{{end}}{{end}}", worker_cid]).stdout.strip()
    inspect_img = run_cmd(["docker", "inspect", "-f", "{{.Config.Image}}", worker_cid]).stdout.strip()
    run_cmd(["docker", "rm", "-f", WORKER2_NAME], check=False)
    run_cmd([
        "docker", "run", "-d", "--rm",
        "--name", WORKER2_NAME,
        "--network", inspect_net,
        "-v", f"{inspect_vol}:/app/data/snapshots",
        "--add-host", "host.docker.internal:host-gateway",
        "-e", "GORELAY_ENV=production",
        "-e", f"GORELAY_MYSQL_DSN=root:{MYSQL_PWD}@tcp(mysql:3306)/gorelay?charset=utf8mb4&parseTime=True&loc=UTC",
        "-e", "GORELAY_REDIS_ADDR=redis:6379",
        "-e", "GORELAY_REDIS_STREAM=gorelay:tasks",
        "-e", "GORELAY_REDIS_CONSUMER_GROUP=gorelay-workers",
        "-e", "GORELAY_RUNNER_URL=http://lua-runner:8091",
        "-e", f"GORELAY_RUNNER_TOKEN={RUNNER_TOKEN}",
        "-e", f"GORELAY_CHECKPOINT_BASE_URL=http://{WORKER2_NAME}:8092",
        "-e", "GORELAY_CHECKPOINT_LISTEN=:8092",
        "-e", "GORELAY_ENGINE_WORKER_COUNT=1",
        "-e", "GORELAY_ENGINE_LUA_TIMEOUT=45",
        "-e", "GORELAY_REDIS_CLAIM_MIN_IDLE_MS=4000",
        "-e", "GORELAY_REDIS_CLAIM_INTERVAL_MS=500",
        "-e", "GORELAY_SNAPSHOT_DIR=/app/data/snapshots",
        "-e", "GORELAY_ALLOW_REPLAY=1",
        "-e", "GORELAY_REPLAY_UPSTREAM=http://host.docker.internal:18099",
        "-e", "GORELAY_REPLAY_DOMAINS=jobs.b2.gorelay.test",
        "-e", "GORELAY_RESPECT_ROBOTS=false",
        inspect_img, "/app/worker",
    ])


def main():
    srv = http.server.ThreadingHTTPServer(("0.0.0.0", 18099), ReplayHandler)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()

    report = {"cases": {}}
    worker1_cid = None
    try:
        run_cmd(["docker", "rm", "-f", WORKER2_NAME], check=False)
        print("1) Rebuilding & starting 6-container Compose stack with B2 override...")
        run_cmd([
            "docker", "compose", "-f", LEGACY_COMPOSE_YML, "-f", OVERRIDE_YML,
            "up", "-d", "--build", "--force-recreate", "app", "worker", "publisher", "lua-runner",
        ])
        wait_http_health(60)
        worker1_cid = compose_container("worker")

        source_id = f"b2_compose_{int(time.time())}"
        mcp = MCPClient(MCP_URL, ADMIN_TOKEN)
        mcp.initialize()

        print("2) Deploying 4-page Lua connector via /mcp -> remote lua-runner -child...")
        STATE.reset("clean")
        dep = mcp.call("gorelay_deploy_and_run", {
            "source_id": source_id,
            "kind": "discovery",
            "executor": "lua_sandbox",
            "target_url": "https://jobs.b2.gorelay.test/board",
            "spec_or_code": LUA_SCRIPT,
            "input_schema": {"type": "object", "properties": {"run": {"type": "string"}}},
            "output_schema": {
                "entity_keys": ["id"],
                "min_rows": 10,
                "fields": [
                    {"name": "id", "type": "string", "required": True},
                    {"name": "title", "type": "string", "required": True},
                    {"name": "salary_k", "type": "number"},
                ],
            },
            "params": {"run": "init"},
            "wait_ms": 15000,
        })
        dep_data = dep.get("data", dep)
        if dep_data.get("status") != "succeeded":
            raise AssertionError(f"initial deploy failed: {dep}")

        # --- CASE 1: Pre-commit SIGKILL ---
        print("3) Case 1: Pre-commit SIGKILL (page=2 HTTP 200 returned, kill BEFORE page=2 MySQL checkpoint)...")
        STATE.reset("pre_commit")
        run1 = mcp.call("gorelay_run_connector", {
            "source_id": source_id,
            "params": {"run": "pre1"},
            "force_refresh": True,
            "wait_ms": 500,
        })
        job1_id = run1.get("data", run1).get("job_id")
        if not STATE.hold_precommit_arrived.wait(timeout=15.0):
            raise AssertionError("Case 1 timeout waiting for pre-commit stall after page 2 HTTP 200")
        cp_before_kill = mysql_query(f"SELECT checkpoint_json FROM crawl_tasks WHERE id = {job1_id}")
        if '"page":2' not in cp_before_kill and '"page": 2' not in cp_before_kill:
            raise AssertionError(f"expected page 2 cursor committed before kill, got {cp_before_kill}")
        print(f"   Page=2 HTTP 200 received; MySQL cursor={cp_before_kill}. SIGKILL worker-1...")
        run_cmd(["docker", "kill", "-s", "KILL", worker1_cid])
        STATE.mode = "clean"
        STATE.hold_precommit_release.set()
        time.sleep(2.0)
        run_cmd(["docker", "start", worker1_cid])
        done1 = wait_task_succeeded(job1_id, timeout=45)
        pel1 = wait_pel_zero(20)
        integ1 = verify_job_snapshots_and_integrity(job1_id, "pre1")
        with STATE.lock:
            hits1 = dict(STATE.hits)
        assert hits1.get("page=1") == 1, f"Case 1 unexpected page 1 hits: {hits1}"
        assert hits1.get("page=2") == 2, f"Case 1 expected page 2 refetch (2), got: {hits1}"
        assert hits1.get("page=3") == 1 and hits1.get("page=4") == 1, f"Case 1 unexpected page 3/4 hits: {hits1}"
        report["cases"]["pre_commit_kill"] = {
            "job_id": job1_id,
            "checkpoint_before_kill": cp_before_kill,
            "upstream_hits": hits1,
            "pel_remaining": pel1,
            **integ1,
        }
        print("   Case 1 PASSED:", report["cases"]["pre_commit_kill"])

        # --- CASE 2: Post-commit pause -> backup worker-2 takeover -> live zombie CAS conflict ---
        print("4) Case 2: Post-commit pause (4s lease, 45s exec timeout) -> worker-2 takeover -> live zombie CAS conflict...")
        STATE.reset("post_commit")
        run2 = mcp.call("gorelay_run_connector", {
            "source_id": source_id,
            "params": {"run": "post2"},
            "force_refresh": True,
            "wait_ms": 500,
        })
        job2_id = run2.get("data", run2).get("job_id")
        if not STATE.page3_arrived.wait(timeout=15.0):
            raise AssertionError("Case 2 timeout waiting for page 3 arrival")
        row_before = mysql_query(f"SELECT checkpoint_json, run_token FROM crawl_tasks WHERE id = {job2_id}").split("\t")
        cp2_before, old_token = row_before[0], row_before[1]
        if '"page":3' not in cp2_before and '"page": 3' not in cp2_before:
            raise AssertionError(f"Case 2 expected page 2 committed (cursor=3) before page 3 stall, got {cp2_before}")
        pause_t0 = time.time()
        print(f"   Pages 1-2 committed (cursor={cp2_before}); pausing worker-1 (old_token={old_token[:8]}...)...")
        run_cmd(["docker", "pause", worker1_cid])
        STATE.mode = "clean"
        start_backup_worker2(worker1_cid)
        done2 = wait_task_succeeded(job2_id, timeout=30)
        new_token = done2["run_token"]
        if new_token == old_token:
            raise AssertionError("expected new run_token after worker-2 XAUTOCLAIM takeover")
        pel2 = wait_pel_zero(20)
        pause_elapsed = round(time.time() - pause_t0, 2)

        # Unpause worker-1 WELL BEFORE its 45s execution timeout so live worker-1 attempts
        # to finish page 3 / checkpoint.save / renew / complete with stale old_token and
        # receives real server-side `task transition conflict`!
        print(f"   Worker-2 completed in {pause_elapsed}s (<45s timeout)! Unpausing LIVE zombie worker-1 & releasing page 3...")
        since_ts = str(int(time.time()) - 1)
        STATE.page3_release.set()
        run_cmd(["docker", "unpause", worker1_cid])
        time.sleep(3.0)
        logs_res = run_cmd(["docker", "logs", "--since", since_ts, worker1_cid])
        worker1_logs = (logs_res.stdout + "\n" + logs_res.stderr).strip()
        live_cas_conflict = "task transition conflict" in worker1_logs.lower()
        if not live_cas_conflict:
            raise AssertionError(
                f"expected literal 'task transition conflict' from live unpaused zombie worker-1, got logs:\n{worker1_logs}"
            )

        # Verify DB state remained completely intact after live zombie wake-up.
        final_pel = wait_pel_zero(15)
        integ2 = verify_job_snapshots_and_integrity(job2_id, "post2")
        final_tok = mysql_query(f"SELECT run_token FROM crawl_tasks WHERE id = {job2_id}")
        if final_tok != new_token:
            raise AssertionError(f"run_token mutated after zombie wake-up: got {final_tok}, want {new_token}")
        with STATE.lock:
            hits2 = dict(STATE.hits)
        assert hits2.get("page=1") == 1 and hits2.get("page=2") == 1, f"Case 2 pages 1-2 refetched! {hits2}"
        assert hits2.get("page=3") == 2 and hits2.get("page=4") == 1, f"Case 2 unexpected page 3/4 hits: {hits2}"
        report["cases"]["post_commit_freeze_takeover"] = {
            "job_id": job2_id,
            "checkpoint_before_freeze": cp2_before,
            "pause_duration_sec": pause_elapsed,
            "old_token_prefix": old_token[:8],
            "new_token_prefix": new_token[:8],
            "live_zombie_cas_conflict_verified": live_cas_conflict,
            "live_zombie_log_excerpt": worker1_logs[:600],
            "upstream_hits": hits2,
            "pel_remaining": final_pel,
            **integ2,
        }
        print("   Case 2 PASSED:", report["cases"]["post_commit_freeze_takeover"])

        with open(REPORT_PATH, "w", encoding="utf-8") as f:
            json.dump(report, f, indent=2)
        print(f"ALL B2 REAL 6-CONTAINER COMPOSE CHECKS PASSED! Report: {REPORT_PATH}")
    finally:
        srv.shutdown()
        if worker1_cid:
            run_cmd(["docker", "unpause", worker1_cid], check=False)
        run_cmd(["docker", "rm", "-f", WORKER2_NAME], check=False)
        print("Restoring normal 6-container Compose configuration...")
        run_cmd(["docker", "compose", "-f", LEGACY_COMPOSE_YML, "up", "-d", "--force-recreate", "app", "worker", "publisher", "lua-runner"], check=False)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"B2 VERIFICATION FAILED: {exc}", file=sys.stderr)
        sys.exit(1)
