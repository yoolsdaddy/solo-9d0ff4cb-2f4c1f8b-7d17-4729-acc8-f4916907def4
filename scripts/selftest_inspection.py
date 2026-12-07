#!/usr/bin/env python3
"""End-to-end API self-test for the repair-list inspection (修复清单巡检).

Runs against the same live stack as ``selftest.py`` and verifies:

  1. healthy baseline: every block passes on both upstreams, zero anomalies;
  2. 互补坏块: A corrupt block + B drop block are both flagged, each names the
     healthy peer as its repair source, byte ranges and per-source failure
     reasons (bad_sha256 / network) are reported;
  3. 两路同块失败: the block is marked ``no_available_source`` with both
     per-source failures recorded; healthy blocks still list both sources;
  4. the polling endpoint, the re-attach events stream and the explicit cancel
     endpoint behave as contracted;
  5. 巡检让位: with a 1-slot per-source limit the scheduler records that a
     queued install overtook waiting inspection work (priority_overshoots);
  6. 发起巡检的客户端断开: the inspection flips to ``canceled`` mid-sweep,
     in-flight upstream requests go to zero, no further Range requests are
     issued and every concurrency slot is released.

Stdlib only, mirroring ``selftest.py``. Exit code is 0 only when all checks
pass.
"""

from __future__ import annotations

import argparse
import http.client
import json
import socket
import sys
import time
from urllib.parse import urlsplit

DEFAULT_GATEWAY = "http://127.0.0.1:18000"
# A second gateway with a tight per-source limit is used for the priority test.
DEFAULT_GATEWAY_TIGHT = "http://127.0.0.1:18001"
DEFAULT_UPSTREAM_A = "http://127.0.0.1:18081"
DEFAULT_UPSTREAM_B = "http://127.0.0.1:18082"

BLOCK_A_CORRUPT = 5     # A returns bad bytes; B must be the repair source
BLOCK_B_DROP = 6        # B breaks the stream; A must be the repair source
BLOCK_BOTH_FAIL = 8     # both corrupt -> no available source


# --------------------------------------------------------------------------- #
# stdlib HTTP helpers
# --------------------------------------------------------------------------- #

def http_request(base: str, method: str, path: str, body=None, timeout: float = 30.0):
    u = urlsplit(base)
    conn = http.client.HTTPConnection(u.hostname, u.port, timeout=timeout)
    headers: dict[str, str] = {}
    data = None
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    conn.request(method, path, data, headers)
    resp = conn.getresponse()
    raw = resp.read()
    hdrs = {k.lower(): v for k, v in resp.getheaders()}
    conn.close()
    return resp.status, hdrs, raw


def admin_json(base: str, path: str, body=None, timeout: float = 30.0):
    method = "GET" if body is None else "POST"
    status, _h, raw = http_request(base, method, path, body=body, timeout=timeout)
    return status, json.loads(raw.decode("utf-8"))


def wait_health(base: str, path: str = "/healthz", tries: int = 60, delay: float = 1.0) -> bool:
    for _ in range(tries):
        try:
            status, _h, _raw = http_request(base, "GET", path, timeout=3)
            if status == 200:
                return True
        except (OSError, http.client.HTTPException):
            pass
        time.sleep(delay)
    return False


def reset_upstreams(ua: str, ub: str) -> None:
    for base in (ua, ub):
        admin_json(base, "/admin/faults/reset", body={})
        admin_json(base, "/admin/config", body={"throttle_bytes_per_sec": 0})


def manifest_payload(manifest: dict) -> dict:
    return {
        "image_path": manifest["image_path"],
        "total_size": manifest["total_size"],
        "block_size": manifest["block_size"],
        "sha256_blocks": manifest["sha256_blocks"],
        "offset": 0,
    }


def run_inspection(gateway: str, payload: dict, timeout: float = 120.0):
    """POST /v1/inspections and consume the full NDJSON event stream."""
    u = urlsplit(gateway)
    conn = http.client.HTTPConnection(u.hostname, u.port, timeout=timeout)
    conn.request(
        "POST", "/v1/inspections",
        json.dumps(payload).encode("utf-8"),
        {"Content-Type": "application/json"},
    )
    resp = conn.getresponse()
    headers = {k.lower(): v for k, v in resp.getheaders()}
    events = []
    for line in resp:
        line = line.strip()
        if line:
            events.append(json.loads(line.decode("utf-8")))
    conn.close()
    return resp.status, headers, events


class Report:
    def __init__(self) -> None:
        self.checks: list[dict] = []
        self.started = time.time()

    def check(self, name: str, ok: bool, detail: str = "") -> bool:
        self.checks.append({"name": name, "ok": bool(ok), "detail": detail})
        print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f" -- {detail}" if detail and not ok else ""))
        return ok

    def section(self, title: str) -> None:
        print(f"\n=== {title} ===")

    def write_result(self, path: str) -> None:
        summary = {
            "total": len(self.checks),
            "passed": sum(1 for c in self.checks if c["ok"]),
            "failed": sum(1 for c in self.checks if not c["ok"]),
            "elapsed_seconds": round(time.time() - self.started, 2),
            "checks": self.checks,
        }
        with open(path, "w", encoding="utf-8") as f:
            json.dump(summary, f, indent=2, ensure_ascii=False)
        print(f"\n结果已写入 {path}")


def source_result(block_event: dict, source: str) -> dict | None:
    for item in block_event.get("sources", []):
        if item.get("source") == source:
            return item
    return None


# --------------------------------------------------------------------------- #
# raw socket driver for disconnect tests
# --------------------------------------------------------------------------- #

def open_inspection_socket(gateway: str, payload: dict) -> tuple[socket.socket, str, bytes]:
    u = urlsplit(gateway)
    raw = socket.create_connection((u.hostname, u.port), timeout=30)
    body = json.dumps(payload).encode("utf-8")
    request = (
        f"POST /v1/inspections HTTP/1.1\r\nHost: {u.hostname}\r\n"
        f"Content-Type: application/json\r\nContent-Length: {len(body)}\r\n"
        f"Connection: close\r\n\r\n"
    ).encode("utf-8") + body
    raw.sendall(request)
    buf = b""
    while b"\r\n\r\n" not in buf:
        chunk = raw.recv(4096)
        if not chunk:
            break
        buf += chunk
    header_blob, _, first_body = buf.partition(b"\r\n\r\n")
    iid = ""
    for line in header_blob.split(b"\r\n"):
        if line.lower().startswith(b"x-inspection-id:"):
            iid = line.split(b":", 1)[1].strip().decode()
    return raw, iid, first_body


def main() -> int:
    parser = argparse.ArgumentParser(description="Repair-list inspection end-to-end self-test")
    parser.add_argument("--gateway", default=DEFAULT_GATEWAY)
    parser.add_argument("--gateway-tight", default=DEFAULT_GATEWAY_TIGHT,
                        help="gateway with a 1-slot per-source limit (priority test)")
    parser.add_argument("--upstream-a", default=DEFAULT_UPSTREAM_A)
    parser.add_argument("--upstream-b", default=DEFAULT_UPSTREAM_B)
    parser.add_argument("--result-file", default="/tmp/idg-inspection-result.json")
    args = parser.parse_args()

    report = Report()
    gw = args.gateway.rstrip("/")
    gwt = args.gateway_tight.rstrip("/")
    ua, ub = args.upstream_a.rstrip("/"), args.upstream_b.rstrip("/")
    print(f"gateway={gw}\ngateway-tight={gwt}\nupstream-a={ua}\nupstream-b={ub}")

    for base, path in ((gw, "/healthz"), (gwt, "/healthz"),
                       (ua, "/admin/healthz"), (ub, "/admin/healthz")):
        if not wait_health(base, path):
            print(f"FATAL: {base}{path} not healthy")
            return 2

    status, manifest = admin_json(ua, "/admin/manifest")
    if status != 200:
        print(f"FATAL: cannot fetch manifest: {status}")
        return 2
    block_size = manifest["block_size"]
    n_blocks = len(manifest["sha256_blocks"])
    payload = manifest_payload(manifest)
    print(f"fixture: {manifest['image_path']} blocks={n_blocks} block_size={block_size}")
    reset_upstreams(ua, ub)

    # ---- 1. healthy baseline ------------------------------------------------
    report.section("1. 健康基线：巡检全量通过、无异常块")
    status, headers, events = run_inspection(gw, payload)
    kinds = [e["event"] for e in events]
    report.check("巡检流 200 且为 application/x-ndjson",
                 status == 200 and headers.get("content-type") == "application/x-ndjson",
                 f"status={status} ctype={headers.get('content-type')}")
    report.check("事件序列为 start + 每块 block + 终止 done",
                 kinds[0] == "start" and kinds.count("block") == n_blocks
                 and kinds[-1] == "done" and len(events) == n_blocks + 2,
                 f"kinds={ {k: kinds.count(k) for k in set(kinds)} }")
    block_events = {e["block"]: e for e in events if e["event"] == "block"}
    report.check("健康时无异常块，每块两路均通过且互为可补块来源",
                 all(not e["anomalous"] for e in block_events.values())
                 and all(e["repair_sources"] == ["a", "b"] for e in block_events.values())
                 and all(not e["no_available_source"] for e in block_events.values()))
    done = events[-1]
    report.check("终止汇总 checked=64 anomalous=0 no_available_source=0",
                 done["blocks_checked"] == n_blocks and done["blocks_anomalous"] == 0
                 and done["blocks_no_available_source"] == 0 and done["state"] == "completed",
                 str(done))
    insp_id = headers.get("x-inspection-id")
    status, polled = admin_json(gw, f"/v1/inspections/{insp_id}")
    report.check("GET 巡检状态可轮询，块明细完整",
                 status == 200 and polled["state"] == "completed"
                 and len(polled["blocks"]) == n_blocks,
                 f"status={status}")

    # ---- 2. complementary bad blocks + same-block dual failure --------------
    report.section("2. 修复清单：互补坏块 + 两路同块失败 + 轮询/重连/取消接口")
    rules_a = [{"block": BLOCK_A_CORRUPT, "mode": "corrupt"},
               {"block": BLOCK_BOTH_FAIL, "mode": "corrupt"}]
    rules_b = [{"block": BLOCK_B_DROP, "mode": "drop"},
               {"block": BLOCK_BOTH_FAIL, "mode": "corrupt"}]
    st, body = admin_json(ua, "/admin/faults", body={"rules": rules_a})
    report.check("A 注入块 %d corrupt、块 %d corrupt" % (BLOCK_A_CORRUPT, BLOCK_BOTH_FAIL),
                 st == 200 and body.get("ok"))
    st, body = admin_json(ub, "/admin/faults", body={"rules": rules_b})
    report.check("B 注入块 %d drop、块 %d corrupt" % (BLOCK_B_DROP, BLOCK_BOTH_FAIL),
                 st == 200 and body.get("ok"))

    status, headers2, events2 = run_inspection(gw, payload)
    blocks2 = {e["block"]: e for e in events2 if e["event"] == "block"}
    terminal2 = events2[-1]
    report.check("巡检完成且恰好标记 3 个异常块、1 个无来源块",
                 terminal2["state"] == "completed"
                 and terminal2["blocks_anomalous"] == 3
                 and terminal2["blocks_no_available_source"] == 1,
                 str(terminal2))

    ev_a = blocks2[BLOCK_A_CORRUPT]
    expected_start = BLOCK_A_CORRUPT * block_size
    report.check(
        f"块{BLOCK_A_CORRUPT} 字节范围正确且 A=bad_sha256、B 可补",
        ev_a["byte_range"] == {
            "start": expected_start,
            "end_exclusive": expected_start + block_size,
            "length": block_size,
        }
        and source_result(ev_a, "a")["ok"] is False
        and source_result(ev_a, "a")["kind"] == "bad_sha256"
        and source_result(ev_a, "b")["ok"] is True
        and ev_a["repair_sources"] == ["b"]
        and ev_a["no_available_source"] is False,
        json.dumps(ev_a, ensure_ascii=False),
    )

    ev_b = blocks2[BLOCK_B_DROP]
    rb = source_result(ev_b, "b")
    report.check(
        f"块{BLOCK_B_DROP} B 断流记为 network/short_read 类失败、A 可补",
        rb["ok"] is False and rb["kind"] in ("network", "short_read")
        and source_result(ev_b, "a")["ok"] is True
        and ev_b["repair_sources"] == ["a"] and ev_b["anomalous"] is True,
        json.dumps(ev_b, ensure_ascii=False),
    )

    ev_x = blocks2[BLOCK_BOTH_FAIL]
    ra_x, rb_x = source_result(ev_x, "a"), source_result(ev_x, "b")
    report.check(
        f"块{BLOCK_BOTH_FAIL} 两路皆败：标无可用来源，两路失败原因均在案",
        ev_x["no_available_source"] is True and ev_x["repair_sources"] == []
        and ra_x["ok"] is False and rb_x["ok"] is False
        and ra_x["kind"] == "bad_sha256" and rb_x["kind"] == "bad_sha256"
        and ev_x["anomalous"] is True
        and ev_x["byte_range"]["start"] == BLOCK_BOTH_FAIL * block_size,
        json.dumps(ev_x, ensure_ascii=False),
    )

    healthy = blocks2[0]
    report.check("同次巡检的健康块仍列两路可用、不标异常",
                 not healthy["anomalous"] and healthy["repair_sources"] == ["a", "b"]
                 and all(s["ok"] for s in healthy["sources"]))

    iid2 = headers2["x-inspection-id"]
    status, polled2 = admin_json(gw, f"/v1/inspections/{iid2}")
    report.check("轮询接口返回完整修复清单（含异常块与无来源计数）",
                 status == 200 and polled2["blocks_anomalous"] == 3
                 and polled2["blocks_no_available_source"] == 1
                 and {b["block"] for b in polled2["blocks"]
                      if b["no_available_source"]} == {BLOCK_BOTH_FAIL})

    # Re-attach via the events endpoint: full replay, and must NOT cancel the
    # (already completed) inspection on disconnect.
    status, _h, raw = http_request(gw, "GET", f"/v1/inspections/{iid2}/events")
    replayed = [json.loads(line) for line in raw.decode().splitlines() if line.strip()]
    report.check("events 重连可重放全部事件（start/64 block/done）",
                 status == 200 and len(replayed) == n_blocks + 2
                 and replayed[0]["event"] == "start" and replayed[-1]["event"] == "done",
                 f"status={status} events={len(replayed)}")

    status, body = admin_json(gw, f"/v1/inspections/{iid2}/cancel", body={})
    report.check("对已结束巡检调 cancel 返回当前终态且不报错",
                 status == 200 and body.get("ok") and body.get("state") == "completed",
                 str(body))
    status, _h, raw = http_request(gw, "GET", "/v1/inspections/no-such-id")
    report.check("未知巡检 ID 返回 404", status == 404)

    # ---- 3. install yields: scheduler counters on the tight-limit gateway ---
    report.section("3. 巡检让位：装机取块排队时下一个名额先给装机")
    # The tight gateway has a 2s read timeout; run this section on clean
    # upstreams (no leftover fault rules) and only throttle A enough to make
    # the single-slot contention deterministic.
    reset_upstreams(ua, ub)
    st, conc0 = admin_json(gwt, "/v1/concurrency")
    limits = {p["source"]: p["limit"] for p in conc0["pools"]}
    report.check("紧限网关每路上限可配置（a=1, b=2）", limits == {"a": 1, "b": 2}, str(limits))
    # Throttle only A so inspection holds the single A slot long enough to
    # queue behind it deterministically. At 1 MB/s a block takes ~0.25s,
    # comfortably below the tight gateway's 2s read timeout.
    admin_json(ua, "/admin/config", body={"throttle_bytes_per_sec": 1_000_000})

    raw_sock, iid3, _prefix = open_inspection_socket(gwt, payload)
    report.check("巡检连接已建立并取得 ID", bool(iid3), iid3)
    # Wait until an inspection fetch is occupying source A.
    saw_slot = False
    for _ in range(50):
        _st, conc = admin_json(gwt, "/v1/concurrency")
        pool_a = next(p for p in conc["pools"] if p["source"] == "a")
        if pool_a["used_inspection"] >= 1 and pool_a["in_use"] >= 1:
            saw_slot = True
            break
        time.sleep(0.1)
    report.check("巡检已占用 A 的唯一名额", saw_slot, str(pool_a))

    # Start an install while the inspection is active; it must complete even
    # though inspection keeps re-queueing for the single A slot (install wins).
    t0 = time.time()
    st, dl_headers, dl_body = http_request(
        gwt, "POST", "/v1/download", body=payload, timeout=120.0)
    install_elapsed = time.time() - t0
    report.check("巡检占路时装机下载仍 200 且收全镜像",
                 st == 200 and len(dl_body) == manifest["total_size"],
                 f"status={st} len={len(dl_body)} elapsed={install_elapsed:.1f}s")

    _st, conc_after = admin_json(gwt, "/v1/concurrency")
    pool_a_after = next(p for p in conc_after["pools"] if p["source"] == "a")
    report.check("装机计数 >0 且调度器记录巡检向装机让位",
                 pool_a_after["used_install"] >= 1
                 and pool_a_after["priority_overshoots"] >= 1,
                 str(pool_a_after))

    # Stop the inspection cleanly via its owner disconnect.
    raw_sock.close()
    for _ in range(40):
        _st, insp3 = admin_json(gwt, f"/v1/inspections/{iid3}")
        if insp3.get("state") != "running":
            break
        time.sleep(0.2)
    report.check("主动断开巡检连接后巡检停止（canceled）",
                 insp3.get("state") == "canceled", str(insp3.get("state")))
    admin_json(ua, "/admin/config", body={"throttle_bytes_per_sec": 0})
    reset_upstreams(ua, ub)

    # ---- 4. owner disconnect stops the inspection and releases slots --------
    report.section("4. 发起巡检的客户端断开：停止巡检、停止回源、释放名额")
    reset_upstreams(ua, ub)
    admin_json(ua, "/admin/stats/reset", body={})
    admin_json(ub, "/admin/stats/reset", body={})
    admin_json(ua, "/admin/config", body={"throttle_bytes_per_sec": 200_000})
    admin_json(ub, "/admin/config", body={"throttle_bytes_per_sec": 200_000})

    raw_sock2, iid4, prefix = open_inspection_socket(gw, payload)
    report.check("限速下巡检连接已建立并取得巡检 ID",
                 bool(iid4), f"id={iid4} prefix={prefix[:40]!r}")

    # Ensure at least one block check reached an upstream before disconnecting.
    saw_range = False
    for _ in range(50):
        _st, stats_a = admin_json(ua, "/admin/stats")
        if stats_a.get("range_requests", 0) >= 1:
            saw_range = True
            break
        time.sleep(0.1)
    report.check("断开前上游已收到巡检 Range 请求", saw_range, str(stats_a))

    raw_sock2.close()
    print("        巡检客户端已断开 ...")

    canceled = False
    insp4 = None
    for _ in range(50):
        _st, insp4 = admin_json(gw, f"/v1/inspections/{iid4}")
        if insp4.get("state") in ("canceled", "completed", "failed"):
            canceled = insp4.get("state") == "canceled"
            break
        time.sleep(0.2)
    report.check("巡检状态翻为 canceled（部分块可能已完成或刚起步即取消）",
                 canceled and insp4.get("blocks_checked", 0) < n_blocks,
                 f"state={insp4 and insp4.get('state')} checked={insp4 and insp4.get('blocks_checked')}")

    active_zero = False
    for _ in range(50):
        _st, stats_a2 = admin_json(ua, "/admin/stats")
        _st, stats_b2 = admin_json(ub, "/admin/stats")
        if stats_a2.get("active") == 0 and stats_b2.get("active") == 0:
            active_zero = True
            break
        time.sleep(0.2)
    report.check("两路在途 Range 请求全部归零（连接已取消）",
                 active_zero, f"A={stats_a2.get('active')} B={stats_b2.get('active')}")

    _st, snap1_a = admin_json(ua, "/admin/stats")
    _st, snap1_b = admin_json(ub, "/admin/stats")
    time.sleep(2.0)
    _st, snap2_a = admin_json(ua, "/admin/stats")
    _st, snap2_b = admin_json(ub, "/admin/stats")
    report.check(
        "观察 2s 两路不再产生新的 Range 请求/字节",
        snap2_a.get("range_requests") == snap1_a.get("range_requests")
        and snap2_b.get("range_requests") == snap1_b.get("range_requests")
        and snap2_a.get("bytes_served") == snap1_a.get("bytes_served")
        and snap2_b.get("bytes_served") == snap1_b.get("bytes_served"),
        f"A {snap1_a.get('range_requests')}->{snap2_a.get('range_requests')}, "
        f"B {snap1_b.get('range_requests')}->{snap2_b.get('range_requests')}",
    )
    report.check("上游记录到在途请求被取消（cancelled 计数增长）",
                 snap2_a.get("cancelled", 0) + snap2_b.get("cancelled", 0) >= 1,
                 f"A cancelled={snap2_a.get('cancelled')} B cancelled={snap2_b.get('cancelled')}")

    _st, conc4 = admin_json(gw, "/v1/concurrency")
    report.check("巡检名额全部释放（两路 in_use=0、无排队等待）",
                 all(p["in_use"] == 0 and p["inspection_waiters"] == 0
                     and p["install_waiters"] == 0 for p in conc4["pools"]),
                 str(conc4["pools"]))

    # A subsequent inspection on the same gateway must run normally, proving
    # no capacity was leaked by the canceled run.
    reset_upstreams(ua, ub)
    status, _h, events5 = run_inspection(gw, payload)
    terminal5 = events5[-1]
    report.check("断开后再次发起巡检可完整跑完（无名额泄漏）",
                 status == 200 and terminal5["state"] == "completed"
                 and terminal5["blocks_checked"] == n_blocks
                 and terminal5["blocks_anomalous"] == 0,
                 str(terminal5))

    # ---- 5. invalid manifest is rejected ------------------------------------
    report.section("5. 巡检清单校验")
    bad = dict(payload, sha256_blocks=payload["sha256_blocks"][:-1])
    status, _h, raw = http_request(gw, "POST", "/v1/inspections", body=bad)
    report.check("哈希条数不符返回 400 invalid_manifest",
                 status == 400 and b"invalid_manifest" in raw, f"status={status}")
    bad_path = dict(payload, image_path="../../etc/passwd")
    status, _h, raw = http_request(gw, "POST", "/v1/inspections", body=bad_path)
    report.check("路径穿越返回 400 invalid_manifest",
                 status == 400 and b"invalid_manifest" in raw, f"status={status}")

    reset_upstreams(ua, ub)
    passed = sum(1 for c in report.checks if c["ok"])
    failed = sum(1 for c in report.checks if not c["ok"])
    print("\n" + "=" * 72)
    print(f"巡检自测汇总: {passed} passed, {failed} failed, "
          f"{len(report.checks)} checks, {time.time() - report.started:.1f}s")
    print("=" * 72)
    report.write_result(args.result_file)
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
