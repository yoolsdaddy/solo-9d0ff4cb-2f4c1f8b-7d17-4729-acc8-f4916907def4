#!/usr/bin/env python3
"""End-to-end API self-test for the FastAPI image download gateway.

Runs against a live stack (docker compose or native processes) and verifies:

  0. manifest validation (bad hash count / path traversal / bad offset)
  1. cross-source block repair: A corrupt/drop/stall blocks fall over to B;
     B's own corrupt block is served by A -> mutual complement
  2. intra-block resume: unaligned start offset serves the exact slice;
     abort after a partial read inside a block, then resume at the new
     (still intra-block) offset and get the exact remainder
  3. both upstreams fail the same block: the stream is truncated (client
     detects incomplete download), the session reports resume_offset, and a
     second POST with the ORIGINAL manifest + that offset completes the image
  4. installer disconnect while an upstream is throttled mid-block cancels
     the upstream fetch (active requests -> 0, no further Range requests)

Stdlib only (http.client / json / hashlib), so it runs with system python3
and inside the compose ``selftest`` profile image.

Exit code is 0 only when every check passes.
"""

from __future__ import annotations

import argparse
import hashlib
import http.client
import json
import sys
import time
from dataclasses import dataclass, field
from urllib.parse import quote, urlsplit

DEFAULT_GATEWAY = "http://127.0.0.1:8000"
DEFAULT_UPSTREAM_A = "http://127.0.0.1:8081"
DEFAULT_UPSTREAM_B = "http://127.0.0.1:8082"

# Chosen fault blocks (fixture default: 16 MiB / 256 KiB = 64 blocks).
BLOCK_DROP_A = 1
BLOCK_STALL_A = 2
BLOCK_CORRUPT_A = 3
BLOCK_CORRUPT_B = 7
BLOCK_BOTH_FAIL = 10
INTRA_OFFSET = 100_000          # inside block 0 (block size 262144)
PARTIAL_READ = 50_000           # client reads this many bytes then aborts


# --------------------------------------------------------------------------- #
# tiny HTTP helpers (stdlib)
# --------------------------------------------------------------------------- #

def http_request(base: str, method: str, path: str, body=None, timeout: float = 20.0):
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


def admin_json(base: str, path: str, body=None, method: str | None = None, timeout: float = 20.0):
    if body is None:
        status, _h, raw = http_request(base, method or "GET", path, timeout=timeout)
    else:
        status, _h, raw = http_request(base, method or "POST", path, body=body, timeout=timeout)
    try:
        return status, json.loads(raw.decode("utf-8"))
    except Exception:
        return status, {"_raw": raw.decode("utf-8", "replace")}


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


@dataclass
class DownloadResult:
    status: int = 0
    headers: dict[str, str] = field(default_factory=dict)
    body: bytes = b""
    truncated: bool = False
    error: str | None = None
    session_id: str | None = None
    expected_length: int = 0


def download_stream(
    gateway: str,
    manifest: dict,
    offset: int,
    max_bytes: int | None = None,
    timeout: float = 120.0,
) -> DownloadResult:
    """POST /v1/download and read the body (optionally only ``max_bytes``)."""
    u = urlsplit(gateway)
    conn = http.client.HTTPConnection(u.hostname, u.port, timeout=timeout)
    payload = {
        "image_path": manifest["image_path"],
        "total_size": manifest["total_size"],
        "block_size": manifest["block_size"],
        "sha256_blocks": manifest["sha256_blocks"],
        "offset": offset,
    }
    result = DownloadResult()
    try:
        conn.request(
            "POST", "/v1/download",
            json.dumps(payload).encode("utf-8"),
            {"Content-Type": "application/json"},
        )
        resp = conn.getresponse()
        result.status = resp.status
        result.headers = {k.lower(): v for k, v in resp.getheaders()}
        result.session_id = result.headers.get("x-session-id")
        # The gateway uses chunked framing, so Content-Length is absent; the
        # manifest's total_size - offset is the authoritative expected length.
        result.expected_length = int(
            result.headers.get("content-length") or (manifest["total_size"] - offset)
        )

        while True:
            if max_bytes is not None and len(result.body) >= max_bytes:
                break
            want = 65536
            if max_bytes is not None:
                want = min(want, max_bytes - len(result.body))
            chunk = resp.read(want)
            if not chunk:
                break
            result.body += chunk
        conn.close()
    except http.client.IncompleteRead as exc:
        result.truncated = True
        result.error = f"IncompleteRead: {exc}"
        if exc.partial:
            result.body += exc.partial
        _safe_close(conn)
    except (http.client.HTTPException, OSError) as exc:
        result.truncated = True
        result.error = f"{type(exc).__name__}: {exc}"
        _safe_close(conn)

    # Only a full read (max_bytes is None) can be judged incomplete by length;
    # bounded reads are intentional client-side aborts.
    if max_bytes is None and result.status == 200 and result.expected_length \
            and len(result.body) < result.expected_length and not result.truncated:
        result.truncated = True
        result.error = (
            f"stream ended after {len(result.body)} bytes < expected "
            f"{result.expected_length} (manifest total - offset)"
        )
    return result


def _safe_close(conn) -> None:
    try:
        conn.close()
    except Exception:
        pass


def open_download_then_close(gateway: str, manifest: dict, offset: int = 0):
    """Open the download, read only response headers, then close the socket."""
    u = urlsplit(gateway)
    conn = http.client.HTTPConnection(u.hostname, u.port, timeout=30)
    payload = {
        "image_path": manifest["image_path"],
        "total_size": manifest["total_size"],
        "block_size": manifest["block_size"],
        "sha256_blocks": manifest["sha256_blocks"],
        "offset": offset,
    }
    conn.request(
        "POST", "/v1/download",
        json.dumps(payload).encode("utf-8"),
        {"Content-Type": "application/json"},
    )
    resp = conn.getresponse()
    headers = {k.lower(): v for k, v in resp.getheaders()}
    sid = headers.get("x-session-id")
    conn.close()
    return sid, headers


def range_reference(upstream: str, image_path: str, start: int, end_exclusive: int,
                   timeout: float = 120.0):
    """Fetch raw bytes [start, end_exclusive) directly from one upstream."""
    u = urlsplit(upstream)
    conn = http.client.HTTPConnection(u.hostname, u.port, timeout=timeout)
    path = f"/images/{quote(image_path, safe='/')}"
    conn.request("GET", path, headers={"Range": f"bytes={start}-{end_exclusive - 1}"})
    resp = conn.getresponse()
    data = resp.read()
    status = resp.status
    content_range = resp.getheader("Content-Range")
    conn.close()
    return status, content_range, data


def poll_session(gateway: str, sid: str, want_states=("failed", "canceled", "completed"),
                 tries: int = 40, delay: float = 0.25):
    for _ in range(tries):
        try:
            status, _h, raw = http_request(gateway, "GET", f"/v1/sessions/{sid}", timeout=5)
            if status == 200:
                session = json.loads(raw.decode("utf-8"))
                if session.get("state") in want_states:
                    return session
                last = session
        except Exception:
            last = None
        time.sleep(delay)
    return locals().get("last")


def verify_block_segment(body: bytes, manifest: dict, start_block: int, count: int | None = None):
    """Verify whole blocks of ``body`` (block-aligned start) against manifest."""
    block_size = manifest["block_size"]
    total = manifest["total_size"]
    hashes = manifest["sha256_blocks"]
    pos = 0
    checked = 0
    i = start_block
    while pos < len(body):
        length = min(block_size, total - i * block_size)
        block = body[pos:pos + length]
        if len(block) != length:
            return False, i, f"short block at {i}: {len(block)}/{length}"
        if hashlib.sha256(block).hexdigest() != hashes[i]:
            return False, i, "sha256 mismatch"
        pos += length
        i += 1
        checked += 1
        if count is not None and checked >= count:
            break
    if count is not None and checked != count:
        return False, i, f"expected {count} blocks, checked {checked}"
    return True, i, f"verified {checked} blocks from block {start_block}"


# --------------------------------------------------------------------------- #
# test runner
# --------------------------------------------------------------------------- #

class Report:
    def __init__(self) -> None:
        self.checks: list[dict] = []
        self.started = time.time()

    def check(self, name: str, ok: bool, detail: str = "") -> bool:
        self.checks.append({"name": name, "ok": bool(ok), "detail": detail})
        marker = "PASS" if ok else "FAIL"
        print(f"[{marker}] {name}" + (f" -- {detail}" if detail and not ok else ""))
        if not ok and detail:
            print(f"        {detail}")
        return ok

    def section(self, title: str) -> None:
        print(f"\n=== {title} ===")

    def write_result(self, path: str | None) -> None:
        if not path:
            return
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


def reset_upstreams(ua: str, ub: str) -> None:
    for base in (ua, ub):
        admin_json(base, "/admin/faults/reset", body={})
        admin_json(base, "/admin/config", body={"throttle_bytes_per_sec": 0})


def main() -> int:
    parser = argparse.ArgumentParser(description="Gateway end-to-end self-test")
    parser.add_argument("--gateway", default=DEFAULT_GATEWAY)
    parser.add_argument("--upstream-a", default=DEFAULT_UPSTREAM_A)
    parser.add_argument("--upstream-b", default=DEFAULT_UPSTREAM_B)
    parser.add_argument("--result-file", default="/tmp/idg-selftest-result.json")
    parser.add_argument("--keep-faults", action="store_true",
                        help="do not reset faults at start/end (debug)")
    args = parser.parse_args()

    report = Report()
    gw, ua, ub = args.gateway.rstrip("/"), args.upstream_a.rstrip("/"), args.upstream_b.rstrip("/")
    print(f"gateway={gw}\nupstream-a={ua}\nupstream-b={ub}")

    # ---- wait for services -------------------------------------------------
    report.section("0. 服务就绪与清单获取")
    if not wait_health(gw, "/healthz"):
        print(f"FATAL: gateway not healthy at {gw}")
        return 2
    if not wait_health(ua, "/admin/healthz"):
        print(f"FATAL: upstream-a not healthy at {ua}")
        return 2
    if not wait_health(ub, "/admin/healthz"):
        print(f"FATAL: upstream-b not healthy at {ub}")
        return 2

    status, manifest = admin_json(ua, "/admin/manifest")
    report.check("从上游 A 取得镜像清单", status == 200 and "sha256_blocks" in manifest,
                 f"status={status}")
    if status != 200:
        report.write_result(args.result_file)
        return 2

    block_size = manifest["block_size"]
    total = manifest["total_size"]
    n_blocks = len(manifest["sha256_blocks"])
    image_path = manifest["image_path"]
    print(f"fixture: {image_path} total={total} block_size={block_size} blocks={n_blocks}")
    report.check("夹具块数与故障块索引相容", n_blocks > BLOCK_BOTH_FAIL + 2,
                 f"n_blocks={n_blocks}")

    if not args.keep_faults:
        reset_upstreams(ua, ub)

    # ---- scenario 0: manifest validation -----------------------------------
    report.section("1. 清单校验（400/422）")
    valid_payload = {
        "image_path": image_path, "total_size": total, "block_size": block_size,
        "sha256_blocks": manifest["sha256_blocks"], "offset": 0,
    }

    bad_count = dict(valid_payload, sha256_blocks=manifest["sha256_blocks"][:-1])
    st, _h, raw = http_request(gw, "POST", "/v1/download", body=bad_count)
    report.check("哈希条数与块数不符被拒绝", st == 400 and b"invalid_manifest" in raw,
                 f"status={st} body={raw[:200]!r}")

    bad_path = dict(valid_payload, image_path="../../etc/passwd")
    st, _h, raw = http_request(gw, "POST", "/v1/download", body=bad_path)
    report.check("路径穿越被拒绝", st == 400 and b"invalid_manifest" in raw,
                 f"status={st} body={raw[:200]!r}")

    bad_offset = dict(valid_payload, offset=total)
    st, _h, raw = http_request(gw, "POST", "/v1/download", body=bad_offset)
    report.check("offset==total 被拒绝", st == 400 and b"invalid_manifest" in raw,
                 f"status={st} body={raw[:200]!r}")

    missing = {"image_path": image_path, "total_size": total}
    st, _h, _raw = http_request(gw, "POST", "/v1/download", body=missing)
    report.check("缺字段返回 422", st == 422, f"status={st}")

    st, _h, raw = http_request(gw, "GET", "/healthz")
    try:
        health = json.loads(raw.decode("utf-8"))
        n_up = len(health.get("upstreams", []))
    except Exception:
        n_up = -1
    report.check("健康检查列出两个上游", st == 200 and n_up == 2, f"status={st} upstreams={n_up}")

    # ---- scenario 1: cross-source repair + mutual complement --------------
    report.section("2. 跨源补块：断流/挂起/错块自动切换，两路坏块互相补齐")
    rules_a = [
        {"block": BLOCK_DROP_A, "mode": "drop"},
        {"block": BLOCK_STALL_A, "mode": "stall"},
        {"block": BLOCK_CORRUPT_A, "mode": "corrupt"},
    ]
    rules_b = [{"block": BLOCK_CORRUPT_B, "mode": "corrupt"}]
    st, body = admin_json(ua, "/admin/faults", body={"rules": rules_a})
    report.check("A 注入 drop/stall/corrupt 规则", st == 200 and body.get("ok"), f"{body}")
    st, body = admin_json(ub, "/admin/faults", body={"rules": rules_b})
    report.check("B 注入 corrupt 规则（块 7）", st == 200 and body.get("ok"), f"{body}")

    t0 = time.time()
    full = download_stream(gw, manifest, offset=0, timeout=120)
    elapsed = time.time() - t0
    report.check("整镜像下载 HTTP 200 且未截断",
                 full.status == 200 and not full.truncated and len(full.body) == total,
                 f"status={full.status} truncated={full.truncated} "
                 f"len={len(full.body)} expected={total} err={full.error} elapsed={elapsed:.1f}s")

    ok, idx, detail = verify_block_segment(full.body, manifest, start_block=0)
    report.check("落盘字节逐块 SHA-256 全部正确（端到端验签）", ok,
                 f"last_block={idx} {detail}")

    session = poll_session(gw, full.session_id or "", want_states=("completed",), tries=10)
    report.check("会话状态 completed", session is not None and session.get("state") == "completed",
                 f"session={session and session.get('state')}")
    if session:
        sources_map = session.get("block_sources", {})
        report.check(
            f"块{BLOCK_DROP_A}（A 断流）由 B 补齐",
            sources_map.get(str(BLOCK_DROP_A)) == "b",
            f"block_sources={sources_map.get(str(BLOCK_DROP_A))}",
        )
        report.check(
            f"块{BLOCK_STALL_A}（A 挂起超时）由 B 补齐",
            sources_map.get(str(BLOCK_STALL_A)) == "b",
            f"block_sources={sources_map.get(str(BLOCK_STALL_A))}",
        )
        report.check(
            f"块{BLOCK_CORRUPT_A}（A 错块）由 B 补齐",
            sources_map.get(str(BLOCK_CORRUPT_A)) == "b",
            f"attempts={[a for a in session.get('recent_attempts', []) if a.get('block') in (BLOCK_DROP_A, BLOCK_STALL_A, BLOCK_CORRUPT_A)]}",
        )
        report.check(
            f"块{BLOCK_CORRUPT_B}（B 错块）由 A 提供（互为补齐）",
            sources_map.get(str(BLOCK_CORRUPT_B)) == "a",
            f"block_sources={sources_map.get(str(BLOCK_CORRUPT_B))}",
        )
        failure_kinds = {(a.get("block"), a.get("source"), a.get("kind"))
                         for a in session.get("recent_attempts", []) if not a.get("ok")}
        report.check("失败尝试记录包含 timeout / bad_sha256 / network 类原因",
                     any(k[0] == BLOCK_STALL_A and k[2] == "timeout" for k in failure_kinds)
                     and any(k[0] == BLOCK_CORRUPT_A and k[2] == "bad_sha256" for k in failure_kinds),
                     f"kinds={sorted(failure_kinds)}")

    _sa, sa = admin_json(ua, "/admin/stats")
    _sb, sb = admin_json(ub, "/admin/stats")
    report.check("上游 A 确实观测到 drop/stall/corrupt 注入",
                 sa.get("drops", 0) >= 1 and sa.get("stalls", 0) >= 1 and sa.get("corruptions", 0) >= 1,
                 f"A stats={sa}")
    # B's corrupt block 7 is never needed by the gateway because A serves
    # block 7 correctly (that is the mutual-complement path); prove the
    # injection itself really produces a bad block via a direct Range call.
    b7_start = BLOCK_CORRUPT_B * block_size
    _st7, _cr7, b7_data = range_reference(ub, image_path, b7_start, b7_start + block_size)
    b7_hash_ok = hashlib.sha256(b7_data).hexdigest() == manifest["sha256_blocks"][BLOCK_CORRUPT_B]
    report.check("直连 B 的坏块 7 确实返回 SHA-256 不符的数据（错块注入生效）",
                 _st7 == 206 and len(b7_data) == block_size and not b7_hash_ok,
                 f"status={_st7} len={len(b7_data)} hash_match={b7_hash_ok}")
    _sb, sb = admin_json(ub, "/admin/stats")
    report.check("上游 B 计数到 corrupt 注入", sb.get("corruptions", 0) >= 1, f"B stats={sb}")

    reset_upstreams(ua, ub)

    # ---- scenario 2: intra-block resume -----------------------------------
    report.section("3. 块内续读：非对齐起读 + 块内中断后用新偏移续读")
    ref_full_tail_status, ref_cr, ref_tail = range_reference(ua, image_path, INTRA_OFFSET, total)
    report.check("直连上游取参考切片 [offset,total)",
                 ref_full_tail_status == 206 and len(ref_tail) == total - INTRA_OFFSET,
                 f"status={ref_full_tail_status} cr={ref_cr} len={len(ref_tail)}")

    unaligned = download_stream(gw, manifest, offset=INTRA_OFFSET, timeout=120)
    report.check(
        f"非对齐偏移 {INTRA_OFFSET}（块内）整段下载与参考字节完全一致",
        unaligned.status == 200 and not unaligned.truncated
        and len(unaligned.body) == total - INTRA_OFFSET and unaligned.body == ref_tail,
        f"status={unaligned.status} len={len(unaligned.body)} truncated={unaligned.truncated} err={unaligned.error}",
    )

    # Abort after PARTIAL_READ bytes, still inside block 0.
    part = download_stream(gw, manifest, offset=INTRA_OFFSET, max_bytes=PARTIAL_READ, timeout=30)
    report.check(
        f"块内读取 {PARTIAL_READ} 字节后主动断开",
        part.status == 200 and len(part.body) == PARTIAL_READ and part.session_id is not None,
        f"status={part.status} len={len(part.body)} sid={part.session_id}",
    )
    ref_prefix_status, _cr, ref_prefix = range_reference(
        ua, image_path, INTRA_OFFSET, INTRA_OFFSET + PARTIAL_READ)
    report.check("已收到的块内前缀与镜像对应字节一致",
                 ref_prefix_status == 206 and part.body == ref_prefix,
                 f"ref_status={ref_prefix_status}")

    aborted_session = poll_session(gw, part.session_id or "", want_states=("canceled",), tries=30)
    report.check("断开后网关会话标记 canceled",
                 aborted_session is not None and aborted_session.get("state") == "canceled",
                 f"session={aborted_session and aborted_session.get('state')}")

    new_offset = INTRA_OFFSET + len(part.body)  # client-computed resume offset
    report.check("新偏移仍落在块内（验证块内续读）",
                 new_offset // block_size == INTRA_OFFSET // block_size
                 and new_offset % block_size != 0,
                 f"new_offset={new_offset} block={new_offset // block_size}")

    resumed = download_stream(gw, manifest, offset=new_offset, timeout=120)
    ref_resume_status, _cr, ref_resume = range_reference(ua, image_path, new_offset, total)
    report.check(
        "用原清单 + 块内新偏移续读， remainder 与参考字节完全一致",
        resumed.status == 200 and not resumed.truncated
        and len(resumed.body) == total - new_offset and resumed.body == ref_resume
        and ref_resume_status == 206,
        f"status={resumed.status} len={len(resumed.body)} expected={total - new_offset} "
        f"truncated={resumed.truncated} err={resumed.error} ref={ref_resume_status}",
    )

    # ---- scenario 3: both sources fail -> incomplete -> resume --------------
    report.section("4. 两路同块失败：识别未完、取新偏移、原清单续读补齐")
    fail_block = BLOCK_BOTH_FAIL
    fail_offset = fail_block * block_size
    st, body = admin_json(ua, "/admin/faults",
                           body={"rules": [{"block": fail_block, "mode": "corrupt"}]})
    report.check("A 对块 %d 注入错块" % fail_block, st == 200 and body.get("ok"), f"{body}")
    st, body = admin_json(ub, "/admin/faults",
                           body={"rules": [{"block": fail_block, "mode": "corrupt"}]})
    report.check("B 对块 %d 注入错块（两路同块皆坏）" % fail_block,
                 st == 200 and body.get("ok"), f"{body}")

    failed_dl = download_stream(gw, manifest, offset=0, timeout=120)
    expected_before_fail = fail_offset  # blocks [0, fail_block) emitted
    report.check(
        "失败前已收到且仅收到 %d 字节（%d 个完整块）" % (expected_before_fail, fail_block),
        failed_dl.status == 200 and len(failed_dl.body) == expected_before_fail,
        f"status={failed_dl.status} len={len(failed_dl.body)} expected={expected_before_fail} "
        f"truncated={failed_dl.truncated} err={failed_dl.error}",
    )
    report.check("装机端识别下载未完（短读/连接中断标志）",
                 failed_dl.truncated or len(failed_dl.body) < failed_dl.expected_length,
                 f"truncated={failed_dl.truncated} error={failed_dl.error} "
                 f"content_length={failed_dl.expected_length}",
    )
    ok, idx, detail = verify_block_segment(failed_dl.body, manifest, start_block=0,
                                            count=fail_block)
    report.check("失败前收到的块全部验签正确", ok, detail)

    fail_session = poll_session(gw, failed_dl.session_id or "", want_states=("failed",), tries=40)
    report.check("会话状态 failed 且定位失败块",
                 fail_session is not None and fail_session.get("state") == "failed"
                 and fail_session.get("failed_block") == fail_block,
                 f"session={fail_session}")
    resume_offset = (fail_session or {}).get("resume_offset")
    report.check(
        "网关给出新偏移 resume_offset == 已收字节数 == %d" % fail_offset,
        resume_offset == fail_offset and resume_offset == len(failed_dl.body),
        f"resume_offset={resume_offset} received={len(failed_dl.body)}",
    )
    failures = ((fail_session or {}).get("error") or {}).get("failures", [])
    report.check("两路各有一条坏块失败记录（bad_sha256）",
                 len(failures) == 2
                 and {f.get("source") for f in failures} == {"a", "b"}
                 and all(f.get("kind") == "bad_sha256" for f in failures),
                 f"failures={failures}")

    # Repair the upstreams, then resume with the ORIGINAL manifest + new offset.
    reset_upstreams(ua, ub)
    time.sleep(0.3)
    resumed_tail = download_stream(gw, manifest, offset=resume_offset, timeout=120)
    report.check(
        "故障解除后用原清单 + 新偏移续读成功且未截断",
        resumed_tail.status == 200 and not resumed_tail.truncated
        and len(resumed_tail.body) == total - resume_offset,
        f"status={resumed_tail.status} len={len(resumed_tail.body)} "
        f"expected={total - resume_offset} err={resumed_tail.error}",
    )
    ok, idx, detail = verify_block_segment(
        resumed_tail.body, manifest, start_block=fail_block)
    report.check("续读部分逐块 SHA-256 全部正确", ok, detail)

    st, _cr, ref_tail = range_reference(ua, image_path, resume_offset, total)
    report.check("续读字节与上游参考尾部完全一致",
                 st == 206 and resumed_tail.body == ref_tail,
                 f"ref_status={st} ref_len={len(ref_tail)} got_len={len(resumed_tail.body)}")

    # Assemble the two transfers into the complete image and verify every block.
    assembled = failed_dl.body + resumed_tail.body
    ok, idx, detail = verify_block_segment(assembled, manifest, start_block=0)
    report.check("首段+续段拼接后构成完整镜像（全部 %d 块验签）" % n_blocks,
                 ok and len(assembled) == total,
                 f"len={len(assembled)} total={total} {detail}")

    # ---- scenario 4: disconnect stops upstream fetch ----------------------
    report.section("5. 装机端断开后网关停止回源")
    reset_upstreams(ua, ub)
    admin_json(ua, "/admin/stats/reset", body={})
    st, _b = admin_json(ua, "/admin/config", body={"throttle_bytes_per_sec": 100_000})
    report.check("A 限速 100KB/s 以拉长块传输", st == 200, f"{st}")

    sid4, _h = open_download_then_close(gw, manifest, offset=0)
    report.check("已建立下载并取得会话 ID", bool(sid4), f"sid={sid4}")

    # Wait until the throttled upstream actually received the block request.
    saw_request = False
    stats: dict = {}
    for _ in range(50):
        _st, stats = admin_json(ua, "/admin/stats")
        if stats.get("range_requests", 0) >= 1:
            saw_request = True
            break
        time.sleep(0.1)
    report.check("断开前 A 已收到 Range 块请求", saw_request, f"stats={stats}")

    # The connection was already closed inside open_download_then_close.
    time.sleep(1.0)  # let cancellation propagate
    active_zero = False
    stats_after = None
    for _ in range(40):
        _st, stats_after = admin_json(ua, "/admin/stats")
        if stats_after.get("active", 0) == 0:
            active_zero = True
            break
        time.sleep(0.2)
    report.check("断开后 A 在途请求归零（连接已取消）", active_zero, f"stats={stats_after}")

    _st, snap1 = admin_json(ua, "/admin/stats")
    time.sleep(2.0)
    _st, snap2 = admin_json(ua, "/admin/stats")
    report.check("观察 2s 内 A 不再产生新的块请求/字节",
                 snap2.get("range_requests") == snap1.get("range_requests")
                 and snap2.get("bytes_served") == snap1.get("bytes_served"),
                 f"snap1={snap1} snap2={snap2}")

    canceled_session = poll_session(gw, sid4 or "", want_states=("canceled",), tries=20)
    report.check("网关记录该会话 canceled",
                 canceled_session is not None and canceled_session.get("state") == "canceled",
                 f"session={canceled_session and canceled_session.get('state')}")

    # cleanup
    reset_upstreams(ua, ub)

    # ---- summary ------------------------------------------------------------
    passed = sum(1 for c in report.checks if c["ok"])
    failed = sum(1 for c in report.checks if not c["ok"])
    print("\n" + "=" * 72)
    print(f"自测汇总: {passed} passed, {failed} failed, "
          f"{len(report.checks)} checks, {time.time() - report.started:.1f}s")
    print("=" * 72)
    report.write_result(args.result_file)
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
