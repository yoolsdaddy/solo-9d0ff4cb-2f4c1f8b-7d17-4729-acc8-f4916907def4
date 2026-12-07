#!/usr/bin/env python3
"""Deterministic in-process tests for the shared per-upstream slot scheduler.

These exercise ``gateway.app.concurrency`` directly (no network) so the two
scheduling guarantees are proven without timing-dependent HTTP races:

* 巡检与装机共用每路上游可配置的回源并发上限；
* 同一路有装机取块排队时，下一个名额先给装机（FIFO within class, install
  strictly preferred across classes）；
* 等待方被取消（客户端断开）后名额立即释放，不死锁、不泄漏。
"""

from __future__ import annotations

import argparse
import asyncio
import sys
import time
from pathlib import Path

# Allow running both from the repo root and with the gateway package on path
# inside the compose test image.
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "gateway"))

from app.concurrency import ConcurrencyManager, TrafficClass  # noqa: E402


class Report:
    def __init__(self) -> None:
        self.checks: list[tuple[str, bool, str]] = []

    def check(self, name: str, ok: bool, detail: str = "") -> bool:
        self.checks.append((name, bool(ok), detail))
        print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f" -- {detail}" if not ok and detail else ""))
        return ok


async def scenario_shared_cap(report: Report) -> None:
    """Inspection + install draws count against one shared per-source cap."""
    mgr = ConcurrencyManager({"a": 2, "b": 3})
    report.check("每路并发上限可分别配置", mgr.limit_for("a") == 2 and mgr.limit_for("b") == 3)

    async with mgr.slot("a", TrafficClass.INSPECTION):
        snap = {p["source"]: p for p in mgr.snapshot()["pools"]}
        report.check("巡检占用计入共享名额 (a in_use=1)", snap["a"]["in_use"] == 1
                     and snap["a"]["used_inspection"] == 1 and snap["a"]["used_install"] == 0)
        async with mgr.slot("a", TrafficClass.INSTALL):
            snap = {p["source"]: p for p in mgr.snapshot()["pools"]}
            report.check("装机与巡检共用同一池 (a in_use=2 达上限)",
                         snap["a"]["in_use"] == 2 and snap["a"]["used_install"] == 1)

            # Third draw must wait; release it from another task.
            order: list[str] = []

            async def late_draw(kind: TrafficClass, tag: str) -> None:
                async with mgr.slot("a", kind):
                    order.append(tag)

            waiter = asyncio.create_task(late_draw(TrafficClass.INSPECTION, "late-inspection"))
            await asyncio.sleep(0.05)
            report.check("池满时新回源排队等待", not waiter.done())

    async with mgr.slot("b", TrafficClass.INSTALL):
        pass
    await waiter
    snap = {p["source"]: p for p in mgr.snapshot()["pools"]}
    report.check("名额释放后排队方拿到名额且计数归位",
                 order == ["late-inspection"] and snap["a"]["in_use"] == 0
                 and snap["a"]["used_inspection"] == 2 and snap["b"]["used_install"] == 1)


async def scenario_install_priority(report: Report) -> None:
    """With one slot on source a, a queued install overtakes queued inspections."""
    mgr = ConcurrencyManager({"a": 1})
    order: list[str] = []

    async def draw(kind: TrafficClass, tag: str, hold: float) -> None:
        async with mgr.slot("a", kind):
            order.append(f"start-{tag}")
            await asyncio.sleep(hold)
            order.append(f"end-{tag}")

    # Holder occupies the only slot.
    holder = asyncio.create_task(draw(TrafficClass.INSPECTION, "holder", 0.30))
    await asyncio.sleep(0.05)
    # Two inspections queue first, then an install queues behind them.
    insp1 = asyncio.create_task(draw(TrafficClass.INSPECTION, "insp1", 0.05))
    insp2 = asyncio.create_task(draw(TrafficClass.INSPECTION, "insp2", 0.05))
    await asyncio.sleep(0.05)
    install = asyncio.create_task(draw(TrafficClass.INSTALL, "install", 0.05))
    await asyncio.sleep(0.05)

    snap = {p["source"]: p for p in mgr.snapshot()["pools"]}["a"]
    report.check("排队中可见 2 个巡检等待 + 1 个装机等待",
                 snap["inspection_waiters"] == 2 and snap["install_waiters"] == 1,
                 str(snap))

    await asyncio.gather(holder, insp1, insp2, install)

    # Expected slot order: holder -> install (priority) -> insp1 -> insp2.
    starts = [x for x in order if x.startswith("start-")]
    report.check("下一个名额先给装机（装机越过先到的巡检）",
                 starts == ["start-holder", "start-install", "start-insp1", "start-insp2"],
                 str(starts))

    snap = {p["source"]: p for p in mgr.snapshot()["pools"]}["a"]
    report.check("记录到巡检被装机让位的过冲计数 >=1",
                 snap["priority_overshoots"] >= 1, str(snap))

    # FIFO within the inspection class.
    report.check("同类内部 FIFO（insp1 先于 insp2）",
                 order.index("start-insp1") < order.index("start-insp2"))


async def scenario_cancel_releases(report: Report) -> None:
    """Canceling a queued waiter (client disconnect) must not leak the slot."""
    mgr = ConcurrencyManager({"a": 1})
    acquired = asyncio.Event()

    async def holder() -> None:
        async with mgr.slot("a", TrafficClass.INSTALL):
            acquired.set()
            await asyncio.sleep(0.25)

    async def queued_inspection() -> None:
        async with mgr.slot("a", TrafficClass.INSPECTION):
            pass

    h = asyncio.create_task(holder())
    await acquired.wait()
    q = asyncio.create_task(queued_inspection())
    await asyncio.sleep(0.05)
    report.check("取消前巡检在排队", not q.done())
    q.cancel()
    try:
        await q
    except asyncio.CancelledError:
        pass
    report.check("排队巡检取消后不死锁", q.cancelled())

    await h
    snap = {p["source"]: p for p in mgr.snapshot()["pools"]}["a"]
    report.check("持有者结束后名额完整释放 (in_use=0, 无残留等待)",
                 snap["in_use"] == 0 and snap["inspection_waiters"] == 0
                 and snap["install_waiters"] == 0, str(snap))

    # Slot must be immediately reusable.
    async with mgr.slot("a", TrafficClass.INSTALL):
        reusable = True
    report.check("释放后的名额可立即再次获取", reusable)


async def main_async() -> int:
    parser = argparse.ArgumentParser(description="Concurrency scheduler unit tests")
    parser.add_argument("--result-file", default="/tmp/idg-concurrency-result.json")
    args = parser.parse_args()
    report = Report()
    started = time.time()
    print("=== 1. 巡检/装机共享每路上限 ===")
    await scenario_shared_cap(report)
    print("\n=== 2. 同路装机排队时下一个名额先给装机 ===")
    await scenario_install_priority(report)
    print("\n=== 3. 等待方取消（断开）释放名额 ===")
    await scenario_cancel_releases(report)

    passed = sum(1 for _, ok, _ in report.checks if ok)
    failed = sum(1 for _, ok, _ in report.checks if not ok)
    print("\n" + "=" * 64)
    print(f"调度自测汇总: {passed} passed, {failed} failed, {len(report.checks)} checks")
    print("=" * 64)
    import json
    with open(args.result_file, "w", encoding="utf-8") as f:
        json.dump({
            "total": len(report.checks), "passed": passed, "failed": failed,
            "elapsed_seconds": round(time.time() - started, 2),
            "checks": [{"name": n, "ok": ok, "detail": d} for n, ok, d in report.checks],
        }, f, indent=2, ensure_ascii=False)
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    sys.exit(asyncio.run(main_async()))
