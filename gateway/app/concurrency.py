"""Per-upstream concurrency limits shared by 装机 (install) and 巡检 (inspection).

Each upstream gets a bounded pool of 回源 slots. Both the streaming download
path and the repair-list inspection path acquire slots here, so a single
configurable cap applies to every traffic class hitting one source.

Priority rule: when a source has a queued install (装机) fetch, the next freed
slot is handed to an install waiter before inspection (巡检) waiters, even if
the inspection coroutine arrived first. This is implemented with two FIFO
queues per source and one condition variable; fairness between traffic
classes is FIFO inside each queue, and install is strictly preferred across
queues.
"""

from __future__ import annotations

import asyncio
import contextlib
import enum
import logging
from dataclasses import dataclass

log = logging.getLogger("gateway.concurrency")


class TrafficClass(str, enum.Enum):
    INSTALL = "install"        # 装机取块
    INSPECTION = "inspection"  # 巡检校验


@dataclass
class _SourcePool:
    name: str
    limit: int
    in_use: int = 0
    install_waiters: int = 0
    inspection_waiters: int = 0
    #: completed block fetches by traffic class (observability counters)
    used_install: int = 0
    used_inspection: int = 0
    #: times an install waiter overtook queued inspection waiters
    priority_overshoots: int = 0

    def snapshot(self) -> dict:
        return {
            "source": self.name,
            "limit": self.limit,
            "in_use": self.in_use,
            "available": max(0, self.limit - self.in_use),
            "install_waiters": self.install_waiters,
            "inspection_waiters": self.inspection_waiters,
            "used_install": self.used_install,
            "used_inspection": self.used_inspection,
            "priority_overshoots": self.priority_overshoots,
        }


class ConcurrencyManager:
    """One bounded slot pool per upstream, with install-first scheduling."""

    def __init__(self, limits: dict[str, int]) -> None:
        self._pools: dict[str, _SourcePool] = {
            name: _SourcePool(name=name, limit=limit) for name, limit in limits.items()
        }
        self._conds: dict[str, asyncio.Condition] = {
            name: asyncio.Condition() for name in limits
        }

    def limit_for(self, source_name: str) -> int:
        return self._pools[source_name].limit

    @contextlib.asynccontextmanager
    async def slot(self, source_name: str, traffic: TrafficClass):
        """Acquire one 回源 slot of ``source_name`` for ``traffic``.

        Install waiters are always woken before inspection waiters when a
        slot becomes free. The slot is released on every exit path, including
        cancellation (client disconnect), so an abandoned inspection can
        never leak upstream capacity.
        """
        pool = self._pools[source_name]
        cond = self._conds[source_name]
        overtaken = False
        async with cond:
            if traffic is TrafficClass.INSTALL:
                pool.install_waiters += 1
                try:
                    await cond.wait_for(lambda: pool.in_use < pool.limit)
                except BaseException:
                    pool.install_waiters -= 1
                    raise
                pool.install_waiters -= 1
            else:
                pool.inspection_waiters += 1
                try:
                    # Only take a free slot when no install fetch is queued
                    # for this source: 装机取块排队时，下一个名额先给装机.
                    while pool.in_use >= pool.limit or pool.install_waiters > 0:
                        if pool.in_use < pool.limit and pool.install_waiters > 0 and not overtaken:
                            overtaken = True
                        await cond.wait()
                except BaseException:
                    pool.inspection_waiters -= 1
                    raise
                pool.inspection_waiters -= 1
                if overtaken:
                    pool.priority_overshoots += 1

            pool.in_use += 1
            if traffic is TrafficClass.INSTALL:
                pool.used_install += 1
            else:
                pool.used_inspection += 1
            log.debug(
                "slot acquired source=%s traffic=%s in_use=%d/%d waiters(i=%d,r=%d)",
                source_name, traffic.value, pool.in_use, pool.limit,
                pool.install_waiters, pool.inspection_waiters,
            )

        try:
            yield
        finally:
            async with cond:
                pool.in_use -= 1
                # Wake everyone; inspection waiters re-check the
                # install_waiters predicate and go back to sleep if needed.
                cond.notify_all()
            log.debug("slot released source=%s in_use=%d/%d",
                      source_name, pool.in_use, pool.limit)

    def snapshot(self) -> dict:
        return {
            "pools": [pool.snapshot() for pool in self._pools.values()],
            "total_in_use": sum(p.in_use for p in self._pools.values()),
            "total_limit": sum(p.limit for p in self._pools.values()),
        }
