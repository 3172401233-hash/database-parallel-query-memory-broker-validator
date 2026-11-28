"""Memory grant broker for parallel query execution.

This module is a *simulation* of the admission-control and recovery
decisions a query coordinator would make. It never executes real
queries or allocates real memory; it only tracks accounting state.

Key safety rule: memory that executing operators already reported as
``used`` is never silently reclaimed. When a worker crashes, only the
*unused* portion of its grants is returned to the pool immediately;
the used portion stays charged against the budget (as "leaked") until
the owning query is cancelled or reports the memory as released. This
prevents the naive "release everything" behaviour that would let the
sum of grants drop below the memory still occupied by running
operators.
"""

import json
from dataclasses import dataclass
from enum import Enum
from typing import Dict, List, Optional, Tuple


class Decision(str, Enum):
    """Outcome of a grant request."""

    APPROVE = "approve"
    WAIT = "wait"
    RECLAIM = "reclaim"


@dataclass
class Grant:
    """An approved memory grant for one (query, worker) pair."""

    query_id: str
    worker_id: str
    amount: int
    used: int = 0
    priority: int = 0
    seq: int = 0
    revoked: bool = False

    @property
    def held(self) -> int:
        """Memory still charged against the budget for this grant.

        A revoked grant (its worker crashed) only keeps charging the
        portion operators had already used; the unused headroom was
        reclaimed by the broker.
        """
        return self.used if self.revoked else self.amount


@dataclass
class WaitRequest:
    """A queued grant request waiting for free memory."""

    query_id: str
    worker_id: str
    amount: int
    priority: int
    seq: int
    arrived_at: int

    def effective_priority(self, now: int, aging_interval: int) -> int:
        """Priority boosted by waiting time to prevent starvation."""
        age = max(0, now - self.arrived_at)
        boost = age // aging_interval if aging_interval > 0 else 0
        return self.priority + boost


@dataclass
class RecoveryAction:
    """A single action emitted by failure handling or log recovery."""

    kind: str
    query_id: Optional[str] = None
    worker_id: Optional[str] = None
    amount: int = 0
    reason: str = ""


class GrantBroker:
    """Coordinates memory grants across queries and workers.

    Parameters
    ----------
    total_memory:
        Total memory budget (abstract units) shared by all queries.
    aging_interval:
        Number of logical clock ticks after which a waiting request
        gains +1 effective priority. ``0`` disables aging.
    log_path:
        Optional path to an append-only JSON-lines grant log used for
        crash recovery.
    """

    def __init__(self, total_memory, aging_interval=5, log_path=None):
        if total_memory <= 0:
            raise ValueError("total_memory must be positive")
        self.total_memory = total_memory
        self.aging_interval = aging_interval
        self._grants: Dict[Tuple[str, str], Grant] = {}
        self._wait_queue: List[WaitRequest] = []
        self._workers: Dict[str, bool] = {}
        self._seq = 0
        self._clock = 0
        self._log_fh = open(log_path, "a", encoding="utf-8") if log_path else None

    # ------------------------------------------------------------------
    # accounting helpers
    # ------------------------------------------------------------------
    @property
    def held_total(self) -> int:
        return sum(g.held for g in self._grants.values())

    @property
    def used_total(self) -> int:
        return sum(g.used for g in self._grants.values())

    @property
    def free(self) -> int:
        return self.total_memory - self.held_total

    def _tick(self) -> None:
        self._clock += 1
        self._seq += 1

    def _log(self, event: dict) -> None:
        if self._log_fh is not None:
            self._log_fh.write(json.dumps(event, sort_keys=True) + "\n")
            self._log_fh.flush()

    def close(self) -> None:
        if self._log_fh is not None:
            self._log_fh.close()
            self._log_fh = None

    # ------------------------------------------------------------------
    # worker lifecycle
    # ------------------------------------------------------------------
    def register_worker(self, worker_id: str) -> None:
        self._workers[worker_id] = True
        self._log({"event": "worker_registered", "worker_id": worker_id})

    def worker_failed(self, worker_id: str) -> List[RecoveryAction]:
        """Handle a partial worker crash.

        Only the *unused* headroom of the crashed worker's grants is
        reclaimed. Memory already reported as used stays charged so the
        broker never drops total grants below memory still occupied by
        executing operators.
        """
        self._tick()
        self._workers[worker_id] = False
        self._log({"event": "worker_failed", "worker_id": worker_id})
        actions: List[RecoveryAction] = []
        for grant in self._grants.values():
            if grant.worker_id != worker_id or grant.revoked:
                continue
            grant.revoked = True
            reclaimed = grant.amount - grant.used
            if reclaimed > 0:
                actions.append(RecoveryAction(
                    kind="reclaim_unused",
                    query_id=grant.query_id,
                    worker_id=worker_id,
                    amount=reclaimed,
                    reason="worker crashed; unused headroom returned to pool",
                ))
            if grant.used > 0:
                actions.append(RecoveryAction(
                    kind="retain_leaked",
                    query_id=grant.query_id,
                    worker_id=worker_id,
                    amount=grant.used,
                    reason="used memory stays charged until query cancel",
                ))
        dropped = [w for w in self._wait_queue if w.worker_id == worker_id]
        self._wait_queue = [w for w in self._wait_queue if w.worker_id != worker_id]
        for waiter in dropped:
            actions.append(RecoveryAction(
                kind="drop_waiter",
                query_id=waiter.query_id,
                worker_id=worker_id,
                amount=waiter.amount,
                reason="waiting request targeted the crashed worker",
            ))
        self._process_wait_queue()
        return actions

    # ------------------------------------------------------------------
    # grant lifecycle
    # ------------------------------------------------------------------
    def request(self, query_id: str, worker_id: str, amount: int,
                priority: int = 0) -> Decision:
        """Request a grant; returns APPROVE or WAIT."""
        if amount <= 0:
            raise ValueError("amount must be positive")
        if amount > self.total_memory:
            raise ValueError("amount exceeds total memory budget")
        key = (query_id, worker_id)
        if key in self._grants:
            raise ValueError("duplicate active grant for %r" % (key,))
        if any(w.query_id == query_id and w.worker_id == worker_id
               for w in self._wait_queue):
            return Decision.WAIT  # idempotent duplicate request
        self._tick()
        waiter = WaitRequest(
            query_id=query_id,
            worker_id=worker_id,
            amount=amount,
            priority=priority,
            seq=self._seq,
            arrived_at=self._clock,
        )
        self._wait_queue.append(waiter)
        self._log({
            "event": "request",
            "query_id": query_id,
            "worker_id": worker_id,
            "amount": amount,
            "priority": priority,
        })
        approved = self._process_wait_queue()
        return Decision.APPROVE if key in approved else Decision.WAIT

    def _process_wait_queue(self) -> List[Tuple[str, str]]:
        """Approve waiters in (aged priority, arrival) order.

        A waiter that does not fit is skipped (smaller later requests
        may still be approved); aging guarantees skipped waiters
        eventually outrank fresh arrivals, preventing starvation.
        """
        approved: List[Tuple[str, str]] = []
        while True:
            self._wait_queue.sort(
                key=lambda w: (
                    -w.effective_priority(self._clock, self.aging_interval),
                    w.seq,
                )
            )
            progressed = False
            for waiter in list(self._wait_queue):
                if not self._workers.get(waiter.worker_id, True):
                    continue
                if waiter.amount <= self.free:
                    self._wait_queue.remove(waiter)
                    self._grant(waiter)
                    approved.append((waiter.query_id, waiter.worker_id))
                    progressed = True
                    break
            if not progressed:
                break
        return approved

    def _grant(self, waiter: WaitRequest) -> None:
        key = (waiter.query_id, waiter.worker_id)
        self._grants[key] = Grant(
            query_id=waiter.query_id,
            worker_id=waiter.worker_id,
            amount=waiter.amount,
            priority=waiter.priority,
            seq=waiter.seq,
        )
        self._log({
            "event": "grant",
            "query_id": waiter.query_id,
            "worker_id": waiter.worker_id,
            "amount": waiter.amount,
            "priority": waiter.priority,
        })

    def release(self, query_id: str, worker_id: str) -> bool:
        """Release a grant. Idempotent: duplicate releases return False."""
        key = (query_id, worker_id)
        grant = self._grants.pop(key, None)
        if grant is None:
            self._log({
                "event": "release_duplicate",
                "query_id": query_id,
                "worker_id": worker_id,
            })
            return False
        self._log({
            "event": "release",
            "query_id": query_id,
            "worker_id": worker_id,
            "amount": grant.amount,
        })
        self._process_wait_queue()
        return True

    def record_usage(self, query_id: str, worker_id: str, used: int) -> None:
        """Record how much of a grant executing operators actually use."""
        grant = self._grants.get((query_id, worker_id))
        if grant is None:
            raise KeyError("no active grant for (%r, %r)" % (query_id, worker_id))
        if used < 0 or used > grant.amount:
            raise ValueError("used must be within [0, grant amount]")
        grant.used = used
        self._log({
            "event": "usage",
            "query_id": query_id,
            "worker_id": worker_id,
            "used": used,
        })

    def cancel_query(self, query_id: str) -> List[RecoveryAction]:
        """Cancel a query: release all its grants and queued requests."""
        self._tick()
        actions: List[RecoveryAction] = []
        for key in [k for k in self._grants if k[0] == query_id]:
            grant = self._grants.pop(key)
            actions.append(RecoveryAction(
                kind="reclaim_cancel",
                query_id=query_id,
                worker_id=key[1],
                amount=grant.held,
                reason="query cancelled",
            ))
        dropped = [w for w in self._wait_queue if w.query_id == query_id]
        self._wait_queue = [w for w in self._wait_queue
                            if w.query_id != query_id]
        for waiter in dropped:
            actions.append(RecoveryAction(
                kind="drop_waiter",
                query_id=query_id,
                worker_id=waiter.worker_id,
                amount=waiter.amount,
                reason="query cancelled while waiting",
            ))
        self._log({"event": "cancel", "query_id": query_id})
        self._process_wait_queue()
        return actions

    # ------------------------------------------------------------------
    # introspection (the "output" of the broker)
    # ------------------------------------------------------------------
    def safe_grants(self) -> List[Grant]:
        """Grants that are safe to keep: live worker, used <= amount."""
        return [
            g for g in sorted(self._grants.values(), key=lambda g: g.seq)
            if not g.revoked
            and self._workers.get(g.worker_id, True)
            and g.used <= g.amount
        ]

    def wait_order(self) -> List[WaitRequest]:
        """Waiting requests in the order they will be considered."""
        return sorted(
            self._wait_queue,
            key=lambda w: (
                -w.effective_priority(self._clock, self.aging_interval),
                w.seq,
            ),
        )

    # ------------------------------------------------------------------
    # recovery from the persisted grant log
    # ------------------------------------------------------------------
    @classmethod
    def recover(cls, total_memory: int, log_path: str,
                aging_interval: int = 5
                ) -> Tuple["GrantBroker", List[RecoveryAction]]:
        """Rebuild broker state by replaying the persisted grant log.

        Duplicate releases in the log are ignored; worker failures
        re-run the conservative reclaim. Returns the recovered broker
        plus the list of recovery actions taken during replay.
        """
        broker = cls(total_memory, aging_interval=aging_interval)
        actions: List[RecoveryAction] = []
        with open(log_path, "r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                event = json.loads(line)
                kind = event.get("event")
                if kind == "worker_registered":
                    broker._workers[event["worker_id"]] = True
                elif kind == "request":
                    broker._tick()
                    key = (event["query_id"], event["worker_id"])
                    if key in broker._grants or any(
                            w.query_id == key[0] and w.worker_id == key[1]
                            for w in broker._wait_queue):
                        continue  # duplicate request already reflected
                    broker._wait_queue.append(WaitRequest(
                        query_id=key[0],
                        worker_id=key[1],
                        amount=event["amount"],
                        priority=event.get("priority", 0),
                        seq=broker._seq,
                        arrived_at=broker._clock,
                    ))
                elif kind == "grant":
                    key = (event["query_id"], event["worker_id"])
                    broker._wait_queue = [
                        w for w in broker._wait_queue
                        if (w.query_id, w.worker_id) != key
                    ]
                    broker._grants[key] = Grant(
                        query_id=key[0],
                        worker_id=key[1],
                        amount=event["amount"],
                        priority=event.get("priority", 0),
                        seq=broker._seq,
                    )
                elif kind == "release":
                    key = (event["query_id"], event["worker_id"])
                    if broker._grants.pop(key, None) is None:
                        actions.append(RecoveryAction(
                            kind="ignore_duplicate_release",
                            query_id=key[0],
                            worker_id=key[1],
                            reason="release event without matching grant",
                        ))
                elif kind == "release_duplicate":
                    actions.append(RecoveryAction(
                        kind="ignore_duplicate_release",
                        query_id=event.get("query_id"),
                        worker_id=event.get("worker_id"),
                        reason="duplicate release recorded in log",
                    ))
                elif kind == "usage":
                    grant = broker._grants.get(
                        (event["query_id"], event["worker_id"]))
                    if grant is not None:
                        grant.used = min(event["used"], grant.amount)
                elif kind == "cancel":
                    qid = event["query_id"]
                    for key in [k for k in broker._grants if k[0] == qid]:
                        broker._grants.pop(key)
                    broker._wait_queue = [
                        w for w in broker._wait_queue
                        if w.query_id != qid
                    ]
                elif kind == "worker_failed":
                    actions.extend(broker.worker_failed(event["worker_id"]))
        approved = broker._process_wait_queue()
        for qid, wid in approved:
            actions.append(RecoveryAction(
                kind="approve_waiter",
                query_id=qid,
                worker_id=wid,
                reason="waiter admitted after log replay",
            ))
        return broker, actions
