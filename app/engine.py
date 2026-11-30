"""Core state machine for the two-slot multicast hardware table.

Rules implemented (see README):
  * The switch has exactly HARDWARE_SLOTS (2) hardware table slots.
  * Three channels are pre-provisioned, each with its own subscriber ports.
  * The manager selects at most HARDWARE_SLOTS channels for acceleration and
    may re-select at any time without waiting for receipts.
  * An install occupies a slot from the moment the request is *accepted*
    (pending), not from the receipt. The slot is released only when the
    install fails or a withdraw is acknowledged as successful.
  * Whenever a slot becomes free, reconcile() backfills the currently selected
    channels that still need a table entry. Failed installs can be retried.
  * A channel is forwarded in hardware only when its install is confirmed and
    no withdraw is in progress; everything else is software-forwarded.
  * Every numbered packet is delivered exactly once to each subscriber port,
    and the per-port delivery path is queryable by (channel, seq).
"""
from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

HARDWARE_SLOTS = 2


class EngineError(Exception):
    def __init__(self, message: str, status_code: int = 400):
        super().__init__(message)
        self.status_code = status_code


class NotFoundError(EngineError):
    def __init__(self, message: str):
        super().__init__(message, 404)


class ConflictError(EngineError):
    def __init__(self, message: str):
        super().__init__(message, 409)


# table states
ABSENT = "absent"                  # no table entry, no slot held
INSTALLING = "installing"          # install accepted, receipt pending; slot held
INSTALLED = "installed"            # install acked; hardware forwarding
WITHDRAWING = "withdrawing"        # withdraw accepted, receipt pending; slot still held
INSTALL_FAILED = "install_failed"  # install acked as failed; slot released

# operation states
PENDING = "pending"
SUCCEEDED = "succeeded"
FAILED = "failed"

INSTALL = "install"
WITHDRAW = "withdraw"


@dataclass
class Operation:
    op_id: int
    channel: str
    kind: str
    state: str
    slot: int
    note: Optional[str]
    created_at: float
    updated_at: Optional[float] = None


@dataclass
class SlotLease:
    """A hardware slot held by a channel for the lifetime of one table entry."""
    channel: str
    install_op_id: int
    withdraw_op_id: Optional[int] = None


@dataclass
class ChannelState:
    channel: str
    subscribers: List[str]
    selected: bool = False
    table_state: str = ABSENT
    slot: Optional[int] = None
    install_op_id: Optional[int] = None
    last_install_op_id: Optional[int] = None  # includes failed ones, for retry
    last_withdraw_op_id: Optional[int] = None
    # set when a withdraw is requested while an install receipt is still pending;
    # the withdraw op is created automatically once the install succeeds
    withdraw_requested: bool = False


@dataclass
class PacketRecord:
    channel: str
    seq: int
    payload: str
    forwarding: str
    slot: Optional[int]
    receipts: List[Dict[str, object]]
    created_at: float = field(default_factory=time.time)


class MulticastEngine:
    def __init__(self, provisioned: Dict[str, List[str]], slot_count: int = HARDWARE_SLOTS):
        self._lock = threading.RLock()
        self.slot_count = slot_count
        self.channels: Dict[str, ChannelState] = {
            ch: ChannelState(channel=ch, subscribers=list(ports))
            for ch, ports in provisioned.items()
        }
        # selection order drives deterministic backfill order
        self._selected_order: List[str] = []
        self.slots: Dict[int, Optional[SlotLease]] = {i: None for i in range(slot_count)}
        self.operations: Dict[int, Operation] = {}
        self.packets: Dict[Tuple[str, int], PacketRecord] = {}
        self.events: List[Dict[str, object]] = []
        self._next_op_id = 1

    # ------------------------------------------------------------------ utils
    def _log(self, kind: str, **detail: object) -> None:
        self.events.append({"ts": time.time(), "kind": kind, **detail})
        # keep the in-memory log bounded
        if len(self.events) > 1000:
            del self.events[: len(self.events) - 1000]

    def _check_invariants(self) -> None:
        """Internal consistency checks; run after every mutation."""
        leases = [l for l in self.slots.values() if l is not None]
        assert len(leases) <= self.slot_count, "more leases than slots"
        leased_channels = [l.channel for l in leases]
        assert len(leased_channels) == len(set(leased_channels)), "channel holds >1 slot"
        for ch in self.channels.values():
            lease = self.slots[ch.slot] if ch.slot is not None else None
            if ch.table_state in (INSTALLING, INSTALLED, WITHDRAWING):
                assert ch.slot is not None and lease is not None
                assert lease.channel == ch.channel
            else:
                assert ch.slot is None, f"{ch.channel} holds slot in state {ch.table_state}"
        for op in self.operations.values():
            if op.state == PENDING:
                lease = self.slots[op.slot]
                assert lease is not None and lease.channel == op.channel

    def _free_slots(self) -> List[int]:
        return [idx for idx, lease in sorted(self.slots.items()) if lease is None]

    def _channel_view(self, ch: ChannelState) -> Dict[str, object]:
        active_op: Optional[int] = None
        if ch.table_state == INSTALLING:
            active_op = ch.install_op_id
        elif ch.table_state == WITHDRAWING:
            active_op = ch.last_withdraw_op_id
        forwarding = self._forwarding_decision(ch)
        return {
            "channel": ch.channel,
            "subscribers": list(ch.subscribers),
            "selected": ch.selected,
            "table_state": ch.table_state,
            "op_id": active_op,
            "slot": ch.slot,
            "forwarding": forwarding,
            "installed": ch.table_state == INSTALLED,
            "withdrawing": ch.table_state == WITHDRAWING,
            "withdraw_requested": ch.withdraw_requested,
        }

    @staticmethod
    def _forwarding_decision(ch: ChannelState) -> str:
        # hardware only after a confirmed install and while no withdraw is pending
        return "hardware" if ch.table_state == INSTALLED else "software"

    def _op_view(self, op: Operation) -> Dict[str, object]:
        return {
            "op_id": op.op_id,
            "channel": op.channel,
            "kind": op.kind,
            "state": op.state,
            "slot": op.slot,
            "note": op.note,
            "created_at": op.created_at,
            "updated_at": op.updated_at,
        }

    # ------------------------------------------------------------- allocation
    def _new_op(self, channel: str, kind: str, slot: int) -> Operation:
        op = Operation(
            op_id=self._next_op_id,
            channel=channel,
            kind=kind,
            state=PENDING,
            slot=slot,
            note=None,
            created_at=time.time(),
        )
        self._next_op_id += 1
        self.operations[op.op_id] = op
        return op

    def _start_install(self, ch: ChannelState) -> Operation:
        """Accept an install: allocate a slot immediately and create a pending op."""
        free = self._free_slots()
        if not free:  # caller is expected to check
            raise ConflictError(f"no free slot for install of {ch.channel}")
        slot = free[0]
        op = self._new_op(ch.channel, INSTALL, slot)
        self.slots[slot] = SlotLease(channel=ch.channel, install_op_id=op.op_id)
        ch.table_state = INSTALLING
        ch.slot = slot
        ch.install_op_id = op.op_id
        ch.last_install_op_id = op.op_id
        self._log("install_accepted", channel=ch.channel, op_id=op.op_id, slot=slot)
        return op

    def reconcile(self) -> List[int]:
        """Backfill free slots with selected channels still needing a table entry.

        A channel whose latest install failed is skipped here; it is retried
        explicitly (POST /channels/{id}/retry) or by re-selecting it.
        """
        with self._lock:
            started: List[int] = []
            for cid in self._selected_order:
                if not self._free_slots():
                    break
                ch = self.channels[cid]
                if not ch.selected:
                    continue  # de-selected channels must never be backfilled
                if ch.table_state in (INSTALLING, INSTALLED, WITHDRAWING):
                    continue  # already holds a slot / entry in flight
                if ch.table_state == INSTALL_FAILED:
                    continue  # wait for explicit retry or re-selection
                op = self._start_install(ch)
                started.append(op.op_id)
            self._check_invariants()
            return started

    # ---------------------------------------------------------------- selection
    def select(self, channel_ids: List[str]) -> Dict[str, object]:
        with self._lock:
            if len(channel_ids) > self.slot_count:
                raise EngineError(
                    f"at most {self.slot_count} channels may be selected, got {len(channel_ids)}"
                )
            unknown = [c for c in channel_ids if c not in self.channels]
            if unknown:
                raise NotFoundError(f"unknown channel(s): {', '.join(unknown)}")
            if len(set(channel_ids)) != len(channel_ids):
                raise EngineError("duplicate channels in selection")

            new_set = set(channel_ids)
            for cid, ch in self.channels.items():
                ch.selected = cid in new_set
                if ch.selected:
                    # re-selection cancels a withdraw deferred while the install
                    # receipt was still pending (an already-issued withdraw op
                    # cannot be cancelled and will simply backfill on completion)
                    ch.withdraw_requested = False
                # re-selection is an explicit retry intent for failed installs
                if ch.selected and ch.table_state == INSTALL_FAILED:
                    ch.table_state = ABSENT
                    ch.slot = None
            self._selected_order = list(channel_ids)
            self._log("selection_changed", channels=list(channel_ids))

            # channels no longer selected but installed (or installing) get withdrawn
            for ch in self.channels.values():
                if not ch.selected and ch.table_state in (INSTALLED, INSTALLING):
                    self._request_withdraw(ch)
            started = self.reconcile()
            self._check_invariants()
            return {"selection": list(channel_ids), "installs_started": started}

    def _start_withdraw(self, ch: ChannelState) -> Operation:
        """Accept a withdraw. The slot stays occupied until the receipt arrives."""
        if ch.slot is None:
            raise ConflictError(f"channel {ch.channel} holds no slot")
        if ch.table_state == WITHDRAWING:
            raise ConflictError(f"channel {ch.channel} already has a pending withdraw")
        op = self._new_op(ch.channel, WITHDRAW, ch.slot)
        lease = self.slots[ch.slot]
        assert lease is not None and lease.channel == ch.channel
        lease.withdraw_op_id = op.op_id
        ch.table_state = WITHDRAWING
        ch.last_withdraw_op_id = op.op_id
        self._log("withdraw_accepted", channel=ch.channel, op_id=op.op_id, slot=ch.slot)
        return op

    def _request_withdraw(self, ch: ChannelState) -> Operation:
        """Withdraw an installed entry; if the install receipt is still pending,
        record the intent and start the withdraw automatically after it succeeds."""
        if ch.table_state == INSTALLING:
            ch.withdraw_requested = True
            self._log("withdraw_deferred", channel=ch.channel, install_op_id=ch.install_op_id)
            return self.operations[ch.install_op_id]  # type: ignore[arg-type]
        return self._start_withdraw(ch)

    def withdraw(self, channel_id: str) -> Dict[str, object]:
        """Manual withdraw (also happens automatically on de-selection).

        The channel is removed from the acceleration selection so reconcile
        will never re-install it; re-select it to accelerate again later.
        For an INSTALLING channel the withdraw is deferred until the install
        receipt; the in-flight install op is returned for reference.
        """
        with self._lock:
            ch = self.channels.get(channel_id)
            if ch is None:
                raise NotFoundError(f"unknown channel: {channel_id}")
            if ch.table_state not in (INSTALLED, INSTALLING):
                raise ConflictError(
                    f"channel {channel_id} is {ch.table_state}, nothing to withdraw"
                )
            ch.selected = False
            if channel_id in self._selected_order:
                self._selected_order.remove(channel_id)
            op = self._request_withdraw(ch)
            self._check_invariants()
            return self._op_view(op)

    # -------------------------------------------------------------------- acks
    def acknowledge(self, op_id: int, success: bool, note: Optional[str] = None) -> Dict[str, object]:
        with self._lock:
            op = self.operations.get(op_id)
            if op is None:
                raise NotFoundError(f"unknown operation: {op_id}")
            if op.state != PENDING:
                raise ConflictError(f"operation {op_id} already {op.state}")
            ch = self.channels[op.channel]
            op.state = SUCCEEDED if success else FAILED
            op.note = note
            op.updated_at = time.time()

            backfilled: List[int] = []
            if op.kind == INSTALL:
                if success:
                    ch.table_state = INSTALLED  # lease stays; hardware now active
                    self._log("install_succeeded", channel=ch.channel, op_id=op_id, slot=op.slot)
                    # a withdraw requested while the install was pending now takes effect
                    if ch.withdraw_requested:
                        ch.withdraw_requested = False
                        self._start_withdraw(ch)
                else:
                    # failed install releases the slot immediately
                    self._release_slot(op.slot, ch.channel)
                    ch.table_state = INSTALL_FAILED
                    ch.slot = None
                    ch.install_op_id = None
                    ch.withdraw_requested = False
                    self._log("install_failed", channel=ch.channel, op_id=op_id, slot=op.slot)
                    backfilled = self.reconcile()
            else:  # WITHDRAW
                if success:
                    self._release_slot(op.slot, ch.channel)
                    ch.table_state = ABSENT
                    ch.slot = None
                    ch.install_op_id = None
                    self._log("withdraw_succeeded", channel=ch.channel, op_id=op_id, slot=op.slot)
                    backfilled = self.reconcile()
                else:
                    # withdraw failed: table entry stays in hardware, slot stays held
                    ch.table_state = INSTALLED
                    self._log("withdraw_failed", channel=ch.channel, op_id=op_id, slot=op.slot)
            self._check_invariants()
            return {"operation": self._op_view(op), "backfilled_op_ids": backfilled}

    def _release_slot(self, slot: int, channel: str) -> None:
        lease = self.slots[slot]
        assert lease is not None and lease.channel == channel, "slot lease mismatch"
        self.slots[slot] = None

    def retry_install(self, channel_id: str) -> Dict[str, object]:
        """Retry a failed install for a still-selected channel."""
        with self._lock:
            ch = self.channels.get(channel_id)
            if ch is None:
                raise NotFoundError(f"unknown channel: {channel_id}")
            if ch.table_state != INSTALL_FAILED:
                raise ConflictError(
                    f"channel {channel_id} is {ch.table_state}, no failed install to retry"
                )
            if not ch.selected:
                raise ConflictError(f"channel {channel_id} is no longer selected")
            ch.table_state = ABSENT
            started = self.reconcile()  # installs now if a slot is free, else queues
            self._check_invariants()
            return {"channel": channel_id, "installs_started": started}

    def retry_withdraw(self, channel_id: str) -> Dict[str, object]:
        """Re-issue a withdraw whose previous receipt was a failure."""
        with self._lock:
            ch = self.channels.get(channel_id)
            if ch is None:
                raise NotFoundError(f"unknown channel: {channel_id}")
            if ch.table_state != INSTALLED:
                raise ConflictError(
                    f"channel {channel_id} is {ch.table_state}, cannot retry withdraw"
                )
            op = self._start_withdraw(ch)
            self._check_invariants()
            return self._op_view(op)

    # ----------------------------------------------------------------- packets
    def send_packet(self, channel_id: str, seq: int, payload: str = "") -> Dict[str, object]:
        with self._lock:
            ch = self.channels.get(channel_id)
            if ch is None:
                raise NotFoundError(f"unknown channel: {channel_id}")
            key = (channel_id, seq)
            if key in self.packets:
                raise ConflictError(f"packet {channel_id}#{seq} already exists")
            forwarding = self._forwarding_decision(ch)
            # exactly one receipt per subscriber port, generated in one pass
            receipts = [
                {
                    "subscriber_port": port,
                    "path": forwarding,
                    "slot": ch.slot if forwarding == "hardware" else None,
                }
                for port in ch.subscribers
            ]
            record = PacketRecord(
                channel=channel_id,
                seq=seq,
                payload=payload,
                forwarding=forwarding,
                slot=ch.slot if forwarding == "hardware" else None,
                receipts=receipts,
            )
            self.packets[key] = record
            self._log(
                "packet_sent",
                channel=channel_id,
                seq=seq,
                forwarding=forwarding,
                slot=record.slot,
                recipients=len(receipts),
            )
            self._check_invariants()
            return self._packet_view(record)

    def get_packet(self, channel_id: str, seq: int) -> Dict[str, object]:
        with self._lock:
            if channel_id not in self.channels:
                raise NotFoundError(f"unknown channel: {channel_id}")
            record = self.packets.get((channel_id, seq))
            if record is None:
                raise NotFoundError(f"no packet {channel_id}#{seq}")
            return self._packet_view(record)

    def list_packets(self, channel_id: Optional[str] = None) -> List[Dict[str, object]]:
        with self._lock:
            out = []
            for (cid, _seq), record in sorted(self.packets.items(), key=lambda kv: kv[0]):
                if channel_id is None or cid == channel_id:
                    out.append(self._packet_view(record))
            return out

    @staticmethod
    def _packet_view(record: PacketRecord) -> Dict[str, object]:
        return {
            "channel": record.channel,
            "seq": record.seq,
            "payload": record.payload,
            "forwarding": record.forwarding,
            "slot": record.slot,
            "receipts": list(record.receipts),
        }

    # ------------------------------------------------------------------- views
    def snapshot(self) -> Dict[str, object]:
        with self._lock:
            slot_views = []
            for idx, lease in sorted(self.slots.items()):
                if lease is None:
                    slot_views.append({"slot": idx, "state": "free", "channel": None, "op_id": None})
                else:
                    ch = self.channels[lease.channel]
                    slot_views.append({
                        "slot": idx,
                        "state": ch.table_state,
                        "channel": lease.channel,
                        "op_id": lease.withdraw_op_id or lease.install_op_id,
                    })
            return {
                "hardware_slots": self.slot_count,
                "slots": slot_views,
                "selected_channels": list(self._selected_order),
                "channels": [self._channel_view(ch) for ch in self.channels.values()],
                "pending_operations": [
                    self._op_view(op) for op in self.operations.values() if op.state == PENDING
                ],
                "packet_count": len(self.packets),
            }

    def list_operations(self, include_finished: bool = True) -> List[Dict[str, object]]:
        with self._lock:
            ops = sorted(self.operations.values(), key=lambda o: o.op_id)
            if not include_finished:
                ops = [o for o in ops if o.state == PENDING]
            return [self._op_view(o) for o in ops]

    def list_events(self) -> List[Dict[str, object]]:
        with self._lock:
            return list(self.events)
