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

# --- set-top box (STB) catch-up / live handoff ------------------------------
# The news channel exposes an extra STB access port. Its retransmission
# (catch-up) window only ever contains the REPLAY_WINDOW_SIZE most recently
# sent packets; catch-up batches hand out at most STB_BATCH_SIZE packets each.
REPLAY_WINDOW_SIZE = 8
STB_BATCH_SIZE = 3

STB_CATCHING_UP = "catching_up"  # joined, still replaying from a keyframe
STB_LIVE = "live"                # caught up, now on real-time multicast

BATCH_PENDING = "pending"
BATCH_ACKED = "acked"

SRC_REPLAY = "replay"  # received via the catch-up (补发) path
SRC_LIVE = "live"      # received via real-time multicast (实时组播)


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
    keyframe_first: bool = False  # key-frame head packet (关键帧首包)
    created_at: float = field(default_factory=time.time)


@dataclass
class StbBatch:
    """One catch-up batch: an immutable, ordered slice of packet seqs."""
    batch_id: int
    seqs: List[int]
    state: str = BATCH_PENDING  # pending | acked


@dataclass
class StbSession:
    """A set-top box join on one channel's STB port.

    Catch-up starts at the last key-frame head packet inside the replay window
    at join time. ``cursor_seq`` is the next packet to be handed out; when it
    reaches the live edge the session flips to real-time multicast.
    Re-joining replaces the session but never wipes already-recorded receipts.
    """
    session_id: int
    channel: str
    stb_port: str
    state: str
    cursor_seq: Optional[int]          # next seq to fetch; None when fully caught up
    pending_batch: Optional[StbBatch]  # last fetched, not yet acked (re-fetchable as-is)
    next_batch_id: int = 1
    started_at_keyframe_seq: Optional[int] = None
    joined_at: float = field(default_factory=time.time)
    # seq -> "replay" | "live", each seq recorded at most once
    received: Dict[int, str] = field(default_factory=dict)
    # batch_id -> StbBatch, including batches whose packets left the window
    batches: Dict[int, StbBatch] = field(default_factory=dict)


class MulticastEngine:
    def __init__(
        self,
        provisioned: Dict[str, List[str]],
        slot_count: int = HARDWARE_SLOTS,
        stb_ports: Optional[Dict[str, str]] = None,
        replay_window_size: int = REPLAY_WINDOW_SIZE,
        batch_size: int = STB_BATCH_SIZE,
    ):
        self._lock = threading.RLock()
        self.slot_count = slot_count
        self.replay_window_size = replay_window_size
        self.batch_size = batch_size
        self.channels: Dict[str, ChannelState] = {
            ch: ChannelState(channel=ch, subscribers=list(ports))
            for ch, ports in provisioned.items()
        }
        # channel id -> STB access port id; only listed channels accept joins
        self.stb_ports: Dict[str, str] = dict(stb_ports or {})
        # selection order drives deterministic backfill order
        self._selected_order: List[str] = []
        self.slots: Dict[int, Optional[SlotLease]] = {i: None for i in range(slot_count)}
        self.operations: Dict[int, Operation] = {}
        self.packets: Dict[Tuple[str, int], PacketRecord] = {}
        # per-channel send order (append-only) and bounded replay windows
        self._send_order: Dict[str, List[int]] = {ch: [] for ch in self.channels}
        self._replay_windows: Dict[str, List[int]] = {ch: [] for ch in self.channels}
        # one STB session at a time per channel; keyed by channel
        self.stb_sessions: Dict[str, StbSession] = {}
        self._next_stb_session_id = 1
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
        # STB sessions: replay window is bounded and every session ref is consistent
        for cid, window in self._replay_windows.items():
            assert len(window) <= self.replay_window_size, "replay window overflow"
            order = self._send_order[cid]
            assert window == order[-self.replay_window_size:], "window not the tail of send order"
        for cid, sess in self.stb_sessions.items():
            assert sess.channel == cid and cid in self.stb_ports
            if sess.cursor_seq is not None:
                # None means "nothing more to fetch" (last batch issued, not yet acked)
                assert sess.cursor_seq in self._send_order[cid]
            if sess.pending_batch is not None:
                assert sess.pending_batch.state == BATCH_PENDING
                assert sess.pending_batch is sess.batches[sess.pending_batch.batch_id]
            for seq, src in sess.received.items():
                assert src in (SRC_REPLAY, SRC_LIVE)
                assert (cid, seq) in self.packets
            # receipts belonging to THIS session (>= its join keyframe) form a
            # gap-free prefix of the send order; a live session holds every
            # packet since its join. Older kept receipts may leave an
            # unrecoverable hole before the new join keyframe.
            order = self._send_order[cid]
            start = sess.started_at_keyframe_seq
            if start is not None and start in order:
                start_idx = order.index(start)
                own = sorted(s for s in sess.received if order.index(s) >= start_idx)
                assert own == sorted(order[start_idx:start_idx + len(own)]), (
                    "STB session receipts have a gap or a duplicate"
                )
                if sess.state == STB_LIVE:
                    assert own == order[start_idx:], "live STB is missing a packet since join"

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
    def send_packet(
        self,
        channel_id: str,
        seq: int,
        payload: str = "",
        keyframe_first: bool = False,
    ) -> Dict[str, object]:
        with self._lock:
            ch = self.channels.get(channel_id)
            if ch is None:
                raise NotFoundError(f"unknown channel: {channel_id}")
            key = (channel_id, seq)
            if key in self.packets:
                raise ConflictError(f"packet {channel_id}#{seq} already exists")
            forwarding = self._forwarding_decision(ch)
            # exactly one receipt per subscriber port, generated in one pass.
            # the original subscriber ports keep receiving every trial packet;
            # the STB port is a separate access port and is not part of this list.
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
                keyframe_first=keyframe_first,
            )
            self.packets[key] = record
            # remember send order and keep the replay window at the last N packets
            self._send_order[channel_id].append(seq)
            window = self._replay_windows[channel_id]
            window.append(seq)
            if len(window) > self.replay_window_size:
                del window[: len(window) - self.replay_window_size]
            # an STB session already on the real-time multicast gets this packet
            # immediately; catching-up sessions receive it later via replay
            live_delivered = False
            sess = self.stb_sessions.get(channel_id)
            if sess is not None and sess.state == STB_LIVE:
                # setdefault: never record the same seq twice (e.g. after rejoin)
                if seq not in sess.received:
                    sess.received[seq] = SRC_LIVE
                    live_delivered = True
            self._log(
                "packet_sent",
                channel=channel_id,
                seq=seq,
                forwarding=forwarding,
                slot=record.slot,
                recipients=len(receipts),
                keyframe_first=keyframe_first,
                stb_live=live_delivered,
            )
            self._check_invariants()
            return self._packet_view(record, sess)

    def get_packet(self, channel_id: str, seq: int) -> Dict[str, object]:
        with self._lock:
            if channel_id not in self.channels:
                raise NotFoundError(f"unknown channel: {channel_id}")
            record = self.packets.get((channel_id, seq))
            if record is None:
                raise NotFoundError(f"no packet {channel_id}#{seq}")
            return self._packet_view(record, self.stb_sessions.get(channel_id))

    def list_packets(self, channel_id: Optional[str] = None) -> List[Dict[str, object]]:
        with self._lock:
            out = []
            for (cid, _seq), record in sorted(self.packets.items(), key=lambda kv: kv[0]):
                if channel_id is None or cid == channel_id:
                    out.append(self._packet_view(record, self.stb_sessions.get(cid)))
            return out

    def _packet_view(
        self,
        record: PacketRecord,
        stb_session: Optional["StbSession"] = None,
    ) -> Dict[str, object]:
        stb_delivery: Optional[Dict[str, object]] = None
        if stb_session is not None and record.seq in stb_session.received:
            stb_delivery = {
                "stb_port": stb_session.stb_port,
                "source": stb_session.received[record.seq],  # replay | live
            }
        return {
            "channel": record.channel,
            "seq": record.seq,
            "payload": record.payload,
            "forwarding": record.forwarding,
            "slot": record.slot,
            "keyframe_first": record.keyframe_first,
            "receipts": list(record.receipts),
            "stb_delivery": stb_delivery,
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
                "stb_sessions": [
                    self.stb_session_view(cid) for cid in sorted(self.stb_sessions)
                ],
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

    # ------------------------------------------------- set-top box (STB) port
    def _require_stb_channel(self, channel_id: str) -> str:
        if channel_id not in self.channels:
            raise NotFoundError(f"unknown channel: {channel_id}")
        stb_port = self.stb_ports.get(channel_id)
        if stb_port is None:
            raise EngineError(f"channel {channel_id} has no STB access port")
        return stb_port

    def stb_join(self, channel_id: str) -> Dict[str, object]:
        """An STB joins the channel via the API.

        Catch-up starts from the last key-frame head packet still inside the
        replay window (the most recent 8 sent packets). If the window holds no
        key-frame head packet, the join is refused with 409 ("try again later").
        Re-joining replaces any previous session but keeps the already recorded
        receipts, so no confirmed packet is ever charged twice.
        """
        with self._lock:
            stb_port = self._require_stb_channel(channel_id)
            window = self._replay_windows[channel_id]
            start_seq: Optional[int] = None
            for seq in reversed(window):  # window is in send order -> last keyframe first
                if self.packets[(channel_id, seq)].keyframe_first:
                    start_seq = seq
                    break
            if start_seq is None:
                self._log("stb_join_rejected", channel=channel_id, reason="no_keyframe_in_window")
                raise ConflictError(
                    "no key-frame head packet in the replay window yet, try again later"
                )
            previous = self.stb_sessions.get(channel_id)
            kept = dict(previous.received) if previous is not None else {}
            session = StbSession(
                session_id=self._next_stb_session_id,
                channel=channel_id,
                stb_port=stb_port,
                state=STB_CATCHING_UP,
                cursor_seq=start_seq,
                pending_batch=None,
                started_at_keyframe_seq=start_seq,
                received=kept,
            )
            self._next_stb_session_id += 1
            self.stb_sessions[channel_id] = session
            self._log(
                "stb_joined",
                channel=channel_id,
                session_id=session.session_id,
                stb_port=stb_port,
                start_seq=start_seq,
                kept_receipts=len(kept),
            )
            self._check_invariants()
            return self.stb_session_view(channel_id)

    def stb_fetch_batch(self, channel_id: str) -> Dict[str, object]:
        """Hand out the next catch-up batch (at most batch_size packets).

        * An un-acknowledged batch is returned unchanged, even if its packets
          have already slid out of the replay window.
        * When the next packet to fetch has been evicted, 409 asks the STB to
          re-join; already confirmed receipts stay recorded.
        * Once everything up to the latest sent packet is acknowledged, the
          session is on real-time multicast and there is nothing left to replay.
        """
        with self._lock:
            self._require_stb_channel(channel_id)
            sess = self.stb_sessions.get(channel_id)
            if sess is None:
                raise ConflictError(f"STB has not joined channel {channel_id}")

            if sess.pending_batch is not None:
                # unacknowledged batch: re-fetch exactly as first issued
                batch = sess.pending_batch
                self._log(
                    "stb_batch_refetched",
                    channel=channel_id,
                    session_id=sess.session_id,
                    batch_id=batch.batch_id,
                )
                return self._stb_fetch_view(sess, batch)

            if sess.state == STB_LIVE or sess.cursor_seq is None:
                # fully caught up (cursor may reach None when the last batch is
                # issued; the ack then formally flips the session to live)
                self._log("stb_fetch_live", channel=channel_id, session_id=sess.session_id)
                return self._stb_fetch_view(sess, None)

            window = self._replay_windows[channel_id]
            assert sess.cursor_seq is not None
            if sess.cursor_seq not in window:
                # the next packet needed is no longer recoverable from the window
                self._log(
                    "stb_evicted",
                    channel=channel_id,
                    session_id=sess.session_id,
                    cursor_seq=sess.cursor_seq,
                )
                raise ConflictError(
                    f"next packet {channel_id}#{sess.cursor_seq} has left the replay "
                    "window; confirmed receipts are kept, please re-join"
                )

            start_idx = window.index(sess.cursor_seq)
            picked = window[start_idx:start_idx + self.batch_size]
            batch = StbBatch(batch_id=sess.next_batch_id, seqs=list(picked))
            sess.next_batch_id += 1
            sess.batches[batch.batch_id] = batch
            sess.pending_batch = batch
            sess.cursor_seq = self._next_cursor(channel_id, picked[-1])
            self._log(
                "stb_batch_issued",
                channel=channel_id,
                session_id=sess.session_id,
                batch_id=batch.batch_id,
                seqs=list(picked),
            )
            self._check_invariants()
            return self._stb_fetch_view(sess, batch)

    def _next_cursor(self, channel_id: str, last_seq: int) -> Optional[int]:
        """Send-order successor of last_seq, or None at the live edge."""
        order = self._send_order[channel_id]
        idx = order.index(last_seq)
        if idx == len(order) - 1:
            return None
        return order[idx + 1]

    def stb_ack_batch(self, channel_id: str, batch_id: int) -> Dict[str, object]:
        """Acknowledge a batch by its id.

        Only an acknowledgement records actual receipts, and each batch is
        recorded at most once (a repeated ack is rejected). When the ack covers
        the newest packet that existed at ack time, the session hands over to
        real-time multicast; the handoff runs under the same lock as packet
        injection, so it cannot lose, duplicate or reorder packets.
        """
        with self._lock:
            self._require_stb_channel(channel_id)
            sess = self.stb_sessions.get(channel_id)
            if sess is None:
                raise ConflictError(f"STB has not joined channel {channel_id}")
            batch = sess.batches.get(batch_id)
            if batch is None:
                raise NotFoundError(f"unknown STB batch {batch_id} on {channel_id}")
            if batch.state == BATCH_ACKED:
                raise ConflictError(
                    f"batch {batch_id} already acknowledged; each batch is recorded once"
                )

            batch.state = BATCH_ACKED
            if sess.pending_batch is not None and sess.pending_batch.batch_id == batch_id:
                sess.pending_batch = None
            # confirmations, not fetches, record actual receipts (each seq once)
            new_receipts = []
            for seq in batch.seqs:
                if seq not in sess.received:
                    sess.received[seq] = SRC_REPLAY
                    new_receipts.append(seq)

            # Live handoff is decided HERE, atomically with packet injection:
            # the session goes live only if the last acked packet is still the
            # newest packet in send order at ack time. Packets that arrived
            # while the batch was in flight must be replayed first, so the
            # handoff can never lose, duplicate or reorder a packet.
            joined_live = False
            if sess.state == STB_CATCHING_UP:
                order = self._send_order[channel_id]
                last_seq = batch.seqs[-1]
                if order[-1] == last_seq:
                    sess.state = STB_LIVE
                    sess.cursor_seq = None
                    joined_live = True
                elif sess.cursor_seq is None:
                    # new packets arrived while this batch was in flight;
                    # resume catch-up at the send-order successor of the batch
                    sess.cursor_seq = self._next_cursor(channel_id, last_seq)

            self._log(
                "stb_batch_acked",
                channel=channel_id,
                session_id=sess.session_id,
                batch_id=batch_id,
                seqs=list(batch.seqs),
                new_receipts=new_receipts,
                joined_live=joined_live,
            )
            self._check_invariants()
            return self.stb_session_view(channel_id)

    def _stb_batch_view(self, sess: StbSession, batch: Optional[StbBatch]) -> Optional[Dict[str, object]]:
        if batch is None:
            return None
        window = self._replay_windows[sess.channel]
        return {
            "batch_id": batch.batch_id,
            "state": batch.state,
            "packets": [
                {
                    "seq": seq,
                    "payload": self.packets[(sess.channel, seq)].payload,
                    "keyframe_first": self.packets[(sess.channel, seq)].keyframe_first,
                    "in_window": seq in window,
                    "source": SRC_REPLAY,
                }
                for seq in batch.seqs
            ],
        }

    def _stb_fetch_view(
        self, sess: StbSession, batch: Optional[StbBatch]
    ) -> Dict[str, object]:
        window = self._replay_windows[sess.channel]
        return {
            "session": self._stb_session_view(sess, window),
            "batch": self._stb_batch_view(sess, batch),
        }

    def _stb_session_view(self, sess: StbSession, window: List[int]) -> Dict[str, object]:
        order = self._send_order[sess.channel]
        received = [
            {"seq": seq, "source": sess.received[seq]}
            for seq in order
            if seq in sess.received
        ]
        return {
            "session_id": sess.session_id,
            "channel": sess.channel,
            "stb_port": sess.stb_port,
            "state": sess.state,
            "start_keyframe_seq": sess.started_at_keyframe_seq,
            "cursor_seq": sess.cursor_seq,
            "replay_window": list(window),
            "pending_batch_id": (
                sess.pending_batch.batch_id if sess.pending_batch is not None else None
            ),
            "next_batch_id": sess.next_batch_id,
            "received_count": len(sess.received),
            "received": received,
        }

    def stb_session_view(self, channel_id: str) -> Dict[str, object]:
        with self._lock:
            self._require_stb_channel(channel_id)
            sess = self.stb_sessions.get(channel_id)
            if sess is None:
                raise NotFoundError(f"STB has not joined channel {channel_id}")
            return self._stb_session_view(sess, self._replay_windows[channel_id])

    def stb_packet_delivery(self, channel_id: str, seq: int) -> Dict[str, object]:
        """Query by packet number how the STB received it (replay vs live)."""
        with self._lock:
            self._require_stb_channel(channel_id)
            record = self.packets.get((channel_id, seq))
            if record is None:
                raise NotFoundError(f"no packet {channel_id}#{seq}")
            sess = self.stb_sessions.get(channel_id)
            source = sess.received.get(seq) if sess is not None else None
            return {
                "channel": channel_id,
                "seq": seq,
                "stb_port": self.stb_ports[channel_id],
                "source": source,  # "replay" | "live" | None (not received yet)
                "keyframe_first": record.keyframe_first,
            }
