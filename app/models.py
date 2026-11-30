"""Pydantic schemas for the IPTV multicast hardware-table drill."""
from __future__ import annotations

from typing import List, Optional

from pydantic import BaseModel, Field


# --- request bodies ---------------------------------------------------------

class SelectionRequest(BaseModel):
    """Network manager re-selection of channels eligible for HW acceleration."""
    channels: List[str] = Field(
        ..., description="Channel ids to accelerate; at most HARDWARE_SLOTS (2)."
    )


class AckRequest(BaseModel):
    """Delayed install/withdraw receipt for a pending hardware operation."""
    success: bool = Field(..., description="true = ack success, false = simulate failure")
    note: Optional[str] = Field(None, description="optional free text recorded on the event log")


class SendPacketRequest(BaseModel):
    """Inject a numbered packet into a channel (manager need not wait for receipts)."""
    seq: int = Field(..., ge=0, description="per-channel packet sequence number; must be unique")
    payload: str = Field("", description="optional payload text")
    keyframe_first: bool = Field(
        False, description="mark this packet as a key-frame head packet (关键帧首包)"
    )

# --- response bodies --------------------------------------------------------

class SlotView(BaseModel):
    slot: int
    state: str
    channel: Optional[str]
    op_id: Optional[int]


class ChannelView(BaseModel):
    channel: str
    subscribers: List[str]
    selected: bool
    table_state: str
    op_id: Optional[int]
    slot: Optional[int]
    forwarding: str  # "hardware" | "software"
    installed: bool
    withdrawing: bool
    withdraw_requested: bool = False


class OperationView(BaseModel):
    op_id: int
    channel: str
    kind: str           # install | withdraw
    state: str          # pending | succeeded | failed
    slot: int
    note: Optional[str]
    created_at: float
    updated_at: Optional[float]


class PacketReceipt(BaseModel):
    subscriber_port: str
    path: str           # hardware | software
    slot: Optional[int]


class StbDeliveryView(BaseModel):
    """How the set-top box port received a given packet, if it did."""
    stb_port: str
    source: str         # replay (补发) | live (实时组播)


class PacketView(BaseModel):
    channel: str
    seq: int
    payload: str
    forwarding: str
    slot: Optional[int]
    keyframe_first: bool = False
    receipts: List[PacketReceipt]
    stb_delivery: Optional[StbDeliveryView] = None


# --- set-top box (STB) catch-up / live handoff ------------------------------

class StbReceivedItem(BaseModel):
    seq: int
    source: str         # replay | live


class StbSessionView(BaseModel):
    session_id: int
    channel: str
    stb_port: str
    state: str                          # catching_up | live
    start_keyframe_seq: Optional[int]
    cursor_seq: Optional[int]
    replay_window: List[int]
    pending_batch_id: Optional[int]
    next_batch_id: int
    received_count: int
    received: List[StbReceivedItem]


class StbBatchPacket(BaseModel):
    seq: int
    payload: str
    keyframe_first: bool
    in_window: bool                     # false = re-fetched after window eviction
    source: str                         # always "replay" for catch-up batches


class StbBatchView(BaseModel):
    batch_id: int
    state: str                          # pending | acked
    packets: List[StbBatchPacket]


class StbFetchView(BaseModel):
    session: StbSessionView
    batch: Optional[StbBatchView]       # None once the session is live


class StbPacketDeliveryView(BaseModel):
    channel: str
    seq: int
    stb_port: str
    source: Optional[str]               # replay | live | None (not received yet)
    keyframe_first: bool


class SystemState(BaseModel):
    hardware_slots: int
    slots: List[SlotView]
    selected_channels: List[str]
    channels: List[ChannelView]
    pending_operations: List[OperationView]
    packet_count: int
    stb_sessions: List[StbSessionView] = []
