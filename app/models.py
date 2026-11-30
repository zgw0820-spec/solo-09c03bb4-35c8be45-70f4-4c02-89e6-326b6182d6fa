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


class PacketView(BaseModel):
    channel: str
    seq: int
    payload: str
    forwarding: str
    slot: Optional[int]
    receipts: List[PacketReceipt]


class SystemState(BaseModel):
    hardware_slots: int
    slots: List[SlotView]
    selected_channels: List[str]
    channels: List[ChannelView]
    pending_operations: List[OperationView]
    packet_count: int
