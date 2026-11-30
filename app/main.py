"""FastAPI application: local drill of the IPTV two-slot multicast switch."""
from __future__ import annotations

from typing import List, Optional

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse

from .engine import EngineError, MulticastEngine
from .models import (
    AckRequest,
    ChannelView,
    OperationView,
    PacketView,
    SelectionRequest,
    SendPacketRequest,
    SlotView,
    StbFetchView,
    StbPacketDeliveryView,
    StbSessionView,
    SystemState,
)

# --- provisioning -----------------------------------------------------------
# Three channels, each with its own subscriber ports.
PROVISIONED = {
    "ch-sports": ["port-1", "port-2", "port-3"],
    "ch-news": ["port-4", "port-5"],
    "ch-movies": ["port-6", "port-7", "port-8"],
}

# The news channel additionally exposes a set-top box (STB) access port.
# The STB joins through the API, replays from the last key-frame head packet
# inside the 8-packet window, then hands over to real-time multicast.
STB_PORTS = {
    "ch-news": "stb-1",
}

engine = MulticastEngine(PROVISIONED, stb_ports=STB_PORTS)

app = FastAPI(
    title="IPTV Multicast HW-Table Drill",
    version="1.0.0",
    description=(
        "Two hardware multicast table slots, three pre-provisioned channels. "
        "Installs occupy slots on acceptance; only failed installs or "
        "successful withdraws release them; free slots auto-backfill the "
        "current selection. Confirmed entries forward in hardware, the rest "
        "in software. Every numbered packet reaches each subscriber port once."
    ),
)


@app.exception_handler(EngineError)
async def engine_error_handler(_request, exc: EngineError):
    return JSONResponse(status_code=exc.status_code, content={"detail": str(exc)})


@app.get("/", tags=["meta"])
def root():
    return {
        "service": "iptv-multicast-drill",
        "docs": "/docs",
        "channels": PROVISIONED,
        "stb_ports": STB_PORTS,
        "hardware_slots": engine.slot_count,
    }


@app.post("/admin/reset", tags=["admin"])
def reset():
    """Reset all state back to the initial provisioning (used between drills)."""
    global engine
    engine = MulticastEngine(PROVISIONED, stb_ports=STB_PORTS)
    return {"reset": True}


@app.get("/state", response_model=SystemState, tags=["state"])
def get_state():
    return engine.snapshot()


@app.get("/slots", response_model=List[SlotView], tags=["state"])
def get_slots():
    return engine.snapshot()["slots"]


@app.get("/channels", response_model=List[ChannelView], tags=["channels"])
def list_channels():
    return engine.snapshot()["channels"]


@app.get("/channels/{channel_id}", response_model=ChannelView, tags=["channels"])
def get_channel(channel_id: str):
    snap = engine.snapshot()
    for view in snap["channels"]:
        if view["channel"] == channel_id:
            return view
    raise HTTPException(status_code=404, detail=f"unknown channel: {channel_id}")


@app.put("/selection", tags=["selection"])
def update_selection(body: SelectionRequest):
    """Manager (re)selects up to two accelerated channels. No receipt needed."""
    return engine.select(body.channels)


@app.get("/selection", tags=["selection"])
def get_selection():
    return {"selected_channels": engine.snapshot()["selected_channels"]}


@app.post("/channels/{channel_id}/withdraw", response_model=OperationView, tags=["table"])
def withdraw_channel(channel_id: str):
    """Withdraw a table entry. If the install is still pending, it is deferred."""
    return engine.withdraw(channel_id)  # type: ignore[return-value]


@app.post("/channels/{channel_id}/retry-install", tags=["table"])
def retry_install(channel_id: str):
    """Retry a failed install (channel must still be selected)."""
    return engine.retry_install(channel_id)


@app.post("/channels/{channel_id}/retry-withdraw", response_model=OperationView, tags=["table"])
def retry_withdraw(channel_id: str):
    """Re-issue a withdraw whose receipt was a failure."""
    return engine.retry_withdraw(channel_id)  # type: ignore[return-value]


@app.get("/operations", response_model=List[OperationView], tags=["operations"])
def list_operations(pending_only: bool = Query(False)):
    return engine.list_operations(include_finished=not pending_only)


@app.post("/operations/{op_id}/ack", tags=["operations"])
def acknowledge(op_id: int, body: AckRequest):
    """Deliver a delayed receipt. success=false simulates a switch-side failure."""
    return engine.acknowledge(op_id, body.success, body.note)


@app.post("/channels/{channel_id}/packets", response_model=PacketView, tags=["packets"])
def send_packet(channel_id: str, body: SendPacketRequest):
    """Inject a numbered packet; delivered once per subscriber port immediately.

    Set keyframe_first=true to mark a key-frame head packet. Such packets are
    the only valid catch-up start points for the channel's STB port.
    """
    return engine.send_packet(  # type: ignore[return-value]
        channel_id, body.seq, body.payload, body.keyframe_first
    )


@app.get("/channels/{channel_id}/packets/{seq}", response_model=PacketView, tags=["packets"])
def get_packet(channel_id: str, seq: int):
    return engine.get_packet(channel_id, seq)  # type: ignore[return-value]


@app.get("/packets", response_model=List[PacketView], tags=["packets"])
def list_packets(channel: Optional[str] = Query(None)):
    return engine.list_packets(channel)


# ------------------------------------------------------------ STB access port
@app.post("/channels/{channel_id}/stb/join", response_model=StbSessionView, tags=["stb"])
def stb_join(channel_id: str):
    """Set-top box joins via the API.

    Catch-up starts at the last key-frame head packet in the current replay
    window (the most recent 8 sent packets). 409 with "try again later" when
    the window contains no key-frame head packet.
    """
    return engine.stb_join(channel_id)  # type: ignore[return-value]


@app.get("/channels/{channel_id}/stb/session", response_model=StbSessionView, tags=["stb"])
def stb_session(channel_id: str):
    """Inspect the current STB session (cursor, window, recorded receipts)."""
    return engine.stb_session_view(channel_id)  # type: ignore[return-value]


@app.post("/channels/{channel_id}/stb/batches", response_model=StbFetchView, tags=["stb"])
def stb_fetch_batch(channel_id: str):
    """Fetch the next catch-up batch (at most 3 packets, in send order).

    An unacknowledged batch is returned unchanged, even after its packets left
    the replay window. 409 asks for a re-join when the next needed packet has
    already been evicted. Once caught up, batch is null and the STB is live.
    """
    return engine.stb_fetch_batch(channel_id)  # type: ignore[return-value]


@app.post(
    "/channels/{channel_id}/stb/batches/{batch_id}/ack",
    response_model=StbSessionView,
    tags=["stb"],
)
def stb_ack_batch(channel_id: str, batch_id: int):
    """Acknowledge a batch by id; only this records actual receipts (once).

    Acknowledging up to the newest packet hands the STB over to real-time
    multicast. A repeated ack is rejected (409); an unknown batch is 404.
    """
    return engine.stb_ack_batch(channel_id, batch_id)  # type: ignore[return-value]


@app.get(
    "/channels/{channel_id}/stb/packets/{seq}",
    response_model=StbPacketDeliveryView,
    tags=["stb"],
)
def stb_packet_delivery(channel_id: str, seq: int):
    """Query by packet number whether the STB got it via replay or live."""
    return engine.stb_packet_delivery(channel_id, seq)  # type: ignore[return-value]


@app.get("/events", tags=["observability"])
def list_events():
    return engine.list_events()
