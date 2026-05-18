# Wire Format Reference

This document defines the binary layout of messages in the shared-memory ring
buffers, the precise meaning of the timestamp fields, and the fragmentation
protocol for oversized payloads.

---

## Ring-buffer slot layout

Every slot is exactly **768 bytes** (12 × 64-byte cache lines):

```
Offset  Size   Field
──────  ─────  ──────────────────────────────────────────────────────────
     0      8  sequence          atomic<uint64_t>  Disruptor visibility gate
     8     16  MsgHeader         (see below)
    24    696  payload[]         uint8_t[696]      L2Diff or Snapshot body
   720     48  _pad              alignment padding to 768 bytes
```

### MsgHeader (16 bytes, offset 8)

```
Offset  Size  Field           Description
──────  ────  ──────────────  ──────────────────────────────────────────────
     0     1  type            MsgType enum (see below)
     1     1  shard_id        originating shard (0–31)
     2     1  flags           MSG_FRAG_* bits; 0 for single-slot messages
     3     1  frag_count      total slots in fragmentation chain (1 for single)
     4     4  payload_bytes   bytes used in this slot's payload[] area
     8     8  ingress_ts_ns   t_ingress (see Timestamp Definitions below)
```

### MsgType values

| Value | Name         | Description                                        |
|-------|--------------|----------------------------------------------------|
| 1     | L2_DIFF      | Incremental depth update (Binance @depth stream)   |
| 2     | SNAPSHOT     | Full order-book snapshot (REST /api/v3/depth)      |
| 3     | HEARTBEAT    | Shard keep-alive                                   |
| 4     | CONTROL      | Control-plane command                              |
| 5     | CONTINUATION | Continuation fragment of an oversized message      |

---

## L2Diff payload layout (696 bytes)

```
Offset  Size  Field             Description
──────  ────  ───────────────   ──────────────────────────────────────────────
     0    16  symbol            Fixed-width symbol (null-padded, SYMBOL_LEN=16)
    16     8  exchange_ts_ns    E field from Binance (event time, ms → ns)
    24     8  ingress_ts_ns     t_ingress (copied from MsgHeader; see below)
    32     8  first_update_id   U field from Binance depthUpdate
    40     8  last_update_id    u field from Binance depthUpdate
    48     1  num_bids          number of bid levels (0–20)
    49     1  num_asks          number of ask levels (0–20)
    50     6  _pad              alignment padding
    56   320  bids[20]          PriceLevel[20]: {int64 price, int64 qty} × 20
   376   320  asks[20]          PriceLevel[20]: {int64 price, int64 qty} × 20
```

`price` and `qty` are fixed-point: `actual_value × 1e8` stored as `int64_t`.
A `qty == 0` entry means the price level has been removed from the book.

---

## Snapshot payload layout (696 bytes)

Identical field sizes to L2Diff so both types fit in SLOT_DATA_SIZE:

```
Offset  Size  Field             Description
──────  ────  ───────────────   ──────────────────────────────────────────────
     0    16  symbol
    16     8  last_update_id    snapshot valid up to this update ID
    24     8  ingress_ts_ns     t_ingress at REST response receipt
    32    16  _hdr_reserved     padding (reserved, always zero)
    48     1  num_bids
    49     1  num_asks
    50     6  _pad
    56   320  bids[20]
   376   320  asks[20]
```

---

## Timestamp Definitions

### `t_ingress` — `MDFO_STAMP_INGRESS(var)`

Stamped **immediately after `ws.read()` returns**, before JSON parsing begins.
Uses `CLOCK_REALTIME` (`wall_ns()`), enabling correlation with the Binance
exchange timestamp (`exchange_ts_ns`).

```
Binance WS server sends message
        │
        ▼   (network + kernel TCP stack)
ws.read() returns
        │
        ├─► MDFO_STAMP_INGRESS(t_ingress)   ← t_ingress = wall_ns()
        │
        └─► JSON parse → L2Diff.ingress_ts_ns = t_ingress
```

`t_ingress` is copied into `MsgHeader.ingress_ts_ns` and `L2Diff.ingress_ts_ns`
unchanged as the message travels through the ingress ring and each shard's
egress ring. It is **never overwritten** after the initial stamp.

### `t_egress` — `MDFO_STAMP_EGRESS(var)`

Stamped **immediately after `RingBuffer::try_peek()` returns non-null**, before
any payload copy. Uses `CLOCK_MONOTONIC_RAW` (`now_ns()`), which does not jump
on NTP adjustments and is suitable for latency interval measurement.

```
shard commits slot to egress ring
        │
        ▼   (consumer spin-loop polls)
try_peek() returns non-null slot
        │
        ├─► MDFO_STAMP_EGRESS(t_egress)     ← t_egress = now_ns()
        │
        └─► payload copy → application processing
```

### Ingress-to-egress latency

```
latency = t_egress - slot->header.ingress_ts_ns
```

Note: `t_ingress` uses `CLOCK_REALTIME` and `t_egress` uses `CLOCK_MONOTONIC_RAW`.
Both clocks tick at the same rate on Linux (no leap-second jumps on
`CLOCK_MONOTONIC_RAW`), so the difference is a valid interval measure within a
single run. For cross-host or cross-reboot comparisons, use
`exchange_ts_ns` (event time from Binance) and a PTP-disciplined `CLOCK_REALTIME`.

---

## Fragmentation protocol

When a payload exceeds `SLOT_DATA_SIZE` (696 bytes) — which does not happen
for `L2Diff` or `Snapshot` today, but may occur for future message types —
`RingBuffer::write_message()` splits it across N consecutive slots:

```
Slot 0:  type=<original MsgType>  flags=MSG_FRAG_FIRST (0x01)  frag_count=N
Slot 1:  type=CONTINUATION        flags=MSG_FRAG_CONT  (0x02)  frag_count=N
 ...
Slot N-1: type=CONTINUATION       flags=MSG_FRAG_LAST  (0x04)  frag_count=N
```

For single-slot messages: `flags = 0`, `frag_count = 1`.

### Consumer reassembly

```
if flags == 0:
    process payload immediately

elif flags & MSG_FRAG_FIRST:
    start frag_buf; record frag_type, frag_ingress_ts, frag_total

elif flags & (MSG_FRAG_CONT | MSG_FRAG_LAST):
    append payload to frag_buf
    if MSG_FRAG_LAST or frag_seen == frag_total:
        process reassembled frag_buf as frag_type
```

`t_egress` for a fragmented message is stamped on the **first** slot
(`MSG_FRAG_FIRST`). The latency calculation uses `frag_ingress_ts` preserved
from that first slot's header.

---

## ABI versioning

`RingBufferControl.abi_version` must equal `RING_ABI_VERSION` (currently **2**).
`RingBuffer::attach()` throws `std::runtime_error` on mismatch. Rebuild all
processes whenever the ring-buffer layout or slot wire format changes.
