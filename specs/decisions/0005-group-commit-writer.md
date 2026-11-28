# 0005 One writer with group commit

Status: accepted

## Decision
Callers append encoded frames to the session's write buffer under the client mutex; one writer goroutine swaps buffers and writes each batch with one Write. Ack and Nack return once buffered. A frame that would grow a non-empty buffer past WriteBufferLimit waits, bounded by ctx. Bodies are copied into the buffer.

## Why
ACK frames are about 50 octets; one flush per frame makes throughput syscall-bound. Appending under the same mutex that guards session state makes two orderings structural: a receipt is registered before its frame can be written, and an ack for an old session cannot enter a new session's buffer.

## Rejected
- A channel of frames to the writer: one handoff per frame and no batching without extra logic.
- Writing from the caller under a lock: one syscall per frame and callers stall on slow sockets.
- Writing a large body from the caller's slice with net.Buffers: Send returns when its ctx ends (SND-8) and must not retain the body afterwards (SND-14), so the writer would have to finish or give up the write at that moment, and a transport such as TLS turns each buffer into its own write. The copy it would save measures about 19 µs (±30%) for a 1 MiB body on an Apple M2 Max, median of 10 runs; a Send of a 256-octet body takes 4.1 µs in process and 28 µs over loopback TCP.
