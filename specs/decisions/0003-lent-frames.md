# 0003 Frames are lent; messages are owned

Status: accepted; the body copy was revised by SUB-53

## Decision
`stomptext.Decoder.ReadFrame` returns a Frame that borrows the decoder's buffer until the next read, as `jsontext.Decoder.ReadValue` does; `Frame.Clone` copies. The client copies each MESSAGE's header text into one allocation and its body into its subscription's queue storage. `Subscription.ReadMessage` copies the body again, into the storage of a `stomp.Message` the caller owns and passes in (SUB-53). The caller owns the result.

## Why
Lending keeps the decoder allocation-free; ownership at the client boundary removes lifetime rules from ordinary users, who hand messages to other goroutines. A caller that reuses its own Message receives bodies without allocating, and the client writes that storage only during the caller's own ReadMessage call.

## Rejected
- Owned frames from the decoder: every syntax-layer caller pays for copies it may not need.
- Lent messages: the earlier implementation's pooled-buffer aliasing corrupted bodies; consumers cannot be expected to track lifetimes across goroutines.
- `sync.Pool` for frames or messages: ownership passes to the caller, so nothing returns to a pool.
- Copying each body once by swapping buffers with the caller: the reader writes a buffer the caller gave up at an unpredictable later time, so a caller still holding it sees corruption from another goroutine.
- Copying each body once by handing it from the reader to a consumer already waiting in ReadMessage: it skips the queue's copy only while the queue is empty and a consumer waits, and adds a second delivery path with its own cancellation and ordering rules. Measured on an Apple M2 Max, medians of 10 runs: the copy saved is 49 ns for a 4 KiB message, of 2.2 µs in process and 3.3 µs over loopback TCP, and about 19 µs (±30%) for a 1 MiB message, of 74 µs in process and 155 µs over loopback TCP.
