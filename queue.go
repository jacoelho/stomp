package stomp

// messageQueue holds a subscription's waiting messages in arrival order, with
// their bodies in one arena that it compacts, grows and shrinks
// (specs/subscribe.md SUB-55, SUB-56, SUB-59). A messageQueue with only its
// limits set is empty.
type messageQueue struct {
	entries    []queued // entries[head:] are waiting; entries[:head] are cleared
	arena      []byte   // bodies of entries[head:], from entries[head].off
	capacity   int      // messages the queue keeps room for once drained of a burst
	arenaLimit int      // most arena capacity to allocate while the waiting bodies fit in it; 0 for no limit (SUB-59)
	head       int
	bytes      int // octets of the waiting bodies
	peak       int // most octets waiting in the current window (SUB-56)
	flow       int // octets pushed in the current window
}

// queued is a waiting message whose body is arena[off : off+n].
type queued struct {
	m      Message
	off, n int
}

// minArena is the arena capacity a queue may keep regardless of the bodies it
// holds (SUB-56).
const minArena = 64 << 10

// arenaWindow is the number of arena capacities of pushed octets over which
// the queue measures its peak before shrinking (SUB-56). Shorter windows
// reallocate repeatedly under streaming backlogs of varying depth.
const arenaWindow = 8

const minArenaGrowth = 4 << 10

// len returns the number of waiting messages.
func (q *messageQueue) len() int { return len(q.entries) - q.head }

// push queues m with a copy of body.
func (q *messageQueue) push(m Message, body []byte) {
	q.makeRoom(len(body))
	if len(q.entries) == cap(q.entries) && q.head >= len(q.entries)/2 && q.head > 0 {
		live := q.entries[q.head:]
		if keep := 2 * max(len(live), q.capacity); cap(q.entries) > 2*keep {
			q.entries = append(make([]queued, 0, keep), live...)
		} else {
			n := copy(q.entries, live)
			clear(q.entries[n:])
			q.entries = q.entries[:n]
		}
		q.head = 0
	}
	q.entries = append(q.entries, queued{m: m, off: len(q.arena), n: len(body)})
	q.arena = append(q.arena, body...)
	q.bytes += len(body)
	q.peak = max(q.peak, q.bytes)
}

// pop stores the oldest waiting message in *m, copying its body into the
// storage of m.Body, and reports false, leaving *m unchanged, when none waits.
func (q *messageQueue) pop(m *Message) bool {
	if q.head == len(q.entries) {
		return false
	}
	e := &q.entries[q.head]
	body := append(m.Body[:0], q.arena[e.off:e.off+e.n]...)
	*m = e.m
	m.Body = body
	q.bytes -= e.n
	*e = queued{}
	q.head++
	if q.head == len(q.entries) {
		q.drained()
	}
	return true
}

// makeRoom prepares the arena for a body of n octets: it drops the bodies
// already read once they outnumber those waiting or block growth (SUB-55), and
// reallocates when the waiting bodies outgrow it, fill it so that compacting
// frees under a quarter, or stayed small for a window of arenaWindow
// capacities of pushed octets (SUB-56, SUB-59).
func (q *messageQueue) makeRoom(n int) {
	dead := len(q.arena) - q.bytes
	need := q.bytes + n
	shrink := false
	if q.flow += n; q.flow >= arenaWindow*cap(q.arena) {
		shrink = cap(q.arena) > max(minArena, 4*q.peak)
		q.flow, q.peak = 0, q.bytes
	}
	if !shrink && need <= cap(q.arena) && dead <= q.bytes && len(q.arena)+n <= cap(q.arena) {
		return
	}
	live := q.arena[dead:]
	full := len(q.arena)+n > cap(q.arena) && 4*dead < cap(q.arena)
	if size := q.arenaSize(need); (shrink || full || need > cap(q.arena)) && size != cap(q.arena) {
		q.arena = append(make([]byte, 0, size), live...)
	} else {
		q.arena = q.arena[:copy(q.arena, live)]
	}
	for i := q.head; i < len(q.entries); i++ {
		q.entries[i].off -= dead
	}
}

// arenaSize is the capacity to allocate for need waiting octets: twice need,
// and no more than arenaLimit while need fits in it (SUB-59).
func (q *messageQueue) arenaSize(need int) int {
	size := max(2*need, minArenaGrowth)
	if q.arenaLimit > 0 {
		size = min(size, max(need, q.arenaLimit))
	}
	return size
}

// drained empties the queue, releasing an entries slice grown for a backlog.
func (q *messageQueue) drained() {
	q.entries, q.head = q.entries[:0], 0
	if cap(q.entries) > 4*q.capacity {
		q.entries = nil
	}
	q.arena = q.arena[:0]
}
