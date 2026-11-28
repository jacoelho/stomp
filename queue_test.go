package stomp

import (
	"bytes"
	"strconv"
	"testing"
)

func popNew(q *messageQueue) (Message, bool) {
	var m Message
	ok := q.pop(&m)
	return m, ok
}

func TestQueueKeepsOrderAcrossCompaction(t *testing.T) {
	const capacity = 5
	q := messageQueue{capacity: capacity}
	pushed, next := 0, 0
	for round := range 200 {
		for range 1 + round%capacity {
			if q.len() == capacity {
				break
			}
			q.push(Message{ID: strconv.Itoa(pushed)}, nil)
			pushed++
		}
		for range 1 + (round*7)%capacity {
			if next == pushed {
				break
			}
			m, ok := popNew(&q)
			if !ok || m.ID != strconv.Itoa(next) {
				t.Fatalf("round %d: pop = %q, %v; want %d", round, m.ID, ok, next)
			}
			next++
		}
		if c := cap(q.entries); c > 4*capacity {
			t.Fatalf("round %d: queue capacity %d exceeds 4×capacity with %d queued", round, c, pushed-next)
		}
	}
}

func TestQueueSteadyStateDoesNotAllocate(t *testing.T) {
	for _, backlog := range []int{0, 3} {
		q := messageQueue{capacity: 256}
		for range backlog {
			q.push(Message{}, nil)
		}
		if n := testing.AllocsPerRun(1000, func() {
			q.push(Message{}, nil)
			popNew(&q)
		}); n != 0 {
			t.Errorf("push then pop with a backlog of %d allocates %v times; want 0", backlog, n)
		}
	}
}

func TestQueueReleasesABurstBeyondCapacityOnceDrained(t *testing.T) {
	q := messageQueue{capacity: 4}
	for i := range 1000 {
		q.push(Message{ID: strconv.Itoa(i)}, nil)
	}
	for i := range 1000 {
		m, ok := popNew(&q)
		if !ok || m.ID != strconv.Itoa(i) {
			t.Fatalf("pop = %q, %v; want %d", m.ID, ok, i)
		}
	}
	if c := cap(q.entries); c > 4*4 {
		t.Errorf("drained queue keeps capacity %d; want at most 4×capacity", c)
	}
}

func TestQueueShrinksABurstWhileABacklogRemains(t *testing.T) {
	q := messageQueue{capacity: 4}
	pushed, next := 0, 0
	for range 1000 {
		q.push(Message{ID: strconv.Itoa(pushed)}, nil)
		pushed++
	}
	for range 5000 {
		for next < pushed-2 {
			m, ok := popNew(&q)
			if !ok || m.ID != strconv.Itoa(next) {
				t.Fatalf("pop = %q, %v; want %d", m.ID, ok, next)
			}
			next++
		}
		q.push(Message{ID: strconv.Itoa(pushed)}, nil)
		pushed++
	}
	if c := cap(q.entries); c > 4*4 {
		t.Errorf("queue with a backlog of 2 keeps capacity %d after a burst of 1000; want at most 4×capacity", c)
	}
}

func bodyFor(i int) []byte { return bytes.Repeat([]byte{byte('a' + i%26)}, 1+i*7%97) }

func TestQueueBodiesSurviveCompactionAndDrain(t *testing.T) {
	q := messageQueue{capacity: 8}
	pushed, read := 0, 0
	var m Message
	popOne := func() {
		t.Helper()
		if !q.pop(&m) {
			t.Fatalf("pop found no message with %d pushed and %d read", pushed, read)
		}
		if want := bodyFor(read); !bytes.Equal(m.Body, want) {
			t.Fatalf("message %d: body %q, want %q", read, m.Body, want)
		}
		read++
	}
	for round := range 300 {
		for range 1 + round%7 {
			q.push(Message{}, bodyFor(pushed))
			pushed++
		}
		for range round % 9 {
			if read < pushed {
				popOne()
			}
		}
	}
	for read < pushed {
		popOne()
	}
}

func TestArenaStaysBoundedWhileTheQueueNeverEmpties(t *testing.T) {
	q := messageQueue{capacity: 8}
	body := bytes.Repeat([]byte("x"), 1000)
	q.push(Message{}, body)
	for range 10000 {
		q.push(Message{}, body)
		popNew(&q)
		if live := q.bytes; len(q.arena) > 2*live+len(body) {
			t.Fatalf("arena holds %d octets for %d waiting", len(q.arena), live)
		}
	}
}

func TestArenaReleasesABurstWhileABacklogRemains(t *testing.T) {
	q := messageQueue{capacity: 8}
	body := make([]byte, 4096)
	for range 4000 {
		q.push(Message{}, body)
	}
	for range 3999 {
		popNew(&q)
	}
	for range 2 * arenaWindow * cap(q.arena) / len(body) {
		q.push(Message{}, body)
		popNew(&q)
	}
	if c, limit := cap(q.arena), 4*minArena; c > limit {
		t.Errorf("arena keeps %d octets for one waiting 4 KiB body, want at most %d", c, limit)
	}
}

func TestArenaKeepsStorageARecentBacklogUsed(t *testing.T) {
	drain := func(q *messageQueue, n, size int) {
		for range n {
			q.push(Message{}, make([]byte, size))
		}
		for range n {
			popNew(q)
		}
	}
	t.Run("backlogs of varying depth keep the storage", func(t *testing.T) {
		q := messageQueue{capacity: 8}
		drain(&q, 64, 4096)
		c := cap(q.arena)
		for i := range 200 {
			drain(&q, 1+i%64, 4096)
			if cap(q.arena) != c {
				t.Fatalf("after backlog %d the arena holds %d octets, want the %d the first backlog grew", i, cap(q.arena), c)
			}
		}
	})
	t.Run("a burst is released once its size has passed in small backlogs", func(t *testing.T) {
		q := messageQueue{capacity: 8}
		drain(&q, 1000, 4096)
		burst := cap(q.arena)
		for range 2 * arenaWindow * burst / 4096 {
			drain(&q, 1, 4096)
		}
		if c := cap(q.arena); c > minArena {
			t.Errorf("arena keeps %d octets after a %d-octet burst and single 4 KiB bodies, want at most %d", c, burst, minArena)
		}
	})
	t.Run("one large body at a time", func(t *testing.T) {
		q := messageQueue{capacity: 8}
		for range 10 {
			drain(&q, 1, 1<<20)
		}
		if c := cap(q.arena); c < 1<<20 {
			t.Errorf("drained arena keeps %d octets, want room for the 1 MiB body", c)
		}
	})
}
