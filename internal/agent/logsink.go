package agent

import (
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/gfire-sigs/distgvx/internal/api"
)

// seqSink is a Sink that can use the write order of a sequenced output stream.
type seqSink interface {
	LogSeq(stream string, seq uint32, data []byte)
}

// logRecord passes one output record to a sink. A record with a sequence
// number goes to LogSeq when the sink keeps order; every other sink gets the
// plain stream call.
func logRecord(sink Sink, stream string, seq uint32, data []byte) {
	if seq != 0 {
		if ss, ok := sink.(seqSink); ok {
			ss.LogSeq(stream, seq, data)
			return
		}
	}
	sink.Log(stream, data)
}

const (
	// reorderWait is how long a recorded gap in the output sequence waits for
	// the missing records before the sink sends past it.
	reorderWait = 250 * time.Millisecond
	// maxReorderRecords bounds the records that wait for a missing one.
	maxReorderRecords = 512
	// maxLogPost bounds the output of one request. The coordinator takes bodies
	// up to 4 MiB, and base64 adds a third.
	maxLogPost = 1 << 20
	// maxLogBacklog bounds the output that waits while the coordinator cannot
	// be reached. The coordinator keeps no more than this for a process either.
	maxLogBacklog = 1 << 20
	// recordOverhead is the size that a record adds to its data in JSON, and a
	// bit more. Many tiny records would otherwise break the limits above.
	recordOverhead = 64
	// flushRecords and flushBytes start a flush before the next tick.
	flushRecords = 64
	flushBytes   = 64 << 10
)

// logSink batches output and sends it to the coordinator. A batch stays here
// until the coordinator took it, so a short outage loses nothing. In a long one
// the oldest output goes first, and a note says how much.
//
// stdout and stderr are two streams, so their records can reach the agent out
// of order. When gvx numbers the writes (patch 0002), LogSeq puts the records
// back in write order before they are sent.
type logSink struct {
	a    *Agent
	pid  int32
	once sync.Once
	done chan struct{}

	// sendMu guards the batch on its way. It is held while sending, so batches
	// cannot overtake each other and a fast process waits for the network.
	sendMu  sync.Mutex
	post    delivery
	batch   []api.LogRecord
	batchNo int64 // the coordinator drops a number that it already has
	retryAt time.Time

	mu   sync.Mutex
	buf  []api.LogRecord
	size int // cost of buf
	lost int // bytes dropped from buf since the last batch

	// seq is true once a numbered record arrived. pending holds records that
	// wait for the numbers below them; next is the number to send next.
	seq      bool
	pending  map[uint32]api.LogRecord
	next     uint32
	gapSince time.Time
	// skipped holds the numbers that were given up as missing.
	skipped map[uint32]bool
}

func (s *logSink) loop() {
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-s.done:
			return
		case <-tick.C:
			s.flush()
		}
	}
}

func (s *logSink) Log(stream string, data []byte) {
	if len(data) == 0 {
		return
	}
	s.mu.Lock()
	s.pushLocked(api.LogRecord{Stream: stream, Data: data})
	full := s.fullLocked()
	s.mu.Unlock()
	if full {
		s.flush()
	}
}

// LogSeq takes one numbered record. Records wait in map order until the
// numbers below them arrive, so the coordinator sees the guest write order.
func (s *logSink) LogSeq(stream string, seq uint32, data []byte) {
	s.mu.Lock()
	if !s.seq {
		// Numbering starts at 1 for every process, so the sink starts
		// there too, even when a later record arrives first.
		s.seq = true
		s.next = 1
	}
	if seq < s.next {
		// Either a duplicate, or a record that came after its number was given
		// up. The second is real output: send it late and not never.
		if s.skipped[seq] {
			delete(s.skipped, seq)
			s.pushLocked(api.LogRecord{Stream: stream, Data: data})
		}
		s.mu.Unlock()
		return
	}
	if s.pending == nil {
		s.pending = make(map[uint32]api.LogRecord)
	}
	s.pending[seq] = api.LogRecord{Stream: stream, Data: data}
	full := s.fullLocked()
	s.mu.Unlock()
	if full {
		s.flush()
	}
}

func recordCost(r api.LogRecord) int { return len(r.Data) + recordOverhead }

func (s *logSink) pushLocked(rec api.LogRecord) {
	s.buf = append(s.buf, rec)
	s.size += recordCost(rec)
}

func (s *logSink) fullLocked() bool {
	return len(s.buf)+len(s.pending) >= flushRecords || s.size >= flushBytes
}

// collectOrderedLocked moves the records that can be sent now from pending to
// buf, in sequence order. A missing number is skipped after reorderWait, so one
// lost record cannot hold the rest for ever. force sends what is left.
func (s *logSink) collectOrderedLocked(force bool) {
	for {
		if rec, ok := s.pending[s.next]; ok {
			if len(rec.Data) > 0 {
				s.pushLocked(rec)
			}
			delete(s.pending, s.next)
			s.next++
			s.gapSince = time.Time{}
			continue
		}
		if len(s.pending) == 0 {
			s.gapSince = time.Time{}
			return
		}
		oldest := slices.Min(slices.Collect(maps.Keys(s.pending)))
		if force || len(s.pending) >= maxReorderRecords ||
			(!s.gapSince.IsZero() && time.Since(s.gapSince) >= reorderWait) {
			if s.skipped == nil {
				s.skipped = make(map[uint32]bool)
			}
			for seq := s.next; seq < oldest && len(s.skipped) < maxReorderRecords; seq++ {
				s.skipped[seq] = true
			}
			rec := s.pending[oldest]
			if len(rec.Data) > 0 {
				s.pushLocked(rec)
			}
			delete(s.pending, oldest)
			s.next = oldest + 1
			s.gapSince = time.Time{}
			continue
		}
		if s.gapSince.IsZero() {
			s.gapSince = time.Now()
		}
		return
	}
}

func (s *logSink) flush() {
	s.flushWith(false)
}

// flushWith sends what is ready and reports whether nothing is left to send.
// force also sends past a gap and does not wait for the next try after an
// error.
func (s *logSink) flushWith(force bool) bool {
	s.sendMu.Lock()
	defer s.sendMu.Unlock()
	s.mu.Lock()
	if s.seq {
		s.collectOrderedLocked(force)
	}
	s.mu.Unlock()
	if !force && time.Now().Before(s.retryAt) {
		s.trim()
		return false
	}
	for {
		if s.batch == nil {
			if s.batch = s.take(); s.batch == nil {
				return true
			}
			s.batchNo++
		}
		s.post.a, s.post.pid = s.a, s.pid
		path := fmt.Sprintf("%s&batch=%d", s.a.reportPath(s.pid, "logs"), s.batchNo)
		if !s.post.try(path, s.batch) {
			s.retryAt = time.Now().Add(retryPause)
			s.trim()
			return false
		}
		s.batch = nil
	}
}

// trim drops the oldest output above maxLogBacklog.
func (s *logSink) trim() {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for ; s.size > maxLogBacklog && n < len(s.buf); n++ {
		s.size -= recordCost(s.buf[n])
		s.lost += len(s.buf[n].Data)
	}
	s.buf = slices.Delete(s.buf, 0, n)
}

// take removes the next batch from the buffer: at most maxLogPost, or nil when
// the buffer is empty.
func (s *logSink) take() []api.LogRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	var batch []api.LogRecord
	room := maxLogPost
	if s.lost > 0 {
		batch = append(batch, api.LogRecord{
			Stream: api.StreamSystem,
			Data:   fmt.Appendf(nil, "%d bytes of output are lost: the coordinator did not answer\n", s.lost),
		})
		s.lost = 0
	}
	// Only join records when there are many, so that the usual ones keep the
	// boundaries of the writes.
	join := len(s.buf) > flushRecords
	n := 0
	for ; n < len(s.buf) && room > recordOverhead; n++ {
		rec := s.buf[n]
		if len(rec.Data) > room-recordOverhead {
			// Leave the rest of a big record for the next batch.
			head := rec.Data[:room-recordOverhead]
			s.buf[n].Data = rec.Data[len(head):]
			s.size -= len(head)
			batch = append(batch, api.LogRecord{Stream: rec.Stream, Data: head})
			break
		}
		s.size -= recordCost(rec)
		if last := len(batch) - 1; join && last >= 0 && batch[last].Stream == rec.Stream {
			batch[last].Data = append(batch[last].Data, rec.Data...)
			room -= len(rec.Data)
			continue
		}
		rec.Data = slices.Clip(rec.Data)
		batch = append(batch, rec)
		room -= recordCost(rec)
	}
	s.buf = slices.Delete(s.buf, 0, n)
	return batch
}

// Exit sends the remaining output and then the terminal status, and waits for
// the coordinator as long as it takes. The runtime calls it in a goroutine of
// the process.
func (s *logSink) Exit(code int, sig int32, errText string) {
	s.once.Do(func() {
		s.a.release(s.pid)
		close(s.done)
		for !s.flushWith(true) {
			time.Sleep(retryPause)
		}
		s.a.reportExit(s.pid, api.ExitReport{ExitCode: code, Signal: sig, Error: errText})
	})
}
