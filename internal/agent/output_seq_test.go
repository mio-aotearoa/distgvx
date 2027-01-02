package agent

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gfire-sigs/distgvx/internal/api"
)

// squeezeReader returns at most n bytes per Read, so a test can split frames
// in awkward places.
type squeezeReader struct {
	r io.Reader
	n int
}

func (s *squeezeReader) Read(p []byte) (int, error) {
	if len(p) > s.n {
		p = p[:s.n]
	}
	return s.r.Read(p)
}

func frame(seq uint32, data string) []byte {
	out := make([]byte, seqFrameHeaderLen)
	binary.BigEndian.PutUint32(out[0:4], seqFrameMagic)
	binary.BigEndian.PutUint32(out[4:8], seq)
	binary.BigEndian.PutUint32(out[8:12], uint32(len(data)))
	return append(out, data...)
}

func TestOutputStreamReadsFramesInAnyChunking(t *testing.T) {
	raw := append(frame(1, "out one\n"), frame(2, "err one\n")...)
	raw = append(raw, frame(3, "out two\n")...)
	for _, chunk := range []int{1, 2, 3, 7, 4096} {
		out := newOutputStream(&squeezeReader{r: strings.NewReader(string(raw)), n: chunk})
		var got []string
		var seqs []uint32
		for {
			seq, data, err := out.next()
			if len(data) > 0 {
				got = append(got, string(data))
				seqs = append(seqs, seq)
			}
			if err != nil {
				if !errors.Is(err, io.EOF) {
					t.Fatalf("chunk %d: next = %v", chunk, err)
				}
				break
			}
		}
		want := []string{"out one\n", "err one\n", "out two\n"}
		if len(got) != len(want) {
			t.Fatalf("chunk %d: got %q, want %q", chunk, got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Errorf("chunk %d: record %d = %q, want %q", chunk, i, got[i], want[i])
			}
			if seqs[i] != uint32(i+1) {
				t.Errorf("chunk %d: record %d has sequence %d", chunk, i, seqs[i])
			}
		}
	}
}

func TestOutputStreamPassesPlainBytesThrough(t *testing.T) {
	out := newOutputStream(strings.NewReader("plain stdout\n"))
	seq, data, err := out.next()
	if err != nil {
		t.Fatalf("next = %v", err)
	}
	if seq != 0 {
		t.Errorf("sequence = %d, want 0 for an unsequenced stream", seq)
	}
	if string(data) != "plain stdout\n" {
		t.Errorf("data = %q", data)
	}
	if _, _, err := out.next(); !errors.Is(err, io.EOF) {
		t.Errorf("second next = %v, want EOF", err)
	}
}

func TestOutputStreamRejectsABrokenFrame(t *testing.T) {
	first := frame(1, "ok")
	raw := append(append([]byte(nil), first...), frame(2, "bad")...)
	// Break the marker of the second frame.
	binary.BigEndian.PutUint32(raw[len(first):], 0x01020304)
	out := newOutputStream(strings.NewReader(string(raw)))
	if _, data, err := out.next(); err != nil || string(data) != "ok" {
		t.Fatalf("first frame = %q, %v", data, err)
	}
	if _, _, err := out.next(); err == nil {
		t.Error("a bad frame marker was accepted")
	}
}

// collectRecords returns every log record that the agent sent, in send order.
func collectRecords(t *testing.T) (*logSink, func() []api.LogRecord) {
	t.Helper()
	var mu sync.Mutex
	var recs []api.LogRecord
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var batch []api.LogRecord
		if err := json.NewDecoder(r.Body).Decode(&batch); err != nil {
			t.Errorf("decode logs: %v", err)
		}
		mu.Lock()
		recs = append(recs, batch...)
		mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)
	a := &Agent{cfg: Config{Coordinator: srv.URL}, http: http.DefaultClient}
	sink := &logSink{a: a, pid: 7, done: make(chan struct{})}
	return sink, func() []api.LogRecord {
		mu.Lock()
		defer mu.Unlock()
		return append([]api.LogRecord(nil), recs...)
	}
}

func TestLogSinkSendsNumberedRecordsInOrder(t *testing.T) {
	sink, sent := collectRecords(t)
	// The two streams can reach the agent out of order.
	sink.LogSeq(api.StreamStdout, 1, []byte("out1\n"))
	sink.LogSeq(api.StreamStdout, 3, []byte("out2\n"))
	sink.LogSeq(api.StreamStderr, 2, []byte("err1\n"))
	sink.LogSeq(api.StreamStderr, 4, []byte("err2\n"))
	// Wait past the gap window so the last records are not held back.
	time.Sleep(reorderWait + 50*time.Millisecond)
	sink.flush()
	got := sent()
	want := []string{"out1\n", "err1\n", "out2\n", "err2\n"}
	if len(got) != len(want) {
		t.Fatalf("sent %d records, want %d: %+v", len(got), len(want), got)
	}
	for i := range want {
		if string(got[i].Data) != want[i] {
			t.Errorf("record %d = %q, want %q", i, got[i].Data, want[i])
		}
	}
	if got[1].Stream != api.StreamStderr {
		t.Errorf("record 1 came from %q, want stderr", got[1].Stream)
	}
}

func TestLogSinkWaitsForAMissingNumber(t *testing.T) {
	sink, sent := collectRecords(t)
	sink.LogSeq(api.StreamStdout, 2, []byte("second\n"))
	sink.flush()
	if got := sent(); len(got) != 0 {
		t.Fatalf("record 2 was sent before record 1: %+v", got)
	}
	sink.LogSeq(api.StreamStdout, 1, []byte("first\n"))
	sink.flush()
	got := sent()
	if len(got) != 2 || string(got[0].Data) != "first\n" || string(got[1].Data) != "second\n" {
		t.Fatalf("got %+v, want first then second", got)
	}
}

func TestLogSinkSkipsAPersistentGap(t *testing.T) {
	sink, sent := collectRecords(t)
	sink.LogSeq(api.StreamStdout, 1, []byte("one\n"))
	sink.LogSeq(api.StreamStdout, 3, []byte("three\n"))
	sink.flush()
	if got := sent(); len(got) != 1 || string(got[0].Data) != "one\n" {
		t.Fatalf("got %+v, want only one while the gap waits", got)
	}
	// Pretend that record 2 has been missing longer than the wait.
	sink.mu.Lock()
	sink.gapSince = time.Now().Add(-time.Hour)
	sink.mu.Unlock()
	sink.flush()
	got := sent()
	if len(got) != 2 || string(got[1].Data) != "three\n" {
		t.Fatalf("got %+v, want one then three", got)
	}
}

func TestLogSinkSendsEverythingAtExit(t *testing.T) {
	sink, sent := collectRecords(t)
	sink.LogSeq(api.StreamStdout, 2, []byte("two\n"))
	sink.LogSeq(api.StreamStdout, 1, []byte("one\n"))
	sink.LogSeq(api.StreamStdout, 4, []byte("four\n"))
	sink.flushWith(true)
	got := sent()
	want := []string{"one\n", "two\n", "four\n"}
	if len(got) != len(want) {
		t.Fatalf("got %d records, want %d: %+v", len(got), len(want), got)
	}
	for i := range want {
		if string(got[i].Data) != want[i] {
			t.Errorf("record %d = %q, want %q", i, got[i].Data, want[i])
		}
	}
}

func TestLogSinkDropsANumberItAlreadySent(t *testing.T) {
	sink, sent := collectRecords(t)
	sink.LogSeq(api.StreamStdout, 1, []byte("one\n"))
	sink.LogSeq(api.StreamStdout, 2, []byte("two\n"))
	sink.flushWith(true)
	sink.LogSeq(api.StreamStdout, 1, []byte("one again\n"))
	sink.flushWith(true)
	got := sent()
	if len(got) != 2 {
		t.Fatalf("got %+v, want the two records once each", got)
	}
}

func TestLogSinkKeepsARecordThatComesAfterItsGap(t *testing.T) {
	sink, sent := collectRecords(t)
	sink.LogSeq(api.StreamStderr, 2, []byte("two\n"))
	sink.flushWith(true)
	sink.LogSeq(api.StreamStdout, 1, []byte("one\n"))
	sink.LogSeq(api.StreamStdout, 1, []byte("one again\n"))
	sink.flushWith(true)
	got := sent()
	if len(got) != 2 || string(got[1].Data) != "one\n" {
		t.Fatalf("got %+v, want two and then the late one", got)
	}
}

func TestTakeCutsBatches(t *testing.T) {
	s := &logSink{}
	big := bytes.Repeat([]byte("0123456789"), maxLogPost/4) // 2.5 batches
	s.pushLocked(api.LogRecord{Stream: "a", Data: big})
	for range 100000 {
		s.pushLocked(api.LogRecord{Stream: "a", Data: []byte("x")})
	}
	var all []byte
	for batch := s.take(); batch != nil; batch = s.take() {
		size := 0
		for _, r := range batch {
			size += recordCost(r)
			all = append(all, r.Data...)
		}
		if size > maxLogPost {
			t.Errorf("batch of %d, want at most %d", size, maxLogPost)
		}
	}
	if !bytes.Equal(all, append(big, bytes.Repeat([]byte("x"), 100000)...)) {
		t.Errorf("%d bytes came out changed", len(all))
	}
	if s.size != 0 || len(s.buf) != 0 {
		t.Errorf("left: size %d, %d records", s.size, len(s.buf))
	}
}

func TestLongOutageDropsTheOldestOutput(t *testing.T) {
	s := &logSink{}
	for i := range 40 {
		s.pushLocked(api.LogRecord{Stream: "a", Data: bytes.Repeat([]byte{byte(i)}, 64<<10)})
	}
	s.trim()
	batch := s.take()
	if s.lost != 0 || batch[0].Stream != api.StreamSystem || !strings.Contains(string(batch[0].Data), "bytes of output are lost") {
		t.Errorf("first record = %q %q", batch[0].Stream, batch[0].Data)
	}
	if last := batch[len(batch)-1].Data; last[0] != 39 {
		t.Errorf("the newest output is gone; last is %d", last[0])
	}
}
