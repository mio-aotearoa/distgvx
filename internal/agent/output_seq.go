package agent

import (
	"encoding/binary"
	"fmt"
	"io"
)

// Constants of the sequenced output frames of gvx patch 0002. They mirror
// gvx.SequencedOutputMagic, SequencedOutputHeaderLen and
// control.ExecStartRequest.SequencedOutput.
const (
	seqFrameMagic     uint32 = 0x44564758 // "DGVX"
	seqFrameHeaderLen        = 12
	// maxSeqFrame bounds a frame payload. A write larger than this is a bug
	// in the sender, not real process output.
	maxSeqFrame = 64 << 20
)

// outputStream reads one guest output channel. A patched gvx prefixes every
// write with a frame: magic, sequence number and length, each 4 bytes
// big-endian, then the payload. An unpatched gvx sends plain bytes. The stream
// mode is decided by the first four bytes, so both senders work.
//
// A channel is a byte stream: one read can stop in the middle of a frame and
// can hold several frames. next() hides that split.
type outputStream struct {
	rd      io.Reader
	buf     []byte
	decided bool
	framed  bool
}

func newOutputStream(rd io.Reader) *outputStream {
	return &outputStream{rd: rd}
}

// fill reads until o.buf holds at least n bytes.
func (o *outputStream) fill(n int) error {
	for len(o.buf) < n {
		if len(o.buf) == cap(o.buf) {
			bigger := make([]byte, len(o.buf), max(2*cap(o.buf), n, 4096))
			copy(bigger, o.buf)
			o.buf = bigger
		}
		m, err := o.rd.Read(o.buf[len(o.buf):cap(o.buf)])
		o.buf = o.buf[:len(o.buf)+m]
		if err != nil {
			if len(o.buf) >= n {
				return nil
			}
			return err
		}
	}
	return nil
}

// next returns the next record of the channel. seq is zero for an unsequenced
// stream. It returns an error when the channel ends or a frame is bad.
func (o *outputStream) next() (uint32, []byte, error) {
	if !o.decided {
		err := o.fill(4)
		if len(o.buf) == 0 {
			if err == nil {
				err = io.ErrUnexpectedEOF
			}
			return 0, nil, err
		}
		o.decided = true
		o.framed = len(o.buf) >= 4 && binary.BigEndian.Uint32(o.buf[:4]) == seqFrameMagic
	}
	if !o.framed {
		if len(o.buf) == 0 {
			if err := o.fill(1); err != nil {
				return 0, nil, err
			}
		}
		data := append([]byte(nil), o.buf...)
		o.buf = o.buf[:0]
		return 0, data, nil
	}
	if err := o.fill(seqFrameHeaderLen); err != nil {
		return 0, nil, err
	}
	if got := binary.BigEndian.Uint32(o.buf[:4]); got != seqFrameMagic {
		return 0, nil, fmt.Errorf("bad output frame marker %#x", got)
	}
	n := int(binary.BigEndian.Uint32(o.buf[8:12]))
	if n > maxSeqFrame {
		return 0, nil, fmt.Errorf("output frame of %d bytes is too large", n)
	}
	if err := o.fill(seqFrameHeaderLen + n); err != nil {
		return 0, nil, err
	}
	seq := binary.BigEndian.Uint32(o.buf[4:8])
	data := append([]byte(nil), o.buf[seqFrameHeaderLen:seqFrameHeaderLen+n]...)
	copy(o.buf, o.buf[seqFrameHeaderLen+n:])
	o.buf = o.buf[:len(o.buf)-(seqFrameHeaderLen+n)]
	return seq, data, nil
}
