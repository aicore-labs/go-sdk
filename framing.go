package sdk

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"sync"
)

// DefaultMaxFrameBytes is the frameBytes limit from methods.json: 4 MiB per
// NDJSON frame on stdio (and per MessagePort message on the UI link).
const DefaultMaxFrameBytes = 4 << 20

// ErrFrameTooLarge marks a frame that exceeds the configured limit. It is a
// fatal stream error: the reader stops reading and the link is unusable.
var ErrFrameTooLarge = errors.New("sdk: frame exceeds frameBytes limit")

// FrameReader splits a byte stream into NDJSON frames.
//
// It buffers partial lines until the newline arrives, dispatches a trailing
// frame terminated by EOF instead of a newline, and ignores empty lines. Lines
// larger than the configured limit are fatal and reported as ErrFrameTooLarge
// so a peer cannot exhaust memory by never sending a newline.
type FrameReader struct {
	reader   *bufio.Reader
	maxBytes int
	buffer   []byte
	fatal    error
}

// NewFrameReader wraps r with the given frame limit. A non-positive maxBytes
// selects DefaultMaxFrameBytes.
func NewFrameReader(r io.Reader, maxBytes int) *FrameReader {
	if maxBytes <= 0 {
		maxBytes = DefaultMaxFrameBytes
	}
	return &FrameReader{reader: bufio.NewReaderSize(r, 64<<10), maxBytes: maxBytes}
}

// ReadFrame returns the next complete frame without its line terminator.
// It returns io.EOF once the stream ends cleanly and the remembered fatal error
// (e.g. ErrFrameTooLarge) after the stream became unusable.
func (r *FrameReader) ReadFrame() ([]byte, error) {
	if r.fatal != nil {
		return nil, r.fatal
	}
	for {
		r.buffer = r.buffer[:0]
		var readErr error
		for {
			chunk, err := r.reader.ReadSlice('\n')
			r.buffer = append(r.buffer, chunk...)
			if length := frameLength(r.buffer); length > r.maxBytes {
				r.fatal = fmt.Errorf("%w: %d > %d", ErrFrameTooLarge, length, r.maxBytes)
				return nil, r.fatal
			}
			readErr = err
			if errors.Is(err, bufio.ErrBufferFull) {
				continue
			}
			break
		}
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			r.fatal = readErr
			return nil, r.fatal
		}
		if frame := trimFrameLine(r.buffer); len(frame) > 0 {
			return append([]byte(nil), frame...), nil
		}
		if readErr != nil {
			return nil, io.EOF
		}
	}
}

// frameLength is the frame size excluding the line terminator.
func frameLength(buffer []byte) int {
	n := len(buffer)
	if n > 0 && buffer[n-1] == '\n' {
		n--
	}
	if n > 0 && buffer[n-1] == '\r' {
		n--
	}
	return n
}

// trimFrameLine strips the line terminator and reports whitespace-only lines as
// empty, because the contract says an empty line is ignored rather than an
// error.
func trimFrameLine(line []byte) []byte {
	line = bytes.TrimSuffix(line, []byte("\n"))
	line = bytes.TrimSuffix(line, []byte("\r"))
	if len(bytes.TrimSpace(line)) == 0 {
		return nil
	}
	return line
}

// FrameWriter serialises frames onto a shared writer. All writes are guarded by
// a mutex so handler goroutines can report progress and results concurrently.
type FrameWriter struct {
	mu     sync.Mutex
	writer *bufio.Writer
}

// NewFrameWriter wraps w.
func NewFrameWriter(w io.Writer) *FrameWriter {
	return &FrameWriter{writer: bufio.NewWriterSize(w, 64<<10)}
}

// WriteFrame appends one newline-terminated frame and flushes it so a host
// waiting on the pipe observes the message immediately.
func (w *FrameWriter) WriteFrame(frame []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if _, err := w.writer.Write(frame); err != nil {
		return err
	}
	if err := w.writer.WriteByte('\n'); err != nil {
		return err
	}
	return w.writer.Flush()
}

// Flush drains buffered output; WriteFrame already flushes, so this is only
// needed by embedders that share the writer.
func (w *FrameWriter) Flush() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.writer.Flush()
}
