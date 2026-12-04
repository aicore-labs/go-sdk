package sdk

import (
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
)

// chunkReader replays a stream in fixed arrival chunks so partial lines appear
// exactly where a real pipe would split them.
type chunkReader struct {
	chunks  []string
	index   int
	current []byte
}

func (r *chunkReader) Read(p []byte) (int, error) {
	for len(r.current) == 0 {
		if r.index >= len(r.chunks) {
			return 0, io.EOF
		}
		r.current = []byte(r.chunks[r.index])
		r.index++
	}
	n := copy(p, r.current)
	r.current = r.current[n:]
	return n, nil
}

type errReader struct {
	err error
}

func (r errReader) Read([]byte) (int, error) {
	return 0, r.err
}

func readAllFrames(t *testing.T, reader *FrameReader) []string {
	t.Helper()
	var frames []string
	for {
		frame, err := reader.ReadFrame()
		if errors.Is(err, io.EOF) {
			return frames
		}
		if err != nil {
			t.Fatalf("ReadFrame: %v", err)
		}
		frames = append(frames, string(frame))
	}
}

func TestFrameReaderHandlesSplitWrites(t *testing.T) {
	reader := &chunkReader{chunks: []string{`{"jsonrpc":"2.0","id":2,`, `"method":"echo","params":{}}` + "\n" + `{"jsonrpc":"2.0","method":"watch.changed"}` + "\n"}}
	frames := readAllFrames(t, NewFrameReader(reader, DefaultMaxFrameBytes))
	if len(frames) != 2 {
		t.Fatalf("frames = %d, want 2: %q", len(frames), frames)
	}
	if frames[0] != `{"jsonrpc":"2.0","id":2,"method":"echo","params":{}}` {
		t.Fatalf("frame 0 = %q", frames[0])
	}
	if frames[1] != `{"jsonrpc":"2.0","method":"watch.changed"}` {
		t.Fatalf("frame 1 = %q", frames[1])
	}
}

func TestFrameReaderHandlesSplitMultibyteCharacter(t *testing.T) {
	// The first chunk ends in the middle of the UTF-8 encoding of "中".
	reader := &chunkReader{chunks: []string{"{\"value\":\"\xe4\xb8", "\xad\"}\n"}}
	frames := readAllFrames(t, NewFrameReader(reader, DefaultMaxFrameBytes))
	if len(frames) != 1 {
		t.Fatalf("frames = %d, want 1", len(frames))
	}
	if !strings.Contains(frames[0], "中") {
		t.Fatalf("frame lost the multibyte character: %q", frames[0])
	}
}

func TestFrameReaderMultipleFramesPerRead(t *testing.T) {
	stream := "{\"a\":1}\n{\"b\":2}\n{\"c\":3}\n"
	frames := readAllFrames(t, NewFrameReader(strings.NewReader(stream), DefaultMaxFrameBytes))
	if len(frames) != 3 {
		t.Fatalf("frames = %d, want 3: %q", len(frames), frames)
	}
	if frames[2] != `{"c":3}` {
		t.Fatalf("last frame = %q", frames[2])
	}
}

func TestFrameReaderDispatchesTrailingFrameAtEOF(t *testing.T) {
	frames := readAllFrames(t, NewFrameReader(strings.NewReader(`{"id":4}`), DefaultMaxFrameBytes))
	if len(frames) != 1 || frames[0] != `{"id":4}` {
		t.Fatalf("frames = %q, want one unterminated frame", frames)
	}
}

func TestFrameReaderIgnoresEmptyLines(t *testing.T) {
	stream := "\n\n{\"id\":5}\n\n   \n"
	frames := readAllFrames(t, NewFrameReader(strings.NewReader(stream), DefaultMaxFrameBytes))
	if len(frames) != 1 || frames[0] != `{"id":5}` {
		t.Fatalf("frames = %q, want exactly the non-empty line", frames)
	}
}

func TestFrameReaderAcceptsCRLF(t *testing.T) {
	frames := readAllFrames(t, NewFrameReader(strings.NewReader("{\"id\":6}\r\n{\"id\":7}\r\n"), DefaultMaxFrameBytes))
	if len(frames) != 2 {
		t.Fatalf("frames = %q, want 2", frames)
	}
	if frames[0] != `{"id":6}` || frames[1] != `{"id":7}` {
		t.Fatalf("CRLF terminator leaked into frames: %q", frames)
	}
}

func TestFrameReaderEmptyStreamIsEOF(t *testing.T) {
	reader := NewFrameReader(strings.NewReader(""), DefaultMaxFrameBytes)
	if _, err := reader.ReadFrame(); !errors.Is(err, io.EOF) {
		t.Fatalf("err = %v, want io.EOF", err)
	}
}

func TestFrameReaderRejectsOversizedFrame(t *testing.T) {
	reader := NewFrameReader(strings.NewReader(strings.Repeat("a", 65)), 64)
	_, err := reader.ReadFrame()
	if !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("err = %v, want ErrFrameTooLarge", err)
	}
	// The stream is fatal: a second read must not resume mid-line.
	if _, again := reader.ReadFrame(); !errors.Is(again, ErrFrameTooLarge) {
		t.Fatalf("second err = %v, want the same fatal error", again)
	}
}

func TestFrameReaderAcceptsFrameAtExactLimit(t *testing.T) {
	reader := NewFrameReader(strings.NewReader(`{"id":8}`+"\n"), 8)
	frame, err := reader.ReadFrame()
	if err != nil {
		t.Fatalf("ReadFrame: %v", err)
	}
	if string(frame) != `{"id":8}` {
		t.Fatalf("frame = %q", frame)
	}
}

func TestFrameReaderPropagatesReadError(t *testing.T) {
	boom := errors.New("boom")
	reader := NewFrameReader(errReader{err: boom}, DefaultMaxFrameBytes)
	if _, err := reader.ReadFrame(); !errors.Is(err, boom) {
		t.Fatalf("err = %v, want boom", err)
	}
	if _, err := reader.ReadFrame(); !errors.Is(err, boom) {
		t.Fatalf("err after fatal = %v, want boom", err)
	}
}

func TestFrameWriterTerminatesEveryFrame(t *testing.T) {
	var buffer strings.Builder
	writer := NewFrameWriter(&buffer)
	if err := writer.WriteFrame([]byte(`{"id":1}`)); err != nil {
		t.Fatalf("WriteFrame: %v", err)
	}
	if err := writer.WriteFrame([]byte(`{"id":2}`)); err != nil {
		t.Fatalf("WriteFrame: %v", err)
	}
	if got := buffer.String(); got != "{\"id\":1}\n{\"id\":2}\n" {
		t.Fatalf("output = %q", got)
	}
}

func TestFrameWriterConcurrentWritesStayFramed(t *testing.T) {
	var buffer strings.Builder
	writer := NewFrameWriter(&buffer)
	const workers, perWorker = 8, 25

	var group sync.WaitGroup
	for worker := 0; worker < workers; worker++ {
		group.Add(1)
		go func() {
			defer group.Done()
			for index := 0; index < perWorker; index++ {
				if err := writer.WriteFrame([]byte(`{"ok":true}`)); err != nil {
					return
				}
			}
		}()
	}
	group.Wait()

	frames := readAllFrames(t, NewFrameReader(strings.NewReader(buffer.String()), DefaultMaxFrameBytes))
	if len(frames) != workers*perWorker {
		t.Fatalf("frames = %d, want %d", len(frames), workers*perWorker)
	}
	for _, frame := range frames {
		if frame != `{"ok":true}` {
			t.Fatalf("interleaved frame %q", frame)
		}
	}
}

func TestFrameWriterPropagatesWriteError(t *testing.T) {
	boom := errors.New("closed")
	writer := NewFrameWriter(errWriter{err: boom})
	if err := writer.WriteFrame([]byte(`{"id":1}`)); !errors.Is(err, boom) {
		t.Fatalf("err = %v, want boom", err)
	}
	if err := writer.Flush(); !errors.Is(err, boom) {
		t.Fatalf("Flush err = %v, want boom", err)
	}
}

type errWriter struct {
	err error
}

func (w errWriter) Write([]byte) (int, error) {
	return 0, w.err
}
