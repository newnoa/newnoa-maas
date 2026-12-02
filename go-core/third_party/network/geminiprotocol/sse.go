package geminiprotocol

import "bytes"

const maxSSEEvent = 2 << 20

// SSEBridge converts the upstream SSE wire format to Gemini SSE at arbitrary byte boundaries.
type SSEBridge struct {
	stream  *Stream
	partial []byte
	data    []byte
	event   string
	lines   int
	skipLF  bool
	failed  bool
	eof     bool
}

func NewSSEBridge(protocol, publicModel string) (*SSEBridge, error) {
	stream, err := NewStream(protocol, publicModel)
	if err != nil {
		return nil, err
	}
	return &SSEBridge{stream: stream}, nil
}

// Complete reports whether an intact, supported upstream terminal event has been seen.
func (b *SSEBridge) Complete() bool { return !b.failed && b.stream.Complete() }

// Feed accepts an upstream byte chunk. Set eof on a clean upstream EOF to verify the final frame.
func (b *SSEBridge) Feed(chunk []byte, eof bool) (_ []byte, err error) {
	defer func() {
		if err != nil {
			b.failed = true
		}
	}()
	if b.failed || b.eof {
		return nil, ErrMalformed
	}
	var out bytes.Buffer
	for len(chunk) > 0 {
		if b.skipLF {
			if chunk[0] == '\n' {
				chunk = chunk[1:]
			}
			b.skipLF = false
			if len(chunk) == 0 {
				break
			}
		}
		index := bytes.IndexAny(chunk, "\r\n")
		if index < 0 {
			if len(b.partial)+len(chunk) > maxSSEEvent {
				return nil, ErrMalformed
			}
			b.partial = append(b.partial, chunk...)
			break
		}
		if len(b.partial)+index > maxSSEEvent {
			return nil, ErrMalformed
		}
		line := chunk[:index]
		if len(b.partial) > 0 {
			b.partial = append(b.partial, line...)
			line = b.partial
		}
		if err := b.line(line, &out); err != nil {
			return nil, err
		}
		b.partial = b.partial[:0]
		b.skipLF = chunk[index] == '\r'
		chunk = chunk[index+1:]
	}
	if eof {
		b.eof = true
		if len(b.partial) > 0 || b.lines > 0 || b.event != "" || !b.Complete() {
			return nil, ErrMalformed
		}
	}
	return out.Bytes(), nil
}

func (b *SSEBridge) line(line []byte, out *bytes.Buffer) error {
	if len(line) == 0 {
		if b.lines == 0 {
			b.event = ""
			return nil
		}
		events, err := b.stream.Translate(b.event, b.data)
		b.data = b.data[:0]
		b.event = ""
		b.lines = 0
		if err != nil {
			return err
		}
		for _, event := range events {
			out.WriteString("data: ")
			out.Write(event)
			out.WriteString("\n\n")
		}
		return nil
	}
	if line[0] == ':' {
		// Preserve keepalive timing without copying potentially sensitive provider comments.
		if !b.stream.Complete() {
			out.WriteString(":\n\n")
		}
		return nil
	}
	field, val, _ := bytes.Cut(line, []byte(":"))
	val, _ = bytes.CutPrefix(val, []byte(" "))
	switch string(field) {
	case "event":
		if len(val) > 128 || bytes.IndexByte(val, 0) >= 0 {
			return ErrMalformed
		}
		b.event = string(val)
	case "data":
		if len(b.data)+len(val)+1 > maxSSEEvent {
			return ErrMalformed
		}
		if b.lines > 0 {
			b.data = append(b.data, '\n')
		}
		b.data = append(b.data, val...)
		b.lines++
	}
	return nil
}
