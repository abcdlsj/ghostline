package ghostline

import (
	"bytes"
	"fmt"
	"strconv"
	"strings"
	"sync"
)

// ColorQueryKind identifies the terminal color requested by an OSC query.
type ColorQueryKind uint8

const (
	// ColorQueryForeground is the default text color (OSC 10).
	ColorQueryForeground ColorQueryKind = 10
	// ColorQueryBackground is the default background color (OSC 11).
	ColorQueryBackground ColorQueryKind = 11
)

// ColorQueryCallback supplies a color for an OSC 10 or OSC 11 query.
//
// The callback should return a six-digit RGB value with an optional leading
// '#'. It returns false when the requested color is not available. A callback
// is optional; without one, unknown colors receive no reply. Feed invokes the
// callback synchronously without holding the responder's internal lock. The
// callback may re-enter the responder. Concurrent Feed calls may invoke it
// concurrently.
type ColorQueryCallback func(ColorQueryKind) (color string, ok bool)

// QueryResponder answers terminal capability queries while a session has no
// attached terminal client. TUIs such as Codex send DA/DSR/OSC/kitty
// keyboard queries at startup. A raw PTY has nobody to answer until a client
// attaches, so the application may downgrade itself (for example disabling
// colors). Replies are written back into the PTY as input, never into output.
// Feed and Resize are safe for concurrent use. The responder starts no
// goroutines.
type QueryResponder struct {
	mu         sync.Mutex
	pending    []byte
	rows       int
	cols       int
	colorQuery ColorQueryCallback
}

// NewQueryResponder returns a responder initialized to a 120x36 terminal.
func NewQueryResponder() *QueryResponder {
	return NewQueryResponderWithColorQuery(nil)
}

// NewQueryResponderWithColorQuery returns a responder that uses callback to
// answer OSC 10 and OSC 11 color queries.
func NewQueryResponderWithColorQuery(callback ColorQueryCallback) *QueryResponder {
	return &QueryResponder{rows: 36, cols: 120, colorQuery: callback}
}

type pendingQueryReply struct {
	fixed     []byte
	colorKind ColorQueryKind
}

// Resize updates the window size reported in XTWINOPS replies.
func (r *QueryResponder) Resize(columns, rows int) {
	if columns <= 0 || rows <= 0 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.cols = columns
	r.rows = rows
}

// Feed scans output bytes for complete terminal queries and returns the
// replies to write back into the PTY. Queries split across chunks are
// buffered until complete or until they prove not to be queries. Color
// callbacks run synchronously after parsing and outside the internal lock.
func (r *QueryResponder) Feed(data []byte) [][]byte {
	r.mu.Lock()
	pending := r.feedLocked(data)
	callback := r.colorQuery
	r.mu.Unlock()

	replies := make([][]byte, 0, len(pending))
	for _, reply := range pending {
		if len(reply.fixed) != 0 {
			replies = append(replies, reply.fixed)
			continue
		}
		if callback == nil || reply.colorKind == 0 {
			continue
		}
		color, ok := callback(reply.colorKind)
		if !ok {
			continue
		}
		value, ok := formatOSCColor(color)
		if !ok {
			continue
		}
		replies = append(replies, []byte(fmt.Sprintf("\x1b]%d;%s\x1b\\", reply.colorKind, value)))
	}
	return replies
}

func (r *QueryResponder) feedLocked(data []byte) []pendingQueryReply {
	r.pending = append(r.pending, data...)
	var replies []pendingQueryReply
	for {
		index := bytes.IndexByte(r.pending, 0x1b)
		if index < 0 {
			r.pending = nil
			return replies
		}
		if index > 0 {
			r.pending = r.pending[index:]
		}
		if len(r.pending) < 2 {
			return replies
		}
		switch r.pending[1] {
		case '[':
			final, complete := csiFinal(r.pending[2:])
			if !complete {
				if final >= 0 {
					// A byte that cannot belong to a CSI sequence; drop the
					// leading escape and keep scanning the rest.
					r.pending = r.pending[1:]
					continue
				}
				if len(r.pending) > 256 {
					r.pending = nil
				}
				return replies
			}
			sequence := r.pending[2 : 2+final+1]
			r.pending = r.pending[2+final+1:]
			if reply := r.csiReply(sequence); len(reply) > 0 {
				replies = append(replies, pendingQueryReply{fixed: reply})
			}
		case ']':
			end, complete := oscEnd(r.pending[2:])
			if !complete {
				if end >= 0 {
					r.pending = r.pending[1:]
					continue
				}
				if len(r.pending) > 4096 {
					r.pending = nil
				}
				return replies
			}
			sequence := r.pending[2 : 2+end]
			r.pending = r.pending[2+end:]
			if kind, ok := oscColorQuery(sequence); ok {
				replies = append(replies, pendingQueryReply{colorKind: kind})
			}
		default:
			r.pending = r.pending[1:]
		}
	}
}

// csiFinal finds the final byte of a CSI sequence in body (the bytes after
// ESC [). A negative index with complete=false means the buffer is still
// incomplete; an index with complete=false means the byte at that index
// cannot be part of a CSI sequence.
func csiFinal(body []byte) (index int, complete bool) {
	for i := 0; i < len(body); i++ {
		if body[i] >= 0x40 && body[i] <= 0x7e {
			return i, true
		}
		if body[i] < 0x20 || body[i] == 0x7f {
			return i, false
		}
	}
	return -1, false
}

// oscEnd finds the end of an OSC sequence in body (the bytes after ESC ]).
// Returns the index of the terminating BEL or ST start; the terminator
// itself is not part of the returned range.
func oscEnd(body []byte) (index int, complete bool) {
	for i := 0; i < len(body); i++ {
		if body[i] == 0x07 {
			return i, true
		}
		if body[i] == 0x1b {
			if i+1 < len(body) && body[i+1] == '\\' {
				return i, true
			}
			return i, false
		}
		if body[i] < 0x20 {
			return i, false
		}
	}
	return -1, false
}

func (r *QueryResponder) csiReply(sequence []byte) []byte {
	final := sequence[len(sequence)-1]
	params := sequence[:len(sequence)-1]
	switch final {
	case 'c':
		// Primary DA. xterm-256color identifiers; the exact feature list is
		// less important than answering, otherwise TUIs assume a dumb
		// terminal and suppress colors.
		if len(params) > 0 && params[0] == '>' {
			return []byte("\x1b[>0;0;0c")
		}
		return []byte("\x1b[?62;c")
	case 'n':
		switch string(params) {
		case "5":
			return []byte("\x1b[0n")
		case "6":
			return []byte("\x1b[1;1R")
		}
	case 'u':
		// kitty keyboard protocol query: CSI ? u. Answering with the query
		// itself means "supported".
		if string(params) == "?" {
			return []byte("\x1b[?u")
		}
	case 'p':
		// DECRQM: CSI ? Ps $ p. Report recognized modes as currently reset
		// (Pm=2), except modes that default to set (7 auto-wrap, 25 cursor
		// visible). Reporting Pm=1 ("already set") for mode 2026 makes
		// Bubble Tea v2 / Ultraviolet TUIs disable synchronized output for
		// the lifetime of the session.
		if len(params) >= 2 && params[0] == '?' && params[len(params)-1] == '$' {
			mode := params[1 : len(params)-1]
			state := ";2$y"
			switch string(mode) {
			case "7", "25":
				state = ";1$y"
			}
			reply := make([]byte, 0, len(mode)+6)
			reply = append(reply, "\x1b[?"...)
			reply = append(reply, mode...)
			reply = append(reply, state...)
			return reply
		}
	case 't':
		switch string(params) {
		case "14":
			return []byte(fmt.Sprintf("\x1b[4;%d;%dt", r.rows, r.cols))
		case "16":
			return []byte(fmt.Sprintf("\x1b[4;%d;%dt", r.rows*24, r.cols*8))
		case "18":
			return []byte(fmt.Sprintf("\x1b[8;%d;%dt", r.rows, r.cols))
		}
	}
	return nil
}

func oscColorQuery(sequence []byte) (ColorQueryKind, bool) {
	switch string(sequence) {
	case "10;?":
		return ColorQueryForeground, true
	case "11;?":
		return ColorQueryBackground, true
	default:
		return 0, false
	}
}

func formatOSCColor(color string) (string, bool) {
	value := strings.TrimSpace(color)
	if strings.HasPrefix(strings.ToLower(value), "rgb:") {
		components := strings.Split(value[4:], "/")
		if len(components) != 3 {
			return "", false
		}
		for _, component := range components {
			if len(component) == 0 || len(component) > 4 {
				return "", false
			}
			if _, err := strconv.ParseUint(component, 16, 16); err != nil {
				return "", false
			}
		}
		return "rgb:" + strings.ToLower(strings.Join(components, "/")), true
	}
	value = strings.TrimPrefix(value, "#")
	if len(value) == 3 {
		value = strings.Repeat(string(value[0]), 2) +
			strings.Repeat(string(value[1]), 2) +
			strings.Repeat(string(value[2]), 2)
	}
	if len(value) != 6 {
		return "", false
	}
	for _, component := range []string{value[0:2], value[2:4], value[4:6]} {
		if _, err := strconv.ParseUint(component, 16, 8); err != nil {
			return "", false
		}
	}
	return fmt.Sprintf("rgb:%[1]s%[1]s/%[2]s%[2]s/%[3]s%[3]s", strings.ToLower(value[0:2]), strings.ToLower(value[2:4]), strings.ToLower(value[4:6])), true
}
