// Package warble is a tiny error-reporting client for the warble error-tracking
// service. It is pure stdlib (no framework dependency) so it drops into any Go
// backend; the ~10-line Gin adapter is in the package doc below.
//
// Usage:
//
//	wc := warble.New("https://feedback.example.com", "myapp", os.Getenv("WARBLE_KEY"))
//	defer wc.Recover()               // catch a panic in this goroutine
//	wc.CaptureError(err, warble.Ctx{"path": "/api/x"}) // manual capture
package warble

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"runtime"
	"runtime/debug"
	"strings"
	"sync"
	"time"
)

// Ctx is arbitrary structured context attached to an event (request path, user,
// status code, etc). Kept small; it is stored as an opaque JSON blob server-side.
type Ctx map[string]any

// Client posts errors to a warble ingest endpoint. Safe for concurrent use.
type Client struct {
	endpoint string
	key      string
	http     *http.Client

	// server identifies which deployment/host reported the error (e.g.
	// "test.diciai.com"). Sent on every event so the dashboard can show a
	// "source" column; without it every project's errors look host-less.
	server string

	// Client-side throttle: collapse a storm of the same error at the source so a
	// bad deploy loop can't hammer the ingest endpoint. The server groups anyway;
	// this just avoids the network flood.
	// ponytail: fixed window per fingerprint, dropped events are silently skipped.
	// Ceiling: no dropped-count reporting. Upgrade path = carry a count in the
	// payload and reset it on send.
	window time.Duration
	mu     sync.Mutex
	seen   map[string]time.Time
}

// New builds a client. baseURL is the warble root (no trailing /api/error);
// project and ingestKey come from the project's warble config.
func New(baseURL, project, ingestKey string) *Client {
	base := strings.TrimRight(baseURL, "/")
	return &Client{
		endpoint: base + "/api/error?project=" + project,
		key:      ingestKey,
		http:     &http.Client{Timeout: 5 * time.Second},
		window:   5 * time.Second,
		seen:     make(map[string]time.Time),
	}
}

// SetThrottle overrides the per-fingerprint suppression window (0 disables).
func (c *Client) SetThrottle(d time.Duration) { c.window = d }

// SetServer tags every reported event with a source label — the domain or host
// of the deployment reporting it (e.g. "test.diciai.com"). The dashboard shows
// this as a "source" column so you can tell which server an error came from.
func (c *Client) SetServer(name string) { c.server = name }

// event is the ingest wire shape (matches warble's /api/error handler).
type event struct {
	Kind        string `json:"kind"`
	Message     string `json:"message"`
	Stack       string `json:"stack,omitempty"`
	Level       string `json:"level"`
	Fingerprint string `json:"fingerprint,omitempty"`
	Server      string `json:"server,omitempty"`
	Context     Ctx    `json:"context,omitempty"`
}

// CaptureError reports a non-nil error at level "error". No-op on nil.
func (c *Client) CaptureError(err error, ctx Ctx) {
	if err == nil {
		return
	}
	c.capture(event{
		Kind:        typeName(err),
		Message:     err.Error(),
		Stack:       callerStack(3),
		Level:       "error",
		Fingerprint: typeName(err) + "|" + topFrame(3),
		Context:     ctx,
	})
}

// CapturePanic reports a recovered panic value at level "fatal". The stack is the
// caller's; pass the value from recover().
func (c *Client) CapturePanic(recovered any, ctx Ctx) {
	if recovered == nil {
		return
	}
	msg := fmt.Sprint(recovered)
	// debug.Stack(), taken here inside the recovering deferred func, still contains
	// the panicking goroutine's frames — so we fingerprint on the true panic origin,
	// not the recover site. Without this, a central middleware collapses every panic
	// into one issue (they all share the middleware's recover line). Falls back to
	// the caller frame if the stack can't be parsed.
	stack := string(debug.Stack())
	origin := panicOrigin(stack)
	if origin == "" {
		origin = topFrame(4)
	}
	c.capture(event{
		Kind:        "panic",
		Message:     msg,
		Stack:       stack,
		Level:       "fatal",
		Fingerprint: "panic|" + origin,
		Context:     ctx,
	})
}

// panicOrigin extracts "file:line" of the frame where a panic originated, by
// parsing debug.Stack(): the first frame after the runtime panic marker. Returns
// "" if the stack doesn't match the expected shape (caller then falls back).
func panicOrigin(stack string) string {
	lines := strings.Split(stack, "\n")
	for i := 0; i+3 < len(lines); i++ {
		if strings.HasPrefix(strings.TrimSpace(lines[i]), "panic(") &&
			strings.Contains(lines[i+1], "/runtime/panic.go") {
			fields := strings.Fields(strings.TrimSpace(lines[i+3]))
			if len(fields) > 0 {
				return fields[0]
			}
		}
	}
	return ""
}

// Capture is the escape hatch for a fully-specified event (custom kind/level).
func (c *Client) Capture(kind, message, level string, ctx Ctx) {
	c.capture(event{Kind: kind, Message: message, Level: level, Stack: callerStack(3), Context: ctx})
}

// Recover is a defer helper: `defer wc.Recover()` reports a panic then re-panics
// so existing recovery/crash behavior is unchanged.
func (c *Client) Recover() {
	if r := recover(); r != nil {
		c.CapturePanic(r, nil)
		panic(r)
	}
}

func (c *Client) capture(e event) {
	if e.Level == "" {
		e.Level = "error"
	}
	if e.Server == "" {
		e.Server = c.server
	}
	if c.window > 0 && e.Fingerprint != "" && !c.allow(e.Fingerprint) {
		return
	}
	body, err := json.Marshal(e)
	if err != nil {
		return
	}
	go c.post(body)
}

func (c *Client) allow(fp string) bool {
	now := time.Now()
	c.mu.Lock()
	defer c.mu.Unlock()
	if last, ok := c.seen[fp]; ok && now.Sub(last) < c.window {
		return false
	}
	c.seen[fp] = now
	// Bound the map: drop entries older than 10 windows so it can't grow unbounded.
	if len(c.seen) > 1024 {
		cutoff := now.Add(-10 * c.window)
		for k, t := range c.seen {
			if t.Before(cutoff) {
				delete(c.seen, k)
			}
		}
	}
	return true
}

func (c *Client) post(body []byte) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(body))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Warble-Key", c.key)
	resp, err := c.http.Do(req)
	if err != nil {
		return // reporting must never break the caller; swallow transport errors.
	}
	resp.Body.Close()
}

// typeName is the concrete type of a value, e.g. "*net.OpError".
func typeName(v any) string { return fmt.Sprintf("%T", v) }

// callerStack renders a compact stack starting `skip` frames up (past the SDK).
func callerStack(skip int) string {
	var pcs [32]uintptr
	n := runtime.Callers(skip, pcs[:])
	frames := runtime.CallersFrames(pcs[:n])
	var b strings.Builder
	for {
		f, more := frames.Next()
		fmt.Fprintf(&b, "%s\n\t%s:%d\n", f.Function, f.File, f.Line)
		if !more {
			break
		}
	}
	return b.String()
}

// topFrame is the first non-runtime frame `skip` up: a stable "file:line" for
// fingerprinting, so the same failing line groups regardless of the message.
func topFrame(skip int) string {
	var pcs [16]uintptr
	n := runtime.Callers(skip, pcs[:])
	frames := runtime.CallersFrames(pcs[:n])
	for {
		f, more := frames.Next()
		if !strings.HasPrefix(f.Function, "runtime.") {
			return fmt.Sprintf("%s:%d", f.File, f.Line)
		}
		if !more {
			return fmt.Sprintf("%s:%d", f.File, f.Line)
		}
	}
}
