package warble

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

// TestCaptureThrottleAndPayload is the one runnable check: a captured error posts
// a well-formed event with the right key, and the throttle collapses a burst of
// the same error into a single POST.
func TestCaptureThrottleAndPayload(t *testing.T) {
	var hits int32
	got := make(chan event, 8)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&hits, 1)
		if r.Header.Get("X-Warble-Key") != "k123" {
			t.Errorf("missing/wrong ingest key: %q", r.Header.Get("X-Warble-Key"))
		}
		var e event
		json.NewDecoder(r.Body).Decode(&e)
		got <- e
		w.WriteHeader(http.StatusCreated)
	}))
	defer srv.Close()

	c := New(srv.URL, "diciai", "k123")

	// Burst of the SAME error from the same line → throttled to one POST.
	err := errors.New("boom")
	for i := 0; i < 5; i++ {
		c.CaptureError(err, Ctx{"path": "/api/x"})
	}
	select {
	case e := <-got:
		if e.Message != "boom" || e.Level != "error" || e.Fingerprint == "" {
			t.Fatalf("bad event: %+v", e)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no event delivered")
	}
	time.Sleep(200 * time.Millisecond)
	if n := atomic.LoadInt32(&hits); n != 1 {
		t.Fatalf("throttle failed: want 1 POST, got %d", n)
	}

	// nil error is a no-op.
	c.CaptureError(nil, nil)
	time.Sleep(100 * time.Millisecond)
	if n := atomic.LoadInt32(&hits); n != 1 {
		t.Fatalf("nil error should not post, got %d", n)
	}
}

// TestServerLabelSent: SetServer tags every event with the source label so the
// dashboard can show which deployment reported it.
func TestServerLabelSent(t *testing.T) {
	got := make(chan event, 2)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var e event
		json.NewDecoder(r.Body).Decode(&e)
		got <- e
		w.WriteHeader(http.StatusCreated)
	}))
	defer srv.Close()

	c := New(srv.URL, "diciai", "k123")
	c.SetServer("test.diciai.com")
	c.CaptureError(errors.New("boom"), nil)
	select {
	case e := <-got:
		if e.Server != "test.diciai.com" {
			t.Fatalf("want server label on event, got %q", e.Server)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no event delivered")
	}
}

// TestPanicFingerprintByOrigin: two panics recovered through the SAME helper must
// get DIFFERENT fingerprints, because they originate at different lines. This is
// the central-middleware collapse fix.
func TestPanicFingerprintByOrigin(t *testing.T) {
	got := make(chan event, 4)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var e event
		json.NewDecoder(r.Body).Decode(&e)
		got <- e
		w.WriteHeader(http.StatusCreated)
	}))
	defer srv.Close()
	c := New(srv.URL, "myapp", "k123")

	// Both recovered by the same deferred func (the "middleware"), yet panic at
	// distinct source lines.
	report := func(f func()) {
		defer func() {
			if rec := recover(); rec != nil {
				c.CapturePanic(rec, nil)
			}
		}()
		f()
	}
	report(func() { panic("alpha") })
	report(func() { panic("beta") })

	fps := map[string]bool{}
	for i := 0; i < 2; i++ {
		select {
		case e := <-got:
			if e.Kind != "panic" || e.Level != "fatal" {
				t.Fatalf("bad panic event: %+v", e)
			}
			fps[e.Fingerprint] = true
		case <-time.After(2 * time.Second):
			t.Fatal("panic event not delivered")
		}
	}
	if len(fps) != 2 {
		t.Fatalf("want 2 distinct panic fingerprints (grouped by origin), got %d: %v", len(fps), fps)
	}
}
