package admin

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

type testStreamWriter struct {
	header http.Header
	mu     sync.Mutex
	body   strings.Builder
	wrote  chan struct{}
	block  <-chan struct{}
}

func (w *testStreamWriter) Header() http.Header { return w.header }
func (w *testStreamWriter) WriteHeader(int)     {}
func (w *testStreamWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	w.body.Write(p)
	w.mu.Unlock()
	select {
	case w.wrote <- struct{}{}:
	default:
	}
	if w.block != nil {
		<-w.block
	}
	return len(p), nil
}
func (w *testStreamWriter) Flush() {}
func (w *testStreamWriter) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.body.String()
}

func TestBrokerPublishesJSONAndReconnects(t *testing.T) {
	var b Broker
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w := &testStreamWriter{header: make(http.Header), wrote: make(chan struct{}, 4)}
	done := make(chan struct{})
	go func() {
		b.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/events", nil).WithContext(ctx))
		close(done)
	}()
	waitForClient(t, &b)
	b.Publish(map[string]any{"type": "update", "model": "m"})
	select {
	case <-w.wrote:
	case <-time.After(time.Second):
		t.Fatal("broker did not write an event")
	}
	if got := w.String(); got != `data: {"model":"m","type":"update"}

` {
		t.Fatalf("unexpected SSE frame %q", got)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("broker handler did not stop after cancellation")
	}
	waitForNoClients(t, &b)

	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	w2 := &testStreamWriter{header: make(http.Header), wrote: make(chan struct{}, 4)}
	done2 := make(chan struct{})
	go func() {
		b.ServeHTTP(w2, httptest.NewRequest(http.MethodGet, "/api/events", nil).WithContext(ctx2))
		close(done2)
	}()
	waitForClient(t, &b)
	b.Publish(map[string]string{"type": "route"})
	select {
	case <-w2.wrote:
	case <-time.After(time.Second):
		t.Fatal("reconnected broker did not receive an event")
	}
	cancel2()
	<-done2
}

func TestBrokerDoesNotBlockOnSlowClient(t *testing.T) {
	var b Broker
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	release := make(chan struct{})
	w := &testStreamWriter{header: make(http.Header), wrote: make(chan struct{}, 2), block: release}
	done := make(chan struct{})
	go func() {
		b.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/events", nil).WithContext(ctx))
		close(done)
	}()
	waitForClient(t, &b)
	b.Publish(map[string]int{"n": 0})
	select {
	case <-w.wrote:
	case <-time.After(time.Second):
		t.Fatal("slow client did not start writing")
	}
	finished := make(chan struct{})
	go func() {
		for i := 1; i <= 100; i++ {
			b.Publish(map[string]int{"n": i})
		}
		close(finished)
	}()
	select {
	case <-finished:
	case <-time.After(time.Second):
		t.Fatal("Publish blocked on a slow client")
	}
	close(release)
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("slow client cleanup did not finish")
	}
	waitForNoClients(t, &b)
}

func waitForClient(t *testing.T, b *Broker) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		b.mu.Lock()
		n := len(b.clients)
		b.mu.Unlock()
		if n == 1 {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("broker client did not connect")
}

func waitForNoClients(t *testing.T, b *Broker) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		b.mu.Lock()
		n := len(b.clients)
		b.mu.Unlock()
		if n == 0 {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("broker client was not cleaned up")
}

var _ http.ResponseWriter = (*testStreamWriter)(nil)
var _ http.Flusher = (*testStreamWriter)(nil)
var _ io.Writer = (*testStreamWriter)(nil)
