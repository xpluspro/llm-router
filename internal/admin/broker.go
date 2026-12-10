package admin

import (
	"encoding/json"
	"net/http"
	"sync"
	"time"
)

// Broker fans JSON values out to connected HTTP clients as server-sent events.
// The zero value is ready for use.
type Broker struct {
	mu      sync.Mutex
	clients map[*subscriber]struct{}
}

type subscriber struct {
	events chan []byte
	done   chan struct{}
}

// Publish queues v for every connected client. A slow client is disconnected
// rather than allowing it to block request handling or other subscribers.
func (b *Broker) Publish(v any) {
	payload, err := json.Marshal(v)
	if err != nil {
		return
	}
	frame := make([]byte, 0, len(payload)+8)
	frame = append(frame, "data: "...)
	frame = append(frame, payload...)
	frame = append(frame, '\n', '\n')

	b.mu.Lock()
	if b.clients == nil {
		b.clients = make(map[*subscriber]struct{})
	}
	for client := range b.clients {
		select {
		case client.events <- frame:
		default:
			delete(b.clients, client)
			close(client.done)
		}
	}
	b.mu.Unlock()
}

// ServeHTTP serves the broker stream. It uses default (unnamed) SSE events;
// each event's data is one JSON value published with Publish.
func (b *Broker) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache, no-store, must-revalidate")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	client := &subscriber{events: make(chan []byte, 32), done: make(chan struct{})}
	b.mu.Lock()
	if b.clients == nil {
		b.clients = make(map[*subscriber]struct{})
	}
	b.clients[client] = struct{}{}
	b.mu.Unlock()
	defer b.remove(client)

	heartbeat := time.NewTicker(20 * time.Second)
	defer heartbeat.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-client.done:
			return
		case frame := <-client.events:
			if _, err := w.Write(frame); err != nil {
				return
			}
			flusher.Flush()
		case <-heartbeat.C:
			if _, err := w.Write([]byte(": keepalive\n\n")); err != nil {
				return
			}
			flusher.Flush()
		}
	}
}

func (b *Broker) remove(client *subscriber) {
	b.mu.Lock()
	if _, ok := b.clients[client]; ok {
		delete(b.clients, client)
		close(client.done)
	}
	b.mu.Unlock()
}
