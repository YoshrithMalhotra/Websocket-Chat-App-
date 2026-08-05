package chat

import "time"

type Message struct {
	Username string    `json:"username"`
	Text     string    `json:"text"`
	SentAt   time.Time `json:"sent_at"`
}

// Hub owns the authoritative set of connected clients. Critically, this map
// is ONLY ever touched from inside Hub.Run's own goroutine - that's what
// makes it safe without a mutex. Registration, unregistration, and
// broadcasting all funnel through channels into that single goroutine.
type Hub struct {
	clients    map[*Client]bool
	register   chan *Client
	unregister chan *Client
	broadcast  chan Message
}

func NewHub() *Hub {
	return &Hub{
		clients:    make(map[*Client]bool),
		register:   make(chan *Client),
		unregister: make(chan *Client),
		broadcast:  make(chan Message),
	}
}

// Run is the hub's event loop. Call it once, in its own goroutine, at
// startup. Everything below is single-threaded from the hub's point of
// view even though dozens of Client goroutines are sending into these
// channels concurrently - the `select` serializes it all.
func (h *Hub) Run() {
	for {
		select {
		case client := <-h.register:
			h.clients[client] = true

		case client := <-h.unregister:
			if _, ok := h.clients[client]; ok {
				delete(h.clients, client)
				close(client.send) // signals writePump to stop, see client.go
			}

		case msg := <-h.broadcast:
			for client := range h.clients {
				select {
				case client.send <- msg:
				default:
					// client.send is full - that client isn't keeping up
					// (slow consumer). Rather than block the whole hub
					// waiting on one stuck client, we drop them.
					delete(h.clients, client)
					close(client.send)
				}
			}
		}
	}
}
