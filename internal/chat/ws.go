package chat

import (
	"log"
	"net/http"

	"github.com/gorilla/websocket"
)

var upgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
	// CheckOrigin controls cross-origin websocket requests. Browsers don't
	// enforce CORS on websockets the way they do on fetch/XHR, so THIS is
	// your actual defense against some other website silently opening a
	// websocket to your server using a visitor's cookies. We allow all
	// origins here for local dev - lock this down in production.
	CheckOrigin: func(r *http.Request) bool { return true },
}

// ServeWS is the HTTP handler for GET /ws?username=alice. A websocket
// connection STARTS as a normal HTTP GET request with an "Upgrade" header;
// upgrader.Upgrade does the HTTP handshake and hands back a hijacked,
// persistent TCP connection speaking the websocket protocol from here on.
func ServeWS(hub *Hub, w http.ResponseWriter, r *http.Request) {
	username := r.URL.Query().Get("username")
	if username == "" {
		username = "anonymous"
	}

	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("upgrade error: %v", err)
		return
	}

	client := &Client{
		hub:      hub,
		conn:     conn,
		send:     make(chan Message, 16), // buffered - see hub.go broadcast comment
		username: username,
	}
	client.hub.register <- client

	// Each pump runs in its own goroutine so reads and writes never block
	// each other. writePump in this goroutine, readPump blocks the current
	// one - a common pattern: spin up the "background" pump, then run the
	// other on the calling goroutine so ServeWS doesn't return (and the
	// connection doesn't get garbage collected) until the client disconnects.
	go client.writePump()
	client.readPump()
}
