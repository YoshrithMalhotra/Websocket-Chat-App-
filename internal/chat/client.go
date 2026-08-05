package chat

import (
	"log"
	"time"

	"github.com/gorilla/websocket"
)

const (
	writeWait      = 10 * time.Second
	pongWait       = 60 * time.Second
	pingPeriod     = (pongWait * 9) / 10 // must be less than pongWait
	maxMessageSize = 4096
)

// Client is the bridge between one websocket connection and the Hub.
// Every connected user gets exactly one Client, and every Client runs
// exactly two goroutines: readPump and writePump.
type Client struct {
	hub  *Hub
	conn *websocket.Conn

	// send is a buffered channel of outbound messages for THIS client.
	// The hub writes to it; writePump reads from it. Buffering means the
	// hub broadcasting to a slow client doesn't block the hub itself.
	send chan Message

	username string
}

// readPump pumps messages FROM the websocket connection TO the hub.
// There is exactly one reader per connection - gorilla/websocket requires
// this; you must not call conn.ReadMessage() from multiple goroutines.
func (c *Client) readPump() {
	defer func() {
		c.hub.unregister <- c
		c.conn.Close()
	}()

	c.conn.SetReadLimit(maxMessageSize)
	c.conn.SetReadDeadline(time.Now().Add(pongWait))
	// Every time we get a pong back from the client, push the read deadline
	// forward. This is how we detect dead connections: if a client's browser
	// tab dies without a clean close, we stop hearing pongs and this
	// deadline eventually fires, forcing the read to fail.
	c.conn.SetPongHandler(func(string) error {
		c.conn.SetReadDeadline(time.Now().Add(pongWait))
		return nil
	})

	for {
		var incoming struct {
			Text string `json:"text"`
		}
		if err := c.conn.ReadJSON(&incoming); err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure) {
				log.Printf("websocket read error: %v", err)
			}
			break // any read error - client disconnected, malformed frame, etc - ends this goroutine
		}

		msg := Message{
			Username: c.username,
			Text:     incoming.Text,
			SentAt:   time.Now(),
		}
		c.hub.broadcast <- msg
	}
}

// writePump pumps messages FROM the hub TO the websocket connection.
// Same rule applies in reverse: only one writer per connection allowed,
// which is exactly why this is a separate dedicated goroutine reading
// off c.send rather than the hub writing directly to c.conn itself.
func (c *Client) writePump() {
	ticker := time.NewTicker(pingPeriod)
	defer func() {
		ticker.Stop()
		c.conn.Close()
	}()

	for {
		select {
		case msg, ok := <-c.send:
			c.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if !ok {
				// hub closed this client's channel (client was unregistered) -
				// tell the browser we're closing cleanly, then stop.
				c.conn.WriteMessage(websocket.CloseMessage, []byte{})
				return
			}
			if err := c.conn.WriteJSON(msg); err != nil {
				return
			}

		case <-ticker.C:
			// Websocket connections can go silently dead (e.g. laptop sleeps,
			// wifi drops) without either side getting a clean close frame.
			// Pinging periodically is how we detect that - see SetPongHandler
			// above in readPump.
			c.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if err := c.conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}
