package main

import (
	"log"
	"net/http"

	"github.com/yourname/chatapp/internal/chat"
)

func main() {
	hub := chat.NewHub()
	go hub.Run()

	mux := http.NewServeMux()
	mux.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		chat.ServeWS(hub, w, r)
	})
	mux.Handle("/", http.FileServer(http.Dir("./web")))

	log.Println("listening on :8081")
	if err := http.ListenAndServe(":8081", mux); err != nil {
		log.Fatal(err)
	}
}
