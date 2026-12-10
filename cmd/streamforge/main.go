// Command streamforge runs the StreamForge server.
//
//	streamforge                          run the server (same as "serve")
//	streamforge serve                    run the server
//	streamforge set-plan <email> <plan>  change an account's plan (free, pro, scale)
//
// Configuration is read from the environment; see README.md.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/YoshrithMalhotra/streamforge/internal/accounts"
	"github.com/YoshrithMalhotra/streamforge/internal/api"
	"github.com/YoshrithMalhotra/streamforge/internal/broker"
	"github.com/YoshrithMalhotra/streamforge/internal/db"
	"github.com/YoshrithMalhotra/streamforge/web"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	cmd := "serve"
	if len(os.Args) > 1 {
		cmd = os.Args[1]
	}
	var err error
	switch cmd {
	case "serve":
		err = serve(log)
	case "set-plan":
		if len(os.Args) != 4 {
			fmt.Fprintln(os.Stderr, "usage: streamforge set-plan <email> <free|pro|scale>")
			os.Exit(2)
		}
		err = setPlan(os.Args[2], os.Args[3])
		if err == nil {
			fmt.Printf("%s is now on the %s plan\n", os.Args[2], os.Args[3])
		}
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q; use serve or set-plan\n", cmd)
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envBool(key string, def bool) bool {
	v, err := strconv.ParseBool(os.Getenv(key))
	if err != nil {
		return def
	}
	return v
}

func dataPath() string { return env("STREAMFORGE_DB", "data/streamforge.db") }

func serve(log *slog.Logger) error {
	addr := env("STREAMFORGE_ADDR", "")
	if addr == "" {
		addr = ":" + env("PORT", "8080")
	}
	d, err := db.Open(dataPath())
	if err != nil {
		return err
	}
	defer d.Close()

	acc := accounts.New(d)
	b := broker.New(d, log)
	rate, _ := strconv.ParseFloat(env("STREAMFORGE_API_RATE", "100"), 64)
	burst, _ := strconv.Atoi(env("STREAMFORGE_API_BURST", "200"))
	srv := api.New(api.Config{
		SecureCookies: envBool("STREAMFORGE_SECURE_COOKIES", false),
		TrustProxy:    envBool("STREAMFORGE_TRUST_PROXY", false),
		AllowSignups:  envBool("STREAMFORGE_ALLOW_SIGNUPS", true),
		APIRate:       rate,
		APIBurst:      burst,
		Static:        web.Static(),
	}, acc, b, log)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go b.RunSweeper(ctx, 5*time.Second)
	go func() {
		t := time.NewTicker(time.Hour)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				if err := acc.Sweep(ctx); err != nil {
					log.Error("session sweep failed", "err", err)
				}
			}
		}
	}()

	hs := &http.Server{
		Addr:              addr,
		Handler:           srv,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      60 * time.Second, // above the 20s long-poll maximum
		IdleTimeout:       120 * time.Second,
	}
	errc := make(chan error, 1)
	go func() { errc <- hs.ListenAndServe() }()
	log.Info("StreamForge listening", "addr", addr, "db", dataPath())
	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	log.Info("shutting down")
	shutdown, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	if err := hs.Shutdown(shutdown); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func setPlan(email, plan string) error {
	d, err := db.Open(dataPath())
	if err != nil {
		return err
	}
	defer d.Close()
	return accounts.New(d).SetPlan(context.Background(), email, plan)
}
