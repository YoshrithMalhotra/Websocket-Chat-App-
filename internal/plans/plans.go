// Package plans defines StreamForge's pricing tiers and the limits each enforces.
package plans

import "time"

// Plan is a pricing tier.
type Plan struct {
	ID                 string        `json:"id"`
	Name               string        `json:"name"`
	PriceUSD           int           `json:"price_usd_per_month"`
	MessagesPerMonth   int64         `json:"messages_per_month"`
	MaxQueues          int           `json:"max_queues"`
	MaxRetention       time.Duration `json:"-"`
	MaxRetentionSecond int64         `json:"max_retention_seconds"`
}

func plan(id, name string, price int, msgs int64, queues int, retention time.Duration) Plan {
	return Plan{ID: id, Name: name, PriceUSD: price, MessagesPerMonth: msgs, MaxQueues: queues,
		MaxRetention: retention, MaxRetentionSecond: int64(retention / time.Second)}
}

const day = 24 * time.Hour

// All lists the plans in display order.
var All = []Plan{
	plan("free", "Free", 0, 100_000, 10, 3*day),
	plan("pro", "Pro", 29, 5_000_000, 100, 14*day),
	plan("scale", "Scale", 199, 50_000_000, 1000, 14*day),
}

// Get returns the plan with the given id, falling back to Free.
func Get(id string) Plan {
	for _, p := range All {
		if p.ID == id {
			return p
		}
	}
	return All[0]
}

// Valid reports whether id names a plan.
func Valid(id string) bool {
	for _, p := range All {
		if p.ID == id {
			return true
		}
	}
	return false
}
