// Package catalog caches the list of tradable instruments of each exchange.
package catalog

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"marketdata/internal/exchange"
)

type Fetcher func(ctx context.Context) ([]exchange.Instrument, error)

// Cache fetches an exchange's catalog on first use and refreshes it after
// TTL. One fetch per exchange runs at a time; if a refresh fails the last
// good list keeps being served.
type Cache struct {
	ttl      time.Duration
	fetchers map[string]Fetcher
	now      func() time.Time

	mu      sync.Mutex
	entries map[string]*entry
}

type entry struct {
	mu sync.Mutex // serialises fetches of this exchange and guards the fields below
	at time.Time
	snapshot
}

// snapshot is one fetched catalog. It is never modified after it is built: a
// refresh replaces it, so readers may use it without holding a lock.
type snapshot struct {
	list []exchange.Instrument
	set  map[string]bool
}

func New(ttl time.Duration, fetchers map[string]Fetcher) *Cache {
	return &Cache{ttl: ttl, fetchers: fetchers, now: time.Now, entries: map[string]*entry{}}
}

func (c *Cache) Exchanges() []string {
	out := make([]string, 0, len(c.fetchers))
	for name := range c.fetchers {
		out = append(out, name)
	}
	slices.Sort(out)
	return out
}

func (c *Cache) Get(ctx context.Context, exchangeName string) ([]exchange.Instrument, error) {
	s, err := c.load(ctx, exchangeName)
	if err != nil {
		return nil, err
	}
	return s.list, nil
}

// Has reports whether the exchange lists symbol as tradable.
func (c *Cache) Has(ctx context.Context, exchangeName, symbol string) (bool, error) {
	s, err := c.load(ctx, exchangeName)
	if err != nil {
		return false, err
	}
	return s.set[symbol], nil
}

func (c *Cache) load(ctx context.Context, name string) (snapshot, error) {
	fetch, ok := c.fetchers[name]
	if !ok {
		return snapshot{}, fmt.Errorf("unknown exchange %q", name)
	}
	c.mu.Lock()
	e, ok := c.entries[name]
	if !ok {
		e = &entry{}
		c.entries[name] = e
	}
	c.mu.Unlock()

	e.mu.Lock()
	defer e.mu.Unlock()
	if e.list != nil && c.now().Sub(e.at) < c.ttl {
		return e.snapshot, nil
	}
	list, err := fetch(ctx)
	if err != nil {
		if e.list != nil {
			return e.snapshot, nil // stale beats nothing
		}
		return snapshot{}, fmt.Errorf("%s catalog: %w", name, err)
	}
	slices.SortFunc(list, func(a, b exchange.Instrument) int { return strings.Compare(a.Symbol, b.Symbol) })
	set := make(map[string]bool, len(list))
	for _, in := range list {
		set[in.Symbol] = true
	}
	e.snapshot, e.at = snapshot{list: list, set: set}, c.now()
	return e.snapshot, nil
}
