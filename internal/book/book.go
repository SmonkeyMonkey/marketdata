// Package book maintains L2 order books (aggregated size per price level)
// from exchange snapshots and incremental updates.
package book

import (
	"cmp"
	"slices"

	"github.com/shopspring/decimal"

	"marketdata/internal/model"
)

// fracScale is how many decimals of a price its key keeps: far finer than any
// tick size.
const fracScale = 18

// priceKey is a price as two integers, its whole part and fracScale decimals
// of its fraction, so keys compare without allocating decimals. A single
// int64 with 10 decimals would overflow above ~9.2e8; this holds whole parts
// up to ~9.2e18.
type priceKey struct{ whole, frac int64 }

func key(p decimal.Decimal) priceKey {
	// Fast path, no allocation: a price is coefficient * 10^exponent, and
	// exchange prices have small coefficients and at most a few decimals.
	if exp := p.Exponent(); exp <= 0 && exp >= -fracScale && p.Coefficient().IsInt64() {
		c, pow := p.CoefficientInt64(), pow10[-exp]
		return priceKey{c / pow, c % pow * pow10[fracScale+exp]}
	}
	whole := p.IntPart()
	return priceKey{whole, p.Sub(decimal.NewFromInt(whole)).Shift(fracScale).IntPart()}
}

var pow10 = func() (p [fracScale + 1]int64) {
	p[0] = 1
	for i := 1; i < len(p); i++ {
		p[i] = p[i-1] * 10
	}
	return p
}()

func (k priceKey) cmp(o priceKey) int {
	if k.whole != o.whole {
		return cmp.Compare(k.whole, o.whole)
	}
	return cmp.Compare(k.frac, o.frac)
}

// Book is one market's L2 book. Not safe for concurrent use.
type Book struct {
	bids side
	asks side
}

func New() *Book {
	return &Book{bids: newSide(true), asks: newSide(false)}
}

// side keeps price keys sorted so that the BEST price is LAST: almost all
// updates hit the top of the book, so inserts and deletes there move only a
// few elements instead of shifting the whole slice (Coinbase's BTC book has
// ~38k levels).
type side struct {
	bids   bool
	sizes  map[priceKey]model.BookLevel
	sorted []priceKey // worst ... best
}

func newSide(bids bool) side { return side{bids: bids, sizes: map[priceKey]model.BookLevel{}} }

// cmp orders keys worst-to-best: bids ascending (best = highest last),
// asks descending (best = lowest last).
func (s *side) cmp(a, b priceKey) int {
	if s.bids {
		return a.cmp(b)
	}
	return b.cmp(a)
}

func (s *side) set(price, size decimal.Decimal) {
	k := key(price)
	i, found := slices.BinarySearchFunc(s.sorted, k, s.cmp)
	if size.IsZero() {
		if found {
			s.sorted = slices.Delete(s.sorted, i, i+1)
			delete(s.sizes, k)
		}
		return
	}
	if !found {
		s.sorted = slices.Insert(s.sorted, i, k)
	}
	s.sizes[k] = model.BookLevel{Price: price, Size: size}
}

func (s *side) top(n int) []model.BookLevel {
	n = min(n, len(s.sorted))
	out := make([]model.BookLevel, n)
	for i := range n {
		out[i] = s.sizes[s.sorted[len(s.sorted)-1-i]]
	}
	return out
}

// truncate keeps the best depth levels.
func (s *side) truncate(depth int) {
	if extra := len(s.sorted) - depth; extra > 0 {
		for _, k := range s.sorted[:extra] {
			delete(s.sizes, k)
		}
		s.sorted = slices.Delete(s.sorted, 0, extra)
	}
}

func (s *side) reset() {
	clear(s.sizes)
	s.sorted = s.sorted[:0]
}

// SetBid sets a bid level; size 0 removes it.
func (b *Book) SetBid(price, size decimal.Decimal) { b.bids.set(price, size) }

// SetAsk sets an ask level; size 0 removes it.
func (b *Book) SetAsk(price, size decimal.Decimal) { b.asks.set(price, size) }

// Top returns up to n best levels per side, best first.
func (b *Book) Top(n int) (bids, asks []model.BookLevel) { return b.bids.top(n), b.asks.top(n) }

// Truncate keeps the best depth levels per side (exchanges such as Kraken
// require it: levels pushed out of the subscribed depth get no updates).
func (b *Book) Truncate(depth int) {
	b.bids.truncate(depth)
	b.asks.truncate(depth)
}

func (b *Book) Reset() {
	b.bids.reset()
	b.asks.reset()
}

// Len returns the number of levels per side.
func (b *Book) Len() (bids, asks int) { return len(b.bids.sorted), len(b.asks.sorted) }

// Crossed reports a best bid at or above the best ask: a broken book.
func (b *Book) Crossed() bool {
	if len(b.bids.sorted) == 0 || len(b.asks.sorted) == 0 {
		return false
	}
	return b.bids.sorted[len(b.bids.sorted)-1].cmp(b.asks.sorted[len(b.asks.sorted)-1]) >= 0
}
