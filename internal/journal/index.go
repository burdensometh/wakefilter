package journal

import (
	"errors"
	"math"
)

var (
	ErrGone    = errors.New("receipt is older than the available range")
	ErrMissing = errors.New("receipt has not been accepted")
)

type index struct {
	records []Receipt
	next    int
	size    int
}

type Bounds struct {
	Oldest   uint64 `json:"oldest"`
	Newest   uint64 `json:"newest"`
	Retained int    `json:"retained"`
}

type Page struct {
	Bounds    Bounds    `json:"bounds"`
	Receipts  []Receipt `json:"receipts"`
	NextAfter uint64    `json:"next_after"`
	More      bool      `json:"more"`
}

func newIndex(size int) index {
	return index{records: make([]Receipt, size)}
}

func (i *index) add(record Receipt) {
	i.records[i.next] = record
	i.next = (i.next + 1) % len(i.records)
	if i.size < len(i.records) {
		i.size++
	}
}

func (i *index) at(position int) Receipt {
	first := (i.next + len(i.records) - i.size) % len(i.records)
	return i.records[(first+position)%len(i.records)]
}

func (i *index) bounds(last uint64) Bounds {
	result := Bounds{Newest: last, Retained: i.size}
	if i.size > 0 {
		result.Oldest = i.at(0).Sequence
	}
	return result
}

func (i *index) get(sequence, last uint64) (Receipt, error) {
	if sequence == 0 || sequence > last {
		return Receipt{}, ErrMissing
	}
	if i.size == 0 || sequence < i.at(0).Sequence {
		return Receipt{}, ErrGone
	}
	return i.at(int(sequence - i.at(0).Sequence)), nil
}

func (i *index) page(after uint64, limit int, last uint64) (Page, error) {
	page := Page{
		Bounds:    i.bounds(last),
		Receipts:  make([]Receipt, 0),
		NextAfter: after,
	}
	if limit <= 0 || limit > 512 {
		return page, errors.New("receipt page limit must be between 1 and 512")
	}
	if after > last {
		return page, ErrMissing
	}
	if i.size == 0 {
		if after < last && after != 0 {
			return page, ErrGone
		}
		page.NextAfter = last
		return page, nil
	}
	first := i.at(0).Sequence
	start := 0
	if after != 0 {
		if after < first-1 {
			return page, ErrGone
		}
		if after >= first {
			start = int(after-first) + 1
		}
	}
	end := min(i.size, start+limit)
	for position := start; position < end; position++ {
		page.Receipts = append(page.Receipts, i.at(position))
	}
	if len(page.Receipts) > 0 {
		page.NextAfter = page.Receipts[len(page.Receipts)-1].Sequence
	}
	page.More = end < i.size
	return page, nil
}

func (i *index) tail(keep int) []Receipt {
	count := min(keep, i.size)
	result := make([]Receipt, 0, count)
	for pos := i.size - count; pos < i.size; pos++ {
		result = append(result, i.at(pos))
	}
	return result
}

func nextSequence(sequence uint64) (uint64, error) {
	if sequence == math.MaxUint64 {
		return 0, errors.New("receipt sequence space exhausted")
	}
	return sequence + 1, nil
}
