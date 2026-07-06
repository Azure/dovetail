package postgres

import (
	"testing"

	"github.com/Azure/dovetail/backend"
)

type fakeLatestScanner struct {
	idx       int
	keys      [][]byte
	eventIDs  []int64
	revisions []int64
}

func (r *fakeLatestScanner) Next() bool {
	if r.idx >= len(r.keys) {
		return false
	}
	r.idx++
	return true
}

func (r *fakeLatestScanner) Scan(dest ...any) error {
	i := r.idx - 1
	*(dest[0].(*[]byte)) = r.keys[i]
	*(dest[1].(*int64)) = r.eventIDs[i]
	*(dest[2].(*int64)) = r.revisions[i]
	return nil
}

func (r *fakeLatestScanner) Err() error { return nil }

func scanLatestEntriesInline(scanner *fakeLatestScanner) ([]backend.LatestEntry, error) {
	entries := make([]backend.LatestEntry, 0, 100)
	var key []byte
	var eventID int64
	var revision int64
	for scanner.Next() {
		if err := scanner.Scan(&key, &eventID, &revision); err != nil {
			return nil, err
		}
		entries = append(entries, backend.LatestEntry{Key: key, EventID: eventID, Revision: revision})
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	return entries, nil
}

func makeFakeLatestScanner(n int) *fakeLatestScanner {
	keys := make([][]byte, n)
	eventIDs := make([]int64, n)
	revisions := make([]int64, n)
	for i := 0; i < n; i++ {
		keys[i] = []byte("key-benchmark-xxxxxxxx")
		eventIDs[i] = int64(i + 1)
		revisions[i] = int64(1000 + i)
	}
	return &fakeLatestScanner{keys: keys, eventIDs: eventIDs, revisions: revisions}
}

func BenchmarkScanLatestEntries_300(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		scanner := makeFakeLatestScanner(300)
		entries, err := scanLatestEntriesInline(scanner)
		if err != nil {
			b.Fatal(err)
		}
		if len(entries) != 300 {
			b.Fatalf("got %d entries", len(entries))
		}
	}
}

func BenchmarkScanLatestEntries_1000(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		scanner := makeFakeLatestScanner(1000)
		entries, err := scanLatestEntriesInline(scanner)
		if err != nil {
			b.Fatal(err)
		}
		if len(entries) != 1000 {
			b.Fatalf("got %d entries", len(entries))
		}
	}
}
