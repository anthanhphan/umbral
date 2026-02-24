package hlc

import (
	"sync"
	"testing"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
)

func TestClock_Now_Monotonic(t *testing.T) {
	c := NewClock("node-1")
	prev := c.Now()
	for i := 0; i < 1000; i++ {
		cur := c.Now()
		if Compare(prev, cur) >= 0 {
			t.Fatalf("clock not monotonic at iteration %d: prev=%v cur=%v", i, prev, cur)
		}
		prev = cur
	}
}

func TestClock_Now_SamePhysical(t *testing.T) {
	// When the physical clock doesn't advance, logical counter should increment.
	var pt int64 = 1000
	c := NewClockWithSource("node-1", func() int64 { return pt })

	a := c.Now()
	b := c.Now()
	if a.PhysicalMs != b.PhysicalMs {
		t.Fatalf("expected same physical: %v vs %v", a, b)
	}
	if b.Logical != a.Logical+1 {
		t.Fatalf("expected logical increment: a.L=%d b.L=%d", a.Logical, b.Logical)
	}
}

func TestClock_Now_PhysicalAdvances(t *testing.T) {
	var pt int64 = 1000
	c := NewClockWithSource("node-1", func() int64 { return pt })
	c.Now() // L=0
	c.Now() // L=1

	pt = 2000
	ts := c.Now()
	if ts.PhysicalMs != 2000 {
		t.Fatalf("expected physical=2000, got %d", ts.PhysicalMs)
	}
	if ts.Logical != 0 {
		t.Fatalf("expected logical reset to 0, got %d", ts.Logical)
	}
}

func TestClock_Update_ReceivedAhead(t *testing.T) {
	var pt int64 = 1000
	c := NewClockWithSource("node-1", func() int64 { return pt })
	c.Now() // set lastPhy=1000, L=0

	received := &pb.HLC{PhysicalMs: 5000, Logical: 10}
	result := c.Update(received)

	if result.PhysicalMs != 5000 {
		t.Fatalf("expected physical=5000, got %d", result.PhysicalMs)
	}
	if result.Logical != 11 {
		t.Fatalf("expected logical=11, got %d", result.Logical)
	}
}

func TestClock_Update_LocalAhead(t *testing.T) {
	var pt int64 = 5000
	c := NewClockWithSource("node-1", func() int64 { return pt })
	c.Now() // set lastPhy=5000, L=0

	pt = 5000 // physical stays the same
	received := &pb.HLC{PhysicalMs: 1000, Logical: 5}
	result := c.Update(received)

	if result.PhysicalMs != 5000 {
		t.Fatalf("expected physical=5000, got %d", result.PhysicalMs)
	}
	if result.Logical != 1 {
		t.Fatalf("expected logical=1, got %d", result.Logical)
	}
}

func TestClock_Update_SamePhysical(t *testing.T) {
	var pt int64 = 1000
	c := NewClockWithSource("node-1", func() int64 { return pt })
	c.Now() // L=0

	received := &pb.HLC{PhysicalMs: 1000, Logical: 5}
	result := c.Update(received)

	if result.PhysicalMs != 1000 {
		t.Fatalf("expected physical=1000, got %d", result.PhysicalMs)
	}
	if result.Logical != 6 {
		t.Fatalf("expected logical=6 (max+1), got %d", result.Logical)
	}
}

func TestCompare(t *testing.T) {
	tests := []struct {
		name string
		a, b *pb.HLC
		want int
	}{
		{"a < b by physical", &pb.HLC{PhysicalMs: 1, Logical: 0}, &pb.HLC{PhysicalMs: 2, Logical: 0}, -1},
		{"a > b by physical", &pb.HLC{PhysicalMs: 2, Logical: 0}, &pb.HLC{PhysicalMs: 1, Logical: 0}, 1},
		{"a < b by logical", &pb.HLC{PhysicalMs: 1, Logical: 0}, &pb.HLC{PhysicalMs: 1, Logical: 1}, -1},
		{"a > b by logical", &pb.HLC{PhysicalMs: 1, Logical: 1}, &pb.HLC{PhysicalMs: 1, Logical: 0}, 1},
		{"equal", &pb.HLC{PhysicalMs: 1, Logical: 1}, &pb.HLC{PhysicalMs: 1, Logical: 1}, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := Compare(tt.a, tt.b)
			if got != tt.want {
				t.Errorf("Compare(%v, %v) = %d, want %d", tt.a, tt.b, got, tt.want)
			}
		})
	}
}

func TestCompareVersions_WriterTiebreak(t *testing.T) {
	a := &pb.Version{Hlc: &pb.HLC{PhysicalMs: 1, Logical: 0}, WriterId: "a"}
	b := &pb.Version{Hlc: &pb.HLC{PhysicalMs: 1, Logical: 0}, WriterId: "b"}

	if CompareVersions(a, b) >= 0 {
		t.Fatalf("expected a < b (writer tiebreak)")
	}
	if CompareVersions(b, a) <= 0 {
		t.Fatalf("expected b > a (writer tiebreak)")
	}
}

func TestCompareVersions_NilHandling(t *testing.T) {
	v := &pb.Version{Hlc: &pb.HLC{PhysicalMs: 1}, WriterId: "x"}
	if CompareVersions(nil, v) != -1 {
		t.Fatal("nil should be less than any version")
	}
	if CompareVersions(v, nil) != 1 {
		t.Fatal("any version should be greater than nil")
	}
	if CompareVersions(nil, nil) != 0 {
		t.Fatal("nil == nil")
	}
}

func TestClock_Concurrent(t *testing.T) {
	c := NewClock("node-1")
	var wg sync.WaitGroup
	results := make([]*pb.HLC, 1000)

	for i := 0; i < 1000; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			results[idx] = c.Now()
		}(i)
	}
	wg.Wait()

	// All results should be unique (no duplicate timestamps).
	seen := make(map[[2]int64]bool)
	for _, r := range results {
		key := [2]int64{r.PhysicalMs, int64(r.Logical)}
		if seen[key] {
			t.Fatalf("duplicate HLC: %v", r)
		}
		seen[key] = true
	}
}
