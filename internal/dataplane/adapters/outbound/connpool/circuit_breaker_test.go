package connpool

import (
	"sync"
	"testing"
	"time"
)

func TestCircuitBreakerHalfOpenSingleProbe(t *testing.T) {
	cb := NewCircuitBreakerWithConfig("test-node", CircuitBreakerConfig{
		MaxFailures:  2,
		Window:       5 * time.Second,
		ResetTimeout: 50 * time.Millisecond,
	})

	// Trip the breaker
	cb.RecordFailure()
	cb.RecordFailure()

	if cb.State() != CBOpen {
		t.Fatalf("expected OPEN, got %s", cb.State())
	}
	if cb.Allow() {
		t.Fatal("OPEN circuit should deny requests")
	}

	// Wait for reset timeout → first Allow() should transition to HALF_OPEN
	time.Sleep(60 * time.Millisecond)

	if !cb.Allow() {
		t.Fatal("first call after reset timeout should be allowed (probe)")
	}
	if cb.State() != CBHalfOpen {
		t.Fatalf("expected HALF_OPEN, got %s", cb.State())
	}

	// Second call while probe is in-flight should be DENIED
	if cb.Allow() {
		t.Fatal("second call in HALF_OPEN should be blocked while probe is in-flight")
	}
	// Third call also blocked
	if cb.Allow() {
		t.Fatal("third call in HALF_OPEN should also be blocked")
	}
}

func TestCircuitBreakerHalfOpenProbeSuccess(t *testing.T) {
	cb := NewCircuitBreakerWithConfig("test-node", CircuitBreakerConfig{
		MaxFailures:  2,
		Window:       5 * time.Second,
		ResetTimeout: 50 * time.Millisecond,
	})

	cb.RecordFailure()
	cb.RecordFailure()
	time.Sleep(60 * time.Millisecond)

	cb.Allow() // transition to HALF_OPEN, probe in-flight

	// Probe succeeds → circuit should close
	cb.RecordSuccess()
	if cb.State() != CBClosed {
		t.Fatalf("expected CLOSED after probe success, got %s", cb.State())
	}

	// All requests should now be allowed
	if !cb.Allow() {
		t.Fatal("CLOSED circuit should allow requests")
	}
	if !cb.Allow() {
		t.Fatal("CLOSED circuit should allow requests")
	}
}

func TestCircuitBreakerHalfOpenProbeFailure(t *testing.T) {
	cb := NewCircuitBreakerWithConfig("test-node", CircuitBreakerConfig{
		MaxFailures:  2,
		Window:       5 * time.Second,
		ResetTimeout: 50 * time.Millisecond,
	})

	cb.RecordFailure()
	cb.RecordFailure()
	time.Sleep(60 * time.Millisecond)

	cb.Allow() // transition to HALF_OPEN, probe in-flight

	// Probe fails → circuit should re-open
	cb.RecordFailure()
	if cb.State() != CBOpen {
		t.Fatalf("expected OPEN after probe failure, got %s", cb.State())
	}

	// Requests should be denied again
	if cb.Allow() {
		t.Fatal("re-opened circuit should deny requests")
	}
}

func TestCircuitBreakerHalfOpenConcurrency(t *testing.T) {
	cb := NewCircuitBreakerWithConfig("test-node", CircuitBreakerConfig{
		MaxFailures:  2,
		Window:       5 * time.Second,
		ResetTimeout: 50 * time.Millisecond,
	})

	cb.RecordFailure()
	cb.RecordFailure()
	time.Sleep(60 * time.Millisecond)

	// Launch 20 concurrent goroutines trying to probe
	const workers = 20
	allowed := make(chan bool, workers)
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			allowed <- cb.Allow()
		}()
	}
	wg.Wait()
	close(allowed)

	count := 0
	for a := range allowed {
		if a {
			count++
		}
	}

	if count != 1 {
		t.Fatalf("expected exactly 1 probe allowed in HALF_OPEN, got %d", count)
	}
}
