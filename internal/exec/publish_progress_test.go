package exec

import (
	"sync"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/internal/streams"
)

func seedProgressingProbe(t *testing.T, name string, now time.Time) localNestRecoveryState {
	t.Helper()
	st := localNestRecoveryState{
		failures: 3, probeFailures: 1, packets: 675,
		lastFailure: now.Add(-time.Minute), publishID: 1000000,
		probeUntil: now.Add(40 * time.Second),
	}
	localNestRecovery.Lock()
	localNestRecovery.state[name] = st
	localNestRecovery.Unlock()
	t.Cleanup(func() { clearLocalNestRecovery(name) })
	return st
}

func TestProgressingRepublishPreservesProbe(t *testing.T) {
	const name = "progressing_probe_raw"
	now := time.Now()
	want := seedProgressingProbe(t, name, now)
	// Observed sequence: raw ready at 675 packets, then another publish at 1483.
	status := streams.SourceSchemeStatus{Handled: true, Medias: 1, Receivers: 1, Packets: 1483}
	markLocalNestPublishedStatus(name, "test published", status, now)
	localNestRecovery.Lock()
	got := localNestRecovery.state[name]
	localNestRecovery.Unlock()
	if got != want {
		t.Fatalf("progressing republish penalized the active probe: got %+v, want %+v", got, want)
	}
}

func TestConcurrentProgressingRepublishesDoNotExtendProbe(t *testing.T) {
	const name = "concurrent_progressing_probe_raw"
	now := time.Now()
	want := seedProgressingProbe(t, name, now)
	status := streams.SourceSchemeStatus{Handled: true, Medias: 1, Receivers: 1, Packets: 1483}
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			markLocalNestPublishedStatus(name, "test published", status, now.Add(time.Second))
		}()
	}
	wg.Wait()
	localNestRecovery.Lock()
	got := localNestRecovery.state[name]
	localNestRecovery.Unlock()
	if got != want {
		t.Fatalf("duplicate publishers changed the probe deadline or failure history: %+v", got)
	}
}

func TestStalledRepublishStillCountsFailure(t *testing.T) {
	const name = "stalled_probe_raw"
	now := time.Now()
	want := seedProgressingProbe(t, name, now)
	status := streams.SourceSchemeStatus{Handled: true, Medias: 1, Receivers: 1, Packets: 675}
	markLocalNestPublishedStatus(name, "test published", status, now)
	localNestRecovery.Lock()
	got := localNestRecovery.state[name]
	localNestRecovery.Unlock()
	if got.failures != want.failures+localNestProbeFailureWeight || got.probeFailures != want.probeFailures+1 ||
		got.publishID != 0 || !got.until.After(now) {
		t.Fatalf("stalled source lost its failure/backoff path: %+v", got)
	}
}

func TestUnavailableRepublishStillCountsFailure(t *testing.T) {
	const name = "unavailable_probe_raw"
	now := time.Now()
	want := seedProgressingProbe(t, name, now)
	markLocalNestPublishedStatus(name, "test published", streams.SourceSchemeStatus{}, now)
	localNestRecovery.Lock()
	got := localNestRecovery.state[name]
	localNestRecovery.Unlock()
	if got.probeFailures != want.probeFailures+1 || !got.until.After(now) {
		t.Fatalf("unavailable source did not retain backoff: %+v", got)
	}
}

func TestProgressingRepublishDoesNotHideFailedCompletion(t *testing.T) {
	const name = "progress_then_stall_raw"
	now := time.Now()
	want := seedProgressingProbe(t, name, now)
	status := streams.SourceSchemeStatus{Handled: true, Medias: 1, Receivers: 1, Packets: 1483}
	markLocalNestPublishedStatus(name, "test published", status, now)
	// No registered source exists at completion: an earlier burst is not recovery.
	completeLocalNestPublishProbe(name, "test source disappeared", want.publishID)
	localNestRecovery.Lock()
	got := localNestRecovery.state[name]
	localNestRecovery.Unlock()
	if got.probeFailures != want.probeFailures+1 || !got.until.After(now) {
		t.Fatalf("progressing duplicate masked a later failed probe: %+v", got)
	}
}
