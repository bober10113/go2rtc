package streams

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
)

type v69Producer struct {
	media *core.Media
	track *core.Receiver
	done  chan struct{}
	once  sync.Once
	stops atomic.Int32
}

func newV69Producer() *v69Producer {
	codec := &core.Codec{Name: core.CodecH264, ClockRate: 90000}
	media := &core.Media{Kind: core.KindVideo, Direction: core.DirectionRecvonly, Codecs: []*core.Codec{codec}}
	return &v69Producer{media: media, track: core.NewReceiver(media, codec), done: make(chan struct{})}
}
func (p *v69Producer) GetMedias() []*core.Media                                  { return []*core.Media{p.media} }
func (p *v69Producer) GetTrack(*core.Media, *core.Codec) (*core.Receiver, error) { return p.track, nil }
func (p *v69Producer) Start() error                                              { <-p.done; return nil }
func (p *v69Producer) Stop() error                                               { p.once.Do(func() { p.stops.Add(1); close(p.done) }); return nil }

func TestV69ReconnectUnlocksAndCleansLateDial(t *testing.T) {
	old, replacement := newV69Producer(), newV69Producer()
	p := &Producer{url: "v69late:camera", conn: old, state: stateStart, workerID: 1}
	entered, release, finished := make(chan struct{}), make(chan struct{}), make(chan struct{})
	HandleFunc("v69late", func(string) (core.Producer, error) { close(entered); <-release; return replacement, nil })
	defer delete(handlers, "v69late")
	go func() { p.reconnect(1, 0); close(finished) }()
	<-entered
	if !p.mu.TryLock() {
		t.Fatal("dial holds producer mutex")
	}
	p.mu.Unlock()
	if p.Dial() != errReconnecting || p.GetMedias() != nil {
		t.Fatal("reconnecting source offered stale metadata")
	}
	if _, err := p.GetTrack(old.media, old.track.Codec); err != errReconnecting {
		t.Fatal("GetTrack did not reject")
	}
	if err := p.AddTrack(old.media, old.track.Codec, old.track); err != errReconnecting {
		t.Fatal("AddTrack did not reject")
	}
	p.stop()
	close(release)
	<-finished
	if replacement.stops.Load() != 1 || p.conn != nil || p.state != stateNone {
		t.Fatal("late dial resurrected stopped source")
	}
}

func TestV69ReconnectSingleOwnerAndExistingConsumer(t *testing.T) {
	old, replacement := newV69Producer(), newV69Producer()
	p := &Producer{url: "v69replace:camera", conn: old, state: stateStart, workerID: 1, receivers: []*core.Receiver{old.track}}
	seen := make(chan byte, 4)
	sender := core.NewSender(nil, old.track.Codec)
	sender.Output = func(pkt *core.Packet) { seen <- pkt.Payload[0] }
	sender.HandleRTP(old.track)
	defer sender.Close()
	old.track.Input(&core.Packet{Payload: []byte{1}})
	if <-seen != 1 {
		t.Fatal("fixture not recording")
	}
	entered, release, finished := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	HandleFunc("v69replace", func(string) (core.Producer, error) { calls.Add(1); close(entered); <-release; return replacement, nil })
	defer delete(handlers, "v69replace")
	go func() { p.reconnect(1, 0); close(finished) }()
	<-entered
	p.reconnect(1, 0)
	close(release)
	<-finished
	replacement.track.Input(&core.Packet{Payload: []byte{2}})
	select {
	case v := <-seen:
		if v != 2 {
			t.Fatal("wrong replacement packet")
		}
	case <-time.After(time.Second):
		t.Fatal("existing consumer orphaned")
	}
	if calls.Load() != 1 {
		t.Fatal("duplicate recovery owners")
	}
	p.stop()
}

func TestV69CancelledDialDoesNotBlockNewGeneration(t *testing.T) {
	old, late, current := newV69Producer(), newV69Producer(), newV69Producer()
	p := &Producer{url: "v69generation:camera", conn: old, state: stateStart, workerID: 1}
	entered, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	HandleFunc("v69generation", func(string) (core.Producer, error) {
		if calls.Add(1) == 1 {
			close(entered)
			<-release
			return late, nil
		}
		return current, nil
	})
	defer delete(handlers, "v69generation")
	go func() { p.reconnect(1, 0); close(done) }()
	<-entered
	p.stop()
	// Model a newly requested producer whose Start needs its own reconnect.
	p.mu.Lock()
	p.state = stateStart
	p.conn = newV69Producer()
	generation := p.workerID
	p.mu.Unlock()
	p.reconnect(generation, 0)
	close(release)
	<-done
	p.mu.Lock()
	installed := p.conn
	p.mu.Unlock()
	if installed != current || late.stops.Load() != 1 {
		t.Fatal("cancelled dial blocked/replaced the current generation")
	}
	p.stop()
}

func TestV69VerifiedReconnectClearsOnlyCurrentGeneration(t *testing.T) {
	p := &Producer{state: stateStart, workerID: 5, execNestFailures: 8, execNestLastFail: time.Now()}
	p.clearVerifiedReconnectBackoff(4, "synthetic_verified_reconnect")
	if p.execNestFailures != 8 {
		t.Fatal("old watchdog cleared current failures")
	}
	p.clearVerifiedReconnectBackoff(5, "synthetic_verified_reconnect")
	if p.execNestFailures != 0 {
		t.Fatal("verified current media retained old failures")
	}
}

type v69Immediate struct{ *v69Producer }

func (p *v69Immediate) Start() error { return errors.New("synthetic start failure") }

func TestV69ImmediateStartFailureBacksOff(t *testing.T) {
	p := &Producer{url: "v69failure:camera", state: stateStart, workerID: 1}
	pr := &v69Immediate{newV69Producer()}
	p.conn = pr
	var calls atomic.Int32
	HandleFunc("v69failure", func(string) (core.Producer, error) { calls.Add(1); return &v69Immediate{newV69Producer()}, nil })
	defer delete(handlers, "v69failure")
	go p.worker(pr, 1)
	time.Sleep(250 * time.Millisecond)
	if calls.Load() != 0 {
		t.Fatal("immediate reconnect bypassed minimum delay")
	}
	time.Sleep(1900 * time.Millisecond)
	p.stop()
	count := calls.Load()
	time.Sleep(1100 * time.Millisecond)
	if count < 1 || count > 2 || calls.Load() != count {
		t.Fatalf("unbounded/revived retries: %d -> %d", count, calls.Load())
	}
}
