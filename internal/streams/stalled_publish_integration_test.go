package streams

import (
	"bytes"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
)

type recoveryTestPublisher struct{ sourceStatsProducer }

func (p *recoveryTestPublisher) GetTrack(*core.Media, *core.Codec) (*core.Receiver, error) {
	return p.receivers[0], nil
}

// Exercise real watchdog, backoff, warmup and handoff timings. Only the
// camera, publisher factory and consumer are synthetic; no LAN access.
func TestStalledPublishWithFlowingRaw(t *testing.T) {
	ff := os.Getenv("GO2RTC_TEST_FFMPEG")
	if ff == "" {
		t.Skip("set GO2RTC_TEST_FFMPEG")
	}
	b, err := exec.Command(ff, "-v", "error", "-f", "lavfi", "-i", "testsrc2=size=32x32", "-frames:v", "1", "-c:v", "libx264", "-threads", "1", "-f", "h264", "-").Output()
	if err != nil {
		t.Fatal(err)
	}
	startCode := []byte{0, 0, 1}
	nals := bytes.Split(bytes.ReplaceAll(b, []byte{0, 0, 0, 1}, startCode), startCode)
	feed := func(r *core.Receiver) {
		for _, n := range nals {
			if len(n) > 0 {
				r.Input(&core.Packet{Payload: n})
			}
		}
	}
	codec := &core.Codec{Name: core.CodecH264}
	media := &core.Media{Kind: core.KindVideo, Direction: core.DirectionRecvonly, Codecs: []*core.Codec{codec}}
	makePub := func() *recoveryTestPublisher {
		return &recoveryTestPublisher{sourceStatsProducer{medias: []*core.Media{media}, receivers: []*core.Receiver{core.NewReceiver(media, codec)}}}
	}
	const name = "synthetic_stalled_publish_raw"
	src, old, fresh := makePub(), makePub(), makePub()
	raw := &Producer{url: "nest:synthetic", state: stateStart, conn: src}
	streamsMu.Lock()
	streams[name] = &Stream{producers: []*Producer{raw}}
	streamsMu.Unlock()
	defer Delete(name)
	p := &Producer{url: "ffmpeg:" + name, state: stateStart, conn: old, receivers: old.receivers}
	sink := core.NewSender(nil, codec)
	sink.Output = func(*core.Packet) {}
	sink.HandleRTP(old.receivers[0])
	defer sink.Close()
	p.armLocalNestH264Readiness(codec, old.receivers[0])
	feed(old.receivers[0])
	if !p.videoMediaStatus().Ready() {
		t.Fatal("derived fixture never started")
	}
	prior, had := handlers["ffmpeg"]
	defer func() {
		if had {
			handlers["ffmpeg"] = prior
		} else {
			delete(handlers, "ffmpeg")
		}
	}()
	launches := 0
	HandleFunc("ffmpeg", func(string) (core.Producer, error) { launches++; return fresh, nil })
	pump := func(r *core.Receiver, interval time.Duration) func() {
		stop, done := make(chan struct{}), make(chan struct{})
		go func() {
			defer close(done)
			tick := time.NewTicker(interval)
			defer tick.Stop()
			for {
				select {
				case <-stop:
					return
				case <-tick.C:
					feed(r)
				}
			}
		}()
		return func() { close(stop); <-done }
	}
	feed(src.receivers[0])
	started := time.Now()
	stopRaw := pump(src.receivers[0], 850*time.Millisecond)
	defer stopRaw()
	stopped := make(chan struct{})
	go func() { p.watchLocalNestDerivedStale(0, name); close(stopped) }()
	select {
	case <-stopped:
	case <-time.After(27 * time.Second):
		t.Fatal("watchdog did not stop stalled publisher")
	}
	staleAt := time.Since(started)
	if p.conn != nil || p.state != stateNone {
		t.Fatal("stalled publisher still attached")
	}
	// Stand in for Frigate retrying its RTSP connection after the stale stop.
	if err = p.Dial(); err != nil {
		t.Fatal(err)
	}
	tr, err := p.GetTrack(media, codec)
	if err != nil {
		t.Fatal(err)
	}
	stopFresh := pump(tr, 200*time.Millisecond)
	defer stopFresh()
	if err = p.waitLocalNestDerivedWarmup(); err != nil {
		t.Fatal(err)
	}
	handoff, ready := p.localNestH264HandoffReceiver(tr, codec)
	defer handoff.Close()
	packets := make(chan []byte, 64)
	consumer := core.NewSender(nil, codec)
	consumer.Output = func(pkt *core.Packet) {
		select {
		case packets <- pkt.Payload:
		default:
		}
	}
	consumer.HandleRTP(handoff)
	defer consumer.Close()
	if err = p.waitLocalNestH264HandoffReady(name, ready); err != nil {
		t.Fatal(err)
	}
	var sample bytes.Buffer
	deadline := time.After(3 * time.Second)
	for {
		select {
		case n := <-packets:
			sample.Write(startCode)
			sample.Write(n)
			if n[0]&31 != 5 {
				continue
			}
			cmd := exec.Command(ff, "-v", "error", "-xerror", "-f", "h264", "-i", "-", "-frames:v", "1", "-pix_fmt", "yuv420p", "-f", "rawvideo", "-")
			cmd.Stdin = &sample
			frame, err := cmd.Output()
			if err != nil || len(frame) != 32*32*3/2 {
				t.Fatalf("decode: %d bytes, %v", len(frame), err)
			}
			elapsed := time.Since(started)
			if launches != 1 || !raw.lastReset.IsZero() || elapsed >= time.Minute {
				t.Fatalf("launches=%d reset=%v elapsed=%s", launches, raw.lastReset, elapsed)
			}
			t.Logf("stale detected in %s; decoded replacement in %s; one relaunch, zero raw resets", staleAt, elapsed)
			return
		case <-deadline:
			t.Fatal("no decodable handoff")
		}
	}
}
