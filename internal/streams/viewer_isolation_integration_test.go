package streams

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
)

// Opt-in: uses a real encoder/decoder and the production handoff deadline.
func TestRecordingSurvivesViewerHandoffTimeout(t *testing.T) {
	ff := os.Getenv("GO2RTC_TEST_FFMPEG")
	if ff == "" {
		t.Skip("set GO2RTC_TEST_FFMPEG to an ffmpeg with libx264")
	}
	dir := t.TempDir()
	source := filepath.Join(dir, "source.h264")
	out := filepath.Join(dir, "recorded.h264")
	run := func(args ...string) []byte {
		t.Helper()
		b, err := exec.Command(ff, append([]string{"-v", "error", "-nostdin"}, args...)...).CombinedOutput()
		if err != nil {
			t.Fatalf("ffmpeg: %v: %s", err, b)
		}
		return b
	}
	run("-f", "lavfi", "-i", "testsrc2=size=32x32:rate=2", "-frames:v", "48",
		"-c:v", "libx264", "-threads", "1", "-tune", "zerolatency",
		"-x264-params", "keyint=250:scenecut=0:bframes=0", "-f", "h264", source)
	b, err := os.ReadFile(source)
	if err != nil {
		t.Fatal(err)
	}
	start := []byte{0, 0, 1}
	units := bytes.Split(bytes.ReplaceAll(b, []byte{0, 0, 0, 1}, start), start)
	const name = "isolated_viewer_test_raw"
	codec := &core.Codec{Name: core.CodecH264}
	media := &core.Media{Kind: core.KindVideo, Direction: core.DirectionRecvonly, Codecs: []*core.Codec{codec}}
	track := core.NewReceiver(media, codec)
	raw := &Producer{url: "nest:synthetic", state: stateStart, conn: &sourceStatsProducer{medias: []*core.Media{media}, receivers: []*core.Receiver{track}}}
	streamsMu.Lock()
	streams[name] = &Stream{producers: []*Producer{raw}}
	streamsMu.Unlock()
	defer Delete(name)
	defer func() { raw.mu.Lock(); raw.workerID++; raw.mu.Unlock() }()
	prod := &Producer{url: "ffmpeg:" + name}
	first, _ := prod.localNestH264HandoffReceiver(track, codec)
	defer first.Close()
	delivered := make(chan []byte, 16)
	sender := core.NewSender(nil, codec)
	sender.Output = func(pkt *core.Packet) { delivered <- pkt.Payload }
	sender.HandleRTP(first)
	defer sender.Close()
	f, err := os.Create(out)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var second *core.Receiver
	var timeout <-chan error
	var seenIDR, seenTimeout bool
	before, after := 0, 0
	for _, nal := range units {
		if len(nal) == 0 {
			continue
		}
		kind := nal[0] & 31
		if kind == 6 { // SEI is not needed for image decoding.
			continue
		}
		if kind == 5 && seenIDR {
			t.Fatal("unexpected second IDR in fixture")
		}
		if seenIDR && second == nil {
			var ready <-chan struct{}
			second, ready = prod.localNestH264HandoffReceiver(track, codec)
			defer second.Close()
			done := make(chan error, 1)
			timeout = done
			go func() { done <- prod.waitLocalNestH264HandoffReady(name, ready) }()
		}
		if kind == 1 {
			time.Sleep(500 * time.Millisecond)
		}
		select {
		case err := <-timeout:
			if err == nil {
				t.Fatal("second viewer joined without a keyframe")
			}
			timeout, seenTimeout = nil, true
			second.Close()
			raw.mu.Lock()
			reset := !raw.lastReset.IsZero()
			raw.mu.Unlock()
			if reset {
				t.Fatalf("second viewer timeout reset raw session after %d recorded frames", before)
			}
		default:
		}
		track.Input(&core.Packet{Payload: nal})
		if !seenIDR && kind != 5 {
			continue // the first handoff buffers parameter sets until the IDR
		}
		for {
			select {
			case payload := <-delivered:
				if _, err := f.Write(start); err != nil {
					t.Fatal(err)
				}
				if _, err := f.Write(payload); err != nil {
					t.Fatal(err)
				}
				if payload[0]&31 == kind {
					goto written
				}
			case <-time.After(2 * time.Second):
				t.Fatal("recording stopped receiving video")
			}
		}
	written:
		seenIDR = seenIDR || kind == 5
		if seenTimeout {
			after++
		} else {
			before++
		}
	}
	if !seenTimeout || after < 2 || before < 2 {
		t.Fatalf("did not span the timeout: before=%d after=%d", before, after)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	hashes := func(path string) []byte {
		return run("-xerror", "-i", path, "-map", "0:v", "-f", "framemd5", "-")
	}
	if !bytes.Equal(hashes(source), hashes(out)) {
		t.Fatal("source and recording decoded differently")
	}
	t.Logf("all 48 decoded frames matched: %d before viewer timeout, %d after", before, after)
}
