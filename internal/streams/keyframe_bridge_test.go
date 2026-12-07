package streams

import (
	"sync/atomic"
	"testing"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/stretchr/testify/require"
)

type keyframeTestProducer struct{ core.Connection }

func (*keyframeTestProducer) Start() error { return nil }

func TestNestKeyframeBridgeSelectsCurrentRawVideoOnly(t *testing.T) {
	name := "nest_v67_bridge_test_raw"
	var calls, otherCalls atomic.Int32
	video := core.NewReceiver(nil, &core.Codec{Name: core.CodecH264})
	video.OnKeyframe(func() { calls.Add(1) })
	audio := core.NewReceiver(nil, &core.Codec{Name: core.CodecOpus})
	audio.OnKeyframe(func() { otherCalls.Add(1) })
	wrongScheme := core.NewReceiver(nil, video.Codec)
	wrongScheme.OnKeyframe(func() { otherCalls.Add(1) })
	raw := &Producer{url: "nest:test", conn: &keyframeTestProducer{}, receivers: []*core.Receiver{video, audio}}
	stream := &Stream{producers: []*Producer{raw, {url: "rtsp:test", conn: &keyframeTestProducer{}, receivers: []*core.Receiver{wrongScheme}}}}
	streamsMu.Lock()
	streams[name] = stream
	streamsMu.Unlock()
	t.Cleanup(func() { Delete(name) })
	derived := &Producer{url: "exec:ffmpeg -i rtsp://127.0.0.1:8554/" + name + " -f rtsp {output}"}
	track := core.NewReceiver(nil, video.Codec)
	handoff, _ := derived.localNestH264HandoffReceiver(track, video.Codec)
	defer handoff.Close()
	handoff.RequestKeyframe()
	require.EqualValues(t, 1, calls.Load())
	require.Zero(t, otherCalls.Load())
	var replacementCalls atomic.Int32
	replacement := core.NewReceiver(nil, video.Codec)
	replacement.OnKeyframe(func() { replacementCalls.Add(1) })
	raw.mu.Lock()
	raw.receivers = []*core.Receiver{replacement}
	raw.mu.Unlock()
	handoff.RequestKeyframe()
	require.EqualValues(t, 1, calls.Load())
	require.EqualValues(t, 1, replacementCalls.Load())
	Delete(name)
	handoff.RequestKeyframe() // Deleted sources must be harmless.
	require.EqualValues(t, 1, replacementCalls.Load())
}
