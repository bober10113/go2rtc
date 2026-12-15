package webrtc

import (
	"os"
	"testing"
	"time"

	"github.com/pion/webrtc/v4"
)

func TestNestGraceProductionBound(t *testing.T) {
	if os.Getenv("GO2RTC_TEST_RECOVERY") == "" {
		t.Skip("set GO2RTC_TEST_RECOVERY")
	}
	api, err := NewAPI()
	if err != nil {
		t.Fatal(err)
	}
	pc, err := api.NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		t.Fatal(err)
	}
	c := NewConn(pc)
	defer c.Close()
	apply := func(state webrtc.PeerConnectionState) {
		c.handleDisconnectState(state, func() webrtc.PeerConnectionState { return state })
	}
	c.DisconnectGrace = 8 * time.Second
	apply(webrtc.PeerConnectionStateDisconnected)
	time.Sleep(6 * time.Second)
	apply(webrtc.PeerConnectionStateConnected)
	time.Sleep(2500 * time.Millisecond)
	if pc.ConnectionState() == webrtc.PeerConnectionStateClosed {
		t.Fatal("6s transient loss killed session")
	}
	apply(webrtc.PeerConnectionStateDisconnected)
	start := time.Now()
	for pc.ConnectionState() != webrtc.PeerConnectionStateClosed {
		if time.Since(start) > 9*time.Second {
			t.Fatal("lost session not closed within bound")
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Logf("6s transient recovered; persistent disconnect closed after %s", time.Since(start))
}
