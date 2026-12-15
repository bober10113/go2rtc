package webrtc

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/pion/webrtc/v4"
)

func TestDisconnectGrace(t *testing.T) {
	for _, scenario := range []string{"recover", "expire", "failed", "default", "repeated", "stop"} {
		t.Run(scenario, func(t *testing.T) {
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
			c.DisconnectGrace = 150 * time.Millisecond
			if scenario == "default" {
				c.DisconnectGrace = 0
			}
			apply(webrtc.PeerConnectionStateDisconnected)
			switch scenario {
			case "recover":
				apply(webrtc.PeerConnectionStateConnected)
				time.Sleep(210 * time.Millisecond)
				if pc.ConnectionState() == webrtc.PeerConnectionStateClosed {
					t.Fatal("transient loss destroyed session")
				}
				return
			case "failed":
				apply(webrtc.PeerConnectionStateFailed)
			case "stop":
				_ = c.Stop()
			case "repeated":
				time.Sleep(100 * time.Millisecond)
				apply(webrtc.PeerConnectionStateDisconnected)
			}
			time.Sleep(210 * time.Millisecond)
			if pc.ConnectionState() != webrtc.PeerConnectionStateClosed {
				t.Fatal("disconnect/stop was not bounded")
			}
		})
	}
}

func TestStaleDisconnectCallbackIgnored(t *testing.T) {
	c := &Conn{DisconnectGrace: time.Second}
	c.handleDisconnectState(webrtc.PeerConnectionStateDisconnected, func() webrtc.PeerConnectionState { return webrtc.PeerConnectionStateConnected })
	if c.disconnectTimer != nil {
		t.Fatal("stale disconnect armed timer on healthy session")
	}
	c.handleDisconnectState(webrtc.PeerConnectionStateConnected, func() webrtc.PeerConnectionState { return webrtc.PeerConnectionStateDisconnected })
	if c.disconnectGeneration != 0 {
		t.Fatal("stale connected callback changed current recovery")
	}
}

func TestICEGatheringBound(t *testing.T) {
	start := time.Now()
	if err := waitForGatherComplete(make(chan struct{}), 30*time.Millisecond); err == nil || time.Since(start) > time.Second {
		t.Fatal("missing gathering completion not bounded")
	}
	done := make(chan struct{})
	close(done)
	if err := waitForGatherComplete(done, time.Second); err != nil {
		t.Fatal(err)
	}
}

func TestExpiredGraceAllowsNextDisconnect(t *testing.T) {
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
	c.DisconnectGrace = 80 * time.Millisecond
	var state atomic.Int32
	current := func() webrtc.PeerConnectionState { return webrtc.PeerConnectionState(state.Load()) }
	state.Store(int32(webrtc.PeerConnectionStateDisconnected))
	c.handleDisconnectState(webrtc.PeerConnectionStateDisconnected, current)
	// The timer sees recovery before the Connected callback is dispatched.
	state.Store(int32(webrtc.PeerConnectionStateConnected))
	deadline := time.Now().Add(time.Second)
	for {
		c.disconnectMu.Lock()
		expired := c.disconnectTimer == nil
		c.disconnectMu.Unlock()
		if expired {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("expired timer still owns next disconnect")
		}
		time.Sleep(5 * time.Millisecond)
	}
	state.Store(int32(webrtc.PeerConnectionStateDisconnected))
	c.handleDisconnectState(webrtc.PeerConnectionStateDisconnected, current)
	c.handleDisconnectState(webrtc.PeerConnectionStateConnected, current) // stale callback
	time.Sleep(150 * time.Millisecond)
	if pc.ConnectionState() != webrtc.PeerConnectionStateClosed {
		t.Fatal("second disconnect lost its bound")
	}
}
