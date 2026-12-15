package webrtc

import (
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
			c.DisconnectGrace = 150 * time.Millisecond
			if scenario == "default" {
				c.DisconnectGrace = 0
			}
			c.handleDisconnectState(webrtc.PeerConnectionStateDisconnected)
			switch scenario {
			case "recover":
				c.handleDisconnectState(webrtc.PeerConnectionStateConnected)
				time.Sleep(210 * time.Millisecond)
				if pc.ConnectionState() == webrtc.PeerConnectionStateClosed {
					t.Fatal("transient loss destroyed session")
				}
				return
			case "failed":
				c.handleDisconnectState(webrtc.PeerConnectionStateFailed)
			case "stop":
				_ = c.Stop()
			case "repeated":
				time.Sleep(100 * time.Millisecond)
				c.handleDisconnectState(webrtc.PeerConnectionStateDisconnected)
			}
			time.Sleep(210 * time.Millisecond)
			if pc.ConnectionState() != webrtc.PeerConnectionStateClosed {
				t.Fatal("disconnect/stop was not bounded")
			}
		})
	}
}
