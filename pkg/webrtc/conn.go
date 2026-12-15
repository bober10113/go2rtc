package webrtc

import (
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/pion/rtcp"
	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"
)

type Conn struct {
	core.Connection
	core.Listener

	Mode core.Mode `json:"mode"`
	// Opt-in grace for transient loss; terminal failures always close immediately.
	DisconnectGrace time.Duration `json:"-"`

	pc *webrtc.PeerConnection

	offer                string
	closed               core.Waiter
	rtcpOnce             sync.Once
	disconnectMu         sync.Mutex
	disconnectTimer      *time.Timer
	disconnectGeneration uint64
	stopped              bool
}

func NewConn(pc *webrtc.PeerConnection) *Conn {
	c := &Conn{
		Connection: core.Connection{
			ID:         core.NewID(),
			FormatName: "webrtc",
			Transport:  pc,
		},
		pc: pc,
	}

	pc.OnICECandidate(func(candidate *webrtc.ICECandidate) {
		// last candidate will be empty
		if candidate != nil {
			c.Fire(candidate)
		}
	})

	pc.OnDataChannel(func(channel *webrtc.DataChannel) {
		c.Fire(channel)
	})

	pc.OnICEConnectionStateChange(func(state webrtc.ICEConnectionState) {
		if state != webrtc.ICEConnectionStateChecking {
			return
		}
		pc.SCTP().Transport().ICETransport().OnSelectedCandidatePairChange(
			func(pair *webrtc.ICECandidatePair) {
				// fix situation when candidate pair changes multiple times
				if i := strings.IndexByte(c.Protocol, '+'); i > 0 {
					c.Protocol = c.Protocol[:i]
				}
				c.Protocol += "+" + pair.Remote.Protocol.String()
				c.RemoteAddr = fmt.Sprintf(
					"%s:%d %s", sanitizeIP6(pair.Remote.Address), pair.Remote.Port, pair.Remote.Typ,
				)
				if pair.Remote.RelatedAddress != "" {
					c.RemoteAddr += fmt.Sprintf(
						" %s:%d", sanitizeIP6(pair.Remote.RelatedAddress), pair.Remote.RelatedPort,
					)
				}
			},
		)
	})

	pc.OnTrack(func(remote *webrtc.TrackRemote, receiver *webrtc.RTPReceiver) {
		media, codec := c.getMediaCodec(remote)
		if media == nil {
			return
		}

		track, err := c.GetTrack(media, codec)
		if err != nil {
			return
		}

		switch c.Mode {
		case core.ModePassiveProducer, core.ModeActiveProducer:
			// replace the theoretical list of codecs with the actual list of codecs
			if len(media.Codecs) > 1 {
				media.Codecs = []*core.Codec{codec}
			}
		}

		if shouldRequestKeyframes(c, remote) {
			requests := make(chan struct{}, 1)
			track.OnKeyframe(func() {
				select {
				case requests <- struct{}{}:
				default:
				}
			})
			go requestKeyframes(pc, remote, c.FormatName == "nest/webrtc", requests)
		}

		for {
			b := make([]byte, ReceiveMTU)
			n, _, err := remote.Read(b)
			if err != nil {
				return
			}

			c.Recv += n

			packet := &rtp.Packet{}
			if err := packet.Unmarshal(b[:n]); err != nil {
				return
			}

			if len(packet.Payload) == 0 {
				continue
			}

			track.WriteRTP(packet)
		}
	})

	// OK connection:
	// 15:01:46 ICE connection state changed: checking
	// 15:01:46 peer connection state changed: connected
	// 15:01:54 peer connection state changed: disconnected
	// 15:02:20 peer connection state changed: failed
	//
	// Fail connection:
	// 14:53:08 ICE connection state changed: checking
	// 14:53:39 peer connection state changed: failed
	pc.OnConnectionStateChange(func(state webrtc.PeerConnectionState) {
		c.Fire(state)

		c.handleDisconnectState(state, pc.ConnectionState)
		switch state {
		case webrtc.PeerConnectionStateConnected:
			c.rtcpOnce.Do(func() {
				for _, sender := range pc.GetSenders() {
					track, _ := sender.Track().(*Track)
					go readRTCP(sender.Read, track)
				}
			})
			for _, sender := range c.Senders {
				sender.Start()
			}
		}
	})

	return c
}

func (c *Conn) handleDisconnectState(state webrtc.PeerConnectionState, current func() webrtc.PeerConnectionState) {
	c.disconnectMu.Lock()
	// Pion dispatches state callbacks asynchronously; ignore stale callbacks.
	if c.stopped || current() != state {
		c.disconnectMu.Unlock()
		return
	}
	if state == webrtc.PeerConnectionStateDisconnected && c.disconnectTimer != nil {
		c.disconnectMu.Unlock()
		return
	}
	if c.disconnectTimer != nil {
		c.disconnectTimer.Stop()
		c.disconnectTimer = nil
	}
	c.disconnectGeneration++
	generation := c.disconnectGeneration
	closeNow := false
	switch state {
	case webrtc.PeerConnectionStateDisconnected:
		if c.DisconnectGrace <= 0 {
			closeNow = true
		} else {
			c.disconnectTimer = time.AfterFunc(c.DisconnectGrace, func() {
				c.disconnectMu.Lock()
				if c.stopped || c.disconnectGeneration != generation {
					c.disconnectMu.Unlock()
					return
				}
				c.disconnectTimer = nil
				if current() != webrtc.PeerConnectionStateDisconnected {
					c.disconnectMu.Unlock()
					return
				}
				c.stopped = true
				c.disconnectMu.Unlock()
				c.closed.Done(nil)
				_ = c.pc.Close()
			})
		}
	case webrtc.PeerConnectionStateFailed, webrtc.PeerConnectionStateClosed:
		closeNow = true
	}
	c.disconnectMu.Unlock()
	if closeNow {
		_ = c.Close()
	}
}

func requestKeyframes(pc *webrtc.PeerConnection, remote *webrtc.TrackRemote, burst bool, requests <-chan struct{}) {
	var firSequence uint8
	send := func() error {
		pkts := []rtcp.Packet{&rtcp.PictureLossIndication{MediaSSRC: uint32(remote.SSRC())}}
		if burst {
			// Nest may ignore PLI. FIR explicitly asks the encoder for a new IDR.
			firSequence++
			pkts = append(pkts, &rtcp.FullIntraRequest{FIR: []rtcp.FIREntry{{SSRC: uint32(remote.SSRC()), SequenceNumber: firSequence}}})
		}
		return pc.WriteRTCP(pkts)
	}

	if burst {
		for i := 0; i < 12; i++ {
			if err := send(); err != nil {
				return
			}
			time.Sleep(500 * time.Millisecond)
		}
	}

	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	var lastRequest time.Time

	for {
		select {
		case <-ticker.C:
		case <-requests:
			if time.Since(lastRequest) < 500*time.Millisecond {
				continue
			}
		}
		if err := send(); err != nil {
			return
		}
		lastRequest = time.Now()
	}
}

func shouldRequestKeyframes(c *Conn, remote *webrtc.TrackRemote) bool {
	if remote.Kind() != webrtc.RTPCodecTypeVideo {
		return false
	}

	// Nest WebRTC is an active producer; prompt keyframes after reconnects so
	// downstream RTSP/ffmpeg consumers do not start from a headerless H264 flow.
	return c.Mode == core.ModePassiveProducer || c.FormatName == "nest/webrtc"
}

func (c *Conn) MarshalJSON() ([]byte, error) {
	return json.Marshal(c.Connection)
}

func (c *Conn) Close() error {
	c.disconnectMu.Lock()
	c.stopped = true
	c.disconnectGeneration++
	if c.disconnectTimer != nil {
		c.disconnectTimer.Stop()
		c.disconnectTimer = nil
	}
	c.disconnectMu.Unlock()
	c.closed.Done(nil)
	return c.pc.Close()
}

func (c *Conn) AddCandidate(candidate string) error {
	// pion uses only candidate value from json/object candidate struct
	return c.pc.AddICECandidate(webrtc.ICECandidateInit{Candidate: candidate})
}

func (c *Conn) GetSenderTrack(mid string) *Track {
	if tr := c.getTranseiver(mid); tr != nil {
		if s := tr.Sender(); s != nil {
			if t := s.Track().(*Track); t != nil {
				return t
			}
		}
	}
	return nil
}

func (c *Conn) getTranseiver(mid string) *webrtc.RTPTransceiver {
	for _, tr := range c.pc.GetTransceivers() {
		if tr.Mid() == mid {
			return tr
		}
	}
	return nil
}

func (c *Conn) getMediaCodec(remote *webrtc.TrackRemote) (*core.Media, *core.Codec) {
	for _, tr := range c.pc.GetTransceivers() {
		// search Transeiver for this TrackRemote
		if tr.Receiver() == nil || tr.Receiver().Track() != remote {
			continue
		}

		// search Media for this MID
		for _, media := range c.Medias {
			if media.ID != tr.Mid() || media.Direction != core.DirectionRecvonly {
				continue
			}

			// search codec for this PayloadType
			for _, codec := range media.Codecs {
				if codec.PayloadType != uint8(remote.PayloadType()) {
					continue
				}
				return media, codec
			}
		}
	}

	// fix moment when core.ModePassiveProducer or core.ModeActiveProducer
	// sends new codec with new payload type to same media
	// check GetTrack
	panic(core.Caller())
}

func sanitizeIP6(host string) string {
	if strings.IndexByte(host, ':') > 0 {
		return "[" + host + "]"
	}
	return host
}
