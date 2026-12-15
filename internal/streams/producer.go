package streams

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/h264"
	"github.com/AlexxIT/go2rtc/pkg/shell"
)

type state byte

const (
	stateNone state = iota
	stateMedias
	stateTracks
	stateStart
	stateReconnect
	stateExternal
	stateInternal
)

type Producer struct {
	core.Listener

	url      string
	template string

	conn      core.Producer
	receivers []*core.Receiver
	senders   []*core.Receiver

	state               state
	mu                  sync.Mutex
	workerID            int
	lastReset           time.Time
	execNestFailures    int
	execNestLastFail    time.Time
	execNestStarts      int
	execNestLastStart   time.Time
	recoveringUntil     time.Time
	idleRecoverUntil    time.Time
	localNestRecoveries int
	localNestDialing    bool
	reconnectDialing    bool
	reconnectOwner      int

	localNestH264SPS         atomic.Bool
	localNestH264PPS         atomic.Bool
	localNestH264Keyframe    atomic.Bool
	localNestVideoPacketNsec atomic.Int64
}

const SourceTemplate = "{input}"

var errReconnecting = errors.New("streams: producer reconnecting")

const (
	producerResetMinInterval = 20 * time.Second
	nestReconnectMinBackoff  = 5 * time.Second
	execNestResetBackoff     = 15 * time.Second
	execNestBackoffMedium    = 30 * time.Second
	execNestBackoffLong      = time.Minute
	execNestBackoffMax       = 2 * time.Minute
	execNestBackoffWindow    = 10 * time.Minute
	execNestIdleRecoveryMax  = 2 * time.Minute
	deferredStopPadding      = 2 * time.Second
	execNestResetError       = "exec: local nest upstream reset"

	execNestDerivedWarmupTimeout    = 8 * time.Second
	execNestDerivedWarmupCheck      = 500 * time.Millisecond
	execNestDerivedWarmupStable     = 2 * time.Second
	execNestDerivedWarmupMinPackets = 5
	execNestDerivedFlapTimeout      = 20 * time.Second
	execNestDerivedFlapStable       = 5 * time.Second
	execNestDerivedFlapMinPackets   = 25
	execNestDerivedHardTimeout      = 45 * time.Second
	execNestDerivedHardStable       = 10 * time.Second
	execNestDerivedHardMinPackets   = 60
	execNestDerivedStartWindow      = 5 * time.Minute
	execNestDerivedStartFlapAfter   = 2
	execNestDerivedStartHardAfter   = 3
	execNestDerivedFlapSettle       = 5 * time.Second
	execNestDerivedHardSettle       = 10 * time.Second
	execNestDerivedRawResetAfter    = 3
	execNestDerivedSettleResetAfter = 1
	execNestDerivedHandoffTimeout   = 20 * time.Second
	execNestDerivedStaleCheck       = 5 * time.Second
	execNestDerivedStaleAfter       = 10 * time.Second
	execNestDerivedSettleStallGrace = 3 * time.Second
	execNestDerivedDescribeWait     = 25 * time.Second
	execNestRecoveryLogInterval     = 30 * time.Second
	execNestDerivedEscalateAfter    = time.Minute
	execNestDerivedResetInterval    = 2 * time.Minute
)

type SourceSchemeStatus struct {
	Handled   bool
	Medias    int
	Receivers int
	Packets   int
	Bytes     int
}

func MediaCountersReset(startPackets, startBytes, packets, bytes int) bool {
	return packets < startPackets || bytes < startBytes
}

func MediaCountersAdvanced(startPackets, startBytes, packets, bytes int) bool {
	return packets > startPackets || bytes > startBytes
}

func MediaCountersChanged(startPackets, startBytes, packets, bytes int) bool {
	return MediaCountersAdvanced(startPackets, startBytes, packets, bytes) ||
		MediaCountersReset(startPackets, startBytes, packets, bytes)
}

type videoMediaStatus struct {
	Medias       int
	Packets      int
	Bytes        int
	H264Required bool
	H264Ready    bool
}

type sourceReceiverStats interface {
	SourceReceivers() []*core.Receiver
}

type execNestDerivedRecoveryCall struct {
	done    chan struct{}
	started time.Time
	err     error
	waiters int
}

type execNestDerivedRecoveryState struct {
	call           *execNestDerivedRecoveryCall
	changed        chan struct{}
	parked         int
	lastLogs       map[string]time.Time
	suppressed     map[string]int
	failedSince    time.Time
	lastFailure    time.Time
	failedAttempts int
	lastRawReset   time.Time
}

var execNestDerivedRecovery = struct {
	sync.Mutex
	states map[string]*execNestDerivedRecoveryState
}{
	states: map[string]*execNestDerivedRecoveryState{},
}

func NewProducer(source string) *Producer {
	if strings.Contains(source, SourceTemplate) {
		return &Producer{template: source}
	}

	return &Producer{url: source}
}

func (p *Producer) SetSource(s string) {
	if p.template == "" {
		p.url = s
	} else {
		p.url = strings.Replace(p.template, SourceTemplate, s, 1)
	}
}

func (p *Producer) Dial() error {
	if inputName, ok := p.localNestDerivedInput(); ok {
		return p.dialLocalNestDerived(inputName)
	}

	p.mu.Lock()

	if p.state == stateReconnect {
		p.mu.Unlock()
		return errReconnecting
	}
	if p.state != stateNone {
		p.mu.Unlock()
		return nil
	}

	if wait := time.Until(p.recoveringUntil); wait > 0 {
		log.Warn().
			Str("url", safeProducerURL(p.url)).
			Stringer("wait", wait.Round(time.Millisecond)).
			Msg("[streams] skip producer dial during local nest recovery")
		p.mu.Unlock()
		return errors.New(execNestResetError)
	}

	conn, err := GetProducer(p.url)
	if err != nil {
		if strings.Contains(err.Error(), execNestResetError) {
			wait := p.markExecNestBackoffLocked()
			log.Warn().
				Str("url", safeProducerURL(p.url)).
				Int("failures", p.execNestFailures).
				Stringer("wait", wait.Round(time.Millisecond)).
				Msg("[streams] local nest derived producer backoff")
		}
		p.mu.Unlock()
		return err
	}

	p.conn = conn
	p.state = stateMedias
	p.setExecNestRecoveryUntilLocked(time.Time{})
	p.clearExecNestBackoffLocked()
	p.mu.Unlock()

	return nil
}

func (p *Producer) dialLocalNestDerived(inputName string) error {
	deadline := time.Now().Add(execNestDerivedDescribeWait)

	for {
		p.mu.Lock()

		if p.state == stateReconnect {
			remaining := time.Until(deadline)
			if remaining <= 0 {
				p.mu.Unlock()
				return errReconnecting
			}
			change, _ := subscribeExecNestDerivedRecovery(inputName)
			p.mu.Unlock()
			waitExecNestDerivedRecoveryChange(inputName, change, remaining)
			continue
		}
		if p.state != stateNone {
			p.mu.Unlock()
			return nil
		}

		now := time.Now()
		wait := p.recoveringUntil.Sub(now)
		if wait > 0 {
			if status, ok := localNestSourceAvailableForDerived(inputName); ok && p.recentExecNestFailuresLocked(now) == 0 {
				p.setExecNestRecoveryUntilLocked(time.Time{})
				p.mu.Unlock()
				log.Info().
					Str("url", safeProducerURL(p.url)).
					Str("derived_input", inputName).
					Stringer("cleared_wait", wait.Round(time.Millisecond)).
					Int("raw_medias", status.Medias).
					Int("raw_receivers", status.Receivers).
					Int("raw_packets", status.Packets).
					Msg("[streams] clear producer dial recovery because raw nest media is present")
				continue
			}

			remaining := time.Until(deadline)
			if remaining <= 0 {
				p.mu.Unlock()
				p.logExecNestRecovery(inputName, "describe_timeout", func(suppressed int) {
					log.Warn().
						Str("url", safeProducerURL(p.url)).
						Str("derived_input", inputName).
						Stringer("wait", wait.Round(time.Millisecond)).
						Int("suppressed", suppressed).
						Msg("[streams] local nest RTSP recovery wait expired")
				})
				return errors.New(execNestResetError)
			}
			if wait > remaining {
				wait = remaining
			}
			change, parked := subscribeExecNestDerivedRecovery(inputName)
			p.mu.Unlock()

			p.logExecNestRecovery(inputName, "describe_park", func(suppressed int) {
				log.Warn().
					Str("url", safeProducerURL(p.url)).
					Str("derived_input", inputName).
					Stringer("wait", wait.Round(time.Millisecond)).
					Int("waiters", parked).
					Int("suppressed", suppressed).
					Msg("[streams] park local nest RTSP request during recovery")
			})
			waitExecNestDerivedRecoveryChange(inputName, change, wait)
			continue
		}

		if p.localNestDialing {
			remaining := time.Until(deadline)
			if remaining <= 0 {
				p.mu.Unlock()
				p.logExecNestRecovery(inputName, "owner_timeout", func(suppressed int) {
					log.Warn().
						Str("url", safeProducerURL(p.url)).
						Str("derived_input", inputName).
						Int("suppressed", suppressed).
						Msg("[streams] local nest RTSP recovery owner wait expired")
				})
				return errors.New(execNestResetError)
			}
			change, parked := subscribeExecNestDerivedRecovery(inputName)
			p.mu.Unlock()

			p.logExecNestRecovery(inputName, "owner_wait", func(suppressed int) {
				log.Warn().
					Str("url", safeProducerURL(p.url)).
					Str("derived_input", inputName).
					Stringer("wait", remaining.Round(time.Millisecond)).
					Int("waiters", parked).
					Int("suppressed", suppressed).
					Bool("recovery_owner", false).
					Msg("[streams] join local nest RTSP recovery owner")
			})
			waitExecNestDerivedRecoveryChange(inputName, change, remaining)
			continue
		}

		p.localNestDialing = true
		p.mu.Unlock()

		conn, err := GetProducer(p.url)

		p.mu.Lock()
		p.localNestDialing = false
		if err != nil {
			if strings.Contains(err.Error(), execNestResetError) {
				wait = p.markExecNestBackoffLocked()
				failures := p.execNestFailures
				p.mu.Unlock()
				notifyExecNestDerivedRecovery(inputName)
				log.Warn().
					Str("url", safeProducerURL(p.url)).
					Str("derived_input", inputName).
					Int("failures", failures).
					Stringer("wait", wait.Round(time.Millisecond)).
					Bool("recovery_owner", true).
					Msg("[streams] local nest derived producer backoff")
				return err
			}
			p.mu.Unlock()
			notifyExecNestDerivedRecovery(inputName)
			return err
		}

		p.conn = conn
		p.state = stateMedias
		p.resetLocalNestReadiness()
		hasVideoReceivers := p.hasVideoReceiversLocked()
		p.mu.Unlock()
		notifyExecNestDerivedRecovery(inputName)

		if hasVideoReceivers {
			if err = p.waitLocalNestDerivedWarmup(); err != nil {
				p.mu.Lock()
				p.stopLocked()
				p.mu.Unlock()
				return err
			}
			p.markLocalNestDerivedReady(inputName, "derived warmup")
		}

		return nil
	}
}

func (p *Producer) GetMedias() []*core.Media {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.conn == nil || p.state == stateReconnect {
		return nil
	}

	return p.conn.GetMedias()
}

func (p *Producer) GetTrack(media *core.Media, codec *core.Codec) (*core.Receiver, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.state == stateReconnect {
		return nil, errReconnecting
	}
	p.idleRecoverUntil = time.Time{}

	if p.state == stateNone {
		return nil, errors.New("get track from none state")
	}

	for _, track := range p.receivers {
		if track.Codec == codec {
			return track, nil
		}
	}

	track, err := p.conn.GetTrack(media, codec)
	if err != nil {
		return nil, err
	}

	if _, ok := p.localNestDerivedInput(); ok && codec != nil && codec.Name == core.CodecH264 {
		p.armLocalNestH264Readiness(codec, track)
	}

	p.receivers = append(p.receivers, track)

	if p.state == stateMedias {
		p.state = stateTracks
	}

	return track, nil
}

func (p *Producer) AddTrack(media *core.Media, codec *core.Codec, track *core.Receiver) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.state == stateReconnect {
		return errReconnecting
	}
	p.idleRecoverUntil = time.Time{}

	if p.state == stateNone {
		return errors.New("add track from none state")
	}

	if err := p.conn.(core.Consumer).AddTrack(media, codec, track); err != nil {
		return err
	}

	p.senders = append(p.senders, track)

	if p.state == stateMedias {
		p.state = stateTracks
	}

	return nil
}

func (p *Producer) MarshalJSON() ([]byte, error) {
	if conn := p.conn; conn != nil {
		return json.Marshal(conn)
	}
	info := map[string]string{"url": p.url}
	return json.Marshal(info)
}

func (p *Producer) hasSourceScheme(scheme string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()

	return strings.HasPrefix(p.url, scheme+":")
}

func (p *Producer) sourceSchemeStatus(scheme string) SourceSchemeStatus {
	p.mu.Lock()
	defer p.mu.Unlock()

	if !strings.HasPrefix(p.url, scheme+":") {
		return SourceSchemeStatus{}
	}

	status := SourceSchemeStatus{Handled: true}
	if p.conn == nil {
		return status
	}

	for _, media := range p.conn.GetMedias() {
		if media.Direction == core.DirectionRecvonly && media.Kind == core.KindVideo && len(media.Codecs) > 0 {
			status.Medias++
		}
	}

	receivers := p.receivers
	if stats, ok := p.conn.(sourceReceiverStats); ok {
		receivers = stats.SourceReceivers()
	}

	for _, receiver := range receivers {
		if receiver == nil || receiver.Codec == nil || core.GetKind(receiver.Codec.Name) != core.KindVideo {
			continue
		}
		status.Receivers++
		packets, bytes := receiver.Counters()
		status.Packets += packets
		status.Bytes += bytes
	}

	return status
}

func (p *Producer) waitLocalNestDerivedWarmup() error {
	inputName, ok := p.localNestDerivedInput()
	if !ok {
		return nil
	}

	call, owner, waiters, age := beginExecNestDerivedRecovery(inputName, time.Now())
	if !owner {
		p.logExecNestRecovery(inputName, "warmup_join", func(suppressed int) {
			log.Warn().
				Str("url", safeProducerURL(p.url)).
				Str("derived_input", inputName).
				Int("waiters", waiters).
				Stringer("existing_recovery_age", age.Round(time.Millisecond)).
				Int("suppressed", suppressed).
				Bool("recovery_owner", false).
				Msg("[streams] join local nest derived media recovery")
		})
		timer := time.NewTimer(execNestDerivedDescribeWait)
		select {
		case <-call.done:
			timer.Stop()
		case <-timer.C:
			p.logExecNestRecovery(inputName, "warmup_wait_timeout", func(suppressed int) {
				log.Warn().
					Str("url", safeProducerURL(p.url)).
					Str("derived_input", inputName).
					Int("waiters", waiters).
					Stringer("wait", execNestDerivedDescribeWait).
					Int("suppressed", suppressed).
					Bool("recovery_owner", false).
					Msg("[streams] local nest derived recovery waiter expired")
			})
			return errors.New(execNestResetError)
		}
		if call.err != nil {
			return call.err
		}
		if status := p.videoMediaStatus(); status.Ready() {
			return nil
		}
		if status, ok := localNestSourceAvailableForDerived(inputName); ok {
			log.Warn().
				Str("url", safeProducerURL(p.url)).
				Str("derived_input", inputName).
				Int("waiters", waiters).
				Int("raw_medias", status.Medias).
				Int("raw_receivers", status.Receivers).
				Int("raw_packets", status.Packets).
				Int("raw_bytes", status.Bytes).
				Bool("recovery_owner", false).
				Msg("[streams] local nest derived recovery waiter will use consumer handoff gate")
			return nil
		}
		p.logExecNestRecovery(inputName, "warmup_no_media", func(suppressed int) {
			log.Warn().
				Str("url", safeProducerURL(p.url)).
				Str("derived_input", inputName).
				Int("waiters", waiters).
				Int("suppressed", suppressed).
				Bool("recovery_owner", false).
				Msg("[streams] local nest derived recovery waiter has no media")
		})
		return errors.New(execNestResetError)
	}

	err := p.waitLocalNestDerivedWarmupOwner(inputName)
	finishExecNestDerivedRecovery(inputName, call, err)
	return err
}

func (p *Producer) waitLocalNestDerivedWarmupOwner(inputName string) error {
	now := time.Now()
	p.mu.Lock()
	if wait := p.recoveringUntil.Sub(now); wait > 0 {
		failures := p.recentExecNestFailuresLocked(now)
		if status, ok := localNestSourceAvailableForDerived(inputName); ok {
			p.setExecNestRecoveryUntilLocked(time.Time{})
			p.mu.Unlock()
			log.Warn().
				Str("url", safeProducerURL(p.url)).
				Str("derived_input", inputName).
				Stringer("wait", wait.Round(time.Millisecond)).
				Int("raw_medias", status.Medias).
				Int("raw_receivers", status.Receivers).
				Int("raw_packets", status.Packets).
				Int("failures", failures).
				Msg("[streams] clear local nest derived recovery hold because raw media is present")
		} else {
			p.mu.Unlock()
			log.Warn().
				Str("url", safeProducerURL(p.url)).
				Str("derived_input", inputName).
				Stringer("wait", wait.Round(time.Millisecond)).
				Msg("[streams] wait local nest derived recovery hold")
			return errors.New(execNestResetError)
		}
	} else {
		p.mu.Unlock()
	}
	p.mu.Lock()
	failures := p.recentExecNestFailuresLocked(now)
	p.mu.Unlock()

	startStatus := p.videoMediaStatus()
	startMedias, startPackets, startBytes := startStatus.Medias, startStatus.Packets, startStatus.Bytes
	rawStart := SourceSchemeStatusForStream(inputName, "nest")
	recentStarts := 0
	if startPackets == 0 {
		p.mu.Lock()
		recentStarts = p.markExecNestDerivedStartLocked(now)
		p.mu.Unlock()
	}

	severity := execNestDerivedWarmupSeverity(failures, recentStarts)
	timeout, stableFor, minPackets := execNestDerivedWarmupPolicy(severity)
	timeout = execNestDerivedRecoveryTimeout(inputName, now, timeout)
	settleFor := execNestDerivedSettleDelay(severity)
	endRecoveryHold := p.beginLocalNestDerivedRecoveryHold(timeout + settleFor + deferredStopPadding)
	defer endRecoveryHold()

	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	ticker := time.NewTicker(execNestDerivedWarmupCheck)
	defer ticker.Stop()

	var (
		readySince   time.Time
		readyPackets int
		medias       int
		packets      int
	)

	log.Warn().
		Str("url", safeProducerURL(p.url)).
		Int("failures", failures).
		Int("recent_starts", recentStarts).
		Int("severity", severity).
		Stringer("timeout", timeout).
		Stringer("stable", stableFor).
		Stringer("settle", settleFor).
		Int("min_packets", minPackets).
		Int("video_medias", startMedias).
		Int("packets", startPackets).
		Int("bytes", startBytes).
		Bool("h264_required", startStatus.H264Required).
		Bool("h264_ready", startStatus.H264Ready).
		Bool("recovery_owner", true).
		Msg("[streams] waiting for local nest derived media")

	for {
		status := p.videoMediaStatus()
		medias, packets = status.Medias, status.Packets
		if MediaCountersReset(startPackets, startBytes, status.Packets, status.Bytes) {
			log.Warn().
				Str("url", safeProducerURL(p.url)).
				Str("derived_input", inputName).
				Int("packets_start", startPackets).
				Int("packets_now", status.Packets).
				Int("bytes_start", startBytes).
				Int("bytes_now", status.Bytes).
				Msg("[streams] rebase local nest derived warmup after counter reset")
			startMedias = status.Medias
			startPackets = status.Packets
			startBytes = status.Bytes
			readySince = time.Time{}
			readyPackets = 0
			resetDurationTimer(deadline, execNestDerivedRecoveryTimeout(inputName, time.Now(), timeout))
		}
		if status.Ready() && packets >= startPackets+minPackets && status.Bytes > startBytes {
			if readySince.IsZero() {
				readySince = time.Now()
				readyPackets = packets
			} else if time.Since(readySince) >= stableFor && packets > readyPackets && status.Bytes > startBytes {
				log.Info().
					Str("url", safeProducerURL(p.url)).
					Int("failures", failures).
					Int("video_medias", medias).
					Int("packets_start", startPackets).
					Int("packets_now", packets).
					Int("packet_delta", packets-startPackets).
					Int("bytes_start", startBytes).
					Int("bytes_now", status.Bytes).
					Int("byte_delta", status.Bytes-startBytes).
					Bool("h264_required", status.H264Required).
					Bool("h264_ready", status.H264Ready).
					Stringer("stable_for", time.Since(readySince).Round(time.Millisecond)).
					Bool("recovery_owner", true).
					Msg("[streams] local nest derived media ready")
				if err := p.waitLocalNestDerivedSettle(inputName, settleFor, packets, status.Bytes); err != nil {
					return err
				}
				p.markLocalNestDerivedReady(inputName, "derived media ready")
				return nil
			} else if packets > readyPackets {
				readyPackets = packets
			}
		} else {
			readySince = time.Time{}
			readyPackets = 0
		}

		select {
		case <-deadline.C:
			rawStatus, rawOK := localNestSourceAvailableForDerived(inputName)
			rawActivity := rawOK && MediaCountersChanged(
				rawStart.Packets,
				rawStart.Bytes,
				rawStatus.Packets,
				rawStatus.Bytes,
			)
			p.mu.Lock()
			wait := p.markExecNestBackoffLocked()
			failures := p.execNestFailures
			p.mu.Unlock()

			resetRaw, escalated := reserveExecNestDerivedRawReset(inputName, failures, rawActivity, false, time.Now())
			handled, changed, inactive := false, false, false
			if resetRaw {
				handled, changed, inactive = ResetIfSourceSchemeDetailed(inputName, "nest", "derived media timeout")
			}

			ev := log.Warn().
				Str("url", safeProducerURL(p.url)).
				Str("derived_input", inputName).
				Int("video_medias", medias).
				Int("packets_start", startPackets).
				Int("packets_now", packets).
				Int("packet_delta", packets-startPackets).
				Int("bytes_start", startBytes).
				Int("bytes_now", status.Bytes).
				Int("byte_delta", status.Bytes-startBytes).
				Bool("h264_required", status.H264Required).
				Bool("h264_ready", status.H264Ready).
				Stringer("backoff", wait.Round(time.Millisecond)).
				Int("failures", failures).
				Bool("raw_available", rawOK).
				Bool("raw_activity", rawActivity).
				Bool("reset_raw", resetRaw).
				Bool("raw_activity_escalation", escalated).
				Bool("raw_handled", handled).
				Bool("raw_changed", changed).
				Bool("raw_inactive", inactive).
				Bool("recovery_owner", true)
			if rawOK {
				ev.
					Int("raw_medias", rawStatus.Medias).
					Int("raw_receivers", rawStatus.Receivers).
					Int("raw_packets", rawStatus.Packets).
					Int("raw_bytes", rawStatus.Bytes)
			}
			ev.Msg("[streams] local nest derived media timeout")
			return errors.New(execNestResetError)
		case <-ticker.C:
		}
	}
}

func (p *Producer) waitLocalNestDerivedSettle(inputName string, settleFor time.Duration, startPackets, startBytes int) error {
	if settleFor <= 0 {
		return nil
	}

	deadline := time.NewTimer(settleFor)
	defer deadline.Stop()
	ticker := time.NewTicker(execNestDerivedWarmupCheck)
	defer ticker.Stop()

	lastPackets := startPackets
	lastBytes := startBytes
	rawStart := SourceSchemeStatusForStream(inputName, "nest")
	var stalledSince time.Time
	log.Warn().
		Str("url", safeProducerURL(p.url)).
		Str("derived_input", inputName).
		Stringer("settle", settleFor).
		Int("packets_start", startPackets).
		Int("bytes_start", startBytes).
		Msg("[streams] settling local nest derived media")

	for {
		select {
		case <-deadline.C:
			status := p.videoMediaStatus()
			if status.Ready() && status.Packets > startPackets && status.Bytes > startBytes {
				log.Info().
					Str("url", safeProducerURL(p.url)).
					Str("derived_input", inputName).
					Int("video_medias", status.Medias).
					Int("packets_start", startPackets).
					Int("packets_now", status.Packets).
					Int("packet_delta", status.Packets-startPackets).
					Int("bytes_start", startBytes).
					Int("bytes_now", status.Bytes).
					Int("byte_delta", status.Bytes-startBytes).
					Bool("h264_required", status.H264Required).
					Bool("h264_ready", status.H264Ready).
					Stringer("settled_for", settleFor).
					Msg("[streams] local nest derived media settled")
				return nil
			}
			return p.failLocalNestDerivedSettle(inputName, startPackets, startBytes, rawStart, status, "settle expired without media growth")
		case <-ticker.C:
			status := p.videoMediaStatus()
			if MediaCountersReset(lastPackets, lastBytes, status.Packets, status.Bytes) {
				log.Warn().
					Str("url", safeProducerURL(p.url)).
					Str("derived_input", inputName).
					Int("packets_start", startPackets).
					Int("packets_previous", lastPackets).
					Int("packets_now", status.Packets).
					Int("bytes_start", startBytes).
					Int("bytes_previous", lastBytes).
					Int("bytes_now", status.Bytes).
					Bool("h264_required", status.H264Required).
					Bool("h264_ready", status.H264Ready).
					Stringer("settle", settleFor).
					Msg("[streams] rebase local nest derived media settle after counter reset")
				startPackets = status.Packets
				startBytes = status.Bytes
				lastPackets = status.Packets
				lastBytes = status.Bytes
				if !deadline.Stop() {
					select {
					case <-deadline.C:
					default:
					}
				}
				deadline.Reset(settleFor)
				stalledSince = time.Time{}
				continue
			}
			if status.Ready() && MediaCountersAdvanced(lastPackets, lastBytes, status.Packets, status.Bytes) {
				lastPackets = status.Packets
				lastBytes = status.Bytes
				stalledSince = time.Time{}
				continue
			}
			if stalledSince.IsZero() {
				stalledSince = time.Now()
				continue
			}
			if execNestDerivedSettleStalled(stalledSince, time.Now()) {
				return p.failLocalNestDerivedSettle(inputName, startPackets, startBytes, rawStart, status, "media stalled during settle")
			}
		}
	}
}

func (p *Producer) failLocalNestDerivedSettle(inputName string, startPackets, startBytes int, rawStart SourceSchemeStatus, status videoMediaStatus, reason string) error {
	rawStatus, rawOK := localNestSourceAvailableForDerived(inputName)
	rawActivity := rawOK && MediaCountersChanged(
		rawStart.Packets,
		rawStart.Bytes,
		rawStatus.Packets,
		rawStatus.Bytes,
	)

	p.mu.Lock()
	wait := p.markExecNestBackoffLocked()
	failures := p.execNestFailures
	p.mu.Unlock()

	resetRaw, escalated := reserveExecNestDerivedRawReset(inputName, failures, rawActivity, true, time.Now())
	handled, changed, inactive := false, false, false
	if resetRaw {
		handled, changed, inactive = ResetIfSourceSchemeDetailed(inputName, "nest", "derived media settle failed")
	}

	ev := log.Warn().
		Str("url", safeProducerURL(p.url)).
		Str("derived_input", inputName).
		Str("reason", reason).
		Int("packets_start", startPackets).
		Int("packets_now", status.Packets).
		Int("packet_delta", status.Packets-startPackets).
		Int("bytes_start", startBytes).
		Int("bytes_now", status.Bytes).
		Int("byte_delta", status.Bytes-startBytes).
		Bool("h264_required", status.H264Required).
		Bool("h264_ready", status.H264Ready).
		Stringer("backoff", wait.Round(time.Millisecond)).
		Int("failures", failures).
		Int("reset_after", execNestDerivedSettleResetAfter).
		Bool("raw_available", rawOK).
		Bool("raw_activity", rawActivity).
		Bool("reset_raw", resetRaw).
		Bool("raw_activity_escalation", escalated).
		Bool("raw_handled", handled).
		Bool("raw_changed", changed).
		Bool("raw_inactive", inactive)
	if rawOK {
		ev.
			Int("raw_medias", rawStatus.Medias).
			Int("raw_receivers", rawStatus.Receivers).
			Int("raw_packets", rawStatus.Packets).
			Int("raw_bytes", rawStatus.Bytes)
	}
	ev.Msg("[streams] local nest derived media settle failed")
	return errors.New(execNestResetError)
}

func resetDurationTimer(timer *time.Timer, duration time.Duration) {
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	timer.Reset(duration)
}

func beginExecNestDerivedRecovery(inputName string, now time.Time) (*execNestDerivedRecoveryCall, bool, int, time.Duration) {
	execNestDerivedRecovery.Lock()
	defer execNestDerivedRecovery.Unlock()

	state := execNestDerivedRecoveryStateLocked(inputName)
	if call := state.call; call != nil {
		call.waiters++
		return call, false, call.waiters, now.Sub(call.started)
	}

	call := &execNestDerivedRecoveryCall{
		done:    make(chan struct{}),
		started: now,
	}
	state.call = call
	notifyExecNestDerivedRecoveryLocked(state)
	return call, true, 0, 0
}

func finishExecNestDerivedRecovery(inputName string, call *execNestDerivedRecoveryCall, err error) {
	execNestDerivedRecovery.Lock()
	defer execNestDerivedRecovery.Unlock()

	state := execNestDerivedRecoveryStateLocked(inputName)
	if state.call == call {
		state.call = nil
	}
	call.err = err
	close(call.done)
	notifyExecNestDerivedRecoveryLocked(state)
}

func execNestDerivedRecoveryStateLocked(inputName string) *execNestDerivedRecoveryState {
	if execNestDerivedRecovery.states == nil {
		execNestDerivedRecovery.states = map[string]*execNestDerivedRecoveryState{}
	}
	state := execNestDerivedRecovery.states[inputName]
	if state == nil {
		state = &execNestDerivedRecoveryState{
			changed:    make(chan struct{}),
			lastLogs:   map[string]time.Time{},
			suppressed: map[string]int{},
		}
		execNestDerivedRecovery.states[inputName] = state
	}
	return state
}

func subscribeExecNestDerivedRecovery(inputName string) (<-chan struct{}, int) {
	execNestDerivedRecovery.Lock()
	defer execNestDerivedRecovery.Unlock()

	state := execNestDerivedRecoveryStateLocked(inputName)
	state.parked++
	return state.changed, state.parked
}

func waitExecNestDerivedRecoveryChange(inputName string, changed <-chan struct{}, wait time.Duration) bool {
	timer := time.NewTimer(wait)
	defer timer.Stop()

	var signaled bool
	select {
	case <-changed:
		signaled = true
	case <-timer.C:
	}

	execNestDerivedRecovery.Lock()
	state := execNestDerivedRecoveryStateLocked(inputName)
	if state.parked > 0 {
		state.parked--
	}
	execNestDerivedRecovery.Unlock()
	return signaled
}

func notifyExecNestDerivedRecovery(inputName string) {
	execNestDerivedRecovery.Lock()
	state := execNestDerivedRecoveryStateLocked(inputName)
	notifyExecNestDerivedRecoveryLocked(state)
	execNestDerivedRecovery.Unlock()
}

func notifyExecNestDerivedRecoveryLocked(state *execNestDerivedRecoveryState) {
	close(state.changed)
	state.changed = make(chan struct{})
}

func allowExecNestRecoveryLog(inputName, event string, now time.Time) (bool, int) {
	execNestDerivedRecovery.Lock()
	defer execNestDerivedRecovery.Unlock()

	state := execNestDerivedRecoveryStateLocked(inputName)
	if last := state.lastLogs[event]; !last.IsZero() && now.Sub(last) < execNestRecoveryLogInterval {
		state.suppressed[event]++
		return false, 0
	}
	suppressed := state.suppressed[event]
	state.suppressed[event] = 0
	state.lastLogs[event] = now
	return true, suppressed
}

func (p *Producer) logExecNestRecovery(inputName, event string, write func(int)) {
	if allowed, suppressed := allowExecNestRecoveryLog(inputName, event, time.Now()); allowed {
		write(suppressed)
	}
}

func (s videoMediaStatus) Ready() bool {
	return s.Medias > 0 && s.Packets > 0 && s.Bytes > 0 && (!s.H264Required || s.H264Ready)
}

func (p *Producer) videoPacketStatus() (medias, packets int) {
	status := p.videoMediaStatus()
	return status.Medias, status.Packets
}

func (p *Producer) videoMediaStatus() videoMediaStatus {
	p.mu.Lock()
	defer p.mu.Unlock()

	status := videoMediaStatus{H264Ready: true}
	if p.conn != nil {
		for _, media := range p.conn.GetMedias() {
			if media.Direction == core.DirectionRecvonly && media.Kind == core.KindVideo && len(media.Codecs) > 0 {
				status.Medias++
			}
		}
	}

	for _, receiver := range p.receivers {
		if receiver == nil || receiver.Codec == nil || core.GetKind(receiver.Codec.Name) != core.KindVideo {
			continue
		}
		packets, bytes := receiver.Counters()
		status.Packets += packets
		status.Bytes += bytes
		if receiver.Codec.Name == core.CodecH264 {
			status.H264Required = true
		}
	}

	if status.H264Required {
		status.H264Ready = p.localNestH264SPS.Load() && p.localNestH264PPS.Load() && p.localNestH264Keyframe.Load()
	}

	return status
}

func (p *Producer) resetLocalNestReadiness() {
	p.localNestH264SPS.Store(false)
	p.localNestH264PPS.Store(false)
	p.localNestH264Keyframe.Store(false)
	p.localNestVideoPacketNsec.Store(0)
	if inputName, ok := p.localNestDerivedInput(); ok {
		notifyExecNestDerivedRecovery(inputName)
	}
}

func (p *Producer) resetLocalNestReadinessForConsumerHandoff(codec *core.Codec) {
	p.resetLocalNestReadiness()
	p.seedLocalNestH264ParameterSets(codec)
	log.Warn().
		Str("url", safeProducerURL(p.url)).
		Bool("h264_sps", p.localNestH264SPS.Load()).
		Bool("h264_pps", p.localNestH264PPS.Load()).
		Msg("[streams] reset local nest h264 readiness for consumer handoff")
}

func (p *Producer) localNestH264HandoffReceiver(track *core.Receiver, codec *core.Codec) (*core.Receiver, <-chan struct{}) {
	ready := make(chan struct{})
	if track == nil || track.Codec == nil {
		close(ready)
		return track, ready
	}

	handoff := core.NewReceiver(track.Media, track.Codec)
	if inputName, ok := p.localNestDerivedInput(); ok {
		// FFmpeg breaks the media graph. Forward feedback to this camera's
		// current raw receiver, including after a Nest session replacement.
		handoff.OnKeyframe(func() { requestSourceVideoKeyframe(inputName, "nest") })
	}
	next := handoff.Input
	sps, pps := localNestH264ParameterSets(codec)
	var keyframe, open bool
	var readyOnce sync.Once
	var dropped int
	var buffered []*core.Packet

	handoff.Input = func(packet *core.Packet) {
		if packet == nil {
			return
		}
		if open {
			next(packet)
			return
		}

		hasParameterSet := false
		observeH264Payload(packet.Payload, func(naluType byte) {
			switch naluType {
			case h264.NALUTypeSPS:
				sps = true
				hasParameterSet = true
			case h264.NALUTypePPS:
				pps = true
				hasParameterSet = true
			case h264.NALUTypeIFrame:
				keyframe = true
			}
		})
		if hasParameterSet {
			buffered = append(buffered, clonePacket(packet))
			if len(buffered) > 8 {
				buffered = buffered[len(buffered)-8:]
			}
		}

		if sps && pps && keyframe {
			open = true
			readyOnce.Do(func() {
				close(ready)
			})
			log.Info().
				Str("url", safeProducerURL(p.url)).
				Int("dropped", dropped).
				Int("buffered", len(buffered)).
				Bool("h264_sps", sps).
				Bool("h264_pps", pps).
				Bool("h264_keyframe", keyframe).
				Msg("[streams] local nest h264 handoff ready")
			for _, bufferedPacket := range buffered {
				next(bufferedPacket)
			}
			if !hasParameterSet {
				next(packet)
			}
			buffered = nil
			return
		}

		dropped++
		if dropped == 1 || dropped%100 == 0 {
			log.Warn().
				Str("url", safeProducerURL(p.url)).
				Int("dropped", dropped).
				Int("buffered", len(buffered)).
				Bool("h264_sps", sps).
				Bool("h264_pps", pps).
				Bool("h264_keyframe", keyframe).
				Msg("[streams] drop local nest h264 packet before handoff ready")
		}
	}
	handoff.Node.WithParent(&track.Node)

	log.Warn().
		Str("url", safeProducerURL(p.url)).
		Bool("h264_sps", sps).
		Bool("h264_pps", pps).
		Msg("[streams] gate local nest h264 consumer handoff")
	return handoff, ready
}

func (p *Producer) waitLocalNestH264HandoffReady(inputName string, ready <-chan struct{}) error {
	if ready == nil {
		return nil
	}

	timer := time.NewTimer(execNestDerivedHandoffTimeout)
	defer timer.Stop()

	select {
	case <-ready:
		return nil
	case <-timer.C:
		// This gate observes one join, not the health of the shared source.
		// Leave camera-wide backoff and resets to the producer recovery path.
		p.logExecNestRecovery(inputName, "handoff_timeout", func(suppressed int) {
			log.Warn().
				Str("derived_input", inputName).
				Stringer("timeout", execNestDerivedHandoffTimeout).
				Int("suppressed", suppressed).
				Msg("[streams] local nest h264 handoff timeout; rejecting viewer")
		})
		return errors.New("streams: timed out waiting for viewer H264 keyframe")
	}
}

func (p *Producer) armLocalNestH264Readiness(codec *core.Codec, track *core.Receiver) {
	if track == nil || track.Input == nil {
		return
	}

	p.seedLocalNestH264ParameterSets(codec)

	next := track.Input
	track.Input = func(packet *core.Packet) {
		p.observeLocalNestH264RTP(packet)
		next(packet)
	}
}

func (p *Producer) seedLocalNestH264ParameterSets(codec *core.Codec) {
	if sps, pps := localNestH264ParameterSets(codec); sps && pps {
		p.localNestH264SPS.Store(true)
		p.localNestH264PPS.Store(true)
	}
}

func localNestH264ParameterSets(codec *core.Codec) (bool, bool) {
	if codec == nil {
		return false, false
	}
	sps, pps := h264.GetParameterSet(codec.FmtpLine)
	return len(sps) > 0, len(pps) > 0
}

func (p *Producer) observeLocalNestH264RTP(packet *core.Packet) {
	if packet == nil {
		return
	}
	p.localNestVideoPacketNsec.Store(time.Now().UnixNano())
	p.observeLocalNestH264Payload(packet.Payload)
}

func (p *Producer) observeLocalNestH264Payload(payload []byte) {
	observeH264Payload(payload, p.observeLocalNestH264NALUType)
}

func observeH264Payload(payload []byte, observe func(byte)) {
	if len(payload) == 0 {
		return
	}

	switch payload[0] & 0x1F {
	case h264.NALUTypeIFrame, h264.NALUTypeSPS, h264.NALUTypePPS:
		observe(payload[0] & 0x1F)
	case 24: // STAP-A
		for offset := 1; offset+2 <= len(payload); {
			size := int(binary.BigEndian.Uint16(payload[offset:]))
			offset += 2
			if size <= 0 || offset+size > len(payload) {
				return
			}
			observe(payload[offset] & 0x1F)
			offset += size
		}
	case 28: // FU-A
		if len(payload) < 2 || payload[1]&0x80 == 0 {
			return
		}
		observe(payload[1] & 0x1F)
	}
}

func clonePacket(packet *core.Packet) *core.Packet {
	if packet == nil {
		return nil
	}
	clone := *packet
	if packet.Payload != nil {
		clone.Payload = append([]byte(nil), packet.Payload...)
	}
	return &clone
}

func (p *Producer) observeLocalNestH264NALUType(naluType byte) {
	wasReady := p.localNestH264SPS.Load() && p.localNestH264PPS.Load() && p.localNestH264Keyframe.Load()
	switch naluType {
	case h264.NALUTypeIFrame:
		p.localNestH264Keyframe.Store(true)
	case h264.NALUTypeSPS:
		p.localNestH264SPS.Store(true)
	case h264.NALUTypePPS:
		p.localNestH264PPS.Store(true)
	}
	if !wasReady && p.localNestH264SPS.Load() && p.localNestH264PPS.Load() && p.localNestH264Keyframe.Load() {
		if inputName, ok := p.localNestDerivedInput(); ok {
			notifyExecNestDerivedRecovery(inputName)
		}
	}
}

func execNestDerivedWarmupPolicy(failures int) (timeout time.Duration, stable time.Duration, minPackets int) {
	timeout = execNestDerivedWarmupTimeout
	stable = execNestDerivedWarmupStable
	minPackets = execNestDerivedWarmupMinPackets

	switch {
	case failures >= 6:
		timeout = execNestDerivedHardTimeout
		stable = execNestDerivedHardStable
		minPackets = execNestDerivedHardMinPackets
	case failures >= 2:
		timeout = execNestDerivedFlapTimeout
		stable = execNestDerivedFlapStable
		minPackets = execNestDerivedFlapMinPackets
	}

	return
}

func execNestDerivedWarmupSeverity(failures, recentStarts int) int {
	severity := failures
	switch {
	case recentStarts >= execNestDerivedStartHardAfter:
		if severity < 6 {
			severity = 6
		}
	case recentStarts >= execNestDerivedStartFlapAfter:
		if severity < 2 {
			severity = 2
		}
	}
	return severity
}

func execNestDerivedSettleDelay(severity int) time.Duration {
	switch {
	case severity >= 6:
		return execNestDerivedHardSettle
	case severity >= 2:
		return execNestDerivedFlapSettle
	default:
		return 0
	}
}

func execNestDerivedSettleStalled(stalledSince, now time.Time) bool {
	return !stalledSince.IsZero() && now.Sub(stalledSince) >= execNestDerivedSettleStallGrace
}

func execNestShouldResetRawAfterDerivedFailure(failures int, rawActivity bool) bool {
	return failures >= execNestDerivedRawResetAfter && !rawActivity
}

func execNestShouldResetRawAfterDerivedSettleFailure(failures int, rawActivity bool) bool {
	return failures >= execNestDerivedSettleResetAfter && !rawActivity
}

// Raw packets are not proof of usable derived video. Escalate only repeated
// failed media gates, sharing the reservation across consumers of this source.
func reserveExecNestDerivedRawReset(inputName string, failures int, rawActivity, settle bool, now time.Time) (reset, escalated bool) {
	execNestDerivedRecovery.Lock()
	defer execNestDerivedRecovery.Unlock()
	state := execNestDerivedRecoveryStateLocked(inputName)
	noteExecNestDerivedFailureLocked(state, now, now)

	reset = execNestShouldResetRawAfterDerivedFailure(failures, rawActivity)
	if settle {
		reset = execNestShouldResetRawAfterDerivedSettleFailure(failures, rawActivity)
	}
	escalated = rawActivity && state.failedAttempts >= 2 &&
		now.Sub(state.failedSince) >= execNestDerivedEscalateAfter
	if !reset && !escalated {
		return false, false
	}
	// An inactive source keeps its existing reset policy and producer-level
	// duplicate guard. The new cooldown only limits active-raw escalation.
	if escalated && !state.lastRawReset.IsZero() && now.Sub(state.lastRawReset) < execNestDerivedResetInterval {
		return false, false
	}
	state.lastRawReset = now
	state.failedSince = now
	state.failedAttempts = 0
	return true, escalated
}

func noteExecNestDerivedFailureLocked(state *execNestDerivedRecoveryState, now, since time.Time) {
	if state.lastFailure.IsZero() || now.Sub(state.lastFailure) > execNestBackoffWindow {
		state.failedSince = since
		state.failedAttempts = 0
	}
	state.lastFailure = now
	state.failedAttempts++
}

func noteExecNestDerivedStall(inputName string, now time.Time, stagnantFor time.Duration) {
	execNestDerivedRecovery.Lock()
	defer execNestDerivedRecovery.Unlock()
	noteExecNestDerivedFailureLocked(execNestDerivedRecoveryStateLocked(inputName), now, now.Add(-stagnantFor))
}

// Do not wait for another full warmup after sustained failed recovery. This
// shortens only an existing media probe; it never extends a retry or API hold.
func execNestDerivedRecoveryTimeout(inputName string, now time.Time, timeout time.Duration) time.Duration {
	execNestDerivedRecovery.Lock()
	defer execNestDerivedRecovery.Unlock()
	state := execNestDerivedRecoveryStateLocked(inputName)
	if state.lastFailure.IsZero() || now.Sub(state.lastFailure) > execNestBackoffWindow || state.failedAttempts == 0 {
		return timeout
	}
	deadline := state.failedSince.Add(execNestDerivedEscalateAfter)
	if nextReset := state.lastRawReset.Add(execNestDerivedResetInterval); nextReset.After(deadline) {
		deadline = nextReset
	}
	remaining := deadline.Sub(now)
	if remaining < execNestDerivedWarmupCheck {
		remaining = execNestDerivedWarmupCheck
	}
	if remaining < timeout {
		return remaining
	}
	return timeout
}

func clearExecNestDerivedFailures(inputName string) {
	execNestDerivedRecovery.Lock()
	defer execNestDerivedRecovery.Unlock()
	state := execNestDerivedRecoveryStateLocked(inputName)
	state.failedSince = time.Time{}
	state.lastFailure = time.Time{}
	state.failedAttempts = 0
	// Retain the reset reservation so a brief recovery cannot cause reset churn.
}

func sourceSchemeHasMedia(status SourceSchemeStatus) bool {
	return status.Handled && status.Medias > 0 && status.Receivers > 0 && status.Packets > 0 && status.Bytes > 0
}

func localNestSourceAvailableForDerived(name string) (SourceSchemeStatus, bool) {
	status := SourceSchemeStatusForStream(name, "nest")
	return status, sourceSchemeHasMedia(status)
}

func (p *Producer) localNestDerivedInput() (string, bool) {
	if strings.HasPrefix(p.url, "ffmpeg:") {
		return p.localNestFFmpegInput()
	}

	if !strings.HasPrefix(p.url, "exec:") {
		return "", false
	}

	args := shell.QuoteSplit(strings.TrimPrefix(p.url, "exec:"))
	for i := 0; i < len(args)-1; i++ {
		if args[i] != "-i" {
			continue
		}
		name, ok := localNestRTSPInputName(args[i+1])
		if !ok {
			continue
		}
		if status := SourceSchemeStatusForStream(name, "nest"); status.Handled {
			return name, true
		}
	}

	return "", false
}

func (p *Producer) localNestFFmpegInput() (string, bool) {
	source := strings.TrimPrefix(p.url, "ffmpeg:")
	source, _, _ = strings.Cut(source, "#")

	if name, ok := localNestRTSPInputName(source); ok {
		if status := SourceSchemeStatusForStream(name, "nest"); status.Handled {
			return name, true
		}
		return "", false
	}

	if strings.Contains(source, "://") {
		return "", false
	}

	name := strings.TrimSpace(source)
	if name == "" {
		return "", false
	}

	if status := SourceSchemeStatusForStream(name, "nest"); status.Handled {
		return name, true
	}

	return "", false
}

func localNestRTSPInputName(rawURL string) (string, bool) {
	u, err := url.Parse(rawURL)
	if err != nil || u.Scheme != "rtsp" || u.Path == "" {
		return "", false
	}

	host := u.Hostname()
	if host != "127.0.0.1" && host != "localhost" && host != "::1" {
		return "", false
	}

	name := strings.TrimPrefix(u.Path, "/")
	if name == "" {
		return "", false
	}

	return name, true
}

func (p *Producer) reset(reason string) (bool, bool, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()

	now := time.Now()
	if since := now.Sub(p.lastReset); since < producerResetMinInterval {
		log.Warn().
			Str("url", safeProducerURL(p.url)).
			Str("reason", reason).
			Stringer("wait", (producerResetMinInterval - since).Round(time.Millisecond)).
			Msg("[streams] skip duplicate producer reset")
		return true, false, false
	}
	p.lastReset = now

	if p.conn == nil {
		log.Warn().Str("url", safeProducerURL(p.url)).Str("reason", reason).Msg("[streams] mark inactive producer reset")
		return true, true, true
	}

	switch p.state {
	case stateMedias, stateTracks, stateStart:
	default:
		return false, false, false
	}

	p.workerID++
	workerID := p.workerID
	conn := p.conn
	log.Warn().Str("url", safeProducerURL(p.url)).Str("reason", reason).Msg("[streams] reset producer")

	go func() {
		_ = conn.Stop()
		p.reconnect(workerID, 0)
	}()
	return true, true, false
}

func ResetIfSourceScheme(name, scheme, reason string) bool {
	handled, _, _ := ResetIfSourceSchemeDetailed(name, scheme, reason)
	return handled
}

func ResetIfSourceSchemeDetailed(name, scheme, reason string) (bool, bool, bool) {
	stream := Get(name)
	if stream == nil {
		return false, false, false
	}

	stream.mu.Lock()
	producers := append([]*Producer(nil), stream.producers...)
	stream.mu.Unlock()

	var handled bool
	var changed bool
	var inactive bool
	for _, producer := range producers {
		if producer.hasSourceScheme(scheme) {
			producerHandled, producerChanged, producerInactive := producer.reset(reason)
			handled = handled || producerHandled
			changed = changed || producerChanged
			inactive = inactive || producerInactive
		}
	}

	return handled, changed, inactive
}

func HoldSourceScheme(name, scheme, reason string, duration time.Duration) bool {
	stream := Get(name)
	if stream == nil || duration <= 0 {
		return false
	}

	stream.mu.Lock()
	producers := append([]*Producer(nil), stream.producers...)
	stream.mu.Unlock()

	var held bool
	for _, producer := range producers {
		if producer.hasSourceScheme(scheme) && producer.hold(reason, duration) {
			held = true
		}
	}

	return held
}

func (p *Producer) hold(reason string, duration time.Duration) bool {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.conn == nil || p.state == stateNone {
		return false
	}

	until := time.Now().Add(duration)
	if p.recoveringUntil.Before(until) {
		p.setExecNestRecoveryUntilLocked(until)
	}

	log.Warn().
		Str("url", safeProducerURL(p.url)).
		Str("reason", reason).
		Stringer("hold", duration.Round(time.Millisecond)).
		Msg("[streams] hold producer during local nest handoff")
	return true
}

func requestSourceVideoKeyframe(name, scheme string) {
	stream := Get(name)
	if stream == nil {
		return
	}
	stream.mu.Lock()
	producers := append([]*Producer(nil), stream.producers...)
	stream.mu.Unlock()
	for _, producer := range producers {
		producer.mu.Lock()
		var receivers []*core.Receiver
		if strings.HasPrefix(producer.url, scheme+":") && producer.conn != nil {
			receivers = producer.receivers
			if stats, ok := producer.conn.(sourceReceiverStats); ok {
				receivers = stats.SourceReceivers()
			}
			receivers = append([]*core.Receiver(nil), receivers...)
		}
		producer.mu.Unlock()
		for _, receiver := range receivers {
			if receiver != nil && receiver.Codec != nil && receiver.Codec.IsVideo() {
				receiver.RequestKeyframe()
			}
		}
	}
}

func SourceSchemeStatusForStream(name, scheme string) SourceSchemeStatus {
	stream := Get(name)
	if stream == nil {
		return SourceSchemeStatus{}
	}

	stream.mu.Lock()
	producers := append([]*Producer(nil), stream.producers...)
	stream.mu.Unlock()

	var status SourceSchemeStatus
	for _, producer := range producers {
		producerStatus := producer.sourceSchemeStatus(scheme)
		if !producerStatus.Handled {
			continue
		}
		status.Handled = true
		status.Medias += producerStatus.Medias
		status.Receivers += producerStatus.Receivers
		status.Packets += producerStatus.Packets
		status.Bytes += producerStatus.Bytes
	}

	return status
}

// internals

func (p *Producer) start() {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.state != stateTracks {
		return
	}

	log.Debug().Msgf("[streams] start producer url=%s", safeProducerURL(p.url))

	p.state = stateStart
	p.workerID++
	workerID := p.workerID
	inputName, localNestDerived := p.localNestDerivedInput()

	go p.worker(p.conn, workerID)
	if localNestDerived {
		go p.watchLocalNestDerivedStale(workerID, inputName)
	}
}

func (p *Producer) worker(conn core.Producer, workerID int) {
	started := time.Now()
	err := conn.Start()
	p.mu.Lock()
	if p.workerID != workerID {
		p.mu.Unlock()
		return
	}
	p.state = stateReconnect
	p.mu.Unlock()
	if err != nil {
		log.Warn().Err(err).Str("url", safeProducerURL(p.url)).Caller().Send()
	}
	// A source that fails immediately must not spin even when dialing succeeds.
	if delay := time.Second - time.Since(started); delay > 0 {
		time.Sleep(delay)
	}
	p.reconnect(workerID, 0)
}

func (p *Producer) watchLocalNestDerivedStale(workerID int, inputName string) {
	ticker := time.NewTicker(execNestDerivedStaleCheck)
	defer ticker.Stop()

	var (
		lastPackets   int
		lastBytes     int
		stagnantSince time.Time
		progressSince time.Time
	)

	for range ticker.C {
		p.mu.Lock()
		active := p.workerID == workerID && p.state == stateStart
		hasReaders := p.hasReadersLocked()
		p.mu.Unlock()
		if !active {
			return
		}
		if !hasReaders {
			stagnantSince = time.Time{}
			progressSince = time.Time{}
			continue
		}

		status := p.videoMediaStatus()
		if !status.Ready() {
			progressSince = time.Time{}
			if stagnantSince.IsZero() {
				stagnantSince = time.Now()
				continue
			}
			if time.Since(stagnantSince) < execNestDerivedStaleAfter {
				continue
			}
			p.stopLocalNestDerivedStale(workerID, inputName, status, time.Since(stagnantSince))
			return
		}

		if status.Packets > lastPackets || status.Bytes > lastBytes {
			lastPackets = status.Packets
			lastBytes = status.Bytes
			stagnantSince = time.Time{}
			if progressSince.IsZero() {
				progressSince = time.Now()
			} else if time.Since(progressSince) >= execNestDerivedWarmupStable {
				p.clearVerifiedReconnectBackoff(workerID, inputName)
			}
			continue
		}

		if lastPackets == 0 && lastBytes == 0 {
			lastPackets = status.Packets
			lastBytes = status.Bytes
			continue
		}

		if stagnantSince.IsZero() {
			progressSince = time.Time{}
			stagnantSince = time.Now()
			continue
		}
		if time.Since(stagnantSince) < execNestDerivedStaleAfter {
			continue
		}

		p.stopLocalNestDerivedStale(workerID, inputName, status, time.Since(stagnantSince))
		return
	}
}

func (p *Producer) clearVerifiedReconnectBackoff(workerID int, inputName string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.workerID != workerID || p.state != stateStart || p.execNestFailures == 0 {
		return
	}
	clearExecNestDerivedFailures(inputName)
	p.clearExecNestBackoffLocked()
	p.setExecNestRecoveryUntilLocked(time.Time{})
	log.Info().Str("derived_input", inputName).Msg("[streams] clear reconnect history after sustained ready media")
}

func (p *Producer) stopLocalNestDerivedStale(workerID int, inputName string, status videoMediaStatus, stagnantFor time.Duration) {
	p.mu.Lock()
	if p.workerID != workerID || p.state != stateStart {
		p.mu.Unlock()
		return
	}
	wait := p.markExecNestBackoffLocked()
	failures := p.execNestFailures
	noteExecNestDerivedStall(inputName, time.Now(), stagnantFor)
	p.stopLocked()
	p.setExecNestRecoveryUntilLocked(time.Now().Add(wait))
	p.mu.Unlock()

	log.Warn().
		Str("url", safeProducerURL(p.url)).
		Str("derived_input", inputName).
		Int("video_medias", status.Medias).
		Int("packets", status.Packets).
		Int("bytes", status.Bytes).
		Bool("h264_required", status.H264Required).
		Bool("h264_ready", status.H264Ready).
		Int("failures", failures).
		Stringer("stagnant_for", stagnantFor.Round(time.Millisecond)).
		Stringer("backoff", wait.Round(time.Millisecond)).
		Msg("[streams] local nest derived media stalled")
}

func (p *Producer) reconnect(workerID, retry int) {
	p.mu.Lock()

	if p.workerID != workerID || (p.reconnectDialing && p.reconnectOwner == workerID) {
		p.mu.Unlock()
		log.Trace().Msgf("[streams] stop reconnect url=%s", safeProducerURL(p.url))
		return
	}

	p.state = stateReconnect
	p.reconnectDialing = true
	p.reconnectOwner = workerID
	source := p.url
	p.mu.Unlock()
	log.Debug().Msgf("[streams] retry=%d to url=%s", retry, safeProducerURL(source))
	conn, err := GetProducer(source)
	p.mu.Lock()
	if p.reconnectOwner == workerID {
		p.reconnectDialing = false
	}
	if p.workerID != workerID {
		p.mu.Unlock()
		if conn != nil {
			_ = conn.Stop()
		}
		return
	}
	defer p.mu.Unlock()
	if err != nil {
		log.Debug().Msgf("[streams] producer=%s", err)

		timeout := p.reconnectBackoff(retry, err)

		time.AfterFunc(timeout, func() {
			p.reconnect(workerID, retry+1)
		})
		return
	}

	_, localNestDerived := p.localNestDerivedInput()
	if localNestDerived {
		p.resetLocalNestReadiness()
	}
	p.setExecNestRecoveryUntilLocked(time.Time{})

	for _, media := range conn.GetMedias() {
		switch media.Direction {
		case core.DirectionRecvonly:
			for i, receiver := range p.receivers {
				codec := media.MatchCodec(receiver.Codec)
				if codec == nil {
					continue
				}

				track, err := conn.GetTrack(media, codec)
				if err != nil {
					continue
				}

				if localNestDerived && codec.Name == core.CodecH264 {
					p.armLocalNestH264Readiness(codec, track)
				}
				receiver.Replace(track)
				p.receivers[i] = track
				break
			}

		case core.DirectionSendonly:
			for _, sender := range p.senders {
				codec := media.MatchCodec(sender.Codec)
				if codec == nil {
					continue
				}

				_ = conn.(core.Consumer).AddTrack(media, codec, sender)
			}
		}
	}

	// stop previous connection after moving tracks (fix ghost exec/ffmpeg)
	if p.conn != nil {
		_ = p.conn.Stop()
	}
	// swap connections
	p.conn = conn
	p.state = stateStart
	p.workerID++
	nextWorkerID := p.workerID
	if inputName, ok := p.localNestDerivedInput(); ok {
		notifyExecNestDerivedRecovery(inputName)
		go p.watchLocalNestDerivedStale(nextWorkerID, inputName)
	}
	failures := p.recentExecNestFailuresLocked(time.Now())
	if !localNestDerived {
		p.clearExecNestBackoffLocked()
	} else {
		log.Warn().
			Str("url", safeProducerURL(p.url)).
			Int("failures", failures).
			Msg("[streams] retain local nest backoff until verified derived media")
	}

	go p.worker(conn, nextWorkerID)
}

func (p *Producer) reconnectBackoff(retry int, err error) time.Duration {
	if err != nil && strings.Contains(err.Error(), execNestResetError) {
		timeout := execNestResetBackoff
		if retry < 3 {
			p.setExecNestRecoveryUntilLocked(time.Now().Add(timeout))
			return timeout
		}
		if retry < 8 {
			timeout = 30 * time.Second
			p.setExecNestRecoveryUntilLocked(time.Now().Add(timeout))
			return timeout
		}
		timeout = time.Minute
		p.setExecNestRecoveryUntilLocked(time.Now().Add(timeout))
		return timeout
	}

	p.setExecNestRecoveryUntilLocked(time.Time{})

	timeout := time.Minute
	if retry < 5 {
		timeout = time.Second
	} else if retry < 10 {
		timeout = 5 * time.Second
	} else if retry < 20 {
		timeout = 10 * time.Second
	}

	if strings.HasPrefix(p.url, "nest:") && timeout < nestReconnectMinBackoff {
		timeout = nestReconnectMinBackoff
	}

	return timeout
}

func (p *Producer) markExecNestBackoffLocked() time.Duration {
	now := time.Now()
	if p.execNestLastFail.IsZero() || now.Sub(p.execNestLastFail) > execNestBackoffWindow {
		p.execNestFailures = 0
	}
	p.execNestFailures++
	p.execNestLastFail = now

	timeout := execNestResetBackoff
	switch {
	case p.execNestFailures >= 10:
		timeout = execNestBackoffMax
	case p.execNestFailures >= 6:
		timeout = execNestBackoffLong
	case p.execNestFailures >= 3:
		timeout = execNestBackoffMedium
	}
	p.setExecNestRecoveryUntilLocked(now.Add(timeout))

	return timeout
}

func (p *Producer) recentExecNestFailuresLocked(now time.Time) int {
	if p.execNestLastFail.IsZero() || now.Sub(p.execNestLastFail) > execNestBackoffWindow {
		return 0
	}
	return p.execNestFailures
}

func (p *Producer) markExecNestDerivedStartLocked(now time.Time) int {
	if p.execNestLastStart.IsZero() || now.Sub(p.execNestLastStart) > execNestDerivedStartWindow {
		p.execNestStarts = 0
	}
	p.execNestStarts++
	p.execNestLastStart = now
	return p.execNestStarts
}

func (p *Producer) clearExecNestBackoffLocked() {
	p.execNestFailures = 0
	p.execNestLastFail = time.Time{}
}

func (p *Producer) setExecNestRecoveryUntilLocked(until time.Time) {
	if p.recoveringUntil.Equal(until) {
		return
	}
	p.recoveringUntil = until
	if inputName, ok := p.localNestDerivedInput(); ok {
		notifyExecNestDerivedRecovery(inputName)
	}
}

func (p *Producer) markLocalNestDerivedReady(inputName, reason string) {
	clearExecNestDerivedFailures(inputName)
	p.mu.Lock()
	failures := p.recentExecNestFailuresLocked(time.Now())
	hadBackoff := failures > 0 || !p.recoveringUntil.IsZero()
	p.setExecNestRecoveryUntilLocked(time.Time{})
	p.clearExecNestBackoffLocked()
	p.mu.Unlock()

	if hadBackoff {
		log.Info().
			Str("url", safeProducerURL(p.url)).
			Str("derived_input", inputName).
			Str("reason", reason).
			Int("previous_failures", failures).
			Bool("h264_sps", p.localNestH264SPS.Load()).
			Bool("h264_pps", p.localNestH264PPS.Load()).
			Bool("h264_keyframe", p.localNestH264Keyframe.Load()).
			Msg("[streams] clear local nest recovery after verified media")
	}
}

func (p *Producer) beginLocalNestDerivedRecoveryHold(duration time.Duration) func() {
	if duration < deferredStopPadding {
		duration = deferredStopPadding
	}

	p.mu.Lock()
	p.localNestRecoveries++
	until := time.Now().Add(duration)
	if p.recoveringUntil.Before(until) {
		p.setExecNestRecoveryUntilLocked(until)
	}
	p.mu.Unlock()

	return func() {
		p.mu.Lock()
		if p.localNestRecoveries > 0 {
			p.localNestRecoveries--
		}
		p.mu.Unlock()
	}
}

func (p *Producer) hasReaders() bool {
	p.mu.Lock()
	defer p.mu.Unlock()

	return p.hasReadersLocked()
}

func (p *Producer) hasReadersLocked() bool {
	for _, track := range p.receivers {
		if len(track.Senders()) > 0 {
			return true
		}
	}
	for _, track := range p.senders {
		if len(track.Senders()) > 0 {
			return true
		}
	}
	return false
}

func (p *Producer) hasVideoReceiversLocked() bool {
	for _, receiver := range p.receivers {
		if receiver != nil && receiver.Codec != nil && core.GetKind(receiver.Codec.Name) == core.KindVideo {
			return true
		}
	}
	return false
}

func (p *Producer) deferStopDuringRecovery() bool {
	p.mu.Lock()

	now := time.Now()
	activeRecovery := p.localNestRecoveries > 0
	if activeRecovery {
		rawURL := safeProducerURL(p.url)
		inputName, localNestDerived := p.localNestDerivedInput()
		p.mu.Unlock()

		if localNestDerived {
			p.logExecNestRecovery(inputName, "defer_active_stop", func(suppressed int) {
				log.Warn().
					Str("url", rawURL).
					Stringer("wait", deferredStopPadding).
					Int("suppressed", suppressed).
					Msg("[streams] defer producer stop during active local nest recovery")
			})
		}

		time.AfterFunc(deferredStopPadding, p.stopAfterDeferredRecovery)
		return true
	}

	wait := p.recoveringUntil.Sub(now)
	if wait <= 0 {
		p.mu.Unlock()
		return false
	}

	if p.idleRecoverUntil.IsZero() || now.After(p.idleRecoverUntil) {
		p.idleRecoverUntil = now.Add(execNestIdleRecoveryMax)
	}

	stopAt := p.recoveringUntil
	if p.idleRecoverUntil.Before(stopAt) {
		stopAt = p.idleRecoverUntil
	}
	wait = time.Until(stopAt)
	if wait < 0 {
		wait = 0
	}
	wait += deferredStopPadding
	rawURL := safeProducerURL(p.url)
	inputName, localNestDerived := p.localNestDerivedInput()
	p.mu.Unlock()

	if localNestDerived {
		p.logExecNestRecovery(inputName, "defer_recovery_stop", func(suppressed int) {
			log.Warn().
				Str("url", rawURL).
				Stringer("wait", wait.Round(time.Millisecond)).
				Int("suppressed", suppressed).
				Msg("[streams] defer producer stop during local nest recovery")
		})
	}

	time.AfterFunc(wait, p.stopAfterDeferredRecovery)
	return true
}

func (p *Producer) stopAfterDeferredRecovery() {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.hasReadersLocked() {
		p.idleRecoverUntil = time.Time{}
		return
	}

	now := time.Now()
	if p.localNestRecoveries > 0 {
		if inputName, ok := p.localNestDerivedInput(); ok {
			p.logExecNestRecovery(inputName, "keep_idle_active", func(suppressed int) {
				log.Warn().
					Str("url", safeProducerURL(p.url)).
					Stringer("wait", deferredStopPadding).
					Int("suppressed", suppressed).
					Msg("[streams] keep idle producer during active local nest recovery")
			})
		}
		time.AfterFunc(deferredStopPadding, p.stopAfterDeferredRecovery)
		return
	}

	if wait := p.recoveringUntil.Sub(now); wait > 0 && now.Before(p.idleRecoverUntil) {
		if idleWait := p.idleRecoverUntil.Sub(now); idleWait < wait {
			wait = idleWait
		}
		if wait < 0 {
			wait = 0
		}
		time.AfterFunc(wait+deferredStopPadding, p.stopAfterDeferredRecovery)
		return
	}

	log.Warn().Str("url", safeProducerURL(p.url)).Msg("[streams] stop idle producer after local nest recovery")
	p.stopLocked()
}

func (p *Producer) stop() {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.stopLocked()
}

func (p *Producer) stopLocked() {
	switch p.state {
	case stateExternal:
		log.Trace().Msgf("[streams] skip stop external producer")
		return
	case stateNone:
		log.Trace().Msgf("[streams] skip stop none producer")
		return
	case stateStart, stateReconnect:
		p.workerID++
	}

	log.Debug().Msgf("[streams] stop producer url=%s", safeProducerURL(p.url))

	if p.conn != nil {
		_ = p.conn.Stop()
		p.conn = nil
	}

	p.state = stateNone
	p.receivers = nil
	p.senders = nil
	p.setExecNestRecoveryUntilLocked(time.Time{})
	p.idleRecoverUntil = time.Time{}
}

func safeProducerURL(rawURL string) string {
	if strings.HasPrefix(rawURL, "nest:") {
		if prefix, _, ok := strings.Cut(rawURL, "?"); ok {
			return prefix + "?<redacted>"
		}
		return "nest:<redacted>"
	}
	return rawURL
}
