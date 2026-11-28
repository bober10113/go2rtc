package exec

import (
	"bufio"
	"crypto/md5"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/AlexxIT/go2rtc/internal/app"
	"github.com/AlexxIT/go2rtc/internal/rtsp"
	"github.com/AlexxIT/go2rtc/internal/streams"
	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/magic"
	"github.com/AlexxIT/go2rtc/pkg/pcm"
	pkg "github.com/AlexxIT/go2rtc/pkg/rtsp"
	"github.com/AlexxIT/go2rtc/pkg/shell"
	"github.com/rs/zerolog"
)

func Init() {
	var cfg struct {
		Mod struct {
			AllowPaths []string `yaml:"allow_paths"`
		} `yaml:"exec"`
	}

	app.LoadConfig(&cfg)

	allowPaths = cfg.Mod.AllowPaths

	rtsp.HandleFunc(func(conn *pkg.Conn) bool {
		waitersMu.Lock()
		waiter := waiters[conn.URL.Path]
		waitersMu.Unlock()

		if waiter == nil {
			return false
		}

		// unblocking write to channel
		select {
		case waiter <- conn:
			return true
		default:
			return false
		}
	})

	streams.HandleFunc("exec", execHandle)
	streams.MarkInsecure("exec")

	log = app.GetLogger("exec")
}

var allowPaths []string

const (
	localNestRecoveryWindowBase   = 10 * time.Second
	localNestInactiveRecovery     = 10 * time.Second
	localNestRecoveryMedium       = 30 * time.Second
	localNestRecoveryLong         = time.Minute
	localNestRecoveryMax          = 2 * time.Minute
	localNestFlapRecoveryMin      = time.Minute
	localNestFlapRecoveryLong     = 2 * time.Minute
	localNestFlapRecoveryMax      = 5 * time.Minute
	localNestRecoveryRepeatWindow = 10 * time.Minute
	localNestStablePublishWindow  = 45 * time.Second
	localNestMediaReadyTimeout    = 15 * time.Second
	localNestMediaReadyCheck      = 500 * time.Millisecond
	localNestMediaReadyStable     = 3 * time.Second
	localNestMediaReadyMinPackets = 3
	localNestProbeMinPackets      = 3
	localNestStartTimeout         = 90 * time.Second
	localNestRecoveryStartWaitMax = 10 * time.Second
	localNestProbeFailureWeight   = 2
	localNestProbeHardResetAfter  = 2
	localNestHandoffHold          = 2 * time.Minute
	localNestRecoveryLogInterval  = 30 * time.Second
)

var errLocalNestUpstreamReset = errors.New("exec: local nest upstream reset")
var errLocalNestMediaTimeout = errors.New("exec: local nest upstream media timeout")

type localNestRecoveryState struct {
	until              time.Time
	probeUntil         time.Time
	failures           int
	probeFailures      int
	lastFailure        time.Time
	publishID          uint64
	publishTimeouts    int
	lastPublishTimeout time.Time
	packets            int
}

var localNestRecovery = struct {
	sync.Mutex
	state         map[string]localNestRecoveryState
	nextPublishID uint64
}{
	state: map[string]localNestRecoveryState{},
}

type localNestRecoveryLogState struct {
	last       time.Time
	suppressed int
}

var localNestRecoveryLogs = struct {
	sync.Mutex
	state map[string]map[string]localNestRecoveryLogState
}{
	state: map[string]map[string]localNestRecoveryLogState{},
}

var localNestStartGates = struct {
	sync.Mutex
	gates map[string]*sync.Mutex
}{
	gates: map[string]*sync.Mutex{},
}

func execHandle(rawURL string) (prod core.Producer, err error) {
	rawURL, rawQuery, _ := strings.Cut(rawURL, "#")
	query := streams.ParseQuery(rawQuery)

	var path string

	// RTSP flow should have `{output}` inside URL
	// pipe flow may have `#{params}` inside URL
	if i := strings.Index(rawURL, "{output}"); i > 0 {
		if rtsp.Port == "" {
			return nil, errors.New("exec: rtsp module disabled")
		}

		sum := md5.Sum([]byte(rawURL))
		path = "/" + hex.EncodeToString(sum[:])
		rawURL = rawURL[:i] + "rtsp://127.0.0.1:" + rtsp.Port + path + rawURL[i+8:]
	}

	cmd := shell.NewCommand(rawURL[5:]) // remove `exec:`
	cmd.Stderr = &logWriter{
		buf:   make([]byte, 512),
		debug: log.Debug().Enabled(),
	}

	if allowPaths != nil && !slices.Contains(allowPaths, cmd.Args[0]) {
		_ = cmd.Close()
		return nil, errors.New("exec: bin not in allow_paths: " + cmd.Args[0])
	}

	if s := query.Get("killsignal"); s != "" {
		sig := syscall.Signal(core.Atoi(s))
		cmd.Cancel = func() error {
			log.Debug().Msgf("[exec] kill with signal=%d", sig)
			return cmd.Process.Signal(sig)
		}
	}

	if s := query.Get("killtimeout"); s != "" {
		cmd.WaitDelay = time.Duration(core.Atoi(s)) * time.Second
	}

	if query.Get("backchannel") == "1" {
		return pcm.NewBackchannel(cmd, query.Get("audio"))
	}

	var timeout time.Duration
	if s := query.Get("starttimeout"); s != "" {
		timeout = time.Duration(core.Atoi(s)) * time.Second
	} else {
		timeout = 30 * time.Second
	}

	if path == "" {
		prod, err = handlePipe(rawURL, cmd)
	} else {
		prod, err = handleRTSP(rawURL, cmd, path, timeout)
	}

	if err != nil {
		_ = cmd.Close()
	}

	return
}

func handlePipe(source string, cmd *shell.Command) (core.Producer, error) {
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}

	rd := struct {
		io.Reader
		io.Closer
	}{
		// add buffer for pipe reader to reduce syscall
		bufio.NewReaderSize(stdout, core.BufferSize),
		// stop cmd on close pipe call
		cmd,
	}

	log.Debug().Strs("args", cmd.Args).Msg("[exec] run pipe")

	ts := time.Now()

	if err = cmd.Start(); err != nil {
		return nil, err
	}

	prod, err := magic.Open(rd)
	if err != nil {
		return nil, fmt.Errorf("exec/pipe: %w\n%s", err, cmd.Stderr)
	}

	if info, ok := prod.(core.Info); ok {
		info.SetProtocol("pipe")
		setRemoteInfo(info, source, cmd.Args)
	}

	log.Debug().Stringer("launch", time.Since(ts)).Msg("[exec] run pipe")

	return prod, nil
}

func handleRTSP(source string, cmd *shell.Command, path string, timeout time.Duration) (core.Producer, error) {
	var localNestName string
	if name, ok := localNestInputName(cmd.Args); ok {
		localNestName = name
		gate := localNestStartGate(name)
		gate.Lock()
		defer gate.Unlock()

		if timeout < localNestStartTimeout {
			timeout = localNestStartTimeout
		}
		if err := waitLocalNestRecovery(name); err != nil {
			return nil, err
		}
	}

	if log.Trace().Enabled() {
		cmd.Stdout = os.Stdout
	}

	waiter := make(chan *pkg.Conn, 1)

	waitersMu.Lock()
	waiters[path] = waiter
	waitersMu.Unlock()

	defer func() {
		waitersMu.Lock()
		delete(waiters, path)
		waitersMu.Unlock()
	}()

	log.Debug().Strs("args", cmd.Args).Msg("[exec] run rtsp")

	ts := time.Now()

	if err := cmd.Start(); err != nil {
		log.Error().Err(err).Str("source", safeExecLogSource(source)).Msg("[exec]")
		return nil, err
	}

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case <-timer.C:
		// haven't received data from app in timeout
		log.Error().Str("source", safeExecLogSource(source)).Msg("[exec] timeout")
		_ = cmd.Close()
		if resetLocalNestInput(cmd.Args, "exec start timeout") {
			return nil, errLocalNestUpstreamReset
		}
		return nil, errors.New("exec: timeout")
	case <-cmd.Done():
		// app fail before we receive any data
		if resetLocalNestInput(cmd.Args, "exec exited before publishing") {
			return nil, errLocalNestUpstreamReset
		}
		return nil, fmt.Errorf("exec/rtsp\n%s", cmd.Stderr)
	case prod := <-waiter:
		// app started successfully
		if localNestName != "" {
			if err := waitLocalNestMediaReady(localNestName, cmd); err != nil {
				_ = prod.Stop()
				_ = cmd.Close()
				if resetLocalNestInput(cmd.Args, err.Error()) {
					return nil, errLocalNestUpstreamReset
				}
				return nil, err
			}
			streams.HoldSourceScheme(localNestName, "nest", "exec derived handoff", localNestHandoffHold)
			markLocalNestPublished(localNestName, "exec published")
		}
		log.Debug().Stringer("launch", time.Since(ts)).Msg("[exec] run rtsp")
		setRemoteInfo(prod, source, cmd.Args)
		prod.OnClose = cmd.Close
		return prod, nil
	}
}

// internal

func resetLocalNestInput(args []string, reason string) bool {
	name, ok := localNestInputName(args)
	if !ok {
		return false
	}

	if status, ok := localNestSourceAvailable(name); ok {
		if reason == "exec start timeout" {
			reset, attempts := markLocalNestPublishTimeout(name, status)
			if reset {
				handled, changed, inactive := streams.ResetIfSourceSchemeDetailed(name, "nest", "exec publish timeout with stale raw media")
				ev := log.Warn().
					Str("reason", reason).
					Int("medias", status.Medias).
					Int("receivers", status.Receivers).
					Int("packets", status.Packets).
					Int("publish_timeouts", attempts).
					Bool("raw_handled", handled).
					Bool("raw_changed", changed).
					Bool("raw_inactive", inactive)
				if changed {
					wait := markLocalNestRecovery(name, "exec publish timeout with stale raw media", inactive)
					ev.Stringer("wait", wait.Round(time.Millisecond)).
						Msg("[exec] reset upstream nest stream after derived publish timeouts")
				} else {
					ev.Msg("[exec] upstream nest reset requested after derived publish timeouts")
				}
				return handled
			}

			log.Warn().
				Str("reason", reason).
				Int("medias", status.Medias).
				Int("receivers", status.Receivers).
				Int("packets", status.Packets).
				Int("publish_timeouts", attempts).
				Msg("[exec] keep upstream nest stream after first derived publish timeout")
			return false
		}

		clearLocalNestRecovery(name)
		log.Warn().
			Str("reason", reason).
			Int("medias", status.Medias).
			Int("receivers", status.Receivers).
			Int("packets", status.Packets).
			Msg("[exec] keep upstream nest stream because media is present")
		return false
	}

	if wait := localNestRecoveryWait(name); wait > 0 {
		logLocalNestRecovery(name, "skip_reset", func(suppressed int) {
			log.Warn().
				Str("reason", reason).
				Stringer("wait", wait.Round(time.Millisecond)).
				Int("suppressed", suppressed).
				Msg("[exec] skip upstream nest reset during active recovery")
		})
		return true
	}

	if handled, changed, inactive := streams.ResetIfSourceSchemeDetailed(name, "nest", reason); handled {
		if changed {
			wait := markLocalNestRecovery(name, reason, inactive)
			ev := log.Warn().
				Str("reason", reason).
				Stringer("wait", wait.Round(time.Millisecond))
			if inactive {
				ev.Msg("[exec] reset inactive upstream nest stream")
			} else {
				ev.Msg("[exec] reset upstream nest stream")
			}
		} else {
			log.Warn().Str("reason", reason).Msg("[exec] upstream nest reset already in progress")
		}
		return true
	}
	return false
}

func localNestInputName(args []string) (string, bool) {
	name, _, ok := localNestInput(args)
	return name, ok
}

func localNestInput(args []string) (string, string, bool) {
	i := core.Index(args, "-i")
	if i <= 0 || i >= len(args)-1 {
		return "", "", false
	}

	rawURL := args[i+1]
	u, err := url.Parse(rawURL)
	if err != nil || u.Scheme != "rtsp" || u.Path == "" {
		return "", "", false
	}

	host := u.Hostname()
	if host != "127.0.0.1" && host != "localhost" && host != "::1" {
		return "", "", false
	}

	name := strings.TrimPrefix(u.Path, "/")
	if name == "" {
		return "", "", false
	}

	return name, rawURL, true
}

func markLocalNestRecovery(name string, reason string, inactive bool) time.Duration {
	now := time.Now()
	status := streams.SourceSchemeStatusForStream(name, "nest")

	localNestRecovery.Lock()
	st := localNestRecovery.state[name]
	if st.lastFailure.IsZero() || now.Sub(st.lastFailure) > localNestRecoveryRepeatWindow {
		st.failures = 0
		st.probeFailures = 0
	}
	st.failures++
	st.lastFailure = now
	st.packets = status.Packets
	st.publishID = 0
	st.probeUntil = time.Time{}

	wait := localNestRecoveryWindow(st.failures, st.probeFailures, inactive)
	st.until = now.Add(wait)
	localNestRecovery.state[name] = st
	localNestRecovery.Unlock()

	log.Warn().
		Str("reason", reason).
		Bool("inactive", inactive).
		Int("medias", status.Medias).
		Int("receivers", status.Receivers).
		Int("packets", status.Packets).
		Int("failures", st.failures).
		Int("probe_failures", st.probeFailures).
		Bool("circuit_breaker", wait > localNestRecoveryWindowBase).
		Stringer("wait", wait.Round(time.Millisecond)).
		Msg("[exec] local nest recovery marked")

	return wait
}

func localNestRecoveryWindow(failures int, probeFailures int, inactive bool) time.Duration {
	wait := localNestRecoveryWindowBase
	if inactive && failures <= 1 && probeFailures == 0 {
		return localNestInactiveRecovery
	}
	switch {
	case failures >= 10:
		wait = localNestRecoveryMax
	case failures >= 6:
		wait = localNestRecoveryLong
	case failures >= 3:
		wait = localNestRecoveryMedium
	}

	switch {
	case probeFailures >= 6 && wait < localNestFlapRecoveryMax:
		wait = localNestFlapRecoveryMax
	case probeFailures >= 4 && wait < localNestFlapRecoveryLong:
		wait = localNestFlapRecoveryLong
	case probeFailures >= 2 && wait < localNestFlapRecoveryMin:
		wait = localNestFlapRecoveryMin
	}

	return wait
}

func localNestRecoveryWait(name string) time.Duration {
	now := time.Now()

	localNestRecovery.Lock()
	st := localNestRecovery.state[name]
	if !st.until.IsZero() && !now.Before(st.until) {
		st.until = time.Time{}
		localNestRecovery.state[name] = st
	}
	localNestRecovery.Unlock()

	if wait := time.Until(st.until); wait > 0 {
		return wait
	}
	return 0
}

func allowLocalNestRecoveryLog(name, event string, now time.Time) (bool, int) {
	localNestRecoveryLogs.Lock()
	defer localNestRecoveryLogs.Unlock()

	if localNestRecoveryLogs.state == nil {
		localNestRecoveryLogs.state = map[string]map[string]localNestRecoveryLogState{}
	}
	events := localNestRecoveryLogs.state[name]
	if events == nil {
		events = map[string]localNestRecoveryLogState{}
		localNestRecoveryLogs.state[name] = events
	}
	st := events[event]
	if !st.last.IsZero() && now.Sub(st.last) < localNestRecoveryLogInterval {
		st.suppressed++
		events[event] = st
		return false, 0
	}
	suppressed := st.suppressed
	st.last = now
	st.suppressed = 0
	events[event] = st
	return true, suppressed
}

func logLocalNestRecovery(name, event string, write func(int)) {
	if allowed, suppressed := allowLocalNestRecoveryLog(name, event, time.Now()); allowed {
		write(suppressed)
	}
}

func markLocalNestPublishTimeout(name string, status streams.SourceSchemeStatus) (bool, int) {
	now := time.Now()

	localNestRecovery.Lock()
	st := localNestRecovery.state[name]
	if st.lastPublishTimeout.IsZero() || now.Sub(st.lastPublishTimeout) > localNestRecoveryRepeatWindow {
		st.publishTimeouts = 0
	}
	st.publishTimeouts++
	st.lastPublishTimeout = now
	st.lastFailure = now
	st.publishID = 0
	st.probeUntil = time.Time{}

	attempts := st.publishTimeouts
	// If the derived ffmpeg publisher cannot ANNOUNCE within the start timeout,
	// the raw Nest session is not usable for Frigate even when packet counters
	// are moving. Reset it instead of preserving a stale-but-chatty media path.
	reset := true
	st.until = now.Add(localNestRecoveryWindowBase)
	localNestRecovery.state[name] = st
	localNestRecovery.Unlock()

	return reset, attempts
}

func waitLocalNestMediaReady(name string, cmd *shell.Command) error {
	start := streams.SourceSchemeStatusForStream(name, "nest")
	if !start.Handled {
		return nil
	}

	deadline := time.NewTimer(localNestMediaReadyTimeout)
	defer deadline.Stop()

	ticker := time.NewTicker(localNestMediaReadyCheck)
	defer ticker.Stop()

	var readySince time.Time
	var readyPackets int
	startPackets := start.Packets
	startBytes := start.Bytes

	log.Warn().
		Int("medias", start.Medias).
		Int("receivers", start.Receivers).
		Int("packets", start.Packets).
		Stringer("timeout", localNestMediaReadyTimeout).
		Msg("[exec] waiting for local nest upstream media")

	for {
		status := streams.SourceSchemeStatusForStream(name, "nest")
		if streams.MediaCountersReset(startPackets, startBytes, status.Packets, status.Bytes) {
			log.Warn().
				Int("packets_start", startPackets).
				Int("packets_now", status.Packets).
				Int("bytes_start", startBytes).
				Int("bytes_now", status.Bytes).
				Msg("[exec] rebase local nest upstream media wait after counter reset")
			startPackets = status.Packets
			startBytes = status.Bytes
			readySince = time.Time{}
			readyPackets = 0
			resetDurationTimer(deadline, localNestMediaReadyTimeout)
		}
		if localNestMediaProgress(status, startPackets, localNestMediaReadyMinPackets, true) {
			if readySince.IsZero() {
				readySince = time.Now()
				readyPackets = status.Packets
			} else if time.Since(readySince) >= localNestMediaReadyStable && status.Packets > readyPackets {
				log.Info().
					Int("medias", status.Medias).
					Int("receivers", status.Receivers).
					Int("packets_start", startPackets).
					Int("packets_now", status.Packets).
					Int("packet_delta", status.Packets-startPackets).
					Stringer("stable_for", time.Since(readySince).Round(time.Millisecond)).
					Msg("[exec] local nest upstream media ready")
				return nil
			} else if status.Packets > readyPackets {
				readyPackets = status.Packets
			}
		} else {
			readySince = time.Time{}
			readyPackets = 0
		}

		select {
		case <-cmd.Done():
			log.Warn().
				Bool("handled", status.Handled).
				Int("medias", status.Medias).
				Int("receivers", status.Receivers).
				Int("packets_start", startPackets).
				Int("packets_now", status.Packets).
				Msg("[exec] local nest upstream media wait ended by exec exit")
			return errors.New("exec: local nest upstream exited before media")
		case <-deadline.C:
			log.Warn().
				Bool("handled", status.Handled).
				Int("medias", status.Medias).
				Int("receivers", status.Receivers).
				Int("packets_start", startPackets).
				Int("packets_now", status.Packets).
				Msg("[exec] local nest upstream media timeout")
			return errLocalNestMediaTimeout
		case <-ticker.C:
		}
	}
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

func localNestMediaProgress(status streams.SourceSchemeStatus, startPackets int, minPackets int, requireReceivers bool) bool {
	if !status.Handled || status.Medias <= 0 {
		return false
	}
	if requireReceivers && status.Receivers <= 0 {
		return false
	}
	return status.Packets >= startPackets+minPackets
}

func localNestMediaReadyForRecovery(status streams.SourceSchemeStatus, startPackets int) bool {
	return localNestMediaProgress(status, startPackets, localNestProbeMinPackets, true)
}

func localNestStatusAvailable(status streams.SourceSchemeStatus) bool {
	return status.Handled && status.Medias > 0 && status.Receivers > 0 && status.Packets > 0
}

func localNestSourceAvailable(name string) (streams.SourceSchemeStatus, bool) {
	status := streams.SourceSchemeStatusForStream(name, "nest")
	return status, localNestStatusAvailable(status)
}

func clearLocalNestRecovery(name string) {
	localNestRecovery.Lock()
	delete(localNestRecovery.state, name)
	localNestRecovery.Unlock()
}

func waitLocalNestRecovery(name string) error {
	wait := localNestRecoveryWait(name)
	if wait <= 0 {
		return nil
	}

	if publishWait, attempts := localNestPublishRecoveryWait(name); publishWait > 0 {
		logLocalNestRecovery(name, "publish_backoff", func(suppressed int) {
			log.Warn().
				Stringer("wait", publishWait.Round(time.Millisecond)).
				Int("publish_timeouts", attempts).
				Int("suppressed", suppressed).
				Msg("[exec] keep local nest recovery for derived publish backoff")
		})
		return errLocalNestUpstreamReset
	}

	if status, ok := localNestSourceAvailable(name); ok {
		clearLocalNestRecovery(name)
		log.Warn().
			Int("medias", status.Medias).
			Int("receivers", status.Receivers).
			Int("packets", status.Packets).
			Msg("[exec] clear local nest recovery because upstream media is present")
		return nil
	}

	if wait > localNestRecoveryStartWaitMax {
		logLocalNestRecovery(name, "recovery_hold", func(suppressed int) {
			log.Warn().
				Stringer("wait", wait.Round(time.Millisecond)).
				Int("suppressed", suppressed).
				Msg("[exec] local nest upstream still recovering")
		})
		return errLocalNestUpstreamReset
	}

	logLocalNestRecovery(name, "short_recovery_wait", func(suppressed int) {
		log.Warn().
			Stringer("wait", wait.Round(time.Millisecond)).
			Int("suppressed", suppressed).
			Msg("[exec] waiting for local nest upstream recovery")
	})
	timer := time.NewTimer(wait)
	defer timer.Stop()
	<-timer.C

	if wait = localNestRecoveryWait(name); wait > 0 {
		logLocalNestRecovery(name, "recovery_hold", func(suppressed int) {
			log.Warn().
				Stringer("wait", wait.Round(time.Millisecond)).
				Int("suppressed", suppressed).
				Msg("[exec] local nest upstream still recovering")
		})
		return errLocalNestUpstreamReset
	}
	log.Info().Msg("[exec] local nest recovery wait complete")
	return nil
}

func localNestPublishRecoveryWait(name string) (time.Duration, int) {
	localNestRecovery.Lock()
	st, ok := localNestRecovery.state[name]
	localNestRecovery.Unlock()

	if !ok || st.publishTimeouts <= 0 {
		return 0, 0
	}
	wait := time.Until(st.until)
	if wait <= 0 {
		return 0, st.publishTimeouts
	}
	return wait, st.publishTimeouts
}

func markLocalNestPublished(name string, reason string) {
	now := time.Now()
	status := streams.SourceSchemeStatusForStream(name, "nest")
	markLocalNestPublishedStatus(name, reason, status, now)
}

func markLocalNestPublishedStatus(name string, reason string, status streams.SourceSchemeStatus, now time.Time) {
	localNestRecovery.Lock()
	st, ok := localNestRecovery.state[name]
	if !ok {
		localNestRecovery.Unlock()
		return
	}

	mediaReady := localNestMediaReadyForRecovery(status, st.packets)
	if st.publishID != 0 && now.Before(st.probeUntil) {
		// A reconnect is not proof of raw-media failure. Keep the original
		// observation deadline so repeated clients cannot postpone its decision.
		if mediaReady {
			localNestRecovery.Unlock()
			logLocalNestRecovery(name, "progressing_republish", func(suppressed int) {
				log.Info().
					Str("derived_input", name).
					Int("packet_delta", status.Packets-st.packets).
					Int("failures", st.failures).
					Int("probe_failures", st.probeFailures).
					Int("suppressed", suppressed).
					Stringer("probe_remaining", st.probeUntil.Sub(now).Round(time.Millisecond)).
					Msg("[exec] preserve progressing local nest publish probe")
			})
			return
		}
		st.failures += localNestProbeFailureWeight
		st.probeFailures++
		st.lastFailure = now
		wait := localNestRecoveryWindow(st.failures, st.probeFailures, !mediaReady)
		st.until = now.Add(wait)
		st.publishID = 0
		st.probeUntil = time.Time{}
		hardReset := st.probeFailures >= localNestProbeHardResetAfter
		localNestRecovery.state[name] = st
		localNestRecovery.Unlock()

		log.Warn().
			Str("reason", reason).
			Int("failures", st.failures).
			Int("probe_failures", st.probeFailures).
			Bool("media_ready", mediaReady).
			Int("medias", status.Medias).
			Int("receivers", status.Receivers).
			Int("packets", status.Packets).
			Stringer("wait", wait.Round(time.Millisecond)).
			Msg("[exec] local nest upstream republished during active probe")

		if hardReset {
			handled, changed, inactive := streams.ResetIfSourceSchemeDetailed(name, "nest", "exec repeated publish during probe")
			log.Warn().
				Str("reason", reason).
				Bool("handled", handled).
				Bool("changed", changed).
				Bool("inactive", inactive).
				Int("failures", st.failures).
				Int("probe_failures", st.probeFailures).
				Msg("[exec] local nest upstream hard reset requested")
		}
		return
	}

	// Probe callbacks must not match a later recovery after the state was cleared.
	localNestRecovery.nextPublishID++
	st.publishID = localNestRecovery.nextPublishID
	publishID := st.publishID
	startPackets := st.packets
	st.packets = status.Packets
	// Observe the new publisher without treating observation as a retry cooldown.
	st.until = time.Time{}
	st.probeUntil = now.Add(localNestStablePublishWindow)
	localNestRecovery.state[name] = st
	localNestRecovery.Unlock()

	log.Info().
		Str("reason", reason).
		Int("failures", st.failures).
		Int("probe_failures", st.probeFailures).
		Bool("media_ready", mediaReady).
		Int("medias", status.Medias).
		Int("receivers", status.Receivers).
		Int("packets", status.Packets).
		Int("packet_delta", status.Packets-startPackets).
		Stringer("probe", localNestStablePublishWindow).
		Msg("[exec] local nest upstream publish probe started")

	time.AfterFunc(localNestStablePublishWindow, func() {
		completeLocalNestPublishProbe(name, reason, publishID)
	})
}

func completeLocalNestPublishProbe(name string, reason string, publishID uint64) {
	now := time.Now()
	status := streams.SourceSchemeStatusForStream(name, "nest")
	var hardReset bool

	localNestRecovery.Lock()
	st, ok := localNestRecovery.state[name]
	stablePublish := ok && st.publishID == publishID && time.Since(st.lastFailure) >= localNestStablePublishWindow
	mediaReady := localNestMediaReadyForRecovery(status, st.packets)
	if stablePublish && mediaReady {
		delete(localNestRecovery.state, name)
	} else if ok && st.publishID == publishID {
		st.failures += localNestProbeFailureWeight
		st.probeFailures++
		st.lastFailure = now
		wait := localNestRecoveryWindow(st.failures, st.probeFailures, !status.Handled || status.Medias == 0 || status.Receivers == 0)
		st.until = now.Add(wait)
		hardReset = st.probeFailures >= localNestProbeHardResetAfter
		localNestRecovery.state[name] = st
	}
	localNestRecovery.Unlock()

	if stablePublish && mediaReady {
		log.Info().
			Str("reason", reason).
			Int("medias", status.Medias).
			Int("receivers", status.Receivers).
			Int("packets", status.Packets).
			Msg("[exec] local nest upstream recovered")
	} else if ok && st.publishID == publishID {
		log.Warn().
			Str("reason", reason).
			Bool("handled", status.Handled).
			Int("medias", status.Medias).
			Int("receivers", status.Receivers).
			Int("packets_start", st.packets).
			Int("packets_now", status.Packets).
			Int("packet_delta", status.Packets-st.packets).
			Int("failures", st.failures).
			Int("probe_failures", st.probeFailures).
			Stringer("wait", time.Until(st.until).Round(time.Millisecond)).
			Msg("[exec] local nest upstream publish probe failed")

		if hardReset {
			handled, changed, inactive := streams.ResetIfSourceSchemeDetailed(name, "nest", "exec publish probe failed")
			log.Warn().
				Str("reason", reason).
				Bool("handled", handled).
				Bool("changed", changed).
				Bool("inactive", inactive).
				Int("failures", st.failures).
				Int("probe_failures", st.probeFailures).
				Msg("[exec] local nest upstream hard reset requested")
		}
	}
}

func localNestStartGate(name string) *sync.Mutex {
	localNestStartGates.Lock()
	defer localNestStartGates.Unlock()

	gate := localNestStartGates.gates[name]
	if gate == nil {
		gate = &sync.Mutex{}
		localNestStartGates.gates[name] = gate
	}
	return gate
}

func safeExecLogSource(source string) string {
	if strings.Contains(source, "rtsp://127.0.0.1:") ||
		strings.Contains(source, "rtsp://localhost:") ||
		strings.Contains(source, "rtsp://[::1]:") {
		return "exec:<local rtsp source redacted>"
	}
	return source
}

var (
	log       zerolog.Logger
	waiters   = make(map[string]chan *pkg.Conn)
	waitersMu sync.Mutex
)

type logWriter struct {
	buf   []byte
	debug bool
	n     int
}

func (l *logWriter) String() string {
	if l.n == len(l.buf) {
		return string(l.buf) + "..."
	}
	return string(l.buf[:l.n])
}

func (l *logWriter) Write(p []byte) (n int, err error) {
	if l.n < cap(l.buf) {
		l.n += copy(l.buf[l.n:], p)
	}
	n = len(p)
	if l.debug {
		if p = trimSpace(p); p != nil {
			log.Debug().Msgf("[exec] %s", p)
		}
	}
	return
}

func trimSpace(b []byte) []byte {
	start := 0
	stop := len(b)
	for ; start < stop; start++ {
		if b[start] >= ' ' {
			break // trim all ASCII before 0x20
		}
	}
	for ; ; stop-- {
		if stop == start {
			return nil // skip empty output
		}
		if b[stop-1] > ' ' {
			break // trim all ASCII before 0x21
		}
	}
	return b[start:stop]
}

func setRemoteInfo(info core.Info, source string, args []string) {
	info.SetSource(source)

	if i := core.Index(args, "-i"); i > 0 && i < len(args)-1 {
		rawURL := args[i+1]
		if u, err := url.Parse(rawURL); err == nil && u.Host != "" {
			info.SetRemoteAddr(u.Host)
			info.SetURL(rawURL)
		}
	}
}
