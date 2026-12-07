package exec

import (
	"net/url"
	"os"
	"syscall"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	process "github.com/AlexxIT/go2rtc/pkg/exec"
	pkg "github.com/AlexxIT/go2rtc/pkg/rtsp"
)

// Keep the fork's recovery hooks while giving the publisher an owned,
// repeatable process lifecycle. Pipe/backchannel sources stay unchanged.
type rtspCommand struct {
	Args    []string
	options process.Options
	process *process.Process
}

func newRTSPCommand(args []string, query url.Values) *rtspCommand {
	options := process.Options{KillSignal: os.Kill}
	if signal := query.Get("killsignal"); signal != "" {
		options.KillSignal = syscall.Signal(core.Atoi(signal))
		options.KillTimeout = 5 * time.Second
	}
	if seconds := core.Atoi(query.Get("killtimeout")); seconds > 0 {
		options.KillTimeout = time.Duration(seconds) * time.Second
	}
	if log.Debug().Enabled() {
		options.Stderr = &logWriter{buf: make([]byte, 512), debug: true}
	}
	return &rtspCommand{Args: args, options: options}
}

func (c *rtspCommand) Start() (err error) {
	c.process, err = process.Start(c.Args, c.options)
	return
}

func (c *rtspCommand) Done() <-chan struct{} { return c.process.Done() }

func (c *rtspCommand) Close() error {
	if c.process == nil {
		return nil
	}
	_ = c.process.Close()
	return c.process.Wait()
}

// Delivery and unregistering must be atomic: no late publisher may escape
// cleanup after its launcher has timed out or exited.
func offerRTSP(conn *pkg.Conn) bool {
	if conn.URL == nil {
		return false
	}
	waitersMu.Lock()
	defer waitersMu.Unlock()
	waiter := waiters[conn.URL.Path]
	if waiter == nil {
		return false
	}
	select {
	case waiter <- conn:
		delete(waiters, conn.URL.Path)
		return true
	default:
		return false
	}
}

func removeWaiter(path string, waiter chan *pkg.Conn) {
	waitersMu.Lock()
	delete(waiters, path)
	waitersMu.Unlock()
	select {
	case conn := <-waiter:
		_ = conn.Close()
	default:
	}
}
