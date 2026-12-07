package exec

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	pkg "github.com/AlexxIT/go2rtc/pkg/rtsp"
	"github.com/AlexxIT/go2rtc/pkg/tcp"
	"github.com/stretchr/testify/require"
)

func TestManagedRTSPHelper(t *testing.T) {
	if len(os.Args) < 3 || os.Args[len(os.Args)-2] != "--" {
		return
	}
	mode := os.Args[len(os.Args)-1]
	if mode == "exit" {
		fmt.Fprint(os.Stderr, "managed publisher failure")
		os.Exit(7)
	}
	if strings.HasPrefix(mode, "rtsp://") {
		u, err := url.Parse(mode)
		require.NoError(t, err)
		conn, err := net.DialTimeout("tcp", u.Host, 5*time.Second)
		require.NoError(t, err)
		defer conn.Close()
		require.NoError(t, conn.SetDeadline(time.Now().Add(5*time.Second)))
		rd := bufio.NewReader(conn)
		sdp := "v=0\r\no=- 0 0 IN IP4 127.0.0.1\r\ns=Test\r\nt=0 0\r\n" +
			"m=video 0 RTP/AVP 96\r\na=rtpmap:96 H264/90000\r\na=control:trackID=0\r\n"
		for i, r := range []struct{ method, target, headers, body string }{
			{"ANNOUNCE", mode, fmt.Sprintf("Content-Type: application/sdp\r\nContent-Length: %d\r\n", len(sdp)), sdp},
			{"SETUP", mode + "/trackID=0", "Transport: RTP/AVP/TCP;unicast;interleaved=0-1\r\n", ""},
			{"RECORD", mode, "", ""},
		} {
			_, err = fmt.Fprintf(conn, "%s %s RTSP/1.0\r\nCSeq: %d\r\n%s\r\n%s", r.method, r.target, i+1, r.headers, r.body)
			require.NoError(t, err)
			res, err := tcp.ReadResponse(rd)
			require.NoError(t, err)
			require.Equal(t, 200, res.StatusCode)
		}
	}
	for {
		time.Sleep(time.Hour)
	}
}

func testManagedCommand(mode string) *rtspCommand {
	return newRTSPCommand([]string{os.Args[0], "-test.run=^TestManagedRTSPHelper$", "--", mode}, nil)
}

func TestManagedRTSPTimeoutReapsProcess(t *testing.T) {
	cmd := testManagedCommand("hold")
	start := time.Now()
	prod, err := handleRTSP("exec:test", cmd, "/managed-timeout", 100*time.Millisecond)
	require.Nil(t, prod)
	require.EqualError(t, err, "exec: timeout")
	require.Less(t, time.Since(start), 5*time.Second)
	select {
	case <-cmd.Done():
	default:
		t.Fatal("publisher not reaped")
	}
	waitersMu.Lock()
	_, exists := waiters["/managed-timeout"]
	waitersMu.Unlock()
	require.False(t, exists)
	require.NoError(t, cmd.Close())
}

func TestManagedRTSPExitPreservesStderr(t *testing.T) {
	cmd := testManagedCommand("exit")
	prod, err := handleRTSP("exec:test", cmd, "/managed-exit", 5*time.Second)
	require.Nil(t, prod)
	require.ErrorContains(t, err, "managed publisher failure")
	require.ErrorContains(t, err, "exit status 7")
}

func TestManagedRTSPLateConnectionClosed(t *testing.T) {
	path := "/managed-late"
	waiter := make(chan *pkg.Conn, 1)
	waitersMu.Lock()
	waiters[path] = waiter
	waitersMu.Unlock()
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	c := pkg.NewServer(a)
	c.URL = &url.URL{Path: path}
	require.True(t, offerRTSP(c))
	require.False(t, offerRTSP(c))
	require.NoError(t, b.SetReadDeadline(time.Now().Add(time.Second)))
	removeWaiter(path, waiter)
	_, err := b.Read(make([]byte, 1))
	require.ErrorIs(t, err, io.EOF)
	require.False(t, offerRTSP(c))
}

func TestManagedRTSPStopReapsPublisher(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer ln.Close()
	accepted := make(chan error, 1)
	go func() {
		raw, err := ln.Accept()
		if err != nil {
			accepted <- err
			return
		}
		c := pkg.NewServer(raw)
		err = c.Accept()
		if err == nil && !offerRTSP(c) {
			err = fmt.Errorf("publisher not accepted")
		}
		if err != nil {
			_ = c.Close()
		}
		accepted <- err
	}()
	cmd := testManagedCommand("rtsp://" + ln.Addr().String() + "/managed-published")
	prod, err := handleRTSP("exec:test", cmd, "/managed-published", 10*time.Second)
	require.NoError(t, err)
	defer prod.Stop()
	require.NoError(t, <-accepted)
	select {
	case <-cmd.Done():
		t.Fatal("publisher exited before Stop")
	default:
	}
	require.NoError(t, prod.Stop())
	select {
	case <-cmd.Done():
	default:
		t.Fatal("Stop returned before publisher was reaped")
	}
	require.NoError(t, prod.Stop())
}
