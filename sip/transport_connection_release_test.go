package sip

import (
	"bytes"
	"log/slog"
	"net"
	"testing"

	"github.com/stretchr/testify/require"
)

// captureDefaultLogger makes the default logger write to the buffer returned
// until the test ends.
func captureDefaultLogger(t *testing.T) *bytes.Buffer {
	t.Helper()
	var logs bytes.Buffer
	previous := defLogger
	SetDefaultLogger(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() { SetDefaultLogger(previous) })
	return &logs
}

// TestTryCloseAfterCloseReleasesNothing pins the order every transport stop
// runs in: the pool closes a connection its reader and its transactions still
// reference, and each of them releases its reference afterwards.
func TestTryCloseAfterCloseReleasesNothing(t *testing.T) {
	socket, err := net.ListenPacket("udp4", "127.0.0.1:0")
	require.NoError(t, err)
	for name, conn := range map[string]Connection{
		"tcp": &TCPConnection{Conn: newPoolCleanupStream(), refcount: 2},
		"ws":  newWSConnection(newPoolCleanupStream(), false, 2),
		"udp": &UDPConnection{PacketConn: socket, refcount: 2},
	} {
		t.Run(name, func(t *testing.T) {
			logs := captureDefaultLogger(t)
			pool := newConnectionPool()
			pool.Add("remote", conn)
			require.NoError(t, pool.Clear())

			require.NoError(t, pool.CloseAndDelete(conn, "remote")) // its reader
			ref, err := conn.TryClose()                             // a transaction
			require.NoError(t, err)
			require.Zero(t, ref)
			require.Zero(t, conn.Ref(0))
			require.Empty(t, logs.String())
		})
	}
}

// TestTryCloseBeyondTheReferencesIsReported pins that a reference released twice
// on a connection nobody closed outright still shows.
func TestTryCloseBeyondTheReferencesIsReported(t *testing.T) {
	logs := captureDefaultLogger(t)
	conn := &TCPConnection{Conn: newPoolCleanupStream(), refcount: 1}
	for range 2 {
		_, err := conn.TryClose()
		require.NoError(t, err)
	}
	require.Contains(t, logs.String(), "TCP ref went negative")
}
