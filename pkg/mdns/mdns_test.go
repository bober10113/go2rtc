package mdns

import (
	"net"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDiscovery(t *testing.T) {
	interfaces, err := net.Interfaces()
	require.NoError(t, err)
	available := false
	for _, iface := range interfaces {
		if iface.Flags&net.FlagUp != 0 && iface.Flags&net.FlagMulticast != 0 {
			available = true
			break
		}
	}
	if !available {
		t.Skip("integration test requires an active multicast interface")
	}
	onentry := func(entry *ServiceEntry) bool {
		return true
	}
	err = Discovery(ServiceHAP, onentry)
	//err := Discovery("_ewelink._tcp.local.", time.Second, onentry)
	// err := Discovery("_googlecast._tcp.local.", time.Second, onentry)
	require.Nil(t, err)
}
