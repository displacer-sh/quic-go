package quic

import (
	"github.com/quic-go/quic-go/internal/ackhandler"
	"github.com/quic-go/quic-go/internal/monotime"
)

// ResetPathMTU drops the packet size back to the initial size and runs Path
// MTU Discovery again. Call it when the connection's packets start taking a
// different network path that QUIC can't see, such as a net.PacketConn that
// moves between a relay and a direct path: the larger size the old path
// carried may not fit the new one. Safe to call from any goroutine.
func (c *Conn) ResetPathMTU() {
	c.resetPathMTU.Store(true)
	c.scheduleSending()
}

// restartPathMTUDiscovery runs on the connection's goroutine.
func (c *Conn) restartPathMTUDiscovery(now monotime.Time) {
	if c.mtuDiscoverer == nil {
		return
	}
	initial := c.config.initialPacketSize()
	c.maxPayloadSizeEstimate.Store(uint32(estimateMaxPayloadSize(initial)))
	c.sentPacketHandler.SetMaxDatagramSize(initial)
	c.mtuDiscoverer.Reset(initial, c.maxMTU())
	if c.handshakeConfirmed && !c.config.DisablePathMTUDiscovery && c.conn.capabilities().DF {
		c.mtuDiscoverer.Start(now)
	}
}

func (c *Config) sentPacketHandlerOptions() []ackhandler.SentPacketHandlerOption {
	if c.CongestionControl == CongestionControlBBR {
		return []ackhandler.SentPacketHandlerOption{ackhandler.WithBBR()}
	}
	return nil
}

// onAppLimited tells the congestion controller, if it wants to know, that
// the connection had nothing to send though it was allowed to: what it
// delivers until then measures the application, not the path.
func (c *Conn) onAppLimited() {
	if a, ok := c.sentPacketHandler.(interface{ OnAppLimited() }); ok {
		a.OnAppLimited()
	}
}
