package quic

// CongestionControl names a congestion controller.
type CongestionControl uint8

const (
	// CongestionControlReno is NewReno (RFC 9002), the default.
	CongestionControlReno CongestionControl = iota
	// CongestionControlBBR is BBR (v1). It paces at the bandwidth it
	// measures and doesn't treat random loss as congestion, so it keeps its
	// rate on lossy paths where Reno collapses.
	CongestionControlBBR
)
