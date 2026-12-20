package ackhandler

import (
	"github.com/quic-go/quic-go/internal/congestion"
	"github.com/quic-go/quic-go/internal/protocol"
	"github.com/quic-go/quic-go/internal/utils"
	"github.com/quic-go/quic-go/qlogwriter"
)

// A SentPacketHandlerOption changes how a SentPacketHandler is built.
type SentPacketHandlerOption func(*sentPacketHandlerOptions)

type sentPacketHandlerOptions struct {
	bbr bool
}

// WithBBR makes the handler use BBR instead of Reno.
func WithBBR() SentPacketHandlerOption {
	return func(o *sentPacketHandlerOptions) { o.bbr = true }
}

func (o sentPacketHandlerOptions) newCongestion(
	rttStats *utils.RTTStats,
	initialMaxDatagramSize protocol.ByteCount,
	qlogger qlogwriter.Recorder,
) congestion.SendAlgorithm {
	if o.bbr {
		return congestion.NewBBRSender(rttStats, initialMaxDatagramSize, qlogger)
	}
	return congestion.NewRenoSender(rttStats, initialMaxDatagramSize, qlogger)
}
