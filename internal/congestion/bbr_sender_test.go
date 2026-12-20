package congestion

import (
	"math/rand/v2"
	"testing"
	"time"

	"github.com/quic-go/quic-go/internal/monotime"
	"github.com/quic-go/quic-go/internal/protocol"
	"github.com/quic-go/quic-go/internal/utils"
)

// simLink is one bottleneck: a rate, a round trip, a drop-tail queue and
// random loss. It sends as fast as the sender allows and returns the
// goodput in bytes per second.
type simLink struct {
	rate   float64 // bytes per second
	rtt    time.Duration
	queue  protocol.ByteCount
	loss   float64
	length time.Duration
	// quiet, if set, is how long the sender first sends one packet every
	// 50 ms, as a link carrying only keepalives and requests would, before
	// it always has data. Goodput is measured after it.
	quiet time.Duration
}

type simAck struct {
	at monotime.Time
	pn protocol.PacketNumber
}

func (l simLink) run(t *testing.T, makeSender func(*utils.RTTStats, func() monotime.Time) SendAlgorithm) float64 {
	t.Helper()
	const size = protocol.ByteCount(1252)
	rng := rand.New(rand.NewPCG(1, 2))
	rtt := utils.NewRTTStats()
	now := monotime.Time(1)
	s := makeSender(rtt, func() monotime.Time { return now })
	var (
		pn          protocol.PacketNumber
		inFlight    protocol.ByteCount
		sentAt      = map[protocol.PacketNumber]monotime.Time{}
		lost        = map[protocol.PacketNumber]bool{}
		acks        []simAck
		linkFree    monotime.Time
		delivered   protocol.ByteCount
		largestAck  protocol.PacketNumber = -1
		pendingLoss []protocol.PacketNumber
		bulkStart   protocol.ByteCount = -1
	)
	bulk := now.Add(l.quiet)
	end := bulk.Add(l.length)
	var nextQuiet monotime.Time
	step := 50 * time.Microsecond
	for now.Before(end) {
		// acks due
		for len(acks) > 0 && !acks[0].at.After(now) {
			a := acks[0]
			acks = acks[1:]
			prior := inFlight
			rtt.UpdateRTT(now.Sub(sentAt[a.pn]), 0)
			s.OnPacketAcked(a.pn, prior)
			inFlight -= size
			delete(sentAt, a.pn)
			delivered += size
			largestAck = max(largestAck, a.pn)
			s.MaybeExitSlowStart()
			// packet-threshold loss detection
			for len(pendingLoss) > 0 && pendingLoss[0]+3 <= largestAck {
				p := pendingLoss[0]
				pendingLoss = pendingLoss[1:]
				s.OnCongestionEvent(p)
				inFlight -= size
				delete(sentAt, p)
			}
		}
		// sends
		for s.CanSend(inFlight) && s.HasPacingBudget(now) {
			if now.Before(bulk) {
				if now.Before(nextQuiet) {
					break
				}
				nextQuiet = now.Add(50 * time.Millisecond)
			} else if delivered > 0 && bulkStart < 0 {
				bulkStart = delivered
			}
			s.OnPacketSent(now, pn, size, true)
			sentAt[pn] = now
			inFlight += size
			queued := protocol.ByteCount(0)
			if linkFree.After(now) {
				queued = protocol.ByteCount(float64(linkFree.Sub(now)) / float64(time.Second) * l.rate)
			}
			switch {
			case queued > l.queue, rng.Float64() < l.loss:
				lost[pn] = true
				pendingLoss = append(pendingLoss, pn)
			default:
				start := max(now, linkFree)
				linkFree = start.Add(time.Duration(float64(size) / l.rate * float64(time.Second)))
				acks = append(acks, simAck{at: linkFree.Add(l.rtt), pn: pn})
			}
			pn++
		}
		now = now.Add(step)
	}
	t.Logf("sent %d packets, %.2f%% dropped", pn, 100*float64(len(lost))/float64(max(pn, 1)))
	return float64(delivered-max(bulkStart, 0)) / l.length.Seconds()
}

func TestBBR_LossyLink_KeepsRate(t *testing.T) {
	const mbit = 1e6 / 8
	tests := []struct {
		name    string
		link    simLink
		minBBR  float64 // share of the link rate BBR must reach
		minGain float64 // BBR's goodput over Reno's
	}{
		{"clean", simLink{rate: 200 * mbit, rtt: 20 * time.Millisecond, queue: 256 << 10, length: 10 * time.Second}, 0.85, 0.9},
		{"1% loss", simLink{rate: 200 * mbit, rtt: 20 * time.Millisecond, queue: 256 << 10, loss: 0.01, length: 10 * time.Second}, 0.75, 3},
		{"shallow queue", simLink{rate: 200 * mbit, rtt: 20 * time.Millisecond, queue: 32 << 10, length: 10 * time.Second}, 0.75, 1.05},
		{"quiet before a transfer", simLink{rate: 200 * mbit, rtt: 50 * time.Millisecond, queue: 512 << 10, quiet: 5 * time.Second, length: 10 * time.Second}, 0.85, 0.9},
		{"long path, 0.5% loss", simLink{rate: 100 * mbit, rtt: 80 * time.Millisecond, queue: 512 << 10, loss: 0.005, length: 15 * time.Second}, 0.7, 3},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			bbr := tt.link.run(t, func(r *utils.RTTStats, now func() monotime.Time) SendAlgorithm {
				return newBBRSender(r, 1252, nil, now)
			})
			reno := tt.link.run(t, func(r *utils.RTTStats, _ func() monotime.Time) SendAlgorithm {
				return NewRenoSender(r, 1252, nil)
			})
			t.Logf("link %.0f Mbit/s: bbr %.1f, reno %.1f Mbit/s", tt.link.rate/mbit, bbr/mbit, reno/mbit)
			if bbr < tt.minBBR*tt.link.rate {
				t.Errorf("bbr reached %.1f Mbit/s, want at least %.0f%% of %.0f", bbr/mbit, tt.minBBR*100, tt.link.rate/mbit)
			}
			if bbr < tt.minGain*reno {
				t.Errorf("bbr %.1f Mbit/s against reno %.1f: want at least %.1fx", bbr/mbit, reno/mbit, tt.minGain)
			}
		})
	}
}
