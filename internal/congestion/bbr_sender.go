package congestion

import (
	"time"

	"github.com/quic-go/quic-go/internal/monotime"
	"github.com/quic-go/quic-go/internal/protocol"
	"github.com/quic-go/quic-go/internal/utils"
	"github.com/quic-go/quic-go/qlog"
	"github.com/quic-go/quic-go/qlogwriter"
)

// BBR (v1), after draft-cardwell-iccrg-bbr-congestion-control-00 and
// draft-cheng-iccrg-delivery-rate-estimation-00. It paces at the bottleneck
// bandwidth it measures and keeps about two bandwidth-delay products in
// flight. Unlike Reno it doesn't treat a lost packet as congestion, so random
// loss on a path (Wi-Fi, a policer, a shallow queue) doesn't hold it far
// below what the path can carry.
const (
	bbrStartupGain      = 2.885 // 2/ln(2): doubles the rate every round
	bbrDrainGain        = 1 / bbrStartupGain
	bbrCwndGain         = 2.0
	bbrBwRounds         = 10 // the bandwidth filter's window, in rounds
	bbrMinRTTWindow     = 10 * time.Second
	bbrProbeRTTDuration = 200 * time.Millisecond
	bbrMinCwndPackets   = 4
	bbrFullBwGrowth     = 1.25
	bbrFullBwRounds     = 3
	// A round that loses more than bbrLossThresh of what it sent, in at
	// least bbrLossEvents packets, is too much (BBR v2's rule, with v2's
	// 2% raised to 5%): Startup ends, and ProbeBW stops probing up.
	// Without it, a bottleneck that drops rather than queues (a receiver
	// falling behind, a policer) left Startup sending at nearly three
	// times the rate it delivered. At 2%, a path that drops 5% of packets
	// at random ended every probe and ran a third slower in displacer's
	// lab; at 5% and 10% a shallow bottleneck and a clean path did no
	// worse, and with no rule at all both did.
	bbrLossThresh = 0.05
	bbrLossEvents = 8
	// bbrPacingBurst is how far the pacer may catch up after a late
	// timer. BBR sets its rate from what was delivered, so a pacer that
	// loses the time its timer fired late holds the rate where those
	// losses cancel each probe for more, a few MB/s on a busy machine
	// whose timers fire milliseconds late.
	bbrPacingBurst = 5 * time.Millisecond
	// bbrDefaultRTT stands in for the round trip until there is a sample.
	bbrDefaultRTT = 100 * time.Millisecond
)

var bbrPacingCycle = [...]float64{1.25, 0.75, 1, 1, 1, 1, 1, 1}

type bbrMode int

const (
	bbrStartup bbrMode = iota
	bbrDrain
	bbrProbeBW
	bbrProbeRTT
)

// bbrPacket is what the sender remembers about a packet in flight, to
// measure the delivery rate when it's acknowledged.
type bbrPacket struct {
	sent          monotime.Time
	size          protocol.ByteCount
	delivered     protocol.ByteCount // c.delivered when it was sent
	deliveredTime monotime.Time
	firstSent     monotime.Time
	appLimited    bool // sent while the sender had less to send than it was allowed
}

type bbrSender struct {
	rttStats        *utils.RTTStats
	pacer           *pacer
	maxDatagramSize protocol.ByteCount
	now             func() monotime.Time

	mode  bbrMode
	cwnd  protocol.ByteCount
	prior protocol.ByteCount // cwnd before ProbeRTT

	// delivery rate estimation
	inFlight      protocol.ByteCount
	delivered     protocol.ByteCount
	deliveredTime monotime.Time
	firstSent     monotime.Time
	packets       map[protocol.PacketNumber]bbrPacket
	// appLimitedUntil, if set, is c.delivered once the packets sent while
	// the sender ran out of data are delivered: rate samples until then
	// measure the application, not the path.
	appLimitedUntil protocol.ByteCount

	// rounds: a round ends when a packet sent after the previous round ended is acked
	round          uint64
	nextRoundStart protocol.ByteCount
	// this round's deliveries and losses
	roundDelivered, roundLost protocol.ByteCount
	roundLosses               int

	bw bwFilter // max delivery rate over bbrBwRounds rounds

	minRTT      time.Duration
	minRTTStamp monotime.Time

	fullBw          bandwidth
	fullBwRounds    int
	lastFullBwRound uint64
	filledPipe      bool

	cycleIndex int
	cycleStart monotime.Time

	probeRTTDone  monotime.Time
	probeRTTRound uint64

	lastState qlog.CongestionState
	qlogger   qlogwriter.Recorder
}

var _ SendAlgorithm = &bbrSender{}

// NewBBRSender makes a new BBR sender.
func NewBBRSender(rttStats *utils.RTTStats, initialMaxDatagramSize protocol.ByteCount, qlogger qlogwriter.Recorder) *bbrSender {
	return newBBRSender(rttStats, initialMaxDatagramSize, qlogger, monotime.Now)
}

func newBBRSender(rttStats *utils.RTTStats, mds protocol.ByteCount, qlogger qlogwriter.Recorder, now func() monotime.Time) *bbrSender {
	c := &bbrSender{
		rttStats:        rttStats,
		pacer:           &pacer{maxDatagramSize: mds, burst: bbrPacingBurst},
		maxDatagramSize: mds,
		now:             now,
		cwnd:            initialCongestionWindow * mds,
		packets:         map[protocol.PacketNumber]bbrPacket{},
		qlogger:         qlogger,
	}
	if qlogger != nil {
		c.lastState = qlog.CongestionStateSlowStart
		qlogger.RecordEvent(qlog.CongestionStateUpdated{State: qlog.CongestionStateSlowStart})
	}
	return c
}

func (c *bbrSender) TimeUntilSend() monotime.Time { return c.pacer.TimeUntilSend(c.pacingRate()) }

func (c *bbrSender) HasPacingBudget(now monotime.Time) bool {
	return c.pacer.Budget(now, c.pacingRate()) >= c.maxDatagramSize
}

func (c *bbrSender) CanSend(bytesInFlight protocol.ByteCount) bool { return bytesInFlight < c.cwnd }

func (c *bbrSender) GetCongestionWindow() protocol.ByteCount { return c.cwnd }

// MaybeExitSlowStart does nothing: BBR leaves Startup when the measured
// bandwidth stops growing, not on RTT increases.
func (c *bbrSender) MaybeExitSlowStart() {}

func (c *bbrSender) OnSpuriousLoss(protocol.PacketNumber) {}

func (c *bbrSender) SetMaxDatagramSize(s protocol.ByteCount) {
	atMin := c.cwnd <= c.minCwnd()
	c.maxDatagramSize = s
	c.pacer.SetMaxDatagramSize(s)
	if atMin || c.cwnd < c.minCwnd() {
		c.cwnd = c.minCwnd()
	}
}

func (c *bbrSender) OnPacketSent(sent monotime.Time, pn protocol.PacketNumber, size protocol.ByteCount, retransmittable bool) {
	c.pacer.SentPacket(sent, size, c.pacingRate())
	if !retransmittable {
		return
	}
	if c.inFlight == 0 {
		c.firstSent, c.deliveredTime = sent, sent
	}
	if old, ok := c.packets[pn]; ok { // a packet number reused in another space
		c.inFlight -= old.size
	}
	c.packets[pn] = bbrPacket{sent: sent, size: size, delivered: c.delivered, deliveredTime: c.deliveredTime,
		firstSent: c.firstSent, appLimited: c.appLimitedUntil != 0}
	c.inFlight += size
}

// OnAppLimited marks what's in flight, and what's sent until it's
// delivered, as sent while the sender had nothing more to send.
func (c *bbrSender) OnAppLimited() {
	if c.inFlight < c.cwnd {
		c.appLimitedUntil = max(c.delivered+c.inFlight, 1)
	}
}

// OnCongestionEvent forgets a lost packet. BBR doesn't cut its rate for it.
func (c *bbrSender) OnCongestionEvent(pn protocol.PacketNumber) {
	if p, ok := c.packets[pn]; ok {
		delete(c.packets, pn)
		c.inFlight -= p.size
		c.roundLost += p.size
		c.roundLosses++
	}
}

func (c *bbrSender) OnPacketAcked(pn protocol.PacketNumber, _ protocol.ByteCount) {
	p, ok := c.packets[pn]
	if !ok {
		return
	}
	now := c.now()
	delete(c.packets, pn)
	c.inFlight -= p.size
	c.delivered += p.size
	c.deliveredTime = now
	c.firstSent = p.sent
	if c.appLimitedUntil != 0 && c.delivered > c.appLimitedUntil {
		c.appLimitedUntil = 0
	}

	c.roundDelivered += p.size
	if p.delivered >= c.nextRoundStart {
		c.endRound(now)
		c.round++
		c.nextRoundStart = c.delivered
	}
	expired := c.minRTT > 0 && now.Sub(c.minRTTStamp) > bbrMinRTTWindow
	if rtt := now.Sub(p.sent); rtt > 0 && (c.minRTT == 0 || rtt <= c.minRTT || expired) {
		c.minRTT, c.minRTTStamp = rtt, now
	}
	if expired && c.mode != bbrProbeRTT {
		c.enterProbeRTT(now)
	}
	interval := max(p.sent.Sub(p.firstSent), now.Sub(p.deliveredTime))
	if interval > 0 && interval >= c.minRTT/2 {
		// An app-limited sample only counts when it beats the estimate.
		if bw := bandwidthFromDelta(c.delivered-p.delivered, interval); !p.appLimited || bw >= c.bw.max() {
			c.bw.update(c.round, bw)
		}
	}
	if !p.appLimited {
		c.checkFullPipe()
	}
	c.updateModel(now)
	c.updateCwnd(p.size)
	c.prune(now)
}

// prune forgets packets that will never be acked or reported lost (MTU
// probes whose loss isn't reported) once they're long overdue.
func (c *bbrSender) prune(now monotime.Time) {
	if len(c.packets) < 64 {
		return
	}
	limit := 4*c.rtt() + time.Second
	for pn, p := range c.packets {
		if now.Sub(p.sent) > limit {
			delete(c.packets, pn)
			c.inFlight -= p.size
		}
	}
}

func (c *bbrSender) rtt() time.Duration {
	if c.minRTT > 0 {
		return c.minRTT
	}
	if s := c.rttStats.SmoothedRTT(); s > 0 {
		return s
	}
	return bbrDefaultRTT
}

// bdp is one bandwidth-delay product, or 0 before the first sample.
func (c *bbrSender) bdp() protocol.ByteCount {
	bw := c.bw.max()
	if bw == 0 || c.minRTT == 0 {
		return 0
	}
	return protocol.ByteCount(uint64(bw/bytesPerSecond) * uint64(c.minRTT) / uint64(time.Second))
}

func (c *bbrSender) minCwnd() protocol.ByteCount { return bbrMinCwndPackets * c.maxDatagramSize }

func (c *bbrSender) maxCwnd() protocol.ByteCount {
	return protocol.MaxCongestionWindowPackets * c.maxDatagramSize
}
