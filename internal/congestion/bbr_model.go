package congestion

import (
	"github.com/quic-go/quic-go/internal/monotime"
	"github.com/quic-go/quic-go/internal/protocol"
	"github.com/quic-go/quic-go/qlog"
)

// bwFilter keeps the highest delivery rate of each of the last bbrBwRounds
// rounds.
type bwFilter struct {
	rounds [bbrBwRounds]uint64
	rates  [bbrBwRounds]bandwidth
}

func (f *bwFilter) update(round uint64, bw bandwidth) {
	i := round % bbrBwRounds
	if f.rounds[i] != round {
		f.rounds[i], f.rates[i] = round, 0
	}
	f.rates[i] = max(f.rates[i], bw)
	// drop rounds that fell out of the window
	for j := range f.rounds {
		if round-f.rounds[j] >= bbrBwRounds {
			f.rates[j] = 0
		}
	}
}

func (f *bwFilter) max() bandwidth {
	var m bandwidth
	for _, r := range f.rates {
		m = max(m, r)
	}
	return m
}

func (c *bbrSender) pacingGain() float64 {
	switch c.mode {
	case bbrStartup:
		return bbrStartupGain
	case bbrDrain:
		return bbrDrainGain
	case bbrProbeBW:
		return bbrPacingCycle[c.cycleIndex]
	}
	return 1
}

func (c *bbrSender) pacingRate() bandwidth {
	bw := c.bw.max()
	if bw == 0 {
		// no sample yet: the initial window over the round trip, as Startup
		return bandwidth(float64(bandwidthFromDelta(c.cwnd, c.rtt())) * bbrStartupGain)
	}
	return max(bandwidth(float64(bw)*c.pacingGain()), bandwidthFromDelta(c.minCwnd(), c.rtt()))
}

// updateModel moves between BBR's modes after an ack.
func (c *bbrSender) updateModel(now monotime.Time) {
	switch c.mode {
	case bbrStartup:
		if c.filledPipe {
			c.mode = bbrDrain
			c.maybeQlogStateChange(qlog.CongestionStateCongestionAvoidance)
		}
	case bbrProbeBW:
		if now.Sub(c.cycleStart) > c.rtt() {
			c.cycleIndex = (c.cycleIndex + 1) % len(bbrPacingCycle)
			c.cycleStart = now
		}
	case bbrProbeRTT:
		if c.probeRTTDone.IsZero() && c.inFlight <= c.minCwnd() {
			c.probeRTTDone = now.Add(bbrProbeRTTDuration)
			c.probeRTTRound = c.round + 1
		}
		if !c.probeRTTDone.IsZero() && now.After(c.probeRTTDone) && c.round >= c.probeRTTRound {
			c.minRTTStamp = now
			c.cwnd = max(c.cwnd, c.prior)
			c.leaveToBW(now)
		}
	}
	if c.mode == bbrDrain && c.inFlight <= c.bdp() {
		c.leaveToBW(now)
	}
}

func (c *bbrSender) leaveToBW(now monotime.Time) {
	if !c.filledPipe {
		c.mode = bbrStartup
		c.maybeQlogStateChange(qlog.CongestionStateSlowStart)
		return
	}
	c.mode = bbrProbeBW
	c.cycleIndex = int(now) % len(bbrPacingCycle)
	if c.cycleIndex == 1 { // don't start by draining
		c.cycleIndex = 2
	}
	c.cycleStart = now
	c.maybeQlogStateChange(qlog.CongestionStateCongestionAvoidance)
}

func (c *bbrSender) enterProbeRTT(monotime.Time) {
	c.prior = c.cwnd
	c.mode = bbrProbeRTT
	c.probeRTTDone = 0
	c.maybeQlogStateChange(qlog.CongestionStateRecovery)
}

// endRound looks at the round's loss and starts counting the next one.
func (c *bbrSender) endRound(now monotime.Time) {
	lost, total, n := c.roundLost, c.roundLost+c.roundDelivered, c.roundLosses
	c.roundLost, c.roundDelivered, c.roundLosses = 0, 0, 0
	if n < bbrLossEvents || total == 0 || float64(lost) <= bbrLossThresh*float64(total) {
		return
	}
	switch {
	case !c.filledPipe:
		c.filledPipe = true
	case c.mode == bbrProbeBW && bbrPacingCycle[c.cycleIndex] > 1:
		c.cycleIndex = (c.cycleIndex + 1) % len(bbrPacingCycle) // on to draining
		c.cycleStart = now
	}
}

// checkFullPipe ends Startup once the bandwidth has grown by less than 25%
// for bbrFullBwRounds rounds in a row.
func (c *bbrSender) checkFullPipe() {
	if c.filledPipe || c.round == c.lastFullBwRound {
		return
	}
	c.lastFullBwRound = c.round
	bw := c.bw.max()
	if float64(bw) >= float64(c.fullBw)*bbrFullBwGrowth {
		c.fullBw, c.fullBwRounds = bw, 0
		return
	}
	c.fullBwRounds++
	if c.fullBwRounds >= bbrFullBwRounds {
		c.filledPipe = true
	}
}

// updateCwnd moves the window toward two bandwidth-delay products.
func (c *bbrSender) updateCwnd(acked protocol.ByteCount) {
	if c.mode == bbrProbeRTT {
		c.cwnd = c.minCwnd()
		return
	}
	target := protocol.ByteCount(float64(c.bdp())*bbrCwndGain) + 3*c.maxDatagramSize
	switch {
	case c.filledPipe:
		c.cwnd = min(c.cwnd+acked, target)
	case c.cwnd < target || c.delivered < initialCongestionWindow*c.maxDatagramSize:
		c.cwnd += acked
	}
	c.cwnd = min(max(c.cwnd, c.minCwnd()), c.maxCwnd())
}

func (c *bbrSender) maybeQlogStateChange(s qlog.CongestionState) {
	if c.qlogger == nil || s == c.lastState {
		return
	}
	c.qlogger.RecordEvent(qlog.CongestionStateUpdated{State: s})
	c.lastState = s
}
