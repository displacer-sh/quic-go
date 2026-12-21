# displacer's quic-go

A fork of [quic-go](https://github.com/quic-go/quic-go) for
[displacer](https://displacer.sh), which carries each link between two
machines over one QUIC connection that moves between a relay and direct
UDP paths. It adds two things on top of the upstream release it's
branched from, and nothing else:

- **`Config.CongestionControl`**, with `CongestionControlBBR`: BBR (v1),
  in `internal/congestion/bbr_*.go`. Reno, the default, takes a lost
  packet as congestion and grows back by one packet a round trip, so a
  path with a little random loss (Wi-Fi, a home line that drops UDP above
  some rate) holds it far below the path's speed. BBR paces at the
  bandwidth it measures instead. The simulation in
  `internal/congestion/bbr_sender_test.go` shows the difference: at 1%
  loss on a 200 Mbit/s, 20 ms path, BBR moves 196 Mbit/s and Reno 10.
  Beyond BBR v1 it takes v2's rule that a round losing more than 5% (v2 says 2%) ends
  Startup or a probe, its pacer catches up after a late timer by up to
  5 ms, and the connection tells it when it runs out of data
  (`OnAppLimited`), so samples from a quiet link don't end Startup.
- **`Conn.ResetPathMTU`**: drops back to the initial packet size and runs
  path MTU discovery again. A `net.PacketConn` that moves the connection
  to another path, which QUIC can't see, calls it so the larger size the
  old path carried can't silently black-hole the new one.

Branch `displacer` is upstream's tag plus these commits. Tags are
`vX.Y.Z-displacer.N`.
