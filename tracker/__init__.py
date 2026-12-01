"""Outcome-tracker core — pure, I/O-free, no OpenBB.

The spine of the commercial vision (`docs/vision.md` §5): every GO the engine issues is
followed to its own barrier, automatically, and the resulting record is **tamper-evident**.

Two modules, both pure so they are unit-testable without providers or the network:

  * `chain`     — canonical serialization + the hash chain that makes the ledger
                  tamper-evident. An edited row breaks every hash after it.
  * `lifecycle` — turning an issued signal into tracked positions (two fill models),
                  the breakeven-at-T1 rule, the vertical-barrier timeouts, and the
                  mapping from a terminal status to a labeled outcome row.

The lifecycle *state machine itself* is deliberately NOT here — it is
`services.entry_monitor._next_status`, already live and test-pinned. One implementation,
two callers; a second copy of "has price reached this level" is exactly the class of bug
that had the entry chip and the MTF row giving opposite answers four lines apart.
"""
