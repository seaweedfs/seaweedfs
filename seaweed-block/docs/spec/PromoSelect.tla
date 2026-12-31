---------------------------- MODULE PromoSelect ----------------------------
(* PromoSelect: which replica a failover may promote.

   Before the fix, the master's fenced decision
   (core/host/master/product_loop.go fencedDecision) counted the fenced
   answers, took the highest DurableLSN by number, and allowed a ready
   holder of it. The epoch-table row at that end (LastDataEpoch) was carried
   as evidence but not compared. A replica's readiness (ReplicaReady) is its
   own engine state at the current line, not a check of its data against the
   primary's.

   Rows: code_lsn_any_host / rf3_quorum_code reproduce the defect (the
   pre-fix rule); epoch_any_host / rf3_quorum_epoch_any show that comparing
   (last data epoch, LSN) alone is not enough (Raft's figure 8);
   epoch_own_host / rf3_quorum_epoch_own are the fix: pick by (last data
   epoch, LSN), and acknowledge a Sync only through an entry of the
   primary's own epoch (Write of that entry before admission, then Ack).
   rf3_restart_same / rf3_restart_next: with the fix, the primary's machine may
   also lose power and come back. If its new process goes on in the same epoch,
   two processes write that epoch, equal (epoch, LSN) positions hold different
   entries, and an acknowledged write can be lost; if the master continues it at
   the next epoch (continueRestarted), none is.

   Question: with N - K + 1 fenced answers (which meet every K-replica
   acknowledgement set), does picking the highest LSN keep every
   acknowledged write? A replica can hold a longer tail of an older epoch
   that was never acknowledged, while a newer epoch acknowledged a write at
   the same or a lower LSN.

   Rule     "lsn"        highest DurableLSN (the code)
            "epoch_lsn"  highest (last data epoch, then LSN), as Raft's
                         up-to-date rule
   AckRule  "any"        a write counts acknowledged once K replicas hold it
                         at the primary's epoch for that LSN
            "own"        Raft's rule: only through the highest LSN whose
                         entry is of the primary's own epoch and held by K
   Ready    "host"       any answering replica is ready (not a data check)
            "compat"     ready only if its log and the last primary's agree
                         where both have entries
   Restart  "none"       a primary that dies comes back only as a replica
            "same"       it may also come back at once, as the primary of its
                         epoch: its log keeps every write it acknowledged (a
                         Sync waits for its own disk) and may end before any
                         other, which a replica may hold
            "next"       the same, but as the primary of the next epoch

   Nodes 1..5, node 1 the first primary; four replicas, K = 2 (a majority of
   five nodes with the primary), Need = 4 - 2 + 1 = 3. A replica refuses a
   ship that does not extend its log (a divergent replica waits for a
   rebuild, which is not modelled). Logs: LSN -> the epoch and the process of
   the primary that wrote it; the decisions read only the epoch.

   Property: NoAckedLoss: the live primary holds every acknowledged write at
   its epoch.
*)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS Rule, AckRule, Ready, Restart, K, Need, MaxL, MaxE,
          N  \* nodes; RF3 is N = 3 (peerCount 2)

Nodes == 1..N

VARIABLES log, prim, ep, alive, acked, last,
          proc  \* how often a primary restarted: the process that writes now

vars == <<log, prim, ep, alive, acked, last, proc>>

Init == /\ log = [n \in Nodes |-> <<>>] /\ prim = 1 /\ ep = 1
        /\ alive = Nodes /\ acked = {} /\ last = 1 /\ proc = 0

Prefix(a, b) == Len(a) <= Len(b) /\ \A i \in 1..Len(a) : a[i] = b[i]
Agree(a, b) == \A i \in 1..Len(a) : i <= Len(b) => a[i] = b[i]

Write == /\ prim \in alive /\ Len(log[prim]) < MaxL
         /\ log' = [log EXCEPT ![prim] = Append(@, <<ep, proc>>)]
         /\ UNCHANGED <<prim, ep, alive, acked, last, proc>>

\* The primary ships its next entry to a replica whose log it extends.
Ship == /\ prim \in alive
        /\ \E r \in alive \ {prim} :
             /\ Len(log[r]) < Len(log[prim]) /\ Prefix(log[r], log[prim])
             /\ log' = [log EXCEPT ![r] = Append(@, log[prim][Len(log[r]) + 1])]
        /\ UNCHANGED <<prim, ep, alive, acked, last, proc>>

Holders(l) == {r \in Nodes \ {prim} : Len(log[r]) >= l /\ log[r][l] = log[prim][l]}

\* A sync acknowledges LSNs 1..l.
Ack == /\ prim \in alive
       /\ \E l \in 1..Len(log[prim]) :
            /\ Cardinality(Holders(l)) >= K
            /\ AckRule = "own" => log[prim][l][1] = ep
            /\ acked' = acked \cup {<<i, log[prim][i]>> : i \in 1..l}
       /\ UNCHANGED <<log, prim, ep, alive, last, proc>>

Crash == /\ prim \in alive /\ alive' = alive \ {prim}
         /\ UNCHANGED <<log, prim, ep, acked, last, proc>>

Down == /\ \E r \in alive \ {prim} : alive' = alive \ {r}
        /\ UNCHANGED <<log, prim, ep, acked, last, proc>>

Up == /\ \E r \in Nodes \ alive : alive' = alive \cup {r}
      /\ UNCHANGED <<log, prim, ep, acked, last, proc>>

\* The primary's machine loses power and comes back as the primary.
Reboot == /\ Restart # "none" /\ prim \in alive /\ proc < MaxE - 1
          /\ Restart = "next" => ep < MaxE
          /\ \E l \in 0..Len(log[prim]) :
               /\ \A a \in acked : a[1] <= l
               /\ log' = [log EXCEPT ![prim] = SubSeq(@, 1, l)]
          /\ proc' = proc + 1 /\ ep' = IF Restart = "next" THEN ep + 1 ELSE ep
          /\ UNCHANGED <<prim, alive, acked, last>>

LastEp(n) == IF log[n] = <<>> THEN 0 ELSE log[n][Len(log[n])][1]
Better(a, b) == IF Rule = "lsn" THEN Len(log[a]) > Len(log[b])
                ELSE LastEp(a) > LastEp(b) \/ (LastEp(a) = LastEp(b) /\ Len(log[a]) > Len(log[b]))
\* "compat": agreement with the log of the primary being replaced (prim, at
\* decision time).
IsReady(n) == Ready = "host" \/ Agree(log[n], log[prim])

\* The fenced decision: the primary is gone; Need replicas answer; a ready
\* holder of the best end becomes primary at the next epoch.
Promote == /\ prim \notin alive /\ ep < MaxE
           /\ LET C == alive \ {prim} IN
              /\ Cardinality(C) >= Need
              /\ \E t \in C :
                   /\ \A c \in C : ~Better(c, t)
                   /\ IsReady(t)
                   /\ prim' = t /\ last' = prim /\ ep' = ep + 1
           /\ UNCHANGED <<log, alive, acked, proc>>

Next == Write \/ Ship \/ Ack \/ Crash \/ Down \/ Up \/ Promote \/ Reboot
Spec == Init /\ [][Next]_vars

NoAckedLoss == prim \in alive =>
  \A a \in acked : Len(log[prim]) >= a[1] /\ log[prim][a[1]] = a[2]
=============================================================================
