----------------------- MODULE ReplicaPrefixFloor -----------------------
EXTENDS Integers, TLC
CONSTANTS UseFloor, CertifiedOnly, LiveNeedsTable
VARIABLES data, seen, versions, durable, prefix, table
vars == <<data, seen, versions, durable, prefix, table>>
Addr(n) == IF n = 2 THEN 2 ELSE 1
Max(a,b) == IF a > b THEN a ELSE b
Covered(p) == \A n \in 1..p : data[Addr(n)] >= n
Last == Max(data[1],data[2])
Init == /\ data = [i \in 1..2 |-> 0] /\ seen = data /\ versions = data
        /\ durable = 0 /\ prefix = 0 /\ table = TRUE
\* table: the epoch table is valid. A recovery makes it invalid before its first
\* entry, and valid again only over a store that holds every entry up to its last.
BeginRecovery == table /\ table' = FALSE /\ UNCHANGED <<data,seen,versions,durable,prefix>>
EndRecovery == ~table /\ Covered(Last) /\ table' = TRUE /\ UNCHANGED <<data,seen,versions,durable,prefix>>
Apply(n) == LET i == Addr(n)
                threshold == Max(versions[i], IF UseFloor THEN prefix ELSE 0)
            IN /\ ~table
               /\ data' = IF n > threshold THEN [data EXCEPT ![i] = n] ELSE data
               /\ seen' = [seen EXCEPT ![i] = Max(@,n)]
               /\ versions' = IF n > threshold THEN [versions EXCEPT ![i] = n] ELSE versions
               /\ UNCHANGED <<durable,prefix,table>>
\* A live entry lands at the store's next LSN. The store holds every entry below
\* it when the table is valid, so none of them keeps a version.
Live(n) == /\ (table \/ ~LiveNeedsTable) /\ n = Last + 1
           /\ data' = [data EXCEPT ![Addr(n)] = n]
           /\ seen' = [seen EXCEPT ![Addr(n)] = Max(@,n)]
           /\ versions' = [i \in 1..2 |-> 0]
           /\ prefix' = n
           /\ UNCHANGED <<durable,table>>
Sync == /\ durable' = Max(durable, Last)
        /\ UNCHANGED <<data,seen,versions,prefix,table>>
Certify(p) == /\ p > prefix /\ p <= durable
              /\ (~CertifiedOnly \/ Covered(p))
              /\ prefix' = p
              /\ versions' = [i \in 1..2 |-> IF versions[i] <= p THEN 0 ELSE versions[i]]
              /\ UNCHANGED <<data,seen,durable,table>>
\* Session changes, disconnects and Sync do not certify.
RestartSession == UNCHANGED vars
Next == (\E n \in 1..4 : Apply(n) \/ Live(n) \/ Certify(n)) \/ Sync
        \/ BeginRecovery \/ EndRecovery \/ RestartSession
Spec == Init /\ [][Next]_vars
NoRegression == data = seen
CertifiedCoverage == Covered(prefix)
OnlySuffix == \A i \in 1..2 : versions[i] = 0 \/ versions[i] > prefix
=============================================================================