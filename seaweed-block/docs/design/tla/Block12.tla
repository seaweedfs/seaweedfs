------------------------------ MODULE Block12 ------------------------------
(* The one small check for Seaweed Block 1.2.                              *)
(* One volume V with a single block, one fork W of V, hosts A and B, one   *)
(* operator. Every record write and every object step is its own message.  *)
(* An object is named <<session, value>>; a session is named by the g its  *)
(* begin write produces. Every cut uploads its one block under its name.   *)
EXTENDS Integers, FiniteSets, TLC

CONSTANTS MaxW, MaxCut, MaxClean, CapB,
          SwV1, SwV2, SwV4, SwV5, SwV6, SwV7, SwV8,
          SwV9, SwV9Vol, SwV10, SwV11,
          SwDraw,   \* a prepared copy is named by a fresh draw (F8's wrong variant)
          SwN1,     \* a commit is sent with no session-open check
          SwN2,     \* a reader takes an unreadable snapshot root as empty
          SwN3,     \* a commit may reference another session's object
          SwN4,     \* the store hands out a version g a second time
          Feat  \* scenario: which of crash, move, restore, clean, snap, fork,
                 \* del, down, dup may happen at all

F(f) == f \in Feat
Hosts == {"A", "B"}
Vals  == 0..2
PubIdle == [ph |-> "idle", sid |-> 0, bv |-> 0, bp |-> 0, fin |-> FALSE,
            sync |-> FALSE, lwh |-> 0, lwp |-> 0]
WkIdle == [ph |-> "idle", o |-> 0, sid |-> 0]
ClIdle == [ph |-> "idle", g |-> 0, aid |-> 0, keep |-> {}]   \* the view read
TgIdle == [ph |-> "none", k |-> "none", eg |-> 0]
PdIdle == [wid |-> 0, k |-> "none", eg |-> 0]
NoCopy == [id |-> 0, val |-> 0, dur |-> 0, pos |-> 0, dpos |-> 0, h |-> 0]

VARIABLES head, obj, whead, storeUp,
          up, inc, srv, gl, sl, cp, kp, pend, pub, wk, cl, tg, fk,
          msgs, opr, gh

vars == <<head, obj, whead, storeUp, up, inc, srv, gl, sl, cp, kp, pend,
          pub, wk, cl, tg, fk, msgs, opr, gh>>

Init ==
  /\ head = [st |-> "Live", hst |-> "A", cid |-> 1, inc |-> 1, g |-> 1,
             h |-> 0, val |-> 0, vs |-> 1, pos |-> 0, act |-> "idle",
             aid |-> 0, sx |-> FALSE, sv |-> 0, ss |-> 0, sd |-> FALSE]
  /\ obj = {<<1, 0>>}   \* written by the create, which produced g = 1
  /\ whead = [ex |-> FALSE, val |-> 0, s |-> 0]
  /\ storeUp = TRUE
  /\ up = [x \in Hosts |-> TRUE]
  /\ inc = [x \in Hosts |-> 1]
  /\ srv = [x \in Hosts |-> x = "A"]
  /\ gl = [x \in Hosts |-> TRUE]
  /\ sl = [x \in Hosts |-> TRUE]
  /\ cp = [x \in Hosts |-> IF x = "A" THEN [NoCopy EXCEPT !.id = 1] ELSE NoCopy]
  /\ kp = [x \in Hosts |-> 0]
  /\ pend = [x \in Hosts |-> PdIdle]
  /\ pub = [x \in Hosts |-> PubIdle]
  /\ wk = [x \in Hosts |-> WkIdle]
  /\ cl = [x \in Hosts |-> ClIdle]
  /\ tg = [x \in Hosts |-> TgIdle]
  /\ fk = [x \in Hosts |-> "none"]
  /\ msgs = {}
  /\ opr = [g |-> 0, sv |-> 0, sp |-> 0, tgt |-> "A", used |-> FALSE]
  /\ gh = [truth |-> 0, badRead |-> FALSE, badWrite |-> FALSE,
           badSeed |-> FALSE, badRestore |-> FALSE, badSync |-> FALSE,
           ah |-> "A", ai |-> 1, lwh |-> 0, lwp |-> 0, acc |-> {},
           nW |-> 0, nCut |-> 0, nClean |-> 0, crashed |-> {},
           nRestore |-> 0, nMove |-> 0, nSnap |-> 0, nFork |-> 0,
           nDel |-> 0, nDup |-> 0, nDown |-> 0, nFence |-> 0,
           nid |-> [x \in Hosts |-> 1],
           opActs |-> 0, rt |-> "none", w1 |-> FALSE, w2 |-> FALSE, w3 |-> FALSE,
           w4 |-> FALSE, w5 |-> FALSE, w6 |-> FALSE, w7 |-> FALSE,
           back |-> FALSE]

---------------------------------------------------------------------------
(* Helpers *)

(* Ids are only ever compared for equality. Each host draws its own: even  *)
(* numbers for A, odd for B, 1 for the initial copy and object, so no id   *)
(* repeats. Only record writes carry an id, a version and an incarnation;  *)
(* identical object requests are one message. An object request names its  *)
(* object by (sid, o); a commit names its root's object by (sid, v).       *)
Nid(x) == 2 * gh.nid[x] + (IF x = "A" THEN 0 ELSE 1)

Msg(t, k, x) == [t |-> t, k |-> k, snd |-> x,
                 inc |-> IF t = "R" THEN inc[x] ELSE 0,
                 eg |-> IF t = "R" THEN head.g ELSE 0,
                 wid |-> IF t = "R" THEN Nid(x) ELSE 0,
                 o |-> 0, sid |-> 0,
                 v |-> 0, p |-> 0, f1 |-> FALSE, f2 |-> FALSE, cid |-> 0]

CanStore(x) == up[x] /\ sl[x] /\ storeUp

Mine(x) == /\ head.st = "Live" /\ head.hst = x /\ head.cid = cp[x].id
           /\ (SwV7 \/ head.inc = inc[x])

Holder(x) == srv[x] /\ CanStore(x) /\ Mine(x)

IdleProg(x) == /\ pend[x].wid = 0 /\ pub[x].ph = "idle" /\ cl[x].ph = "idle"
               /\ tg[x].ph = "none" /\ fk[x] = "none"

RestartCond(x) == /\ head.st = "Live" /\ head.hst = x
                  /\ head.cid = cp[x].id /\ cp[x].dpos >= head.pos

HolderKinds == {"begin", "commit", "abort", "restart",
                "depreg", "snapdel", "delvol", "deleted"}

Accept(m) == m.eg = head.g \/ (m.k = "restore" /\ SwV8 /\ m.eg = 0)

Apply(m) ==
  LET b == [head EXCEPT !.g = head.g + 1] IN
  CASE m.k = "begin"   -> [b EXCEPT !.act = "pub", !.aid = m.sid]
    [] m.k = "commit"  -> [b EXCEPT !.val = m.v, !.vs = m.sid, !.pos = m.p,
                                    !.act = "idle", !.aid = 0,
                                    !.st = IF m.f1 THEN "Detached" ELSE head.st,
                                    !.sx = head.sx \/ m.f2,
                                    !.sv = IF m.f2 THEN m.v ELSE head.sv,
                                    !.ss = IF m.f2 THEN m.sid ELSE head.ss]
    [] m.k = "abort"   -> [b EXCEPT !.act = "idle", !.aid = 0]
    [] m.k = "restart" -> [b EXCEPT !.inc = m.inc, !.act = "idle", !.aid = 0]
    [] m.k = "claim"   -> [b EXCEPT !.st = "Live", !.hst = m.snd,
                                    !.cid = m.cid, !.inc = m.inc]
    [] m.k = "restore" -> [b EXCEPT !.st = "Live", !.hst = m.snd,
                                    !.cid = m.cid, !.inc = m.inc,
                                    !.h = head.h + 1, !.act = "idle",
                                    !.aid = 0]
    [] m.k = "depreg"  -> [b EXCEPT !.sd = TRUE]
    [] m.k = "snapdel" -> [b EXCEPT !.sx = FALSE]
    [] m.k = "delvol"  -> [b EXCEPT !.st = "Deleting"]
    [] m.k = "deleted" -> [b EXCEPT !.st = "Deleted"]
    [] OTHER           -> b

OwnObjInFlight(x, ks) == \E m \in msgs : m.t = "O" /\ m.snd = x /\ m.k \in ks
(* Ghost bit f1 of an object request, for W7: sent after the restore by a  *)
(* host that has a local copy and that the record does not name.           *)
Late(x) == head.h > 0 /\ head.hst # x /\ cp[x].id # 0

ResetProg(x) ==
  /\ pend' = [pend EXCEPT ![x] = PdIdle]
  /\ pub' = [pub EXCEPT ![x] = PubIdle]
  /\ cl' = [cl EXCEPT ![x] = ClIdle]
  /\ tg' = [tg EXCEPT ![x] = TgIdle]
  /\ fk' = [fk EXCEPT ![x] = "none"]

---------------------------------------------------------------------------
(* Guest *)

GWrite(x, v) ==
  /\ up[x] /\ srv[x] /\ gl[x] /\ gh.nW < MaxW
  /\ IF SwV11 THEN cp[x].dpos - kp[x] < CapB ELSE cp[x].pos - kp[x] < CapB
  /\ cp' = [cp EXCEPT ![x].val = v, ![x].pos = @ + 1]
  /\ gh' = [gh EXCEPT !.truth = v, !.nW = @ + 1, !.lwh = cp[x].h,
                      !.lwp = cp[x].pos + 1,
                      !.w3 = @ \/ (~storeUp /\ cp[x].pos + 1 - kp[x] = CapB)]
  /\ UNCHANGED <<head, obj, whead, storeUp, up, inc, srv, gl, sl, kp, pend,
                 pub, wk, cl, tg, fk, msgs, opr>>

GFlush(x) ==
  /\ up[x] /\ srv[x] /\ cp[x].dpos # cp[x].pos
  /\ cp' = [cp EXCEPT ![x].dur = cp[x].val, ![x].dpos = cp[x].pos]
  /\ UNCHANGED <<head, obj, whead, storeUp, up, inc, srv, gl, sl, kp, pend,
                 pub, wk, cl, tg, fk, msgs, opr, gh>>

GRead(x) ==   \* a wrong read is recorded; the first right read after a restore is W4
  /\ up[x] /\ srv[x] /\ gl[x]
  /\ \/ cp[x].val # gh.truth /\ ~gh.badRead
     \/ cp[x].val = gh.truth /\ gh.rt = x /\ ~gh.w4
  /\ gh' = IF cp[x].val # gh.truth THEN [gh EXCEPT !.badRead = TRUE]
           ELSE [gh EXCEPT !.w4 = TRUE]
  /\ UNCHANGED <<head, obj, whead, storeUp, up, inc, srv, gl, sl, cp, kp,
                 pend, pub, wk, cl, tg, fk, msgs, opr>>

---------------------------------------------------------------------------
(* Process stop and start *)

Stop(x) ==   \* effect of a crash or a power-off: local unsynced state is lost
  /\ up' = [up EXCEPT ![x] = FALSE]
  /\ srv' = [srv EXCEPT ![x] = FALSE]
  /\ gl' = [gl EXCEPT ![x] = TRUE]
  /\ sl' = [sl EXCEPT ![x] = TRUE]
  /\ cp' = [cp EXCEPT ![x].val = cp[x].dur, ![x].pos = cp[x].dpos]
  /\ wk' = [wk EXCEPT ![x] = WkIdle]
  /\ ResetProg(x)

TruthAfterStop(x) ==   \* the named copy loses its unsynced writes when it stops
  IF head.hst = x /\ head.cid = cp[x].id THEN cp[x].dur ELSE gh.truth

LwpAfterStop(x) ==   \* a write lost with the stop is no longer the caller's claim
  IF head.hst = x /\ head.cid = cp[x].id /\ gh.lwh = cp[x].h
     /\ gh.lwp > cp[x].dpos
  THEN cp[x].dpos ELSE gh.lwp

Crash(x) ==
  /\ up[x] /\ x \notin gh.crashed
  /\ Stop(x)
  /\ gh' = [gh EXCEPT !.crashed = @ \cup {x}, !.truth = TruthAfterStop(x),
                      !.lwp = LwpAfterStop(x)]
  /\ UNCHANGED <<head, obj, whead, storeUp, inc, kp, msgs, opr>>

Start(x) ==
  /\ ~up[x]
  /\ up' = [up EXCEPT ![x] = TRUE]
  /\ inc' = [inc EXCEPT ![x] = @ + 1]
  /\ UNCHANGED <<head, obj, whead, storeUp, srv, gl, sl, cp, kp, pend, pub,
                 wk, cl, tg, fk, msgs, opr, gh>>

OpenRestart(x) ==
  /\ up[x] /\ ~srv[x] /\ CanStore(x) /\ IdleProg(x) /\ cp[x].id # 0
  /\ RestartCond(x)
  /\ IF SwV7
     THEN /\ srv' = [srv EXCEPT ![x] = TRUE]
          /\ kp' = [kp EXCEPT ![x] = head.pos]
          /\ gh' = [gh EXCEPT !.ah = x, !.ai = inc[x]]
          /\ UNCHANGED <<pend, msgs>>
     ELSE /\ msgs' = msgs \cup {Msg("R", "restart", x)}
          /\ pend' = [pend EXCEPT ![x] = [wid |-> Nid(x), k |-> "restart",
                                          eg |-> head.g]]
          /\ gh' = [gh EXCEPT !.nid[x] = @ + 1]
          /\ UNCHANGED <<srv, kp>>
  /\ UNCHANGED <<head, obj, whead, storeUp, up, inc, gl, sl, cp, pub, wk, cl,
                 tg, fk, opr>>

OpenAny(x) ==   \* V1 only: serve without the record naming this host
  /\ SwV1 /\ up[x] /\ ~srv[x] /\ cp[x].id # 0 /\ IdleProg(x)
  /\ srv' = [srv EXCEPT ![x] = TRUE]
  /\ UNCHANGED <<head, obj, whead, storeUp, up, inc, gl, sl, cp, kp, pend,
                 pub, wk, cl, tg, fk, msgs, opr, gh>>

---------------------------------------------------------------------------
(* A host learns the fate of its outstanding record write by reading *)

ObserveOK(x) ==
  LET p == pend[x] IN
  /\ CanStore(x) /\ p.wid # 0 /\ p.wid \in gh.acc
  /\ pend' = [pend EXCEPT ![x] = PdIdle]
  /\ srv' = [srv EXCEPT ![x] = IF p.k \in {"restart", "claim", "restore"}
                                THEN TRUE ELSE @]
  /\ kp' = [kp EXCEPT ![x] = CASE p.k = "restart" -> head.pos
                               [] p.k \in {"claim", "restore"} -> cp[x].pos
                               [] p.k = "commit" -> pub[x].bp
                               [] OTHER -> @]
  /\ pub' = [pub EXCEPT ![x] = CASE p.k = "begin" -> [@ EXCEPT !.ph = "open"]
                                 [] p.k \in {"commit", "abort"} -> PubIdle
                                 [] OTHER -> @]
  /\ tg' = [tg EXCEPT ![x] = IF p.k \in {"claim", "restore"} THEN TgIdle ELSE @]
  /\ fk' = [fk EXCEPT ![x] = CASE p.k = "depreg" ->
                                    IF SwV9 THEN "none" ELSE "tcreate"
                               [] p.k = "snapdel" -> "none"
                               [] p.k = "delvol" -> "sweep"
                               [] p.k = "deleted" -> "none"
                               [] OTHER -> @]
  /\ gh' = [gh EXCEPT
       !.badSync = @ \/ (/\ p.k = "commit" /\ pub[x].sync /\ pub[x].lwp > 0
                         /\ (SwV10 \/ cp[x].h = pub[x].lwh)
                         /\ ~(cp[x].h = pub[x].lwh /\ pub[x].bp >= pub[x].lwp)),
       !.w1 = @ \/ (p.k = "restart" /\ x \in gh.crashed /\ gh.opActs = 0),
       !.w2 = @ \/ (p.k = "claim" /\ \A y \in Hosts : up[y]),
       !.rt = IF p.k = "restore" THEN x ELSE @]
  /\ UNCHANGED <<head, obj, whead, storeUp, up, inc, gl, sl, cp, wk, cl, msgs,
                 opr>>

RetryKinds == HolderKinds \ {"restart"}

ObserveFail(x) ==   \* the write can never land: the version has moved on
  LET p == pend[x] IN
  /\ CanStore(x) /\ p.wid # 0 /\ p.wid \notin gh.acc
  /\ head.g # p.eg /\ ~(p.k = "restore" /\ SwV8)
  /\ IF SwV4 /\ p.k \in RetryKinds
     THEN \* V4: the SAME decision is sent again on the version just read
          /\ msgs' = msgs \cup
               {[Msg("R", p.k, x) EXCEPT
                   !.sid = IF p.k \in {"begin", "commit"} THEN pub[x].sid ELSE 0,
                   !.v = pub[x].bv, !.p = pub[x].bp, !.f1 = pub[x].fin]}
          /\ pend' = [pend EXCEPT ![x] = [wid |-> Nid(x), k |-> p.k,
                                          eg |-> head.g]]
          /\ gh' = [gh EXCEPT !.nid[x] = @ + 1]
          /\ UNCHANGED <<srv, pub, cl, tg, fk>>
     ELSE /\ ResetProg(x)
          /\ srv' = [srv EXCEPT ![x] = FALSE]
          /\ UNCHANGED <<msgs, gh>>
  /\ UNCHANGED <<head, obj, whead, storeUp, up, inc, gl, sl, cp, kp, wk, opr>>

---------------------------------------------------------------------------
(* Publish: open a session, take the barrier, upload, commit *)

PubBegin(x) ==
  /\ Holder(x) /\ gh.nCut < MaxCut /\ head.act = "idle"
  /\ pend[x].wid = 0 /\ pub[x].ph = "idle" /\ tg[x].ph = "none"
  /\ fk[x] = "none"
  /\ msgs' = msgs \cup {[Msg("R", "begin", x) EXCEPT !.sid = head.g + 1]}
  /\ pend' = [pend EXCEPT ![x] = [wid |-> Nid(x), k |-> "begin", eg |-> head.g]]
  /\ pub' = [pub EXCEPT ![x] = [PubIdle EXCEPT !.ph = "opening",
                                               !.sid = head.g + 1]]
  /\ gh' = [gh EXCEPT !.nid[x] = @ + 1, !.nCut = @ + 1]
  /\ UNCHANGED <<head, obj, whead, storeUp, up, inc, srv, gl, sl, cp, kp, wk,
                 cl, tg, fk, opr>>

PubBarrier(x) ==
  /\ up[x] /\ pub[x].ph = "open" /\ wk[x].ph = "idle"
  /\ cp' = [cp EXCEPT ![x].dur = cp[x].val, ![x].dpos = cp[x].pos]
  /\ pub' = [pub EXCEPT ![x].ph = "upl", ![x].bv = cp[x].val,
                        ![x].bp = cp[x].pos, ![x].lwh = gh.lwh,
                        ![x].lwp = gh.lwp]
  /\ wk' = [wk EXCEPT ![x] = [ph |-> "have", o |-> cp[x].val,
                              sid |-> pub[x].sid]]
  /\ UNCHANGED <<head, obj, whead, storeUp, up, inc, srv, gl, sl, kp, pend,
                 cl, tg, fk, msgs, opr, gh>>

WSend(x) ==   \* create-if-absent under the session's own name
  /\ CanStore(x) /\ wk[x].ph = "have"
  /\ msgs' = msgs \cup {[Msg("O", "create", x) EXCEPT !.o = wk[x].o,
                           !.sid = wk[x].sid, !.f1 = Late(x)]}
  /\ wk' = [wk EXCEPT ![x].ph = "sent"]
  /\ UNCHANGED <<head, obj, whead, storeUp, up, inc, srv, gl, sl, cp, kp,
                 pend, pub, cl, tg, fk, opr, gh>>

WStat(x) ==   \* the worker reads once every create of its own has arrived
  /\ CanStore(x) /\ wk[x].ph = "sent" /\ ~OwnObjInFlight(x, {"create"})
  /\ wk' = [wk EXCEPT ![x].ph = IF <<wk[x].sid, wk[x].o>> \in obj
                                THEN "owned" ELSE "have"]
  /\ UNCHANGED <<head, obj, whead, storeUp, up, inc, srv, gl, sl, cp, kp,
                 pend, pub, cl, tg, fk, msgs, opr, gh>>

WDone(x) ==   \* a worker whose session is gone and that owns its object stops
  /\ wk[x].ph = "owned"
  /\ (pub[x].sid # wk[x].sid \/ pub[x].ph # "upl")
  /\ wk' = [wk EXCEPT ![x] = WkIdle]
  /\ UNCHANGED <<head, obj, whead, storeUp, up, inc, srv, gl, sl, cp, kp,
                 pend, pub, cl, tg, fk, msgs, opr, gh>>

PubAbort(x) ==
  /\ Holder(x) /\ pend[x].wid = 0 /\ pub[x].ph \in {"open", "upl"}
  /\ msgs' = msgs \cup {Msg("R", "abort", x)}
  /\ pend' = [pend EXCEPT ![x] = [wid |-> Nid(x), k |-> "abort", eg |-> head.g]]
  /\ pub' = [pub EXCEPT ![x].ph = "aborting"]
  /\ gh' = [gh EXCEPT !.nid[x] = @ + 1]
  /\ UNCHANGED <<head, obj, whead, storeUp, up, inc, srv, gl, sl, cp, kp, wk,
                 cl, tg, fk, opr>>

PubCommit(x, fin, snapf, syncf) ==
  /\ Holder(x) /\ pend[x].wid = 0 /\ pub[x].ph = "upl"
  /\ wk[x].ph = "owned" /\ wk[x].sid = pub[x].sid
  /\ ~(fin /\ snapf)
  /\ fin => (gh.nMove = 0 /\ cp[x].pos = pub[x].bp)
  /\ snapf => (gh.nSnap = 0 /\ ~head.sx)
  /\ \E rs \in {pub[x].sid} \cup    \* the root names the session's own object
               (IF SwN3 THEN {n[1] : n \in {m \in obj : m[2] = pub[x].bv}}
                ELSE {}) :
       msgs' = msgs \cup {[Msg("R", "commit", x) EXCEPT !.v = pub[x].bv,
                             !.sid = rs, !.p = pub[x].bp, !.f1 = fin,
                             !.f2 = snapf]}
  /\ pend' = [pend EXCEPT ![x] = [wid |-> Nid(x), k |-> "commit", eg |-> head.g]]
  /\ pub' = [pub EXCEPT ![x].ph = "committing", ![x].fin = fin,
                        ![x].sync = syncf]
  /\ wk' = [wk EXCEPT ![x] = WkIdle]
  /\ srv' = [srv EXCEPT ![x] = IF fin THEN FALSE ELSE @]
  /\ gh' = [gh EXCEPT !.nid[x] = @ + 1,
                      !.nMove = IF fin THEN 1 ELSE @,
                      !.nSnap = IF snapf THEN 1 ELSE @]
  /\ UNCHANGED <<head, obj, whead, storeUp, up, inc, gl, sl, cp, kp, cl, tg,
                 fk, opr>>

StaleCommit(x) ==   \* N1 only: a worker of an ended session asks for the commit
  /\ SwN1 /\ Holder(x) /\ pend[x].wid = 0 /\ pub[x].ph = "idle"
  /\ wk[x].ph = "owned"
  /\ msgs' = msgs \cup {[Msg("R", "commit", x) EXCEPT !.v = wk[x].o,
                           !.sid = wk[x].sid, !.p = head.pos]}
  /\ pend' = [pend EXCEPT ![x] = [wid |-> Nid(x), k |-> "commit", eg |-> head.g]]
  /\ pub' = [pub EXCEPT ![x] = [PubIdle EXCEPT !.ph = "committing",
                                  !.sid = wk[x].sid, !.bv = wk[x].o,
                                  !.bp = head.pos]]
  /\ wk' = [wk EXCEPT ![x] = WkIdle]
  /\ gh' = [gh EXCEPT !.nid[x] = @ + 1]
  /\ UNCHANGED <<head, obj, whead, storeUp, up, inc, srv, gl, sl, cp, kp, cl,
                 tg, fk, opr>>

---------------------------------------------------------------------------
(* Cleaning: read the record, delete what that reading makes garbage. No   *)
(* record write. Any host that reaches the store may do it. A reader that  *)
(* cannot read every root takes no view.                                   *)

Refs(h) == {<<h.vs, h.val>>} \cup (IF h.sx THEN {<<h.ss, h.sv>>} ELSE {})

CRead(x) ==
  /\ CanStore(x) /\ gh.nClean < MaxClean /\ cl[x].ph = "idle"
  /\ head.st \in {"Live", "Detached"}
  /\ cl' = [cl EXCEPT ![x] = [ph |-> "view", g |-> head.g, aid |-> head.aid,
                              keep |-> IF SwN2 THEN {<<head.vs, head.val>>}
                                       ELSE Refs(head)]]
  /\ gh' = [gh EXCEPT !.nClean = @ + 1]
  /\ UNCHANGED <<head, obj, whead, storeUp, up, inc, srv, gl, sl, cp, kp,
                 pend, pub, wk, tg, fk, msgs, opr>>

CDel(x, n) ==   \* n is listed now; the view may be old; the delete has no condition
  /\ CanStore(x) /\ cl[x].ph = "view" /\ n \in obj
  /\ n[1] <= cl[x].g /\ n[1] # cl[x].aid /\ n \notin cl[x].keep
  /\ msgs' = msgs \cup {[Msg("O", "delete", x) EXCEPT !.o = n[2],
                           !.sid = n[1], !.f1 = Late(x)]}
  /\ UNCHANGED <<head, obj, whead, storeUp, up, inc, srv, gl, sl, cp, kp,
                 pend, pub, wk, cl, tg, fk, opr, gh>>

CDone(x) ==   \* the view is dropped; requests already sent stay in flight
  /\ cl[x].ph = "view"
  /\ cl' = [cl EXCEPT ![x] = ClIdle]
  /\ UNCHANGED <<head, obj, whead, storeUp, up, inc, srv, gl, sl, cp, kp,
                 pend, pub, wk, tg, fk, msgs, opr, gh>>

---------------------------------------------------------------------------
(* Taking over: prepare a local copy first, then one record write *)

Prepare(x, k) ==
  /\ up[x] /\ ~srv[x] /\ CanStore(x) /\ IdleProg(x)
  /\ \/ k = "claim" /\ head.st = "Detached"
     \/ /\ k = "restore" /\ opr.g # 0 /\ opr.tgt = x /\ ~opr.used
        /\ (SwV8 \/ head.g = opr.g)
  /\ LET seedv == IF k = "claim" THEN head.val ELSE opr.sv
         seedp == IF k = "claim" THEN head.pos ELSE opr.sp
         nh == IF k = "claim" THEN head.h ELSE head.h + 1
         keep == SwV2 /\ cp[x].id # 0 /\ cp[x].pos >= seedp
         \* the copy is named by (host, version it claims): prepared again at
         \* the same g it is the same copy, so the claim sent again is the same
         cid == IF SwDraw THEN Nid(x)
                ELSE 0 - (2 * head.g + (IF x = "A" THEN 0 ELSE 1))
     IN cp' = [cp EXCEPT ![x] =
                 IF keep THEN [cp[x] EXCEPT !.id = cid, !.h = nh]
                 ELSE [id |-> cid, val |-> seedv, dur |-> seedv,
                       pos |-> seedp, dpos |-> seedp, h |-> nh]]
  /\ tg' = [tg EXCEPT ![x] = [ph |-> "prep", k |-> k,
                              eg |-> IF k = "restore" /\ SwV8 THEN 0 ELSE head.g]]
  /\ opr' = [opr EXCEPT !.used = IF k = "restore" THEN TRUE ELSE @]
  /\ gh' = IF SwDraw THEN [gh EXCEPT !.nid[x] = @ + 1] ELSE gh
  /\ UNCHANGED <<head, obj, whead, storeUp, up, inc, srv, gl, sl, kp, pend,
                 pub, wk, cl, fk, msgs>>

SendTake(x) ==
  /\ CanStore(x) /\ tg[x].ph = "prep" /\ pend[x].wid = 0
  /\ msgs' = msgs \cup {[Msg("R", tg[x].k, x) EXCEPT !.eg = tg[x].eg,
                           !.cid = cp[x].id, !.v = cp[x].val, !.p = cp[x].pos]}
  /\ pend' = [pend EXCEPT ![x] = [wid |-> Nid(x), k |-> tg[x].k,
                                  eg |-> tg[x].eg]]
  /\ tg' = [tg EXCEPT ![x].ph = "sent"]
  /\ gh' = [gh EXCEPT !.nid[x] = @ + 1]
  /\ UNCHANGED <<head, obj, whead, storeUp, up, inc, srv, gl, sl, cp, kp, pub,
                 wk, cl, fk, opr>>

---------------------------------------------------------------------------
(* Operator: fence the holder, then show the image and name a target *)

FenceOff ==
  LET y == head.hst IN
  /\ head.st = "Live" /\ gh.nFence = 0 /\ gh.nRestore = 0 /\ up[y] /\ ~SwV6
  /\ Stop(y)
  /\ gh' = [gh EXCEPT !.nFence = 1, !.opActs = @ + 1,
                      !.truth = TruthAfterStop(y), !.lwp = LwpAfterStop(y)]
  /\ UNCHANGED <<head, obj, whead, storeUp, inc, kp, msgs, opr>>

FenceLinks ==   \* form A cuts both links; form B (V6) cuts the guests only
  LET y == head.hst IN
  /\ head.st = "Live" /\ gh.nFence = 0 /\ gh.nRestore = 0 /\ up[y]
  /\ gl' = [gl EXCEPT ![y] = FALSE]
  /\ sl' = [sl EXCEPT ![y] = IF SwV6 THEN @ ELSE FALSE]
  /\ gh' = [gh EXCEPT !.nFence = 1, !.opActs = @ + 1]
  /\ UNCHANGED <<head, obj, whead, storeUp, up, inc, srv, cp, kp, pend, pub,
                 wk, cl, tg, fk, msgs, opr>>

Show(t) ==
  LET y == head.hst IN
  /\ head.st = "Live" /\ gh.nRestore = 0 /\ storeUp
  /\ \/ SwV5
     \/ ~SwV6 /\ (~up[y] \/ (~gl[y] /\ ~sl[y]))
     \/ SwV6 /\ up[y] /\ sl[y] /\ ~gl[y]
  /\ opr' = [g |-> head.g, sv |-> head.val, sp |-> head.pos, tgt |-> t,
             used |-> FALSE]
  /\ gh' = [gh EXCEPT !.nRestore = 1, !.opActs = @ + 1]
  /\ UNCHANGED <<head, obj, whead, storeUp, up, inc, srv, gl, sl, cp, kp,
                 pend, pub, wk, cl, tg, fk, msgs>>

---------------------------------------------------------------------------
(* Fork (shares the snapshot's object), snapshot delete, volume delete *)

ForkStart(x) ==
  /\ Holder(x) /\ IdleProg(x) /\ gh.nFork = 0
  /\ head.sx /\ ~head.sd /\ ~whead.ex
  /\ IF SwV9
     THEN /\ msgs' = msgs \cup {[Msg("O", "wcreate", x) EXCEPT !.v = head.sv,
                                                              !.sid = head.ss]}
          /\ fk' = [fk EXCEPT ![x] = "tfirst"]
          /\ UNCHANGED pend
     ELSE /\ msgs' = msgs \cup {Msg("R", "depreg", x)}
          /\ pend' = [pend EXCEPT ![x] = [wid |-> Nid(x), k |-> "depreg",
                                          eg |-> head.g]]
          /\ fk' = [fk EXCEPT ![x] = "reg"]
  /\ gh' = [gh EXCEPT !.nid[x] = @ + 1, !.nFork = 1]
  /\ UNCHANGED <<head, obj, whead, storeUp, up, inc, srv, gl, sl, cp, kp, pub,
                 wk, cl, tg, opr>>

ForkTarget(x) ==
  /\ CanStore(x) /\ fk[x] = "tcreate" /\ pend[x].wid = 0 /\ head.sx
  /\ msgs' = msgs \cup {[Msg("O", "wcreate", x) EXCEPT !.v = head.sv,
                                                       !.sid = head.ss]}
  /\ fk' = [fk EXCEPT ![x] = "none"]
  /\ UNCHANGED <<head, obj, whead, storeUp, up, inc, srv, gl, sl, cp, kp,
                 pend, pub, wk, cl, tg, opr, gh>>

ForkRegLate(x) ==   \* V9 only: the dependent is registered after the target
  /\ SwV9 /\ Holder(x) /\ fk[x] = "tfirst" /\ pend[x].wid = 0 /\ head.sx
  /\ msgs' = msgs \cup {Msg("R", "depreg", x)}
  /\ pend' = [pend EXCEPT ![x] = [wid |-> Nid(x), k |-> "depreg", eg |-> head.g]]
  /\ fk' = [fk EXCEPT ![x] = "reg"]
  /\ gh' = [gh EXCEPT !.nid[x] = @ + 1]
  /\ UNCHANGED <<head, obj, whead, storeUp, up, inc, srv, gl, sl, cp, kp, pub,
                 wk, cl, tg, opr>>

SnapDel(x) ==
  /\ Holder(x) /\ IdleProg(x) /\ head.sx /\ ~head.sd
  /\ ~(SwV9 /\ SwV9Vol)
  /\ msgs' = msgs \cup {Msg("R", "snapdel", x)}
  /\ pend' = [pend EXCEPT ![x] = [wid |-> Nid(x), k |-> "snapdel", eg |-> head.g]]
  /\ fk' = [fk EXCEPT ![x] = "sdel"]
  /\ gh' = [gh EXCEPT !.nid[x] = @ + 1]
  /\ UNCHANGED <<head, obj, whead, storeUp, up, inc, srv, gl, sl, cp, kp, pub,
                 wk, cl, tg, opr>>

DelVol(x) ==
  /\ Holder(x) /\ IdleProg(x) /\ ~head.sd /\ gh.nDel = 0
  /\ ~(SwV9 /\ ~SwV9Vol)
  /\ msgs' = msgs \cup {Msg("R", "delvol", x)}
  /\ pend' = [pend EXCEPT ![x] = [wid |-> Nid(x), k |-> "delvol", eg |-> head.g]]
  /\ fk' = [fk EXCEPT ![x] = "del"]
  /\ srv' = [srv EXCEPT ![x] = FALSE]
  /\ gh' = [gh EXCEPT !.nid[x] = @ + 1, !.nDel = 1]
  /\ UNCHANGED <<head, obj, whead, storeUp, up, inc, gl, sl, cp, kp, pub, wk,
                 cl, tg, opr>>

Sweep(x) ==
  /\ CanStore(x) /\ fk[x] = "sweep" /\ head.st = "Deleting"
  /\ msgs' = msgs \cup {[Msg("O", "sweep", x) EXCEPT !.o = n[2], !.sid = n[1]]
                          : n \in obj}
  /\ fk' = [fk EXCEPT ![x] = "swept"]
  /\ UNCHANGED <<head, obj, whead, storeUp, up, inc, srv, gl, sl, cp, kp,
                 pend, pub, wk, cl, tg, opr, gh>>

MarkDeleted(x) ==
  /\ CanStore(x) /\ fk[x] = "swept" /\ pend[x].wid = 0
  /\ head.st = "Deleting" /\ head.hst = x
  /\ msgs' = msgs \cup {Msg("R", "deleted", x)}
  /\ pend' = [pend EXCEPT ![x] = [wid |-> Nid(x), k |-> "deleted", eg |-> head.g]]
  /\ fk' = [fk EXCEPT ![x] = "deld"]
  /\ gh' = [gh EXCEPT !.nid[x] = @ + 1]
  /\ UNCHANGED <<head, obj, whead, storeUp, up, inc, srv, gl, sl, cp, kp, pub,
                 wk, cl, tg, opr>>

---------------------------------------------------------------------------
(* The store: outage, and delivery of one message (late, possibly twice) *)

StoreDown ==
  /\ storeUp /\ gh.nDown = 0
  /\ storeUp' = FALSE
  /\ gh' = [gh EXCEPT !.nDown = 1]
  /\ UNCHANGED <<head, obj, whead, up, inc, srv, gl, sl, cp, kp, pend, pub,
                 wk, cl, tg, fk, msgs, opr>>

StoreBack ==
  /\ ~storeUp
  /\ storeUp' = TRUE
  /\ UNCHANGED <<head, obj, whead, up, inc, srv, gl, sl, cp, kp, pend, pub,
                 wk, cl, tg, fk, msgs, opr, gh>>

GBack ==   \* N4 only, once: the record keeps its content, its version steps back
  /\ SwN4 /\ storeUp /\ ~gh.back
  /\ \E g \in 1..(head.g - 1) : head' = [head EXCEPT !.g = g]
  /\ gh' = [gh EXCEPT !.back = TRUE]
  /\ UNCHANGED <<obj, whead, storeUp, up, inc, srv, gl, sl, cp, kp, pend, pub,
                 wk, cl, tg, fk, msgs, opr>>

DeliverR(m, dup) ==
  /\ IF Accept(m)
     THEN /\ head' = Apply(m)
          /\ gh' = [gh EXCEPT
               !.nDup = IF dup THEN 1 ELSE @,
               !.acc = @ \cup {m.wid},
               !.badWrite = @ \/ (/\ m.k \in HolderKinds
                                  /\ (m.snd # gh.ah \/
                                      (m.k # "restart" /\ m.inc # gh.ai))),
               !.badSeed = @ \/ (m.k \in {"claim", "restore"} /\ m.v # head.val),
               !.badRestore = @ \/ (m.k = "restore" /\
                                    (m.v # head.val \/ opr.sv # head.val)),
               !.truth = IF m.k = "restore" THEN head.val ELSE @,
               !.ah = IF m.k \in {"claim", "restore"} THEN m.snd ELSE @,
               !.ai = IF m.k \in {"claim", "restore", "restart"} THEN m.inc ELSE @]
     ELSE /\ head' = head
          /\ gh' = [gh EXCEPT !.nDup = IF dup THEN 1 ELSE @]
  /\ UNCHANGED <<obj, whead>>

Deliver(m, dup) ==
  /\ storeUp /\ m \in msgs
  /\ dup => gh.nDup = 0
  /\ msgs' = IF dup THEN msgs ELSE msgs \ {m}
  /\ IF m.t = "R"
     THEN DeliverR(m, dup)
     ELSE /\ obj' = (LET n == <<m.sid, m.o>> IN
                     CASE m.k = "create" -> obj \cup {n}
                       [] m.k \in {"delete", "sweep"} -> obj \ {n}
                       [] OTHER -> obj)
          /\ whead' = IF m.k = "wcreate" /\ ~whead.ex
                      THEN [ex |-> TRUE, val |-> m.v, s |-> m.sid] ELSE whead
          /\ head' = head
          /\ gh' = (LET n == <<m.sid, m.o>>   \* the sender's view, if it holds one
                        c == cl[m.snd]
                        del == m.k = "delete" /\ n \in obj
                    IN [gh EXCEPT !.nDup = IF dup THEN 1 ELSE @,
                         !.w5 = @ \/ (del /\ head.act = "pub"),
                         !.w6 = @ \/ (/\ del /\ c.ph = "view" /\ n[1] <= c.g
                                      /\ n[1] # c.aid /\ n \notin c.keep
                                      /\ <<head.vs, head.val>> \notin c.keep),
                         !.w7 = @ \/ (m.k \in {"create", "delete"} /\ m.f1)])
  /\ UNCHANGED <<storeUp, up, inc, srv, gl, sl, cp, kp, pend, pub, wk, cl, tg,
                 fk, opr>>

---------------------------------------------------------------------------

Next ==
  \/ \E x \in Hosts :
       \/ \E v \in 1..2 : GWrite(x, v)
       \/ GFlush(x) \/ GRead(x) \/ (F("crash") /\ Crash(x)) \/ Start(x)
       \/ OpenRestart(x) \/ OpenAny(x) \/ ObserveOK(x) \/ ObserveFail(x)
       \/ PubBegin(x) \/ PubBarrier(x) \/ WStat(x) \/ WSend(x) \/ WDone(x)
       \/ PubAbort(x) \/ StaleCommit(x)
       \/ \E fin, snapf, syncf \in BOOLEAN :
            /\ (fin => F("move")) /\ (snapf => F("snap"))
            /\ PubCommit(x, fin, snapf, syncf)
       \/ (F("clean") /\ CRead(x)) \/ (\E n \in obj : CDel(x, n)) \/ CDone(x)
       \/ (\E k \in {"claim", "restore"} : Prepare(x, k)) \/ SendTake(x)
       \/ (F("fork") /\ ForkStart(x)) \/ ForkTarget(x) \/ ForkRegLate(x)
       \/ (F("snap") /\ SnapDel(x)) \/ (F("del") /\ DelVol(x))
       \/ Sweep(x) \/ MarkDeleted(x)
       \/ (F("restore") /\ Show(x))
  \/ (F("restore") /\ (FenceOff \/ FenceLinks))
  \/ (F("down") /\ StoreDown) \/ StoreBack \/ GBack
  \/ \E m \in msgs : \E dup \in BOOLEAN : (dup => F("dup")) /\ Deliver(m, dup)

Spec == Init /\ [][Next]_vars

---------------------------------------------------------------------------
(* Properties *)

I1 == ~gh.badWrite
I2 == ~gh.badSeed
I3 == head.st \in {"Live", "Detached"} => Refs(head) \subseteq obj
I5 == \A x \in Hosts : (up[x] /\ srv[x] /\ gl[x]) =>
        (head.st = "Live" /\ head.hst = x /\ head.cid = cp[x].id)
I6 == whead.ex => <<whead.s, whead.val>> \in obj
C1 == ~gh.badRead
C3 == Cardinality({x \in Hosts : up[x] /\ srv[x] /\ gl[x]}) <= 1
C4 == ~gh.badRestore
C5 == ~gh.badSync
CapOK == \A x \in Hosts : (up[x] /\ srv[x]) => cp[x].pos - kp[x] <= CapB
(* F8: if the record is Live and                                           *)
(* names copy c on host x and x is up, x holds c, except while a restore   *)
(* onto x itself is authorised and has not landed. One restore is allowed, *)
(* so 'not landed' is: the history number is still 0.                      *)
NoStrandedHolder ==
  LET x == head.hst IN
  (head.st = "Live" /\ up[x] /\ ~(opr.g # 0 /\ opr.tgt = x /\ head.h = 0))
     => cp[x].id = head.cid

Safe == I1 /\ I2 /\ I3 /\ I5 /\ I6 /\ C1 /\ C3 /\ C4 /\ C5 /\ CapOK

(* Witness properties: each must be VIOLATED, the trace is the witness *)
NoW1 == ~gh.w1
NoW2 == ~gh.w2
NoW3 == ~gh.w3
NoW4 == ~gh.w4
NoW5 == ~gh.w5   \* an object is deleted while a publish session is open
NoW6 == ~gh.w6   \* a delete of a view lands after a commit made after that view
NoW7 == ~gh.w7   \* a request the old holder sent after the restore arrives
=============================================================================
