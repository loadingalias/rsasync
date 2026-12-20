------------------------------ MODULE SendQueue ------------------------------
(***************************************************************************)
(* The ordered send queue of the write direction of a TCP stream (R419).  *)
(*                                                                         *)
(* The caller admits owned regions in order, within a limit of regions,   *)
(* with no future for each one. The home driver keeps at most one kernel  *)
(* send in flight. It gathers the unsent bytes of each admitted region, so *)
(* the send names a range of bytes. The kernel takes a prefix of 1 or more *)
(* bytes of the range: a short send, or all of it. The next send starts   *)
(* at the first byte that the kernel did not take. The driver goes on when *)
(* the caller makes no call. The accepted prefix is the count of bytes     *)
(* that the kernel took, and the driver releases a region after the kernel *)
(* took its last byte. A send error fails the direction and keeps the      *)
(* prefix. A close cancels the send in flight, waits for its terminal     *)
(* event, and returns each region that did not go.                         *)
(*                                                                         *)
(* This module refines the send direction ("tx") of OperationOwnership,   *)
(* which counts no bytes. One send in flight is the one outstanding        *)
(* operation of the direction, and a queued region has no future, as a     *)
(* dropped send that runs on.                                              *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
  Regions,    \* The regions that the caller admits, in order.
  Size,       \* The bytes of each region.
  RegionsMax, \* The limit of the queue: the regions admitted and not released.
  Bug         \* "none", or the defect of one known-bad variant.

ASSUME Regions \in Nat /\ Size \in Nat \ {0} /\ RegionsMax \in Nat \ {0}
ASSUME Bug \in {"none", "twoSends", "skipRest", "callDriven", "closeKeeps",
                "retryPrefix", "countTwice", "earlyRelease", "overfill", "ignoreBytes", "waitForPeer"}

Rg == 1..Regions
\* Higher limits cannot bind in this finite stream.
ByteLimits == 1..(Regions * Size + 1)
Last(r) == r * Size

VARIABLES
  limit, \* The byte limit stays fixed for this stream.
  adm,   \* The regions that the caller admitted.
  next,  \* The first byte that no send in flight names and the kernel did not take.
  fly,   \* The sends in flight: a set of ranges <<from, to>>.
  acc,   \* The accepted prefix: the bytes that the kernel took.
  peer,  \* The bytes that the kernel took, in order.
  rel,   \* rel[r]: "none" (not admitted), "queued", "sent" (released after its
         \* last byte went), or "returned" (released on error or close).
  err,   \* A send of the kernel failed, so the direction failed.
  cl,    \* "open", "closing" (the send in flight is cancelled), or "closed".
  call   \* callDriven: the caller made a call since the last submission.

vars == <<limit, adm, next, fly, acc, peer, rel, err, cl, call>>

Queued == Cardinality({r \in Rg : rel[r] = "queued"})
Admitted == adm * Size

TypeOK ==
  /\ limit \in ByteLimits
  /\ adm \in 0..Regions
  /\ next \in 1..(Regions * Size + 1)
  /\ fly \subseteq ((1..(Regions * Size)) \X (1..(Regions * Size)))
  /\ acc \in 0..(Regions * Size)
  /\ peer \in Seq(1..(Regions * Size)) /\ Len(peer) <= Regions * Size
  /\ rel \in [Rg -> {"none", "queued", "sent", "returned"}]
  /\ err \in BOOLEAN
  /\ cl \in {"open", "closing", "closed"}
  /\ call \in BOOLEAN

Init ==
  /\ limit \in ByteLimits
  /\ adm = 0
  /\ next = 1
  /\ fly = {}
  /\ acc = 0
  /\ peer = <<>>
  /\ rel = [r \in Rg |-> "none"]
  /\ err = FALSE
  /\ cl = "open"
  /\ call = FALSE

\* The caller admits the next region while the queue has room. A refusal
\* changes nothing: the caller keeps the region.
CanAdmit ==
  /\ cl = "open" /\ ~err /\ adm < Regions
  /\ Queued < RegionsMax \/ Bug = "overfill"
  /\ Admitted + Size <= acc + limit \/ Bug = "ignoreBytes"

\* This includes a nonblocking call with no progress or a retryable error.
Admit ==
  /\ CanAdmit
  /\ adm' = adm + 1
  /\ rel' = [rel EXCEPT ![adm + 1] = "queued"]
  /\ call' = TRUE
  /\ UNCHANGED <<limit, next, fly, acc, peer, err, cl>>

\* On an idle local stream, the owner can send during admission. No other
\* admission or close can interleave. Zero here denotes a permanent error.
SendNow(n) ==
  /\ CanAdmit /\ Queued = 0 /\ fly = {}
  /\ adm' = adm + 1
  /\ peer' = peer \o [i \in 1..n |-> Admitted + i]
  /\ acc' = acc + (IF Bug = "countTwice" THEN 2 * n ELSE n)
  /\ next' = IF Bug = "retryPrefix" /\ n < Size THEN next ELSE next + n
  /\ rel' = [rel EXCEPT ![adm + 1] =
                IF n = 0 THEN "returned"
                ELSE IF n = Size \/ Bug = "earlyRelease" THEN "sent" ELSE "queued"]
  /\ err' = (n = 0)
  /\ call' = FALSE
  /\ UNCHANGED <<limit, fly, cl>>

\* The driver submits one send of each unsent admitted byte, while no send is
\* in flight. twoSends: a second send while one runs. callDriven: only after a
\* call of the caller.
Submit ==
  /\ cl = "open" /\ ~err
  /\ next <= Admitted
  /\ fly = {} \/ Bug = "twoSends"
  /\ Bug = "callDriven" => call
  /\ fly' = fly \cup {<<next, Admitted>>}
  /\ next' = Admitted + 1
  /\ call' = FALSE
  /\ UNCHANGED <<limit, adm, acc, peer, rel, err, cl>>

\* The kernel takes the first n bytes of send s, in the order of its
\* execution. A region whose last byte went is released. After a short send,
\* the next send starts at the first byte that the kernel did not take.
\* skipRest: the next send starts after the range.
Complete(s) ==
  /\ s \in fly
  /\ \E n \in 1..(s[2] - s[1] + 1) :
       /\ peer' = peer \o [i \in 1..n |-> s[1] + i - 1]
       /\ acc' = acc + n
       /\ next' = IF n < s[2] - s[1] + 1 /\ Bug # "skipRest" THEN s[1] + n ELSE next
       /\ rel' = [r \in Rg |-> IF rel[r] = "queued" /\ Last(r) <= acc + n THEN "sent" ELSE rel[r]]
  /\ fly' = fly \ {s}
  /\ UNCHANGED <<limit, adm, err, cl, call>>

\* The kernel fails send s: the direction keeps the prefix and its error.
Fail(s) ==
  /\ s \in fly
  /\ fly' = fly \ {s}
  /\ err' = TRUE
  /\ UNCHANGED <<limit, adm, next, acc, peer, rel, cl, call>>

\* The caller closes the stream: the driver asks the kernel to cancel the send
\* in flight.
Close ==
  /\ cl = "open"
  /\ cl' = "closing"
  /\ UNCHANGED <<limit, adm, next, fly, acc, peer, rel, err, call>>

\* The cancel takes effect before the send takes a byte.
Cancelled(s) ==
  /\ cl = "closing" /\ s \in fly /\ Bug # "waitForPeer"
  /\ fly' = fly \ {s}
  /\ UNCHANGED <<limit, adm, next, acc, peer, rel, err, cl, call>>

\* After the terminal event of the send in flight, the close returns each
\* region that did not go in full. closeKeeps: it returns none.
CloseDone ==
  /\ cl = "closing" /\ fly = {}
  /\ cl' = "closed"
  /\ rel' = [r \in Rg |-> IF rel[r] = "queued" /\ Bug # "closeKeeps" THEN "returned" ELSE rel[r]]
  /\ UNCHANGED <<limit, adm, next, fly, acc, peer, err, call>>

\* A closed stream has no next step. Each other state can at least close.
Terminated == cl = "closed" /\ UNCHANGED vars

Next ==
  \/ Admit
  \/ \E n \in 0..Size : SendNow(n)
  \/ Submit
  \/ \E s \in fly : Complete(s) \/ Fail(s) \/ Cancelled(s)
  \/ Close
  \/ CloseDone
  \/ Terminated

\* Only the driver and cancellation have fairness. A close must also finish
\* when the peer never reads and the kernel accepts no more bytes.
Fairness ==
  /\ WF_vars(Submit)
  /\ WF_vars(\E s \in fly : Cancelled(s))
  /\ WF_vars(CloseDone)

Spec == Init /\ [][Next]_vars /\ Fairness

-----------------------------------------------------------------------------
(* Properties.                                                             *)

\* The kernel takes each byte in stream order, with no duplicate or gap.
InOrderOnce == \A i \in 1..Len(peer) : peer[i] = i

\* The accepted prefix is exact: the bytes that the kernel took.
ExactPrefix == acc = Len(peer)

\* The driver releases a region only after the kernel took its last byte.
SentAfterLastByte == \A r \in Rg : rel[r] = "sent" => Last(r) <= acc

\* Check the byte limit against the observed prefix, independent of acc.
Bounded == Queued <= RegionsMax /\ Admitted <= Len(peer) + limit

\* After the close, each admitted region was released: sent or returned.
CloseReleasesEach == cl = "closed" => \A r \in 1..adm : rel[r] \in {"sent", "returned"}

\* Drain needs a transport that makes progress. CloseEnds does not.
Drains == WF_vars(\E s \in fly : Complete(s)) =>
  \A m \in 0..Regions :
    (adm = m /\ cl = "open" /\ ~err) ~> (acc >= m * Size \/ err \/ cl # "open")

\* A close ends: it never waits for the peer.
CloseEnds == cl = "closing" ~> cl = "closed"

-----------------------------------------------------------------------------
(* Reachability targets. A witness profile shows a trace to each one.      *)

\* Only an immediate call can advance the prefix or fail during admission.
UnreachedDirectShort == [][~(adm' > adm /\ acc' > acc /\ acc' < acc + Size)]_vars
UnreachedDirectFull == [][~(adm' > adm /\ acc' = acc + Size)]_vars
UnreachedDirectError == [][~(adm' > adm /\ err')]_vars

\* The kernel takes only a prefix of a send.
ReachShortSend == \E s \in fly : s \notin fly' /\ acc' > acc /\ acc' - acc < s[2] - s[1] + 1
UnreachedShortSend == [][~ReachShortSend]_vars

\* A close returns a region that did not go in full.
ReachCloseReturns == \E r \in Rg : rel[r] = "queued" /\ rel'[r] = "returned"
UnreachedCloseReturns == [][~ReachCloseReturns]_vars

\* A send error keeps a positive prefix.
ReachErrorPrefix == ~err /\ err' /\ acc > 0
UnreachedErrorPrefix == [][~ReachErrorPrefix]_vars

\* A partial send makes exactly enough room for one more region.
UnreachedByteRoom == [][~(adm' > adm /\ acc % Size # 0 /\ Admitted + Size = acc + limit)]_vars

\* The queue is full, so an admission refuses until a region is released.
ReachFull == Queued = RegionsMax /\ adm < Regions /\ cl = "open" /\ ~err
UnreachedFull == [][~ReachFull]_vars
=============================================================================
