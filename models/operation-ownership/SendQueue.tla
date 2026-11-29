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
ASSUME Bug \in {"none", "twoSends", "skipRest", "callDriven", "closeKeeps"}

Rg == 1..Regions
\* Region r holds the bytes First(r)..Last(r), numbered from 1 in stream order.
First(r) == (r - 1) * Size + 1
Last(r) == r * Size

VARIABLES
  adm,   \* The regions that the caller admitted.
  next,  \* The first byte that no send in flight names and the kernel did not take.
  fly,   \* The sends in flight: a set of ranges <<from, to>>.
  acc,   \* The accepted prefix: the bytes that the kernel took.
  peer,  \* The bytes that the peer read, in the order of the kernel.
  rel,   \* rel[r]: "none" (not admitted), "queued", "sent" (released after its
         \* last byte went), or "returned" (a close gave it back).
  err,   \* A send of the kernel failed, so the direction failed.
  cl,    \* "open", "closing" (the send in flight is cancelled), or "closed".
  call   \* callDriven: the caller made a call since the last submission.

vars == <<adm, next, fly, acc, peer, rel, err, cl, call>>

Queued == Cardinality({r \in Rg : rel[r] = "queued"})
Admitted == adm * Size

TypeOK ==
  /\ adm \in 0..Regions
  /\ next \in 1..(Regions * Size + 1)
  /\ fly \subseteq ((1..(Regions * Size)) \X (1..(Regions * Size)))
  /\ acc \in 0..(Regions * Size)
  /\ rel \in [Rg -> {"none", "queued", "sent", "returned"}]
  /\ err \in BOOLEAN
  /\ cl \in {"open", "closing", "closed"}
  /\ call \in BOOLEAN

Init ==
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
Admit ==
  /\ cl = "open" /\ ~err
  /\ adm < Regions /\ Queued < RegionsMax
  /\ adm' = adm + 1
  /\ rel' = [rel EXCEPT ![adm + 1] = "queued"]
  /\ call' = TRUE
  /\ UNCHANGED <<next, fly, acc, peer, err, cl>>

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
  /\ UNCHANGED <<adm, acc, peer, rel, err, cl>>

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
  /\ UNCHANGED <<adm, err, cl, call>>

\* The kernel fails send s: the direction keeps the prefix and its error.
Fail(s) ==
  /\ s \in fly
  /\ fly' = fly \ {s}
  /\ err' = TRUE
  /\ UNCHANGED <<adm, next, acc, peer, rel, cl, call>>

\* The caller closes the stream: the driver asks the kernel to cancel the send
\* in flight.
Close ==
  /\ cl = "open"
  /\ cl' = "closing"
  /\ UNCHANGED <<adm, next, fly, acc, peer, rel, err, call>>

\* The cancel takes effect before the send takes a byte.
Cancelled(s) ==
  /\ cl = "closing" /\ s \in fly
  /\ fly' = fly \ {s}
  /\ UNCHANGED <<adm, next, acc, peer, rel, err, cl, call>>

\* After the terminal event of the send in flight, the close returns each
\* region that did not go in full. closeKeeps: it returns none.
CloseDone ==
  /\ cl = "closing" /\ fly = {}
  /\ cl' = "closed"
  /\ rel' = [r \in Rg |-> IF rel[r] = "queued" /\ Bug # "closeKeeps" THEN "returned" ELSE rel[r]]
  /\ UNCHANGED <<adm, next, fly, acc, peer, err, call>>

\* A closed stream has no next step. Each other state can at least close.
Terminated == cl = "closed" /\ UNCHANGED vars

Next ==
  \/ Admit
  \/ Submit
  \/ \E s \in fly : Complete(s) \/ Fail(s) \/ Cancelled(s)
  \/ Close
  \/ CloseDone
  \/ Terminated

\* The caller can stop at each step: no fairness for Admit and Close. The
\* driver submits, the peer reads again, and the kernel ends each cancelled
\* send.
Fairness ==
  /\ WF_vars(Submit)
  /\ \A a \in 1..(Regions * Size), b \in 1..(Regions * Size) :
       /\ WF_vars(Complete(<<a, b>>))
       /\ WF_vars(Cancelled(<<a, b>>))
  /\ WF_vars(CloseDone)

Spec == Init /\ [][Next]_vars /\ Fairness

-----------------------------------------------------------------------------
(* Properties.                                                             *)

\* The peer reads each admitted byte once, in stream order, with no gap.
InOrderOnce == \A i \in 1..Len(peer) : peer[i] = i

\* The accepted prefix is exact: the bytes that the kernel took.
ExactPrefix == acc = Len(peer)

\* The driver releases a region only after the kernel took its last byte.
SentAfterLastByte == \A r \in Rg : rel[r] = "sent" => Last(r) <= acc

\* The queue holds at most its limit.
Bounded == Queued <= RegionsMax

\* After the close, each admitted region was released: sent or returned.
CloseReleasesEach == cl = "closed" => \A r \in 1..adm : rel[r] \in {"sent", "returned"}

\* With no call of the caller, the driver sends each admitted byte, unless
\* the direction fails or the caller closes.
Drains == \A m \in 0..Regions :
  (adm = m /\ cl = "open" /\ ~err) ~> (acc >= m * Size \/ err \/ cl # "open")

\* A close ends: it never waits for the peer.
CloseEnds == cl = "closing" ~> cl = "closed"

-----------------------------------------------------------------------------
(* Reachability targets. A witness profile shows a trace to each one.      *)

\* The kernel takes only a prefix of a send.
ReachShortSend == \E s \in fly : s \notin fly' /\ acc' > acc /\ acc' - acc < s[2] - s[1] + 1
UnreachedShortSend == [][~ReachShortSend]_vars

\* A close returns a region that did not go in full.
ReachCloseReturns == \E r \in Rg : rel[r] = "queued" /\ rel'[r] = "returned"
UnreachedCloseReturns == [][~ReachCloseReturns]_vars

\* A send error keeps a positive prefix.
ReachErrorPrefix == ~err /\ err' /\ acc > 0
UnreachedErrorPrefix == [][~ReachErrorPrefix]_vars

\* The queue is full, so an admission refuses until a region is released.
ReachFull == Queued = RegionsMax /\ adm < Regions /\ cl = "open" /\ ~err
UnreachedFull == [][~ReachFull]_vars
=============================================================================
