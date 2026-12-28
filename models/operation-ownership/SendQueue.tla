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
(* A region can be a range of a file (R619). No byte of it is in memory,   *)
(* so the byte limit does not count it, and the driver sends it alone, with *)
(* jobs of the blocking service. A job calls a socket that does not block, *)
(* so it ends with no wait for the peer. Nothing cancels a job that runs.  *)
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
                "retryPrefix", "countTwice", "earlyRelease", "overfill", "ignoreBytes", "waitForPeer",
                "passFile", "dropCount", "jobWaits"}

Rg == 1..Regions
\* Higher limits cannot bind in this finite stream.
ByteLimits == 1..(Regions * Size + 1)
Last(r) == r * Size

VARIABLES
  limit, \* The byte limit stays fixed for this stream.
  files, \* The regions that are ranges of a file. The set stays fixed for this stream.
  adm,   \* The regions that the caller admitted.
  next,  \* The first byte that no send in flight names and the kernel did not take.
  fly,   \* The sends in flight: a set of ranges <<from, to>>.
  jobs,  \* The sends in flight that run on a thread of the blocking service. A send
         \* of a file range outside this set waits for a slot of the service or for
         \* room in the socket.
  acc,   \* The accepted prefix: the bytes that the kernel took.
  peer,  \* The bytes that the kernel took, in order.
  rel,   \* rel[r]: "none" (not admitted), "queued", "sent" (released after its
         \* last byte went), or "returned" (released on error or close).
  err,   \* A send of the kernel failed, so the direction failed.
  cl,    \* "open", "closing" (the send in flight is cancelled), or "closed".
  call   \* callDriven: the caller made a call since the last submission.

vars == <<limit, files, adm, next, fly, jobs, acc, peer, rel, err, cl, call>>

Queued == Cardinality({r \in Rg : rel[r] = "queued"})
Admitted == adm * Size
Bytes(s) == s[2] - s[1] + 1
Min(S) == CHOOSE m \in S : \A n \in S : m <= n

\* The region of byte b, and the bytes of a range that are in memory.
Of(b) == ((b - 1) \div Size) + 1
Memory(from, to) == {b \in from..to : Of(b) \notin files}
InFile(s) == Of(s[1]) \in files

\* The first byte of the next send. passFile: the driver looks only at the bytes
\* in memory, so they pass a file range that waits.
From ==
  LET memory == Memory(next, Admitted)
  IN IF Bug = "passFile" /\ memory # {} THEN Min(memory) ELSE next

\* The last byte of a send that starts at byte b: the rest of one file range, or
\* the bytes in memory before the next file range.
To(b) ==
  LET after == {r \in files : Of(b) < r /\ r <= adm}
  IN IF Of(b) \in files THEN Last(Of(b))
     ELSE IF after = {} THEN Admitted ELSE Last(Min(after) - 1)

TypeOK ==
  /\ limit \in ByteLimits
  /\ files \subseteq Rg
  /\ adm \in 0..Regions
  /\ next \in 1..(Regions * Size + 1)
  /\ fly \subseteq ((1..(Regions * Size)) \X (1..(Regions * Size)))
  /\ jobs \subseteq fly
  /\ acc \in 0..(Regions * Size)
  /\ peer \in Seq(1..(Regions * Size)) /\ Len(peer) <= Regions * Size
  /\ rel \in [Rg -> {"none", "queued", "sent", "returned"}]
  /\ err \in BOOLEAN
  /\ cl \in {"open", "closing", "closed"}
  /\ call \in BOOLEAN

Init ==
  /\ limit \in ByteLimits
  /\ files \in SUBSET Rg
  /\ adm = 0
  /\ next = 1
  /\ fly = {}
  /\ jobs = {}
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
  /\ \/ adm + 1 \in files
     \/ Cardinality(Memory(acc + 1, Admitted)) + Size <= limit
     \/ Bug = "ignoreBytes"

\* This includes a nonblocking call with no progress or a retryable error.
Admit ==
  /\ CanAdmit
  /\ adm' = adm + 1
  /\ rel' = [rel EXCEPT ![adm + 1] = "queued"]
  /\ call' = TRUE
  /\ UNCHANGED <<limit, files, next, fly, jobs, acc, peer, err, cl>>

\* With the queue at rest, one call of the owner admits the next k regions, which
\* fit together, and the kernel takes the first n bytes of them in that call (R818).
\* No other admission or close can interleave. Zero here denotes a permanent error.
SendNow(k, n) ==
  /\ cl = "open" /\ ~err /\ Queued = 0 /\ fly = {}
  /\ adm + k <= Regions /\ (adm + 1)..(adm + k) \cap files = {}
  /\ k <= RegionsMax \/ Bug = "overfill"
  /\ k * Size <= limit \/ Bug = "ignoreBytes"
  /\ adm' = adm + k
  /\ peer' = peer \o [i \in 1..n |-> Admitted + i]
  /\ acc' = acc + (IF Bug = "countTwice" THEN 2 * n ELSE n)
  /\ next' = IF Bug = "retryPrefix" /\ n < k * Size THEN next ELSE next + n
  /\ rel' = [r \in Rg |->
                IF r \notin (adm + 1)..(adm + k) THEN rel[r]
                ELSE IF n = 0 THEN "returned"
                ELSE IF Last(r) <= Admitted + n \/ Bug = "earlyRelease" THEN "sent" ELSE "queued"]
  /\ err' = (n = 0)
  /\ call' = FALSE
  /\ UNCHANGED <<limit, files, fly, jobs, cl>>

\* The driver submits one send of the next unsent bytes, while no send is in
\* flight. twoSends: a second send while one runs. callDriven: only after a
\* call of the caller.
Submit ==
  /\ cl = "open" /\ ~err
  /\ next <= Admitted
  /\ fly = {} \/ Bug = "twoSends"
  /\ Bug = "callDriven" => call
  /\ fly' = fly \cup {<<From, To(From)>>}
  /\ next' = To(From) + 1
  /\ call' = FALSE
  /\ UNCHANGED <<limit, files, adm, jobs, acc, peer, rel, err, cl>>

\* The kernel takes the first n bytes of send s, in the order of its
\* execution. A region whose last byte went is released. After a short send,
\* the next send starts at the first byte that the kernel did not take.
\* skipRest: the next send starts after the range.
Take(s, n) ==
  /\ peer' = peer \o [i \in 1..n |-> s[1] + i - 1]
  /\ next' = IF n < Bytes(s) /\ Bug # "skipRest" THEN s[1] + n ELSE next
  /\ rel' = [r \in Rg |-> IF rel[r] = "queued" /\ Last(r) <= acc + n THEN "sent" ELSE rel[r]]
  /\ fly' = fly \ {s}

\* A send of bytes in memory ends.
Complete(s) ==
  /\ s \in fly /\ ~InFile(s)
  /\ \E n \in 1..Bytes(s) : Take(s, n) /\ acc' = acc + n
  /\ UNCHANGED <<limit, files, adm, jobs, err, cl, call>>

\* A thread of the blocking service takes the send of a file range.
StartJob(s) ==
  /\ s \in fly \ jobs /\ InFile(s) /\ cl = "open"
  /\ jobs' = jobs \cup {s}
  /\ UNCHANGED <<limit, files, adm, next, fly, acc, peer, rel, err, cl, call>>

\* The job ends with the n bytes that the socket took. The socket had no room for
\* more, the job reached its limit, or the file or the socket failed after them.
\* The next send starts at the first byte that did not go, also for n = 0.
\* dropCount: a failure drops the count.
JobEnds(s) ==
  /\ s \in jobs
  /\ \E n \in 0..Bytes(s), failed \in BOOLEAN :
       /\ Take(s, n)
       /\ acc' = IF failed /\ Bug = "dropCount" THEN acc ELSE acc + n
       /\ err' = (err \/ failed)
  /\ jobs' = jobs \ {s}
  /\ UNCHANGED <<limit, files, adm, cl, call>>

\* The kernel fails send s, or the blocking service refuses the job: the direction
\* keeps the prefix and its error.
Fail(s) ==
  /\ s \in fly \ jobs
  /\ fly' = fly \ {s}
  /\ err' = TRUE
  /\ UNCHANGED <<limit, files, adm, next, jobs, acc, peer, rel, cl, call>>

\* The caller closes the stream: the driver asks the kernel to cancel the send
\* in flight.
Close ==
  /\ cl = "open"
  /\ cl' = "closing"
  /\ UNCHANGED <<limit, files, adm, next, fly, jobs, acc, peer, rel, err, call>>

\* The cancel takes effect before the send takes a byte. A job that runs has none.
Cancelled(s) ==
  /\ cl = "closing" /\ s \in fly \ jobs /\ Bug # "waitForPeer"
  /\ fly' = fly \ {s}
  /\ UNCHANGED <<limit, files, adm, next, jobs, acc, peer, rel, err, cl, call>>

\* After the terminal event of the send in flight, the close returns each
\* region that did not go in full. closeKeeps: it returns none.
CloseDone ==
  /\ cl = "closing" /\ fly = {}
  /\ cl' = "closed"
  /\ rel' = [r \in Rg |-> IF rel[r] = "queued" /\ Bug # "closeKeeps" THEN "returned" ELSE rel[r]]
  /\ UNCHANGED <<limit, files, adm, next, fly, jobs, acc, peer, err, call>>

\* A closed stream has no next step. Each other state can at least close.
Terminated == cl = "closed" /\ UNCHANGED vars

Next ==
  \/ Admit
  \/ \E k \in Rg : \E n \in 0..(k * Size) : SendNow(k, n)
  \/ Submit
  \/ \E s \in fly : Complete(s) \/ StartJob(s) \/ JobEnds(s) \/ Fail(s) \/ Cancelled(s)
  \/ Close
  \/ CloseDone
  \/ Terminated

\* Only the driver, cancellation and the end of a job have fairness. A close must
\* also finish when the peer never reads and the kernel accepts no more bytes.
\* jobWaits: the socket of a job blocks, so only a read of the peer ends the job.
Fairness ==
  /\ WF_vars(Submit)
  /\ WF_vars(\E s \in fly : Cancelled(s))
  /\ WF_vars(\E s \in jobs : Bug # "jobWaits" /\ JobEnds(s))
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
Bounded ==
  /\ Queued <= RegionsMax
  /\ Cardinality(Memory(Len(peer) + 1, Admitted)) <= limit

\* After the close, each admitted region was released: sent or returned.
CloseReleasesEach == cl = "closed" => \A r \in 1..adm : rel[r] \in {"sent", "returned"}

\* Drain needs a transport that makes progress, and a thread for each job.
\* CloseEnds does not.
Progress ==
  /\ WF_vars(\E s \in fly : Complete(s))
  /\ WF_vars(\E s \in fly : StartJob(s))
  /\ SF_vars(\E s \in jobs : JobEnds(s) /\ acc' > acc)
Drains == Progress =>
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
\* One call takes a whole region and a part of the next one.
UnreachedDirectGather ==
  [][~(adm' > adm + 1 /\ acc' > acc + Size /\ acc' < Last(adm'))]_vars

\* The kernel takes only a prefix of a send.
ReachShortSend == \E s \in fly : s \notin fly' /\ acc' > acc /\ acc' - acc < Bytes(s)
UnreachedShortSend == [][~ReachShortSend]_vars

\* A close returns a region that did not go in full.
ReachCloseReturns == \E r \in Rg : rel[r] = "queued" /\ rel'[r] = "returned"
UnreachedCloseReturns == [][~ReachCloseReturns]_vars

\* A send error keeps a positive prefix.
ReachErrorPrefix == ~err /\ err' /\ acc > 0
UnreachedErrorPrefix == [][~ReachErrorPrefix]_vars

\* A partial send makes exactly enough room for one more region.
UnreachedByteRoom ==
  [][~(/\ adm' > adm /\ adm' \notin files /\ acc % Size # 0
       /\ Cardinality(Memory(acc + 1, Admitted)) + Size = limit)]_vars

\* A job fails after a prefix of its range. A job takes bytes while the stream closes.
UnreachedJobError == [][~(jobs # {} /\ acc' > acc /\ err' /\ ~err)]_vars
UnreachedJobClose == [][~(jobs # {} /\ acc' > acc /\ cl = "closing")]_vars

\* The queue is full, so an admission refuses until a region is released.
ReachFull == Queued = RegionsMax /\ adm < Regions /\ cl = "open" /\ ~err
UnreachedFull == [][~ReachFull]_vars
=============================================================================
