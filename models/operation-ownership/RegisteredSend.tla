-------------------------- MODULE RegisteredSend --------------------------
\* One registered pool on one ring. A send result frees the direction.
\* The kernel can keep each lease until a separate notice, even on error.
EXTENDS Naturals, FiniteSets

CONSTANTS Slots, Bug
Gens == 1..(Slots + 1)
VARIABLES phase, gen, last, due, held, pinned, owner
vars == <<phase, gen, last, due, held, pinned, owner>>

live == last = "live"
TypeOK ==
  /\ phase \in {"open", "stop", "reset", "retired", "dropped"}
  /\ gen \in 0..(Slots + 1) /\ last \in {"idle", "live", "sent", "failed", "refused"}
  /\ due \subseteq Gens /\ held \subseteq Gens
  /\ pinned \in BOOLEAN /\ owner \in {"ring", "wake", "none"}

Init ==
  /\ phase = "open" /\ gen = 0 /\ last = "idle" /\ due = {} /\ held = {}
  /\ pinned = TRUE /\ owner = "ring"

\* Each generation takes one charge. A second send can pass an old notice.
Submit ==
  /\ phase = "open" /\ ~live /\ gen + 1 \in Gens /\ Cardinality(held) < Slots
  /\ gen' = gen + 1 /\ last' = "live" /\ held' = held \cup {gen + 1}
  /\ UNCHANGED <<phase, due, pinned, owner>>

\* The kernel sets MORE independently of the sign of the result.
Result(outcome) ==
  /\ live /\ phase \in {"open", "stop"} /\ last' = outcome
  /\ LET more == outcome # "refused"
         wait == IF Bug = "sign" THEN outcome = "sent"
                 ELSE more \/ Bug = "phantom"
     IN /\ due' = IF more THEN due \cup {gen} ELSE due
        /\ held' = IF wait THEN held ELSE held \ {gen}
  /\ UNCHANGED <<phase, gen, pinned, owner>>

Complete == \E r \in {"sent", "failed", "refused"} : Result(r)

\* Notices can arrive in either order. The last submission can still run.
Notice(g) ==
  /\ g \in due /\ phase # "dropped"
  /\ due' = due \ {g}
  /\ held' = held \ {IF Bug = "latest" THEN gen ELSE g}
  /\ UNCHANGED <<phase, gen, last, pinned, owner>>

Stop ==
  /\ phase = "open" /\ phase' = "stop"
  /\ UNCHANGED <<gen, last, due, held, pinned, owner>>

\* Teardown resets a stream only after its last send result.
Reset ==
  /\ phase = "stop" /\ ~live /\ held # {} /\ Bug # "noReset"
  /\ phase' = "reset" /\ held' = IF Bug = "resetFrees" THEN {} ELSE held
  /\ UNCHANGED <<gen, last, due, pinned, owner>>

Retire ==
  /\ phase \in {"stop", "reset"} /\ ~live /\ (held = {} \/ Bug = "idle")
  /\ phase' = "retired" /\ pinned' = FALSE /\ owner' = "none"
  /\ UNCHANGED <<gen, last, due, held>>

\* Destruction without teardown cannot count on delivery. A duplicate
\* descriptor can keep the registration live after the ring owner drops.
Drop ==
  /\ phase = "open" /\ phase' = "dropped"
  /\ owner' = IF Bug = "forgetWake" THEN "none" ELSE "wake"
  /\ UNCHANGED <<gen, last, due, held, pinned>>

LastWake ==
  /\ phase = "dropped" /\ pinned /\ pinned' = FALSE /\ owner' = "none"
  /\ UNCHANGED <<phase, gen, last, due, held>>

Next ==
  \/ Submit \/ Complete \/ Stop \/ Reset \/ Retire \/ Drop \/ LastWake
  \/ \E g \in Gens : Notice(g)
  \/ UNCHANGED vars

\* Only teardown guarantees progress. A peer need never acknowledge data.
Spec ==
  /\ Init /\ [][Next]_vars
  /\ WF_vars(phase = "stop" /\ Complete) /\ WF_vars(Reset) /\ WF_vars(Retire)
  /\ \A g \in Gens : WF_vars(phase = "reset" /\ Notice(g))

Protected ==
  /\ held = due \cup (IF live THEN {gen} ELSE {})
  /\ Cardinality(held) <= Slots
  /\ pinned = (owner # "none")
  /\ phase = "retired" => held = {}

TeardownEnds == (phase = "stop") ~> (phase = "retired")

\* A failed send still has a notice. A refusal adds no second notice.
NoFailure == [][~(Result("failed") /\ gen \in due')]_vars
NoRefusal == [][~(Result("refused") /\ due # {} /\ held' = due)]_vars
NoLate == [][~(phase = "reset" /\ due = {1, 2} /\ Notice(2) /\ held' = {1})]_vars
NoReuse == ~(gen = Slots + 1 /\ live /\ 1 \in due)
NoWake == ~(phase = "dropped" /\ due # {} /\ owner = "wake")
=============================================================================
