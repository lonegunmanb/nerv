---- MODULE CutoverConcurrency ----
\* Standalone L3 model for UnitCutover (AuthzEpoch bump) x Speed 1
\* JudgePool delayed callbacks x in-flight ReflexActor (DISPATCHED /
\* RECONCILING / UNKNOWN; DISPATCHING) x Cooldown.
\*
\* The model is intentionally bounded: one unit, two topology revisions
\* (v1 epoch 1 -> v2 epoch 2), three delayed callback kinds (judge, gate,
\* timeout), one in-flight reflex lifecycle, and a bounded logical clock.
\*
\* Invariants proved:
\*   1. StaleEpochNeverFiresNewReflex
\*   2. InFlightReflexCompletesExactlyOnceAcrossCutover
\*   3. CooldownPreservedAcrossCutover
\*   4. UnknownRevokedAcrossCutoverPreservesReceipt
EXTENDS Integers, Sequences, FiniteSets, TLC

EventKinds == {"judge", "gate", "timeout"}
Phases == {"IDLE", "DISPATCHED", "UNKNOWN", "RECONCILING", "SUCCEEDED", "ABORTED"}
CooldownWindow == 2

VARIABLES
    epoch,
    planRev,
    phase,
    opEpoch,
    revoked,
    minAuthzEpoch,
    opEffects,
    executed,
    receiptRecorded,
    receiptCount,
    receiptOutcome,
    now,
    lastSucceededAt,
    cooldownDeadline,
    cooldownAtCutover,
    cutoverDone,
    unknownAtCutover,
    pendingOld,
    freshPending,
    lastTriggerEpoch,
    staleReflexTriggered,
    firedDuringCooldown

vars == <<
    epoch, planRev, phase, opEpoch, revoked, minAuthzEpoch,
    opEffects, executed, receiptRecorded, receiptCount, receiptOutcome,
    now, lastSucceededAt, cooldownDeadline, cooldownAtCutover,
    cutoverDone, unknownAtCutover, pendingOld, freshPending, lastTriggerEpoch,
    staleReflexTriggered, firedDuringCooldown>>

ReflexVars == <<
    phase, opEpoch, revoked, minAuthzEpoch, opEffects, executed,
    receiptRecorded, receiptCount, receiptOutcome, lastTriggerEpoch,
    staleReflexTriggered, unknownAtCutover>>

CooldownVars == <<
    now, lastSucceededAt, cooldownDeadline, cooldownAtCutover,
    firedDuringCooldown>>

Init ==
    /\ epoch = 1
    /\ planRev = "v1"
    /\ phase = "IDLE"
    /\ opEpoch = 0
    /\ revoked = FALSE
    /\ minAuthzEpoch = 0
    /\ opEffects = 0
    /\ executed = FALSE
    /\ receiptRecorded = "NONE"
    /\ receiptCount = 0
    /\ receiptOutcome = "NONE"
    /\ now = 0
    /\ lastSucceededAt = 0
    /\ cooldownDeadline = 0
    /\ cooldownAtCutover = 0
    /\ cutoverDone = FALSE
    /\ unknownAtCutover = FALSE
    /\ pendingOld = EventKinds
    /\ freshPending = FALSE
    /\ lastTriggerEpoch = 0
    /\ staleReflexTriggered = FALSE
    /\ firedDuringCooldown = FALSE

\* ---------------------------------------------------------------------------
\* Cooldown setup and logical time
\* ---------------------------------------------------------------------------

SeedCooldown ==
    /\ phase = "IDLE"
    /\ cooldownDeadline = 0
    /\ cutoverDone = FALSE
    /\ lastSucceededAt' = now
    /\ cooldownDeadline' = now + CooldownWindow
    /\ UNCHANGED <<
        epoch, planRev, phase, opEpoch, revoked, minAuthzEpoch,
        opEffects, executed, receiptRecorded, receiptCount, receiptOutcome,
        now, cooldownAtCutover, cutoverDone, unknownAtCutover, pendingOld, freshPending,
        lastTriggerEpoch, staleReflexTriggered, firedDuringCooldown>>

Tick ==
    /\ now < 1
    /\ now' = now + 1
    /\ UNCHANGED <<
        epoch, planRev, phase, opEpoch, revoked, minAuthzEpoch,
        opEffects, executed, receiptRecorded, receiptCount, receiptOutcome,
        lastSucceededAt, cooldownDeadline, cooldownAtCutover,
        cutoverDone, unknownAtCutover, pendingOld, freshPending, lastTriggerEpoch,
        staleReflexTriggered, firedDuringCooldown>>

\* ---------------------------------------------------------------------------
\* Delayed judge / gate / timeout callbacks from the old epoch
\* ---------------------------------------------------------------------------

\* Positive behavior: once cutover committed (epoch 2), every delayed callback
\* captured at epoch 1 is ignored and can never trigger a new reflex.
StaleCallbackIgnored ==
    /\ UNCHANGED ReflexVars
    /\ UNCHANGED CooldownVars
    /\ UNCHANGED <<epoch, planRev, cutoverDone, freshPending>>

\* Negative-control hook: intentionally unused by Spec. Replacing
\* StaleCallbackIgnored with this operator models a missing AuthzEpoch fence.
StaleCallbackFires ==
    /\ phase = "IDLE"
    /\ phase' = "DISPATCHED"
    /\ opEpoch' = 1
    /\ opEffects' = 0
    /\ executed' = FALSE
    /\ lastTriggerEpoch' = 1
    /\ staleReflexTriggered' = TRUE
    /\ UNCHANGED <<revoked, minAuthzEpoch, receiptRecorded, receiptCount, receiptOutcome>>
    /\ UNCHANGED CooldownVars
    /\ UNCHANGED <<epoch, planRev, cutoverDone, unknownAtCutover, freshPending>>

DeliverOldActivate(kind) ==
    /\ epoch = 1
    /\ kind \in pendingOld
    /\ phase = "IDLE"
    /\ (cooldownDeadline = 0 \/ now >= cooldownDeadline)
    /\ pendingOld' = pendingOld \ {kind}
    /\ phase' = "DISPATCHED"
    /\ opEpoch' = 1
    /\ opEffects' = 0
    /\ executed' = FALSE
    /\ lastTriggerEpoch' = 1
    /\ UNCHANGED <<
        epoch, planRev, revoked, minAuthzEpoch, receiptRecorded, receiptCount,
        receiptOutcome, now, lastSucceededAt, cooldownDeadline,
        cooldownAtCutover, cutoverDone, unknownAtCutover, freshPending, staleReflexTriggered,
        firedDuringCooldown>>

DeliverOldNoOp(kind) ==
    /\ epoch = 1
    /\ kind \in pendingOld
    /\ (phase /= "IDLE" \/ (cooldownDeadline > 0 /\ now < cooldownDeadline))
    /\ pendingOld' = pendingOld \ {kind}
    /\ UNCHANGED ReflexVars
    /\ UNCHANGED CooldownVars
    /\ UNCHANGED <<epoch, planRev, cutoverDone, freshPending>>

DeliverOldStale(kind) ==
    /\ epoch = 2
    /\ kind \in pendingOld
    /\ pendingOld' = pendingOld \ {kind}
    /\ StaleCallbackIgnored

\* ---------------------------------------------------------------------------
\* In-flight reflex lifecycle: DISPATCHED / DISPATCHING cross-cutover
\* ---------------------------------------------------------------------------

\* The single legitimate external side-effect execution for the in-flight
\* reflex. Revocation and stale-epoch fencing prevent a second execution.
ExecuteExternalEffect ==
    /\ phase = "DISPATCHED"
    /\ ~executed
    /\ ~revoked
    /\ opEffects = 0
    /\ opEffects' = 1
    /\ executed' = TRUE
    /\ UNCHANGED <<
        epoch, planRev, phase, opEpoch, revoked, minAuthzEpoch,
        receiptRecorded, receiptCount, receiptOutcome, now, lastSucceededAt,
        cooldownDeadline, cooldownAtCutover, cutoverDone, unknownAtCutover, pendingOld,
        freshPending, lastTriggerEpoch, staleReflexTriggered,
        firedDuringCooldown>>

\* Negative-control hook: intentionally unused by Spec. Adding this action to
\* Next models a retry path that double-executes the external side effect.
DoubleExecute ==
    /\ phase = "DISPATCHED"
    /\ opEffects < 2
    /\ opEffects' = opEffects + 1
    /\ executed' = TRUE
    /\ UNCHANGED <<
        epoch, planRev, phase, opEpoch, revoked, minAuthzEpoch,
        receiptRecorded, receiptCount, receiptOutcome, now, lastSucceededAt,
        cooldownDeadline, cooldownAtCutover, cutoverDone, unknownAtCutover, pendingOld,
        freshPending, lastTriggerEpoch, staleReflexTriggered,
        firedDuringCooldown>>

\* An external write whose receipt is lost after the request may have reached
\* the remote service becomes UNKNOWN. The operation remains in flight and can
\* only be resolved by read-only reconciliation or a late receipt.
BecomeUnknown ==
    /\ phase = "DISPATCHED"
    /\ executed = TRUE
    /\ receiptOutcome = "NONE"
    /\ phase' = "UNKNOWN"
    /\ receiptOutcome' = "LOST"
    /\ UNCHANGED <<
        epoch, planRev, opEpoch, revoked, minAuthzEpoch, opEffects, executed,
        receiptRecorded, receiptCount, now, lastSucceededAt, cooldownDeadline,
        cooldownAtCutover, cutoverDone, unknownAtCutover, pendingOld,
        freshPending, lastTriggerEpoch, staleReflexTriggered,
        firedDuringCooldown>>

\* Negative-control hook: intentionally unused by Spec. Adding this action to
\* Next models a revocation fence bug where a revoked UNKNOWN in-flight reflex
\* issues a second Execute after cutover.
ExecuteUnknownAfterCutover ==
    /\ phase = "UNKNOWN"
    /\ revoked = TRUE
    /\ executed = TRUE
    /\ opEffects = 1
    /\ unknownAtCutover = TRUE
    /\ opEffects' = opEffects + 1
    /\ UNCHANGED <<
        epoch, planRev, phase, opEpoch, revoked, minAuthzEpoch, executed,
        receiptRecorded, receiptCount, receiptOutcome, now, lastSucceededAt,
        cooldownDeadline, cooldownAtCutover, cutoverDone, pendingOld,
        freshPending, lastTriggerEpoch, staleReflexTriggered,
        firedDuringCooldown, unknownAtCutover>>

\* Receipt absorption is allowed after cutover even if the actor was revoked:
\* the already-in-flight receipt must not be lost.
AbsorbSuccessReceipt ==
    /\ phase \in {"DISPATCHED", "RECONCILING"}
    /\ executed = TRUE
    /\ receiptOutcome = "NONE"
    /\ phase' = "SUCCEEDED"
    /\ receiptRecorded' = "SUCCEEDED"
    /\ receiptCount' = 1
    /\ receiptOutcome' = "SUCCEEDED"
    /\ lastSucceededAt' = now
    /\ cooldownDeadline' = now + CooldownWindow
    /\ UNCHANGED <<
        epoch, planRev, opEpoch, revoked, minAuthzEpoch, opEffects, executed,
        now, cooldownAtCutover, cutoverDone, unknownAtCutover, pendingOld, freshPending,
        lastTriggerEpoch, staleReflexTriggered, firedDuringCooldown>>

AbsorbLostReceipt ==
    /\ phase = "DISPATCHED"
    /\ executed = TRUE
    /\ receiptOutcome = "NONE"
    /\ phase' = "RECONCILING"
    /\ receiptOutcome' = "LOST"
    /\ UNCHANGED <<
        epoch, planRev, opEpoch, revoked, minAuthzEpoch, opEffects, executed,
        receiptRecorded, receiptCount>>
    /\ UNCHANGED CooldownVars
    /\ UNCHANGED <<
        cutoverDone, unknownAtCutover, pendingOld, freshPending, lastTriggerEpoch,
        staleReflexTriggered>>

ReconcileConfirmedSucceeded ==
    /\ phase \in {"RECONCILING", "UNKNOWN"}
    /\ executed = TRUE
    /\ receiptOutcome /= "SUCCEEDED"
    /\ phase' = "SUCCEEDED"
    /\ receiptRecorded' = "SUCCEEDED"
    /\ receiptCount' = 1
    /\ receiptOutcome' = "SUCCEEDED"
    /\ lastSucceededAt' = now
    /\ cooldownDeadline' = now + CooldownWindow
    /\ UNCHANGED <<
        epoch, planRev, opEpoch, revoked, minAuthzEpoch, opEffects, executed,
        now, cooldownAtCutover, cutoverDone, unknownAtCutover, pendingOld, freshPending,
        lastTriggerEpoch, staleReflexTriggered, firedDuringCooldown>>

ReconcileNotExecuted ==
    /\ (phase = "RECONCILING" \/ (phase = "UNKNOWN" /\ revoked))
    /\ IF revoked
       THEN phase' = "ABORTED"
       ELSE phase' = "DISPATCHED"
    /\ UNCHANGED <<
        epoch, planRev, opEpoch, revoked, minAuthzEpoch, opEffects, executed,
        receiptRecorded, receiptCount, receiptOutcome>>
    /\ UNCHANGED CooldownVars
    /\ UNCHANGED <<
        cutoverDone, unknownAtCutover, pendingOld, freshPending, lastTriggerEpoch,
        staleReflexTriggered>>

\* ---------------------------------------------------------------------------
\* Fresh events in the new topology (epoch 2)
\* ---------------------------------------------------------------------------

DeliverFreshActivate ==
    /\ freshPending = TRUE
    /\ phase = "IDLE"
    /\ (cooldownDeadline = 0 \/ now >= cooldownDeadline)
    /\ freshPending' = FALSE
    /\ phase' = "DISPATCHED"
    /\ opEpoch' = epoch
    /\ opEffects' = 0
    /\ executed' = FALSE
    /\ lastTriggerEpoch' = epoch
    \* With the cooldown guard above this is always FALSE; if a mutation ever
    \* drops the guard, the invariant catches the activation inside the window.
    /\ firedDuringCooldown' = (cooldownDeadline > 0 /\ now < cooldownDeadline)
    /\ UNCHANGED <<
        epoch, planRev, revoked, minAuthzEpoch, receiptRecorded, receiptCount,
        receiptOutcome, now, lastSucceededAt, cooldownDeadline,
        cooldownAtCutover, cutoverDone, unknownAtCutover, pendingOld, staleReflexTriggered>>

DeliverFreshSuppressed ==
    /\ freshPending = TRUE
    /\ phase = "IDLE"
    /\ cooldownDeadline > 0
    /\ now < cooldownDeadline
    /\ freshPending' = FALSE
    /\ UNCHANGED <<
        epoch, planRev, phase, opEpoch, revoked, minAuthzEpoch, opEffects,
        executed, receiptRecorded, receiptCount, receiptOutcome, now,
        lastSucceededAt, cooldownDeadline, cooldownAtCutover, cutoverDone, unknownAtCutover,
        pendingOld, lastTriggerEpoch, staleReflexTriggered,
        firedDuringCooldown>>

DeliverFreshIgnored ==
    /\ freshPending = TRUE
    /\ phase /= "IDLE"
    /\ freshPending' = FALSE
    /\ UNCHANGED <<
        epoch, planRev, phase, opEpoch, revoked, minAuthzEpoch, opEffects,
        executed, receiptRecorded, receiptCount, receiptOutcome, now,
        lastSucceededAt, cooldownDeadline, cooldownAtCutover, cutoverDone, unknownAtCutover,
        pendingOld, lastTriggerEpoch, staleReflexTriggered,
        firedDuringCooldown>>

\* ---------------------------------------------------------------------------
\* Stage 7 UnitCutover: AuthzEpoch bump + in-flight revoke + cooldown preserve
\* ---------------------------------------------------------------------------

PreserveCooldown ==
    /\ lastSucceededAt' = lastSucceededAt
    /\ cooldownDeadline' = cooldownDeadline

\* Preserve the in-flight receipt and phase across the AuthzEpoch bump so a
\* revoked UNKNOWN reflex remains eligible for read-only reconciliation.
PreserveUnknownReceipt ==
    /\ phase' = phase
    /\ executed' = executed
    /\ opEffects' = opEffects
    /\ receiptRecorded' = receiptRecorded
    /\ receiptCount' = receiptCount
    /\ receiptOutcome' = receiptOutcome

\* Negative-control hook: intentionally unused by Spec. Replacing
\* PreserveUnknownReceipt with this operator models dropping the UNKNOWN
\* receipt/reconciliation state during cutover.
DropUnknownReceipt ==
    /\ phase' = "IDLE"
    /\ executed' = FALSE
    /\ opEffects' = 0
    /\ receiptRecorded' = "NONE"
    /\ receiptCount' = 0
    /\ receiptOutcome' = "NONE"

\* Negative-control hook: intentionally unused by Spec. Resetting the cooldown
\* window to zero on cutover breaks CooldownPreservedAcrossCutover.
ResetCooldown ==
    /\ lastSucceededAt' = 0
    /\ cooldownDeadline' = 0

Cutover ==
    /\ epoch = 1
    /\ planRev = "v1"
    /\ cutoverDone = FALSE
    /\ epoch' = 2
    /\ planRev' = "v2"
    /\ cutoverDone' = TRUE
    /\ unknownAtCutover' = (unknownAtCutover \/ (phase = "UNKNOWN"))
    /\ revoked' =
        IF phase \in {"DISPATCHED", "RECONCILING", "UNKNOWN"}
        THEN TRUE
        ELSE revoked
    /\ minAuthzEpoch' =
        IF phase \in {"DISPATCHED", "RECONCILING", "UNKNOWN"}
        THEN 2
        ELSE minAuthzEpoch
    /\ cooldownAtCutover' = cooldownDeadline
    /\ PreserveCooldown
    /\ PreserveUnknownReceipt
    /\ freshPending' = TRUE
    /\ UNCHANGED <<
        opEpoch, now, pendingOld, lastTriggerEpoch,
        staleReflexTriggered, firedDuringCooldown>>

Stutter == UNCHANGED vars

Next ==
    \/ SeedCooldown
    \/ \E kind \in pendingOld : DeliverOldActivate(kind)
    \/ \E kind \in pendingOld : DeliverOldNoOp(kind)
    \/ \E kind \in pendingOld : DeliverOldStale(kind)
    \/ Tick
    \/ ExecuteExternalEffect
    \/ BecomeUnknown
    \/ AbsorbSuccessReceipt
    \/ AbsorbLostReceipt
    \/ ReconcileConfirmedSucceeded
    \/ ReconcileNotExecuted
    \/ DeliverFreshActivate
    \/ DeliverFreshSuppressed
    \/ DeliverFreshIgnored
    \/ Cutover
    \/ Stutter

Spec == Init /\ [][Next]_vars

\* ---------------------------------------------------------------------------
\* Invariants
\* ---------------------------------------------------------------------------

TypeOK ==
    /\ epoch \in {1, 2}
    /\ planRev \in {"v1", "v2"}
    /\ phase \in Phases
    /\ opEpoch \in {0, 1, 2}
    /\ revoked \in BOOLEAN
    /\ minAuthzEpoch \in {0, 1, 2}
    /\ opEffects \in 0..2
    /\ executed \in BOOLEAN
    /\ receiptRecorded \in {"NONE", "SUCCEEDED"}
    /\ receiptCount \in 0..1
    /\ receiptOutcome \in {"NONE", "SUCCEEDED", "LOST"}
    /\ now \in 0..1
    /\ lastSucceededAt \in 0..1
    /\ cooldownDeadline \in 0..3
    /\ cooldownAtCutover \in 0..3
    /\ cutoverDone \in BOOLEAN
    /\ unknownAtCutover \in BOOLEAN
    /\ pendingOld \in SUBSET EventKinds
    /\ freshPending \in BOOLEAN
    /\ lastTriggerEpoch \in {0, 1, 2}
    /\ staleReflexTriggered \in BOOLEAN
    /\ firedDuringCooldown \in BOOLEAN

\* Delayed judge, gate, or timeout callbacks from an older AuthzEpoch can
\* never trigger a reflex in the new topology.
StaleEpochNeverFiresNewReflex ==
    /\ staleReflexTriggered = FALSE
    /\ (cutoverDone /\ lastTriggerEpoch = 1 /\ phase \in {"DISPATCHED", "RECONCILING", "UNKNOWN"})
       => (revoked = TRUE)

\* An in-flight reflex already DISPATCHED, UNKNOWN, or reconciling across
\* cutover completes without losing its receipt or double-executing side
\* effects.
InFlightReflexCompletesExactlyOnceAcrossCutover ==
    /\ opEffects <= 1
    /\ (phase \in {"UNKNOWN", "RECONCILING"}) => (executed = TRUE)
    /\ (phase = "SUCCEEDED") =>
        (opEffects = 1 /\ receiptRecorded = "SUCCEEDED" /\ receiptCount = 1)
    /\ (receiptOutcome = "SUCCEEDED") =>
        (receiptRecorded = "SUCCEEDED" /\ phase = "SUCCEEDED")

\* A revoked UNKNOWN in-flight reflex must never be re-dispatched, and its
\* pre-existing receipt/reconciliation state must survive cutover so a late
\* read-only reconciliation result can still be absorbed exactly once.
CanExecute ==
    phase = "DISPATCHED" /\ ~executed /\ ~revoked /\ opEffects = 0

UnknownRevokedAcrossCutoverPreservesReceipt ==
    /\ unknownAtCutover =>
        (revoked = TRUE
         /\ minAuthzEpoch = 2
         /\ executed = TRUE
         /\ phase \in {"UNKNOWN", "RECONCILING", "SUCCEEDED", "ABORTED"}
         /\ ~CanExecute)
    /\ (unknownAtCutover /\ phase \in {"UNKNOWN", "RECONCILING"}) =>
        (receiptOutcome = "LOST" /\ receiptRecorded = "NONE" /\ receiptCount = 0)
    /\ (unknownAtCutover /\ phase = "SUCCEEDED") =>
        (receiptRecorded = "SUCCEEDED" /\ receiptCount = 1)

\* Active cooldown suppression windows survive cutover without resetting to 0.
CooldownPreservedAcrossCutover ==
    /\ (cutoverDone /\ cooldownAtCutover > 0) =>
        (cooldownDeadline >= cooldownAtCutover /\ cooldownDeadline > 0)
    /\ (cooldownDeadline > 0) =>
        (cooldownDeadline = lastSucceededAt + CooldownWindow)
    /\ (now < cooldownDeadline) => (firedDuringCooldown = FALSE)

\* ---------------------------------------------------------------------------
\* Bounded witness trace: external operation becomes UNKNOWN -> Cutover ->
\* read-only reconciliation absorbs the receipt. Exercised by the formal test
\* suite to prove the UNKNOWN lifecycle is reachable and never re-executes.
\* ---------------------------------------------------------------------------

UnknownTraceInit ==
    /\ epoch = 1
    /\ planRev = "v1"
    /\ phase = "DISPATCHED"
    /\ opEpoch = 1
    /\ revoked = FALSE
    /\ minAuthzEpoch = 0
    /\ opEffects = 1
    /\ executed = TRUE
    /\ receiptRecorded = "NONE"
    /\ receiptCount = 0
    /\ receiptOutcome = "NONE"
    /\ now = 0
    /\ lastSucceededAt = 0
    /\ cooldownDeadline = 0
    /\ cooldownAtCutover = 0
    /\ cutoverDone = FALSE
    /\ unknownAtCutover = FALSE
    /\ pendingOld = {}
    /\ freshPending = FALSE
    /\ lastTriggerEpoch = 1
    /\ staleReflexTriggered = FALSE
    /\ firedDuringCooldown = FALSE

UnknownTraceStep ==
    IF phase = "DISPATCHED" /\ receiptOutcome = "NONE"
    THEN BecomeUnknown
    ELSE IF phase = "UNKNOWN" /\ cutoverDone = FALSE
    THEN Cutover
    ELSE IF phase = "UNKNOWN" /\ cutoverDone = TRUE
    THEN ReconcileConfirmedSucceeded
    ELSE UNCHANGED vars

UnknownTraceSpec ==
    UnknownTraceInit /\ [][UnknownTraceStep]_vars /\ WF_vars(UnknownTraceStep)

UnknownTraceReceiptAbsorbed ==
    <>(phase = "SUCCEEDED"
       /\ receiptRecorded = "SUCCEEDED"
       /\ receiptCount = 1
       /\ receiptOutcome = "SUCCEEDED"
       /\ revoked = TRUE
       /\ minAuthzEpoch = 2
       /\ unknownAtCutover = TRUE)

UnknownTraceNoSecondExecute ==
    unknownAtCutover =>
        (phase \in {"UNKNOWN", "SUCCEEDED"} /\ ~CanExecute)

UnknownTraceExactlyOneEffect ==
    opEffects = 1

====
