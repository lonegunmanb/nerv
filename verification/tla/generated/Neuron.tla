---- MODULE Neuron ----
EXTENDS Integers, Sequences, FiniteSets, TLC

VARIABLES Revoked, InCooldown, LastActionFired, EvidenceRecorded, PendingBurst, outbox, reminders, sf_wake

OutboxMsgDom == {"msg"}

vars == <<Revoked, InCooldown, LastActionFired, EvidenceRecorded, PendingBurst, outbox, reminders, sf_wake>>

Init ==
    /\ Revoked = FALSE
    /\ InCooldown = FALSE
    /\ LastActionFired = FALSE
    /\ EvidenceRecorded = FALSE
    /\ PendingBurst = 0
    /\ outbox = <<>>
    /\ reminders = {}
    /\ sf_wake = {}

IngestEvidence ==
    \/ ( /\ (~(Revoked) /\ (Len(outbox) = 0 \/ (PendingBurst < 2)))
         /\ Len(outbox) = 0
         /\ (1) \in 0..2
         /\ Len(outbox) < 2
         /\ InCooldown' = TRUE
         /\ LastActionFired' = TRUE
         /\ EvidenceRecorded' = TRUE
         /\ PendingBurst' = 1
         /\ outbox' = Append(outbox, "msg")
         /\ reminders' = reminders \cup {"nerv_outbox_ack_retry"}
         /\ UNCHANGED <<Revoked, sf_wake>>
         )
    \/ ( /\ (~(Revoked) /\ (Len(outbox) = 0 \/ (PendingBurst < 2)))
         /\ ~(Len(outbox) = 0)
         /\ ((PendingBurst + 1)) \in 0..2
         /\ Len(outbox) < 2
         /\ InCooldown' = TRUE
         /\ LastActionFired' = TRUE
         /\ EvidenceRecorded' = TRUE
         /\ PendingBurst' = (PendingBurst + 1)
         /\ outbox' = Append(outbox, "msg")
         /\ reminders' = reminders \cup {"nerv_outbox_ack_retry"}
         /\ UNCHANGED <<Revoked, sf_wake>>
         )
    \/ ( /\ Len(outbox) = 0
         /\ (0) \in 0..2
         /\ InCooldown' = TRUE
         /\ LastActionFired' = FALSE
         /\ EvidenceRecorded' = TRUE
         /\ PendingBurst' = 0
         /\ UNCHANGED <<Revoked, outbox, reminders, sf_wake>>
         )
    \/ ( /\ ~(Len(outbox) = 0)
         /\ InCooldown' = TRUE
         /\ LastActionFired' = FALSE
         /\ EvidenceRecorded' = TRUE
         /\ UNCHANGED <<Revoked, PendingBurst, outbox, reminders, sf_wake>>
         )
    \/ ( /\ Len(outbox) = 0
         /\ (0) \in 0..2
         /\ Revoked' = TRUE
         /\ LastActionFired' = FALSE
         /\ EvidenceRecorded' = TRUE
         /\ PendingBurst' = 0
         /\ UNCHANGED <<InCooldown, outbox, reminders, sf_wake>>
         )
    \/ ( /\ ~(Len(outbox) = 0)
         /\ Revoked' = TRUE
         /\ LastActionFired' = FALSE
         /\ EvidenceRecorded' = TRUE
         /\ UNCHANGED <<InCooldown, PendingBurst, outbox, reminders, sf_wake>>
         )
    \/ ( /\ Len(outbox) = 0
         /\ (0) \in 0..2
         /\ InCooldown' = FALSE
         /\ LastActionFired' = FALSE
         /\ EvidenceRecorded' = TRUE
         /\ PendingBurst' = 0
         /\ UNCHANGED <<Revoked, outbox, reminders, sf_wake>>
         )
    \/ ( /\ ~(Len(outbox) = 0)
         /\ InCooldown' = FALSE
         /\ LastActionFired' = FALSE
         /\ EvidenceRecorded' = TRUE
         /\ UNCHANGED <<Revoked, PendingBurst, outbox, reminders, sf_wake>>
         )

Revoke ==
    \/ ( /\ Len(outbox) = 0
         /\ (0) \in 0..2
         /\ Revoked' = TRUE
         /\ LastActionFired' = FALSE
         /\ PendingBurst' = 0
         /\ UNCHANGED <<InCooldown, EvidenceRecorded, outbox, reminders, sf_wake>>
         )
    \/ ( /\ ~(Len(outbox) = 0)
         /\ Revoked' = TRUE
         /\ LastActionFired' = FALSE
         /\ UNCHANGED <<InCooldown, EvidenceRecorded, PendingBurst, outbox, reminders, sf_wake>>
         )
    \/ ( /\ Len(outbox) = 0
         /\ (0) \in 0..2
         /\ PendingBurst' = 0
         /\ UNCHANGED <<Revoked, InCooldown, LastActionFired, EvidenceRecorded, outbox, reminders, sf_wake>>
         )
    \/ ( /\ ~(Len(outbox) = 0)
         /\ UNCHANGED <<Revoked, InCooldown, LastActionFired, EvidenceRecorded, PendingBurst, outbox, reminders, sf_wake>>
         )

DeliverOutboxHead ==
    /\ Len(outbox) > 0
    /\ outbox' = Tail(outbox)
    /\ reminders' = IF Len(Tail(outbox)) = 0 THEN reminders \ {"nerv_outbox_ack_retry"} ELSE reminders
    /\ UNCHANGED <<Revoked, InCooldown, LastActionFired, EvidenceRecorded, PendingBurst, sf_wake>>

RunWake == FALSE

Next ==
    \/ IngestEvidence
    \/ Revoke
    \/ DeliverOutboxHead
    \/ RunWake

TypeOK ==
    /\ Revoked \in BOOLEAN
    /\ InCooldown \in BOOLEAN
    /\ LastActionFired \in BOOLEAN
    /\ EvidenceRecorded \in BOOLEAN
    /\ PendingBurst \in 0..2
    /\ outbox \in Seq(OutboxMsgDom) /\ Len(outbox) <= 2
    /\ reminders \in SUBSET {"nerv_outbox_ack_retry"}
    /\ sf_wake \in SUBSET {}

OutboxAckReminderInvariant == Len(outbox) > 0 => "nerv_outbox_ack_retry" \in reminders

Inv_RevokedNeverFiresEmit == (Revoked) => (~(LastActionFired))

Live_OutboxDrains == []<>(Len(outbox) = 0)

Spec ==
    /\ Init
    /\ [][Next]_vars
    /\ WF_vars(DeliverOutboxHead)
    /\ WF_vars(RunWake)

====
