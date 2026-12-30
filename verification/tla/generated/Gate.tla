---- MODULE Gate ----
EXTENDS Integers, Sequences, FiniteSets, TLC

VARIABLES Phase, LastActionEmitted, EverResolved, PendingBurst, outbox, reminders, sf_wake

OutboxMsgDom == {"msg"}

vars == <<Phase, LastActionEmitted, EverResolved, PendingBurst, outbox, reminders, sf_wake>>

Init ==
    /\ Phase = "ACTIVE"
    /\ LastActionEmitted = FALSE
    /\ EverResolved = FALSE
    /\ PendingBurst = 0
    /\ outbox = <<>>
    /\ reminders = {}
    /\ sf_wake = {}

ApplyEvent ==
    \/ ( /\ (Phase /= "GCED")
         /\ (Len(outbox) = 0 \/ (PendingBurst < 2))
         /\ "ACTIVE" \in {"ACTIVE", "CONFLICT", "GCED", "RESOLVED"}
         /\ Len(outbox) = 0
         /\ (1) \in 0..2
         /\ Len(outbox) < 2
         /\ Phase' = "ACTIVE"
         /\ LastActionEmitted' = TRUE
         /\ EverResolved' = FALSE
         /\ PendingBurst' = 1
         /\ outbox' = Append(outbox, "msg")
         /\ reminders' = reminders \cup {"nerv_outbox_ack_retry"}
         /\ UNCHANGED <<sf_wake>>
         )
    \/ ( /\ (Phase /= "GCED")
         /\ (Len(outbox) = 0 \/ (PendingBurst < 2))
         /\ "ACTIVE" \in {"ACTIVE", "CONFLICT", "GCED", "RESOLVED"}
         /\ ~(Len(outbox) = 0)
         /\ ((PendingBurst + 1)) \in 0..2
         /\ Len(outbox) < 2
         /\ Phase' = "ACTIVE"
         /\ LastActionEmitted' = TRUE
         /\ EverResolved' = FALSE
         /\ PendingBurst' = (PendingBurst + 1)
         /\ outbox' = Append(outbox, "msg")
         /\ reminders' = reminders \cup {"nerv_outbox_ack_retry"}
         /\ UNCHANGED <<sf_wake>>
         )
    \/ ( /\ (Phase /= "GCED")
         /\ "CONFLICT" \in {"ACTIVE", "CONFLICT", "GCED", "RESOLVED"}
         /\ Len(outbox) = 0
         /\ (0) \in 0..2
         /\ Phase' = "CONFLICT"
         /\ LastActionEmitted' = FALSE
         /\ EverResolved' = FALSE
         /\ PendingBurst' = 0
         /\ UNCHANGED <<outbox, reminders, sf_wake>>
         )
    \/ ( /\ (Phase /= "GCED")
         /\ "CONFLICT" \in {"ACTIVE", "CONFLICT", "GCED", "RESOLVED"}
         /\ ~(Len(outbox) = 0)
         /\ Phase' = "CONFLICT"
         /\ LastActionEmitted' = FALSE
         /\ EverResolved' = FALSE
         /\ UNCHANGED <<PendingBurst, outbox, reminders, sf_wake>>
         )
    \/ ( /\ (Phase /= "GCED")
         /\ "RESOLVED" \in {"ACTIVE", "CONFLICT", "GCED", "RESOLVED"}
         /\ Len(outbox) = 0
         /\ (0) \in 0..2
         /\ Phase' = "RESOLVED"
         /\ LastActionEmitted' = FALSE
         /\ EverResolved' = TRUE
         /\ PendingBurst' = 0
         /\ UNCHANGED <<outbox, reminders, sf_wake>>
         )
    \/ ( /\ (Phase /= "GCED")
         /\ "RESOLVED" \in {"ACTIVE", "CONFLICT", "GCED", "RESOLVED"}
         /\ ~(Len(outbox) = 0)
         /\ Phase' = "RESOLVED"
         /\ LastActionEmitted' = FALSE
         /\ EverResolved' = TRUE
         /\ UNCHANGED <<PendingBurst, outbox, reminders, sf_wake>>
         )
    \/ ( /\ (Phase /= "GCED")
         /\ "ACTIVE" \in {"ACTIVE", "CONFLICT", "GCED", "RESOLVED"}
         /\ Len(outbox) = 0
         /\ (0) \in 0..2
         /\ Phase' = "ACTIVE"
         /\ LastActionEmitted' = FALSE
         /\ EverResolved' = FALSE
         /\ PendingBurst' = 0
         /\ UNCHANGED <<outbox, reminders, sf_wake>>
         )
    \/ ( /\ (Phase /= "GCED")
         /\ "ACTIVE" \in {"ACTIVE", "CONFLICT", "GCED", "RESOLVED"}
         /\ ~(Len(outbox) = 0)
         /\ Phase' = "ACTIVE"
         /\ LastActionEmitted' = FALSE
         /\ EverResolved' = FALSE
         /\ UNCHANGED <<PendingBurst, outbox, reminders, sf_wake>>
         )
    \/ ( /\ (Phase /= "GCED")
         /\ UNCHANGED <<Phase, LastActionEmitted, EverResolved, PendingBurst, outbox, reminders, sf_wake>>
         )

TryGC ==
    \/ ( /\ (Phase = "RESOLVED")
         /\ Len(outbox) = 0
         /\ "GCED" \in {"ACTIVE", "CONFLICT", "GCED", "RESOLVED"}
         /\ (0) \in 0..2
         /\ Phase' = "GCED"
         /\ LastActionEmitted' = FALSE
         /\ PendingBurst' = 0
         /\ UNCHANGED <<EverResolved, outbox, reminders, sf_wake>>
         )
    \/ ( /\ (Phase = "RESOLVED")
         /\ Len(outbox) = 0
         /\ UNCHANGED <<Phase, LastActionEmitted, EverResolved, PendingBurst, outbox, reminders, sf_wake>>
         )
    \/ ( /\ (Phase = "RESOLVED")
         /\ Len(outbox) = 0
         /\ UNCHANGED <<Phase, LastActionEmitted, EverResolved, PendingBurst, outbox, reminders, sf_wake>>
         )

DeliverOutboxHead ==
    /\ Len(outbox) > 0
    /\ outbox' = Tail(outbox)
    /\ reminders' = IF Len(Tail(outbox)) = 0 THEN reminders \ {"nerv_outbox_ack_retry"} ELSE reminders
    /\ UNCHANGED <<Phase, LastActionEmitted, EverResolved, PendingBurst, sf_wake>>

RunWake == FALSE

Next ==
    \/ ApplyEvent
    \/ TryGC
    \/ DeliverOutboxHead
    \/ RunWake

TypeOK ==
    /\ Phase \in {"ACTIVE", "CONFLICT", "GCED", "RESOLVED"}
    /\ LastActionEmitted \in BOOLEAN
    /\ EverResolved \in BOOLEAN
    /\ PendingBurst \in 0..2
    /\ outbox \in Seq(OutboxMsgDom) /\ Len(outbox) <= 2
    /\ reminders \in SUBSET {"nerv_outbox_ack_retry"}
    /\ sf_wake \in SUBSET {}

OutboxAckReminderInvariant == Len(outbox) > 0 => "nerv_outbox_ack_retry" \in reminders

Inv_ConflictBlocksEmit == ((Phase = "CONFLICT")) => (~(LastActionEmitted))

Inv_ActiveNeverGCed == ((Phase = "GCED")) => ((EverResolved /\ Len(outbox) = 0))

Live_OutboxDrains == []<>(Len(outbox) = 0)

Spec ==
    /\ Init
    /\ [][Next]_vars
    /\ WF_vars(DeliverOutboxHead)
    /\ WF_vars(RunWake)

====
