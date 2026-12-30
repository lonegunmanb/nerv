---- MODULE Timeout ----
EXTENDS Integers, Sequences, FiniteSets, TLC

VARIABLES Phase, TimerArmed, PendingReschedule, RearmSuperseded, LastTickFired, PendingExpiries, outbox, reminders, sf_wake, cont

OutboxMsgDom == {"msg"}

vars == <<Phase, TimerArmed, PendingReschedule, RearmSuperseded, LastTickFired, PendingExpiries, outbox, reminders, sf_wake, cont>>

Init ==
    /\ Phase = "IDLE"
    /\ TimerArmed = FALSE
    /\ PendingReschedule = FALSE
    /\ RearmSuperseded = FALSE
    /\ LastTickFired = FALSE
    /\ PendingExpiries = 0
    /\ outbox = <<>>
    /\ reminders = {}
    /\ sf_wake = {}
    /\ cont = {}

Arm ==
    \/ ( /\ (Phase = "IDLE")
         /\ "ARMED" \in {"ARMED", "EXPIRED", "IDLE", "REVOKED"}
         /\ Len(outbox) = 0
         /\ (0) \in 0..2
         /\ Phase' = "ARMED"
         /\ TimerArmed' = TRUE
         /\ PendingReschedule' = FALSE
         /\ RearmSuperseded' = FALSE
         /\ LastTickFired' = FALSE
         /\ PendingExpiries' = 0
         /\ reminders' = reminders \cup {"timeout_due"}
         /\ UNCHANGED <<outbox, sf_wake, cont>>
         )
    \/ ( /\ (Phase = "IDLE")
         /\ "ARMED" \in {"ARMED", "EXPIRED", "IDLE", "REVOKED"}
         /\ ~(Len(outbox) = 0)
         /\ Phase' = "ARMED"
         /\ TimerArmed' = TRUE
         /\ PendingReschedule' = FALSE
         /\ RearmSuperseded' = FALSE
         /\ LastTickFired' = FALSE
         /\ reminders' = reminders \cup {"timeout_due"}
         /\ UNCHANGED <<PendingExpiries, outbox, sf_wake, cont>>
         )

Disarm ==
    \/ ( /\ ((Phase = "ARMED") \/ (Phase = "EXPIRED"))
         /\ "IDLE" \in {"ARMED", "EXPIRED", "IDLE", "REVOKED"}
         /\ Len(outbox) = 0
         /\ (0) \in 0..2
         /\ Phase' = "IDLE"
         /\ TimerArmed' = FALSE
         /\ PendingReschedule' = FALSE
         /\ RearmSuperseded' = FALSE
         /\ LastTickFired' = FALSE
         /\ PendingExpiries' = 0
         /\ reminders' = reminders \ {"timeout_due"}
         /\ UNCHANGED <<outbox, sf_wake, cont>>
         )
    \/ ( /\ ((Phase = "ARMED") \/ (Phase = "EXPIRED"))
         /\ "IDLE" \in {"ARMED", "EXPIRED", "IDLE", "REVOKED"}
         /\ ~(Len(outbox) = 0)
         /\ Phase' = "IDLE"
         /\ TimerArmed' = FALSE
         /\ PendingReschedule' = FALSE
         /\ RearmSuperseded' = FALSE
         /\ LastTickFired' = FALSE
         /\ reminders' = reminders \ {"timeout_due"}
         /\ UNCHANGED <<PendingExpiries, outbox, sf_wake, cont>>
         )

OnTick ==
    \/ ( /\ ((((Phase = "ARMED") \/ (Phase = "EXPIRED")) /\ TimerArmed) /\ (Len(outbox) = 0 \/ (PendingExpiries < 2)))
         /\ "EXPIRED" \in {"ARMED", "EXPIRED", "IDLE", "REVOKED"}
         /\ Len(outbox) = 0
         /\ (1) \in 0..2
         /\ Len(outbox) < 2
         /\ Phase' = "EXPIRED"
         /\ TimerArmed' = FALSE
         /\ PendingReschedule' = FALSE
         /\ RearmSuperseded' = FALSE
         /\ LastTickFired' = TRUE
         /\ PendingExpiries' = 1
         /\ outbox' = Append(outbox, "msg")
         /\ reminders' = reminders \cup {"nerv_outbox_ack_retry"}
         /\ sf_wake' = sf_wake \cup {"RearmRepeat"}
         /\ UNCHANGED <<cont>>
         )
    \/ ( /\ ((((Phase = "ARMED") \/ (Phase = "EXPIRED")) /\ TimerArmed) /\ (Len(outbox) = 0 \/ (PendingExpiries < 2)))
         /\ "EXPIRED" \in {"ARMED", "EXPIRED", "IDLE", "REVOKED"}
         /\ ~(Len(outbox) = 0)
         /\ ((PendingExpiries + 1)) \in 0..2
         /\ Len(outbox) < 2
         /\ Phase' = "EXPIRED"
         /\ TimerArmed' = FALSE
         /\ PendingReschedule' = FALSE
         /\ RearmSuperseded' = FALSE
         /\ LastTickFired' = TRUE
         /\ PendingExpiries' = (PendingExpiries + 1)
         /\ outbox' = Append(outbox, "msg")
         /\ reminders' = reminders \cup {"nerv_outbox_ack_retry"}
         /\ sf_wake' = sf_wake \cup {"RearmRepeat"}
         /\ UNCHANGED <<cont>>
         )
    \/ ( /\ ((((Phase = "ARMED") \/ (Phase = "EXPIRED")) /\ TimerArmed) /\ (Len(outbox) = 0 \/ (PendingExpiries < 2)))
         /\ "EXPIRED" \in {"ARMED", "EXPIRED", "IDLE", "REVOKED"}
         /\ Len(outbox) = 0
         /\ (1) \in 0..2
         /\ Len(outbox) < 2
         /\ Phase' = "EXPIRED"
         /\ TimerArmed' = TRUE
         /\ PendingReschedule' = TRUE
         /\ RearmSuperseded' = TRUE
         /\ LastTickFired' = TRUE
         /\ PendingExpiries' = 1
         /\ outbox' = Append(outbox, "msg")
         /\ reminders' = reminders \cup {"nerv_outbox_ack_retry"}
         /\ sf_wake' = sf_wake \cup {"RearmRepeat"}
         /\ UNCHANGED <<cont>>
         )
    \/ ( /\ ((((Phase = "ARMED") \/ (Phase = "EXPIRED")) /\ TimerArmed) /\ (Len(outbox) = 0 \/ (PendingExpiries < 2)))
         /\ "EXPIRED" \in {"ARMED", "EXPIRED", "IDLE", "REVOKED"}
         /\ ~(Len(outbox) = 0)
         /\ ((PendingExpiries + 1)) \in 0..2
         /\ Len(outbox) < 2
         /\ Phase' = "EXPIRED"
         /\ TimerArmed' = TRUE
         /\ PendingReschedule' = TRUE
         /\ RearmSuperseded' = TRUE
         /\ LastTickFired' = TRUE
         /\ PendingExpiries' = (PendingExpiries + 1)
         /\ outbox' = Append(outbox, "msg")
         /\ reminders' = reminders \cup {"nerv_outbox_ack_retry"}
         /\ sf_wake' = sf_wake \cup {"RearmRepeat"}
         /\ UNCHANGED <<cont>>
         )
    \/ ( /\ LastTickFired' = FALSE
         /\ sf_wake' = sf_wake \cup {"RearmRepeat"}
         /\ UNCHANGED <<Phase, TimerArmed, PendingReschedule, RearmSuperseded, PendingExpiries, outbox, reminders, cont>>
         )

RearmRepeat_S0 ==
    /\ ~("RearmRepeat_S1" \in cont)
    /\ ((Phase = "EXPIRED") /\ PendingReschedule)
    /\ TimerArmed' = TRUE
    /\ RearmSuperseded' = FALSE
    /\ reminders' = reminders \cup {"timeout_due"}
    /\ cont' = cont \cup {"RearmRepeat_S1"}
    /\ UNCHANGED <<Phase, PendingReschedule, LastTickFired, PendingExpiries, outbox, sf_wake>>

RearmRepeat_S1 ==
    \/ ( /\ "RearmRepeat_S1" \in cont
         /\ (((Phase = "EXPIRED") /\ PendingReschedule) /\ ~(RearmSuperseded))
         /\ PendingReschedule' = FALSE
         /\ cont' = cont \ {"RearmRepeat_S1"}
         /\ UNCHANGED <<Phase, TimerArmed, RearmSuperseded, LastTickFired, PendingExpiries, outbox, reminders, sf_wake>>
         )
    \/ ( /\ "RearmRepeat_S1" \in cont
         /\ ~((((Phase = "EXPIRED") /\ PendingReschedule) /\ ~(RearmSuperseded)))
         /\ cont' = cont \ {"RearmRepeat_S1"}
         /\ UNCHANGED <<Phase, TimerArmed, PendingReschedule, RearmSuperseded, LastTickFired, PendingExpiries, outbox, reminders, sf_wake>>
         )

Revoke ==
    \/ ( /\ (Phase /= "REVOKED")
         /\ "REVOKED" \in {"ARMED", "EXPIRED", "IDLE", "REVOKED"}
         /\ Len(outbox) = 0
         /\ (0) \in 0..2
         /\ Phase' = "REVOKED"
         /\ TimerArmed' = FALSE
         /\ PendingReschedule' = FALSE
         /\ RearmSuperseded' = FALSE
         /\ LastTickFired' = FALSE
         /\ PendingExpiries' = 0
         /\ reminders' = reminders \ {"timeout_due"}
         /\ UNCHANGED <<outbox, sf_wake, cont>>
         )
    \/ ( /\ (Phase /= "REVOKED")
         /\ "REVOKED" \in {"ARMED", "EXPIRED", "IDLE", "REVOKED"}
         /\ ~(Len(outbox) = 0)
         /\ Phase' = "REVOKED"
         /\ TimerArmed' = FALSE
         /\ PendingReschedule' = FALSE
         /\ RearmSuperseded' = FALSE
         /\ LastTickFired' = FALSE
         /\ reminders' = reminders \ {"timeout_due"}
         /\ UNCHANGED <<PendingExpiries, outbox, sf_wake, cont>>
         )

DeliverOutboxHead ==
    /\ Len(outbox) > 0
    /\ outbox' = Tail(outbox)
    /\ reminders' = IF Len(Tail(outbox)) = 0 THEN reminders \ {"nerv_outbox_ack_retry"} ELSE reminders
    /\ UNCHANGED <<Phase, TimerArmed, PendingReschedule, RearmSuperseded, LastTickFired, PendingExpiries, sf_wake, cont>>

RunWake ==
    /\ "RearmRepeat" \in sf_wake
    /\ ~("RearmRepeat_S1" \in cont)
    /\ ((Phase = "EXPIRED") /\ PendingReschedule)
    /\ TimerArmed' = TRUE
    /\ RearmSuperseded' = FALSE
    /\ reminders' = reminders \cup {"timeout_due"}
    /\ sf_wake' = sf_wake \ {"RearmRepeat"}
    /\ cont' = cont \cup {"RearmRepeat_S1"}
    /\ UNCHANGED <<Phase, PendingReschedule, LastTickFired, PendingExpiries, outbox>>

Next ==
    \/ Arm
    \/ Disarm
    \/ OnTick
    \/ RearmRepeat_S1
    \/ Revoke
    \/ DeliverOutboxHead
    \/ RunWake

TypeOK ==
    /\ Phase \in {"ARMED", "EXPIRED", "IDLE", "REVOKED"}
    /\ TimerArmed \in BOOLEAN
    /\ PendingReschedule \in BOOLEAN
    /\ RearmSuperseded \in BOOLEAN
    /\ LastTickFired \in BOOLEAN
    /\ PendingExpiries \in 0..2
    /\ outbox \in Seq(OutboxMsgDom) /\ Len(outbox) <= 2
    /\ reminders \in SUBSET {"nerv_outbox_ack_retry", "timeout_due"}
    /\ sf_wake \in SUBSET {"RearmRepeat"}
    /\ cont \in SUBSET {"RearmRepeat_S1"}

OutboxAckReminderInvariant == Len(outbox) > 0 => "nerv_outbox_ack_retry" \in reminders

Inv_NoGhostExpireWhenIdleOrRevoked == (((Phase = "IDLE") \/ (Phase = "REVOKED"))) => (((~(LastTickFired) /\ ~(TimerArmed)) /\ ~(PendingReschedule)))

Live_OutboxDrains == []<>(Len(outbox) = 0)

Spec ==
    /\ Init
    /\ [][Next]_vars
    /\ WF_vars(DeliverOutboxHead)
    /\ WF_vars(RunWake)
    /\ WF_vars(RearmRepeat_S1)

====
