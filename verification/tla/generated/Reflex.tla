---- MODULE Reflex ----
EXTENDS Integers, Sequences, FiniteSets, TLC

VARIABLES Phase, Mode, Revoked, StartedExecuteWhileRevoked, outbox, reminders, sf_wake, inflight

OutboxMsgDom == {"msg"}

vars == <<Phase, Mode, Revoked, StartedExecuteWhileRevoked, outbox, reminders, sf_wake, inflight>>

Init ==
    /\ Phase = "IDLE"
    /\ Mode = "non_replayable"
    /\ Revoked = FALSE
    /\ StartedExecuteWhileRevoked = FALSE
    /\ outbox = <<>>
    /\ reminders = {}
    /\ sf_wake = {}
    /\ inflight = "NONE"

EvaluateAndDispatch ==
    \/ ( /\ ((Phase = "IDLE") /\ ~(Revoked))
         /\ "DISPATCHED" \in {"ABORTED", "DISPATCHED", "IDLE", "MANUAL_REVIEW", "RECONCILING", "SUCCEEDED", "UNKNOWN"}
         /\ "idempotent" \in {"idempotent", "non_replayable", "reconcilable"}
         /\ Phase' = "DISPATCHED"
         /\ Mode' = "idempotent"
         /\ sf_wake' = sf_wake \cup {"RunStep"}
         /\ UNCHANGED <<Revoked, StartedExecuteWhileRevoked, outbox, reminders, inflight>>
         )
    \/ ( /\ ((Phase = "IDLE") /\ ~(Revoked))
         /\ "DISPATCHED" \in {"ABORTED", "DISPATCHED", "IDLE", "MANUAL_REVIEW", "RECONCILING", "SUCCEEDED", "UNKNOWN"}
         /\ "reconcilable" \in {"idempotent", "non_replayable", "reconcilable"}
         /\ Phase' = "DISPATCHED"
         /\ Mode' = "reconcilable"
         /\ sf_wake' = sf_wake \cup {"RunStep"}
         /\ UNCHANGED <<Revoked, StartedExecuteWhileRevoked, outbox, reminders, inflight>>
         )
    \/ ( /\ ((Phase = "IDLE") /\ ~(Revoked))
         /\ "DISPATCHED" \in {"ABORTED", "DISPATCHED", "IDLE", "MANUAL_REVIEW", "RECONCILING", "SUCCEEDED", "UNKNOWN"}
         /\ "non_replayable" \in {"idempotent", "non_replayable", "reconcilable"}
         /\ Phase' = "DISPATCHED"
         /\ Mode' = "non_replayable"
         /\ sf_wake' = sf_wake \cup {"RunStep"}
         /\ UNCHANGED <<Revoked, StartedExecuteWhileRevoked, outbox, reminders, inflight>>
         )
    \/ ( /\ (Phase = "IDLE")
         /\ "ABORTED" \in {"ABORTED", "DISPATCHED", "IDLE", "MANUAL_REVIEW", "RECONCILING", "SUCCEEDED", "UNKNOWN"}
         /\ Phase' = "ABORTED"
         /\ UNCHANGED <<Mode, Revoked, StartedExecuteWhileRevoked, outbox, reminders, sf_wake, inflight>>
         )
    \/ ( /\ (Phase /= "IDLE")
         /\ UNCHANGED <<Phase, Mode, Revoked, StartedExecuteWhileRevoked, outbox, reminders, sf_wake, inflight>>
         )

RunStep_S0 ==
    \/ ( /\ inflight = "NONE"
         /\ (((Phase = "DISPATCHED") /\ ~(Revoked)) \/ (Phase = "RECONCILING"))
         /\ (Phase = "DISPATCHED")
         /\ StartedExecuteWhileRevoked' = Revoked
         /\ inflight' = "RunStep_S0"
         /\ UNCHANGED <<Phase, Mode, Revoked, outbox, reminders, sf_wake>>
         )
    \/ ( /\ inflight = "NONE"
         /\ (((Phase = "DISPATCHED") /\ ~(Revoked)) \/ (Phase = "RECONCILING"))
         /\ ~((Phase = "DISPATCHED"))
         /\ inflight' = "RunStep_S0"
         /\ UNCHANGED <<Phase, Mode, Revoked, StartedExecuteWhileRevoked, outbox, reminders, sf_wake>>
         )

RunStep_S1 ==
    \/ ( /\ inflight = "RunStep_S0"
         /\ ((Phase = "DISPATCHED") \/ (Phase = "RECONCILING"))
         /\ "SUCCEEDED" \in {"ABORTED", "DISPATCHED", "IDLE", "MANUAL_REVIEW", "RECONCILING", "SUCCEEDED", "UNKNOWN"}
         /\ Len(outbox) < 2
         /\ Phase' = "SUCCEEDED"
         /\ outbox' = Append(outbox, "msg")
         /\ reminders' = reminders \cup {"nerv_outbox_ack_retry"}
         /\ inflight' = "NONE"
         /\ UNCHANGED <<Mode, Revoked, StartedExecuteWhileRevoked, sf_wake>>
         )
    \/ ( /\ inflight = "RunStep_S0"
         /\ ((Phase = "DISPATCHED") \/ (Phase = "RECONCILING"))
         /\ "ABORTED" \in {"ABORTED", "DISPATCHED", "IDLE", "MANUAL_REVIEW", "RECONCILING", "SUCCEEDED", "UNKNOWN"}
         /\ Phase' = "ABORTED"
         /\ inflight' = "NONE"
         /\ UNCHANGED <<Mode, Revoked, StartedExecuteWhileRevoked, outbox, reminders, sf_wake>>
         )
    \/ ( /\ inflight = "RunStep_S0"
         /\ ((Phase = "DISPATCHED") \/ (Phase = "RECONCILING"))
         /\ "MANUAL_REVIEW" \in {"ABORTED", "DISPATCHED", "IDLE", "MANUAL_REVIEW", "RECONCILING", "SUCCEEDED", "UNKNOWN"}
         /\ Phase' = "MANUAL_REVIEW"
         /\ inflight' = "NONE"
         /\ UNCHANGED <<Mode, Revoked, StartedExecuteWhileRevoked, outbox, reminders, sf_wake>>
         )
    \/ ( /\ inflight = "RunStep_S0"
         /\ ((Phase = "DISPATCHED") \/ (Phase = "RECONCILING"))
         /\ ((Phase = "DISPATCHED") /\ (Mode = "non_replayable"))
         /\ "UNKNOWN" \in {"ABORTED", "DISPATCHED", "IDLE", "MANUAL_REVIEW", "RECONCILING", "SUCCEEDED", "UNKNOWN"}
         /\ Phase' = "UNKNOWN"
         /\ inflight' = "NONE"
         /\ UNCHANGED <<Mode, Revoked, StartedExecuteWhileRevoked, outbox, reminders, sf_wake>>
         )
    \/ ( /\ inflight = "RunStep_S0"
         /\ ((Phase = "DISPATCHED") \/ (Phase = "RECONCILING"))
         /\ ~(((Phase = "DISPATCHED") /\ (Mode = "non_replayable")))
         /\ inflight' = "NONE"
         /\ UNCHANGED <<Phase, Mode, Revoked, StartedExecuteWhileRevoked, outbox, reminders, sf_wake>>
         )
    \/ ( /\ inflight = "RunStep_S0"
         /\ ((Phase = "DISPATCHED") \/ (Phase = "RECONCILING"))
         /\ Revoked
         /\ "ABORTED" \in {"ABORTED", "DISPATCHED", "IDLE", "MANUAL_REVIEW", "RECONCILING", "SUCCEEDED", "UNKNOWN"}
         /\ Phase' = "ABORTED"
         /\ inflight' = "NONE"
         /\ UNCHANGED <<Mode, Revoked, StartedExecuteWhileRevoked, outbox, reminders, sf_wake>>
         )
    \/ ( /\ inflight = "RunStep_S0"
         /\ ((Phase = "DISPATCHED") \/ (Phase = "RECONCILING"))
         /\ ~(Revoked)
         /\ inflight' = "NONE"
         /\ UNCHANGED <<Phase, Mode, Revoked, StartedExecuteWhileRevoked, outbox, reminders, sf_wake>>
         )
    \/ ( /\ inflight = "RunStep_S0"
         /\ ((Phase = "DISPATCHED") \/ (Phase = "RECONCILING"))
         /\ (~(Revoked) /\ (((Phase = "DISPATCHED") /\ (Mode = "idempotent")) \/ ((Phase = "RECONCILING") /\ (Mode = "reconcilable"))))
         /\ "DISPATCHED" \in {"ABORTED", "DISPATCHED", "IDLE", "MANUAL_REVIEW", "RECONCILING", "SUCCEEDED", "UNKNOWN"}
         /\ Phase' = "DISPATCHED"
         /\ reminders' = reminders \cup {"reflex_retry"}
         /\ inflight' = "NONE"
         /\ UNCHANGED <<Mode, Revoked, StartedExecuteWhileRevoked, outbox, sf_wake>>
         )
    \/ ( /\ inflight = "RunStep_S0"
         /\ ((Phase = "DISPATCHED") \/ (Phase = "RECONCILING"))
         /\ ~((~(Revoked) /\ (((Phase = "DISPATCHED") /\ (Mode = "idempotent")) \/ ((Phase = "RECONCILING") /\ (Mode = "reconcilable")))))
         /\ inflight' = "NONE"
         /\ UNCHANGED <<Phase, Mode, Revoked, StartedExecuteWhileRevoked, outbox, reminders, sf_wake>>
         )
    \/ ( /\ inflight = "RunStep_S0"
         /\ ((Phase = "DISPATCHED") \/ (Phase = "RECONCILING"))
         /\ ((((Phase = "RECONCILING") /\ (Mode /= "non_replayable")) \/ (Mode = "reconcilable")) \/ ((Mode = "idempotent") /\ Revoked))
         /\ "RECONCILING" \in {"ABORTED", "DISPATCHED", "IDLE", "MANUAL_REVIEW", "RECONCILING", "SUCCEEDED", "UNKNOWN"}
         /\ Phase' = "RECONCILING"
         /\ reminders' = reminders \cup {"reflex_retry"}
         /\ inflight' = "NONE"
         /\ UNCHANGED <<Mode, Revoked, StartedExecuteWhileRevoked, outbox, sf_wake>>
         )
    \/ ( /\ inflight = "RunStep_S0"
         /\ ((Phase = "DISPATCHED") \/ (Phase = "RECONCILING"))
         /\ ~(((((Phase = "RECONCILING") /\ (Mode /= "non_replayable")) \/ (Mode = "reconcilable")) \/ ((Mode = "idempotent") /\ Revoked)))
         /\ inflight' = "NONE"
         /\ UNCHANGED <<Phase, Mode, Revoked, StartedExecuteWhileRevoked, outbox, reminders, sf_wake>>
         )
    \/ ( /\ inflight = "RunStep_S0"
         /\ ~(((Phase = "DISPATCHED") \/ (Phase = "RECONCILING")))
         /\ inflight' = "NONE"
         /\ UNCHANGED <<Phase, Mode, Revoked, StartedExecuteWhileRevoked, outbox, reminders, sf_wake>>
         )

OnRevoke ==
    \/ ( /\ Revoked' = TRUE
         /\ UNCHANGED <<Phase, Mode, StartedExecuteWhileRevoked, outbox, reminders, sf_wake, inflight>>
         )
    \/ (UNCHANGED <<Phase, Mode, Revoked, StartedExecuteWhileRevoked, outbox, reminders, sf_wake, inflight>>)

DeliverOutboxHead ==
    /\ Len(outbox) > 0
    /\ outbox' = Tail(outbox)
    /\ reminders' = IF Len(Tail(outbox)) = 0 THEN reminders \ {"nerv_outbox_ack_retry"} ELSE reminders
    /\ UNCHANGED <<Phase, Mode, Revoked, StartedExecuteWhileRevoked, sf_wake, inflight>>

RunWake ==
    \/ ( /\ "RunStep" \in sf_wake
         /\ inflight = "NONE"
         /\ (((Phase = "DISPATCHED") /\ ~(Revoked)) \/ (Phase = "RECONCILING"))
         /\ (Phase = "DISPATCHED")
         /\ StartedExecuteWhileRevoked' = Revoked
         /\ sf_wake' = sf_wake \ {"RunStep"}
         /\ inflight' = "RunStep_S0"
         /\ UNCHANGED <<Phase, Mode, Revoked, outbox, reminders>>
         )
    \/ ( /\ "RunStep" \in sf_wake
         /\ inflight = "NONE"
         /\ (((Phase = "DISPATCHED") /\ ~(Revoked)) \/ (Phase = "RECONCILING"))
         /\ ~((Phase = "DISPATCHED"))
         /\ sf_wake' = sf_wake \ {"RunStep"}
         /\ inflight' = "RunStep_S0"
         /\ UNCHANGED <<Phase, Mode, Revoked, StartedExecuteWhileRevoked, outbox, reminders>>
         )

FireReminder ==
    \/ ( /\ "reflex_retry" \in reminders
         /\ inflight = "NONE"
         /\ (((Phase = "DISPATCHED") /\ ~(Revoked)) \/ (Phase = "RECONCILING"))
         /\ (Phase = "DISPATCHED")
         /\ StartedExecuteWhileRevoked' = Revoked
         /\ reminders' = reminders \ {"reflex_retry"}
         /\ inflight' = "RunStep_S0"
         /\ UNCHANGED <<Phase, Mode, Revoked, outbox, sf_wake>>
         )
    \/ ( /\ "reflex_retry" \in reminders
         /\ inflight = "NONE"
         /\ (((Phase = "DISPATCHED") /\ ~(Revoked)) \/ (Phase = "RECONCILING"))
         /\ ~((Phase = "DISPATCHED"))
         /\ reminders' = reminders \ {"reflex_retry"}
         /\ inflight' = "RunStep_S0"
         /\ UNCHANGED <<Phase, Mode, Revoked, StartedExecuteWhileRevoked, outbox, sf_wake>>
         )

Next ==
    \/ EvaluateAndDispatch
    \/ RunStep_S1
    \/ OnRevoke
    \/ DeliverOutboxHead
    \/ RunWake
    \/ FireReminder

TypeOK ==
    /\ Phase \in {"ABORTED", "DISPATCHED", "IDLE", "MANUAL_REVIEW", "RECONCILING", "SUCCEEDED", "UNKNOWN"}
    /\ Mode \in {"idempotent", "non_replayable", "reconcilable"}
    /\ Revoked \in BOOLEAN
    /\ StartedExecuteWhileRevoked \in BOOLEAN
    /\ outbox \in Seq(OutboxMsgDom) /\ Len(outbox) <= 2
    /\ reminders \in SUBSET {"nerv_outbox_ack_retry", "reflex_retry"}
    /\ sf_wake \in SUBSET {"RunStep"}
    /\ inflight \in {"NONE", "RunStep_S0"}

OutboxAckReminderInvariant == Len(outbox) > 0 => "nerv_outbox_ack_retry" \in reminders

Inv_RevokedNeverStartsNewExecute == ~(StartedExecuteWhileRevoked)

Inv_NonReplayableNeverReconciles == ((Mode = "non_replayable")) => ((Phase /= "RECONCILING"))

Inv_UnknownOnlyForNonReplayable == ((Phase = "UNKNOWN")) => ((Mode = "non_replayable"))

Live_OutboxDrains == []<>(Len(outbox) = 0)

Spec ==
    /\ Init
    /\ [][Next]_vars
    /\ WF_vars(DeliverOutboxHead)
    /\ WF_vars(RunWake)
    /\ WF_vars(FireReminder)
    /\ WF_vars(RunStep_S1)

====
