---- MODULE Reflex ----
EXTENDS Integers, Sequences, FiniteSets, TLC

VARIABLES Phase, Mode, Revoked, StartedExecuteWhileRevoked, WakePending, RetryPending, outbox, reminders, sf_wake, cont, inflight

OutboxMsgDom == {"msg"}

vars == <<Phase, Mode, Revoked, StartedExecuteWhileRevoked, WakePending, RetryPending, outbox, reminders, sf_wake, cont, inflight>>

Init ==
    /\ Phase = "IDLE"
    /\ Mode = "non_replayable"
    /\ Revoked = FALSE
    /\ StartedExecuteWhileRevoked = FALSE
    /\ WakePending = FALSE
    /\ RetryPending = FALSE
    /\ outbox = <<>>
    /\ reminders = {}
    /\ sf_wake = {}
    /\ cont = {}
    /\ inflight = "NONE"

EvaluateAndDispatch_S0 ==
    \/ ( /\ ~("EvaluateAndDispatch_S1" \in cont)
         /\ ((Phase = "IDLE") /\ ~(Revoked))
         /\ "DISPATCHED" \in {"ABORTED", "DISPATCHED", "IDLE", "MANUAL_REVIEW", "RECONCILING", "SUCCEEDED", "UNKNOWN"}
         /\ "idempotent" \in {"idempotent", "non_replayable", "reconcilable"}
         /\ Phase' = "DISPATCHED"
         /\ Mode' = "idempotent"
         /\ WakePending' = TRUE
         /\ sf_wake' = sf_wake \cup {"RunStep"}
         /\ cont' = cont \cup {"EvaluateAndDispatch_S1"}
         /\ UNCHANGED <<Revoked, StartedExecuteWhileRevoked, RetryPending, outbox, reminders, inflight>>
         )
    \/ ( /\ ~("EvaluateAndDispatch_S1" \in cont)
         /\ ((Phase = "IDLE") /\ ~(Revoked))
         /\ "DISPATCHED" \in {"ABORTED", "DISPATCHED", "IDLE", "MANUAL_REVIEW", "RECONCILING", "SUCCEEDED", "UNKNOWN"}
         /\ "reconcilable" \in {"idempotent", "non_replayable", "reconcilable"}
         /\ Phase' = "DISPATCHED"
         /\ Mode' = "reconcilable"
         /\ WakePending' = TRUE
         /\ sf_wake' = sf_wake \cup {"RunStep"}
         /\ cont' = cont \cup {"EvaluateAndDispatch_S1"}
         /\ UNCHANGED <<Revoked, StartedExecuteWhileRevoked, RetryPending, outbox, reminders, inflight>>
         )
    \/ ( /\ ~("EvaluateAndDispatch_S1" \in cont)
         /\ ((Phase = "IDLE") /\ ~(Revoked))
         /\ "DISPATCHED" \in {"ABORTED", "DISPATCHED", "IDLE", "MANUAL_REVIEW", "RECONCILING", "SUCCEEDED", "UNKNOWN"}
         /\ "non_replayable" \in {"idempotent", "non_replayable", "reconcilable"}
         /\ Phase' = "DISPATCHED"
         /\ Mode' = "non_replayable"
         /\ WakePending' = TRUE
         /\ sf_wake' = sf_wake \cup {"RunStep"}
         /\ cont' = cont \cup {"EvaluateAndDispatch_S1"}
         /\ UNCHANGED <<Revoked, StartedExecuteWhileRevoked, RetryPending, outbox, reminders, inflight>>
         )
    \/ ( /\ ~("EvaluateAndDispatch_S1" \in cont)
         /\ (Phase = "IDLE")
         /\ "ABORTED" \in {"ABORTED", "DISPATCHED", "IDLE", "MANUAL_REVIEW", "RECONCILING", "SUCCEEDED", "UNKNOWN"}
         /\ Phase' = "ABORTED"
         /\ UNCHANGED <<Mode, Revoked, StartedExecuteWhileRevoked, WakePending, RetryPending, outbox, reminders, sf_wake, cont, inflight>>
         )
    \/ ( /\ ~("EvaluateAndDispatch_S1" \in cont)
         /\ (Phase /= "IDLE")
         /\ (~(WakePending) /\ ~(RetryPending))
         /\ UNCHANGED <<Phase, Mode, Revoked, StartedExecuteWhileRevoked, WakePending, RetryPending, outbox, reminders, sf_wake, cont, inflight>>
         )
    \/ ( /\ ~("EvaluateAndDispatch_S1" \in cont)
         /\ (Phase /= "IDLE")
         /\ ~((~(WakePending) /\ ~(RetryPending)))
         /\ sf_wake' = sf_wake \cup {"RunStep"}
         /\ cont' = cont \cup {"EvaluateAndDispatch_S1"}
         /\ UNCHANGED <<Phase, Mode, Revoked, StartedExecuteWhileRevoked, WakePending, RetryPending, outbox, reminders, inflight>>
         )

EvaluateAndDispatch_S1 ==
    /\ "EvaluateAndDispatch_S1" \in cont
    /\ WakePending' = FALSE
    /\ cont' = cont \ {"EvaluateAndDispatch_S1"}
    /\ UNCHANGED <<Phase, Mode, Revoked, StartedExecuteWhileRevoked, RetryPending, outbox, reminders, sf_wake, inflight>>

RunStep_S0 ==
    \/ ( /\ inflight = "NONE"
         /\ ~("RunStep_S2" \in cont)
         /\ (((Phase = "DISPATCHED") /\ ~(Revoked)) \/ (Phase = "RECONCILING"))
         /\ (Phase = "DISPATCHED")
         /\ StartedExecuteWhileRevoked' = Revoked
         /\ inflight' = "RunStep_S0"
         /\ UNCHANGED <<Phase, Mode, Revoked, WakePending, RetryPending, outbox, reminders, sf_wake, cont>>
         )
    \/ ( /\ inflight = "NONE"
         /\ ~("RunStep_S2" \in cont)
         /\ (((Phase = "DISPATCHED") /\ ~(Revoked)) \/ (Phase = "RECONCILING"))
         /\ ~((Phase = "DISPATCHED"))
         /\ inflight' = "RunStep_S0"
         /\ UNCHANGED <<Phase, Mode, Revoked, StartedExecuteWhileRevoked, WakePending, RetryPending, outbox, reminders, sf_wake, cont>>
         )

RunStep_S1 ==
    \/ ( /\ inflight = "RunStep_S0"
         /\ ((Phase = "DISPATCHED") \/ (Phase = "RECONCILING"))
         /\ "SUCCEEDED" \in {"ABORTED", "DISPATCHED", "IDLE", "MANUAL_REVIEW", "RECONCILING", "SUCCEEDED", "UNKNOWN"}
         /\ Len(outbox) < 2
         /\ Phase' = "SUCCEEDED"
         /\ RetryPending' = FALSE
         /\ outbox' = Append(outbox, "msg")
         /\ reminders' = reminders \cup {"nerv_outbox_ack_retry"}
         /\ inflight' = "NONE"
         /\ UNCHANGED <<Mode, Revoked, StartedExecuteWhileRevoked, WakePending, sf_wake, cont>>
         )
    \/ ( /\ inflight = "RunStep_S0"
         /\ ((Phase = "DISPATCHED") \/ (Phase = "RECONCILING"))
         /\ "ABORTED" \in {"ABORTED", "DISPATCHED", "IDLE", "MANUAL_REVIEW", "RECONCILING", "SUCCEEDED", "UNKNOWN"}
         /\ Phase' = "ABORTED"
         /\ RetryPending' = FALSE
         /\ inflight' = "NONE"
         /\ UNCHANGED <<Mode, Revoked, StartedExecuteWhileRevoked, WakePending, outbox, reminders, sf_wake, cont>>
         )
    \/ ( /\ inflight = "RunStep_S0"
         /\ ((Phase = "DISPATCHED") \/ (Phase = "RECONCILING"))
         /\ "MANUAL_REVIEW" \in {"ABORTED", "DISPATCHED", "IDLE", "MANUAL_REVIEW", "RECONCILING", "SUCCEEDED", "UNKNOWN"}
         /\ Phase' = "MANUAL_REVIEW"
         /\ RetryPending' = FALSE
         /\ inflight' = "NONE"
         /\ UNCHANGED <<Mode, Revoked, StartedExecuteWhileRevoked, WakePending, outbox, reminders, sf_wake, cont>>
         )
    \/ ( /\ inflight = "RunStep_S0"
         /\ ((Phase = "DISPATCHED") \/ (Phase = "RECONCILING"))
         /\ ((Phase = "DISPATCHED") /\ (Mode = "non_replayable"))
         /\ "UNKNOWN" \in {"ABORTED", "DISPATCHED", "IDLE", "MANUAL_REVIEW", "RECONCILING", "SUCCEEDED", "UNKNOWN"}
         /\ Phase' = "UNKNOWN"
         /\ RetryPending' = FALSE
         /\ inflight' = "NONE"
         /\ UNCHANGED <<Mode, Revoked, StartedExecuteWhileRevoked, WakePending, outbox, reminders, sf_wake, cont>>
         )
    \/ ( /\ inflight = "RunStep_S0"
         /\ ((Phase = "DISPATCHED") \/ (Phase = "RECONCILING"))
         /\ ~(((Phase = "DISPATCHED") /\ (Mode = "non_replayable")))
         /\ inflight' = "NONE"
         /\ UNCHANGED <<Phase, Mode, Revoked, StartedExecuteWhileRevoked, WakePending, RetryPending, outbox, reminders, sf_wake, cont>>
         )
    \/ ( /\ inflight = "RunStep_S0"
         /\ ((Phase = "DISPATCHED") \/ (Phase = "RECONCILING"))
         /\ Revoked
         /\ "ABORTED" \in {"ABORTED", "DISPATCHED", "IDLE", "MANUAL_REVIEW", "RECONCILING", "SUCCEEDED", "UNKNOWN"}
         /\ Phase' = "ABORTED"
         /\ RetryPending' = FALSE
         /\ inflight' = "NONE"
         /\ UNCHANGED <<Mode, Revoked, StartedExecuteWhileRevoked, WakePending, outbox, reminders, sf_wake, cont>>
         )
    \/ ( /\ inflight = "RunStep_S0"
         /\ ((Phase = "DISPATCHED") \/ (Phase = "RECONCILING"))
         /\ ~(Revoked)
         /\ inflight' = "NONE"
         /\ UNCHANGED <<Phase, Mode, Revoked, StartedExecuteWhileRevoked, WakePending, RetryPending, outbox, reminders, sf_wake, cont>>
         )
    \/ ( /\ inflight = "RunStep_S0"
         /\ ((Phase = "DISPATCHED") \/ (Phase = "RECONCILING"))
         /\ (~(Revoked) /\ (((Phase = "DISPATCHED") /\ (Mode = "idempotent")) \/ ((Phase = "RECONCILING") /\ (Mode = "reconcilable"))))
         /\ "DISPATCHED" \in {"ABORTED", "DISPATCHED", "IDLE", "MANUAL_REVIEW", "RECONCILING", "SUCCEEDED", "UNKNOWN"}
         /\ Phase' = "DISPATCHED"
         /\ RetryPending' = TRUE
         /\ reminders' = reminders \cup {"reflex_retry"}
         /\ cont' = cont \cup {"RunStep_S2"}
         /\ inflight' = "NONE"
         /\ UNCHANGED <<Mode, Revoked, StartedExecuteWhileRevoked, WakePending, outbox, sf_wake>>
         )
    \/ ( /\ inflight = "RunStep_S0"
         /\ ((Phase = "DISPATCHED") \/ (Phase = "RECONCILING"))
         /\ ~((~(Revoked) /\ (((Phase = "DISPATCHED") /\ (Mode = "idempotent")) \/ ((Phase = "RECONCILING") /\ (Mode = "reconcilable")))))
         /\ inflight' = "NONE"
         /\ UNCHANGED <<Phase, Mode, Revoked, StartedExecuteWhileRevoked, WakePending, RetryPending, outbox, reminders, sf_wake, cont>>
         )
    \/ ( /\ inflight = "RunStep_S0"
         /\ ((Phase = "DISPATCHED") \/ (Phase = "RECONCILING"))
         /\ ((((Phase = "RECONCILING") /\ (Mode /= "non_replayable")) \/ (Mode = "reconcilable")) \/ ((Mode = "idempotent") /\ Revoked))
         /\ "RECONCILING" \in {"ABORTED", "DISPATCHED", "IDLE", "MANUAL_REVIEW", "RECONCILING", "SUCCEEDED", "UNKNOWN"}
         /\ Phase' = "RECONCILING"
         /\ RetryPending' = TRUE
         /\ reminders' = reminders \cup {"reflex_retry"}
         /\ cont' = cont \cup {"RunStep_S2"}
         /\ inflight' = "NONE"
         /\ UNCHANGED <<Mode, Revoked, StartedExecuteWhileRevoked, WakePending, outbox, sf_wake>>
         )
    \/ ( /\ inflight = "RunStep_S0"
         /\ ((Phase = "DISPATCHED") \/ (Phase = "RECONCILING"))
         /\ ~(((((Phase = "RECONCILING") /\ (Mode /= "non_replayable")) \/ (Mode = "reconcilable")) \/ ((Mode = "idempotent") /\ Revoked)))
         /\ inflight' = "NONE"
         /\ UNCHANGED <<Phase, Mode, Revoked, StartedExecuteWhileRevoked, WakePending, RetryPending, outbox, reminders, sf_wake, cont>>
         )
    \/ ( /\ inflight = "RunStep_S0"
         /\ ~(((Phase = "DISPATCHED") \/ (Phase = "RECONCILING")))
         /\ inflight' = "NONE"
         /\ UNCHANGED <<Phase, Mode, Revoked, StartedExecuteWhileRevoked, WakePending, RetryPending, outbox, reminders, sf_wake, cont>>
         )

RunStep_S2 ==
    \/ ( /\ "RunStep_S2" \in cont
         /\ ((Phase = "DISPATCHED") \/ (Phase = "RECONCILING"))
         /\ RetryPending' = FALSE
         /\ cont' = cont \ {"RunStep_S2"}
         /\ UNCHANGED <<Phase, Mode, Revoked, StartedExecuteWhileRevoked, WakePending, outbox, reminders, sf_wake, inflight>>
         )
    \/ ( /\ "RunStep_S2" \in cont
         /\ ~(((Phase = "DISPATCHED") \/ (Phase = "RECONCILING")))
         /\ cont' = cont \ {"RunStep_S2"}
         /\ UNCHANGED <<Phase, Mode, Revoked, StartedExecuteWhileRevoked, WakePending, RetryPending, outbox, reminders, sf_wake, inflight>>
         )

OnRevoke ==
    \/ ( /\ Revoked' = TRUE
         /\ UNCHANGED <<Phase, Mode, StartedExecuteWhileRevoked, WakePending, RetryPending, outbox, reminders, sf_wake, cont, inflight>>
         )
    \/ (UNCHANGED <<Phase, Mode, Revoked, StartedExecuteWhileRevoked, WakePending, RetryPending, outbox, reminders, sf_wake, cont, inflight>>)

DeliverOutboxHead ==
    /\ Len(outbox) > 0
    /\ outbox' = Tail(outbox)
    /\ reminders' = IF Len(Tail(outbox)) = 0 THEN reminders \ {"nerv_outbox_ack_retry"} ELSE reminders
    /\ UNCHANGED <<Phase, Mode, Revoked, StartedExecuteWhileRevoked, WakePending, RetryPending, sf_wake, cont, inflight>>

RunWake ==
    \/ ( /\ "RunStep" \in sf_wake
         /\ inflight = "NONE"
         /\ ~("RunStep_S2" \in cont)
         /\ (((Phase = "DISPATCHED") /\ ~(Revoked)) \/ (Phase = "RECONCILING"))
         /\ (Phase = "DISPATCHED")
         /\ StartedExecuteWhileRevoked' = Revoked
         /\ sf_wake' = sf_wake \ {"RunStep"}
         /\ inflight' = "RunStep_S0"
         /\ UNCHANGED <<Phase, Mode, Revoked, WakePending, RetryPending, outbox, reminders, cont>>
         )
    \/ ( /\ "RunStep" \in sf_wake
         /\ inflight = "NONE"
         /\ ~("RunStep_S2" \in cont)
         /\ (((Phase = "DISPATCHED") /\ ~(Revoked)) \/ (Phase = "RECONCILING"))
         /\ ~((Phase = "DISPATCHED"))
         /\ sf_wake' = sf_wake \ {"RunStep"}
         /\ inflight' = "RunStep_S0"
         /\ UNCHANGED <<Phase, Mode, Revoked, StartedExecuteWhileRevoked, WakePending, RetryPending, outbox, reminders, cont>>
         )

FireReminder ==
    \/ ( /\ "reflex_retry" \in reminders
         /\ inflight = "NONE"
         /\ ~("RunStep_S2" \in cont)
         /\ (((Phase = "DISPATCHED") /\ ~(Revoked)) \/ (Phase = "RECONCILING"))
         /\ (Phase = "DISPATCHED")
         /\ StartedExecuteWhileRevoked' = Revoked
         /\ reminders' = reminders \ {"reflex_retry"}
         /\ inflight' = "RunStep_S0"
         /\ UNCHANGED <<Phase, Mode, Revoked, WakePending, RetryPending, outbox, sf_wake, cont>>
         )
    \/ ( /\ "reflex_retry" \in reminders
         /\ inflight = "NONE"
         /\ ~("RunStep_S2" \in cont)
         /\ (((Phase = "DISPATCHED") /\ ~(Revoked)) \/ (Phase = "RECONCILING"))
         /\ ~((Phase = "DISPATCHED"))
         /\ reminders' = reminders \ {"reflex_retry"}
         /\ inflight' = "RunStep_S0"
         /\ UNCHANGED <<Phase, Mode, Revoked, StartedExecuteWhileRevoked, WakePending, RetryPending, outbox, sf_wake, cont>>
         )

Next ==
    \/ EvaluateAndDispatch_S0
    \/ EvaluateAndDispatch_S1
    \/ RunStep_S1
    \/ RunStep_S2
    \/ OnRevoke
    \/ DeliverOutboxHead
    \/ RunWake
    \/ FireReminder

TypeOK ==
    /\ Phase \in {"ABORTED", "DISPATCHED", "IDLE", "MANUAL_REVIEW", "RECONCILING", "SUCCEEDED", "UNKNOWN"}
    /\ Mode \in {"idempotent", "non_replayable", "reconcilable"}
    /\ Revoked \in BOOLEAN
    /\ StartedExecuteWhileRevoked \in BOOLEAN
    /\ WakePending \in BOOLEAN
    /\ RetryPending \in BOOLEAN
    /\ outbox \in Seq(OutboxMsgDom) /\ Len(outbox) <= 2
    /\ reminders \in SUBSET {"nerv_outbox_ack_retry", "reflex_retry"}
    /\ sf_wake \in SUBSET {"RunStep"}
    /\ cont \in SUBSET {"EvaluateAndDispatch_S1", "RunStep_S2"}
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
    /\ WF_vars(EvaluateAndDispatch_S1)
    /\ WF_vars(RunStep_S1)
    /\ WF_vars(RunStep_S2)

====
