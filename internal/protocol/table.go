package protocol

type OutboxState uint8

const (
	OutboxPending OutboxState = iota
	OutboxDispatched
	OutboxAcked
	OutboxDeadLetter
)

type OutboxDirective uint8

const (
	DirectiveAdvance OutboxDirective = iota
	DirectiveRetry
	DirectiveDeadLetter
	DirectiveDropStale
	DirectiveInvalid
)

func LookupOutboxTransition(state OutboxState, _ AckVerdict) (OutboxState, OutboxDirective) {
	return state, DirectiveInvalid
}

func ClassifyAckVerdict(_ error) AckVerdict { return AckRetryable }
