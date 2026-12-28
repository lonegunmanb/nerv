package protocol

import "errors"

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

func LookupOutboxTransition(state OutboxState, verdict AckVerdict) (OutboxState, OutboxDirective) {
	switch state {
	case OutboxPending, OutboxDispatched:
		return lookupActiveTransition(state, verdict)
	default:
		return state, DirectiveInvalid
	}
}

func lookupActiveTransition(state OutboxState, verdict AckVerdict) (OutboxState, OutboxDirective) {
	switch verdict {
	case AckOK:
		return OutboxAcked, DirectiveAdvance
	case AckRetryable:
		return OutboxDispatched, DirectiveRetry
	case AckPoisonPill:
		return OutboxDeadLetter, DirectiveDeadLetter
	case AckStaleEpoch:
		return OutboxAcked, DirectiveDropStale
	default:
		return state, DirectiveInvalid
	}
}

func ClassifyAckVerdict(err error) AckVerdict {
	if err == nil {
		return AckOK
	}
	if errors.Is(err, ErrStaleEpoch) {
		return AckStaleEpoch
	}
	if errors.Is(err, ErrPoisonPill) {
		return AckPoisonPill
	}
	return AckRetryable
}
