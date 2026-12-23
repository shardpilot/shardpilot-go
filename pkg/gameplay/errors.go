package gameplay

import (
	"errors"

	shardpilot "github.com/shardpilot/shardpilot-go"
)

var (
	// ErrAlreadyEnded refuses a second Finish on a finished Progression until
	// Reopen is called.
	ErrAlreadyEnded = errors.New("already_ended: progression has already ended")
	// ErrNotEnded refuses Reopen on a Progression that is currently open.
	ErrNotEnded = errors.New("not_ended: progression is not ended")
	// ErrInvalidProgression refuses a missing or invalid Progression handle or
	// progression identifier where one is required.
	ErrInvalidProgression = errors.New("invalid_progression: valid progression is required")
	// ErrInvalidKind refuses a progression kind outside ^[a-z_]{1,40}$.
	ErrInvalidKind = errors.New("invalid_kind: progression kind must match ^[a-z_]{1,40}$")
	// ErrInvalidName refuses a whitespace-only or over-128-character name.
	ErrInvalidName = errors.New("invalid_name: progression name must be 1..128 characters")
	// ErrInvalidUUID refuses a non-UUID or nil UUID (00000000-0000-0000-0000-000000000000).
	ErrInvalidUUID = errors.New("invalid_uuid: progression uuid must be a non-nil RFC UUID")
	// ErrInvalidParentID refuses an invalid parent progression or non-UUID parent_id.
	ErrInvalidParentID = errors.New("invalid_parent_id: parent_id must be a non-nil RFC UUID")
	// ErrInvalidIndex refuses a progression index outside 0..4294967295.
	ErrInvalidIndex = errors.New("invalid_index: index must be in 0..4294967295")
	// ErrInvalidAttempt refuses a progression attempt outside 1..4294967295.
	ErrInvalidAttempt = errors.New("invalid_attempt: attempt must be in 1..4294967295")
	// ErrInvalidMode refuses a whitespace-only or over-128-character mode.
	ErrInvalidMode = errors.New("invalid_mode: mode must be 1..128 characters")
	// ErrInvalidResult refuses a progression finish result outside
	// success|failure|draw|abandoned|ended.
	ErrInvalidResult = errors.New("invalid_result: result must be success, failure, draw, abandoned, or ended")
	// ErrInvalidReason refuses an empty or over-128-character reason.
	ErrInvalidReason = errors.New("invalid_reason: reason must be 1..128 characters")
	// ErrInvalidElapsedMS refuses a negative restored elapsed_ms value.
	ErrInvalidElapsedMS = errors.New("invalid_elapsed_ms: elapsed_ms must be non-negative")
	// ErrInvalidDurationMS refuses a negative explicit duration_ms override.
	ErrInvalidDurationMS = errors.New("invalid_duration_ms: duration_ms must be non-negative")
	// ErrInvalidScore refuses a non-finite or out-of-range score value.
	ErrInvalidScore = errors.New("invalid_score: score must be a finite number within +-1e308")
	// ErrInvalidResource refuses an empty or over-128-character resource name.
	ErrInvalidResource = errors.New("invalid_resource: resource must be 1..128 characters")
	// ErrInvalidAmount refuses a non-positive, non-finite, or non-integer amount.
	ErrInvalidAmount = errors.New("invalid_amount: server resource amount must be a whole number >= 1")
	// ErrInvalidBalanceAfter refuses a negative, non-finite, or out-of-range balance_after.
	ErrInvalidBalanceAfter = errors.New("invalid_balance_after: balance_after must be a non-negative finite number")
	// ErrInvalidItemType refuses a whitespace-only or over-128-character item_type.
	ErrInvalidItemType = errors.New("invalid_item_type: item_type must be 1..128 characters")
	// ErrInvalidItemID refuses a whitespace-only or over-128-character item_id.
	ErrInvalidItemID = errors.New("invalid_item_id: item_id must be 1..128 characters")
	// ErrInvalidProps refuses a caller custom prop whose value has no JSON form,
	// for example a NaN.
	ErrInvalidProps = errors.New("invalid_props: custom property values must have a JSON form")
	// ErrReservedPropPrefix refuses any caller custom prop key starting with "sp_".
	ErrReservedPropPrefix = errors.New("reserved_prop_prefix: custom property keys may not start with sp_")
	// ErrClientNotInitialized refuses calls on a nil gameplay or core client.
	ErrClientNotInitialized = errors.New("client_not_initialized: gameplay client is not initialized")
)

// ErrorCode returns the canonical machine-readable reason code for a gameplay
// or core validation, state, or consent error, or "" for unrelated errors.
func ErrorCode(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, shardpilot.ErrConsentDenied):
		return "consent_denied"
	case errors.Is(err, shardpilot.ErrConsentUnknown):
		return "consent_pending"
	case errors.Is(err, shardpilot.ErrBackendSourceRequired):
		return "backend_source_required"
	case errors.Is(err, shardpilot.ErrQueueFull):
		return "queue_full"
	case errors.Is(err, ErrAlreadyEnded):
		return "already_ended"
	case errors.Is(err, ErrNotEnded):
		return "not_ended"
	case errors.Is(err, ErrInvalidProgression):
		return "invalid_progression"
	case errors.Is(err, ErrInvalidKind):
		return "invalid_kind"
	case errors.Is(err, ErrInvalidName):
		return "invalid_name"
	case errors.Is(err, ErrInvalidUUID):
		return "invalid_uuid"
	case errors.Is(err, ErrInvalidParentID):
		return "invalid_parent_id"
	case errors.Is(err, ErrInvalidIndex):
		return "invalid_index"
	case errors.Is(err, ErrInvalidAttempt):
		return "invalid_attempt"
	case errors.Is(err, ErrInvalidMode):
		return "invalid_mode"
	case errors.Is(err, ErrInvalidResult):
		return "invalid_result"
	case errors.Is(err, ErrInvalidReason):
		return "invalid_reason"
	case errors.Is(err, ErrInvalidElapsedMS):
		return "invalid_elapsed_ms"
	case errors.Is(err, ErrInvalidDurationMS):
		return "invalid_duration_ms"
	case errors.Is(err, ErrInvalidScore):
		return "invalid_score"
	case errors.Is(err, ErrInvalidResource):
		return "invalid_resource"
	case errors.Is(err, ErrInvalidAmount):
		return "invalid_amount"
	case errors.Is(err, ErrInvalidBalanceAfter):
		return "invalid_balance_after"
	case errors.Is(err, ErrInvalidItemType):
		return "invalid_item_type"
	case errors.Is(err, ErrInvalidItemID):
		return "invalid_item_id"
	case errors.Is(err, ErrInvalidProps):
		return "invalid_props"
	case errors.Is(err, ErrReservedPropPrefix):
		return "reserved_prop_prefix"
	case errors.Is(err, ErrClientNotInitialized), errors.Is(err, shardpilot.ErrNotInitialized):
		return "client_not_initialized"
	default:
		return ""
	}
}
