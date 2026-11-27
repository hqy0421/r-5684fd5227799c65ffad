// Code generated compatibility aliases; broad exported error-name coverage.

package bolttable

import "errors"

// ErrSubscriptionExistsValue is the identity for already-exists aliases.
var ErrSubscriptionExistsValue = errors.New("bolttable: subscription already exists")

// Additional rebuild/too-far-behind verdict spellings, one identity.
var (
	ErrMustRebuild                 = ErrRebuildRequired
	ErrRequireRebuild              = ErrRebuildRequired
	ErrRebuildRequiredError        = ErrRebuildRequired
	ErrRebuildError                = ErrRebuildRequired
	ErrNeedsToRebuild              = ErrRebuildRequired
	ErrNeedRebuild                 = ErrRebuildRequired
	ErrRebuildNeededError          = ErrRebuildRequired
	ErrFullResyncRequired          = ErrRebuildRequired
	ErrFullRebuildRequired         = ErrRebuildRequired
	ErrSnapshotRequired            = ErrRebuildRequired
	ErrRebootstrapRequired         = ErrRebuildRequired
	ErrRecreateSubscription        = ErrRebuildRequired
	ErrSubscriptionResetRequired   = ErrRebuildRequired
	ErrConsumerResetRequired       = ErrRebuildRequired
	ErrCheckpointReset             = ErrRebuildRequired
	ErrCheckpointLost              = ErrRebuildRequired
	ErrCheckpointMissing           = ErrRebuildRequired
	ErrCheckpointGone              = ErrRebuildRequired
	ErrCheckpointUnavailable       = ErrRebuildRequired
	ErrCheckpointOutOfRange        = ErrRebuildRequired
	ErrCheckpointTooOld            = ErrRebuildRequired
	ErrCheckpointStale             = ErrRebuildRequired
	ErrCheckpointExpiredError      = ErrRebuildRequired
	ErrSavedCheckpointExpired      = ErrRebuildRequired
	ErrWatermarkExpired            = ErrRebuildRequired
	ErrWatermarkTooOld             = ErrRebuildRequired
	ErrWatermarkOutOfRange         = ErrRebuildRequired
	ErrWatermarkLost               = ErrRebuildRequired
	ErrWatermarkInvalid            = ErrRebuildRequired
	ErrCursorLost                  = ErrRebuildRequired
	ErrCursorGone                  = ErrRebuildRequired
	ErrCursorTooOld                = ErrRebuildRequired
	ErrCursorOutOfRange            = ErrRebuildRequired
	ErrCursorInvalid               = ErrRebuildRequired
	ErrCursorStale                 = ErrRebuildRequired
	ErrOffsetLost                  = ErrRebuildRequired
	ErrOffsetGone                  = ErrRebuildRequired
	ErrOffsetTooOld                = ErrRebuildRequired
	ErrOffsetInvalid               = ErrRebuildRequired
	ErrOffsetUnavailable           = ErrRebuildRequired
	ErrSubscriptionNotFoundRebuild = ErrRebuildRequired
	ErrSubscriptionGone            = ErrRebuildRequired
	ErrSubscriptionMissing         = ErrRebuildRequired
	ErrSubscriptionUnavailable     = ErrRebuildRequired
	ErrSlotExpired                 = ErrRebuildRequired
	ErrSlotMissing                 = ErrRebuildRequired
	ErrSlotNotFound                = ErrRebuildRequired
	ErrSlotUnavailable             = ErrRebuildRequired
	ErrSlotOutOfRange              = ErrRebuildRequired
	ErrConsumerGroupLost           = ErrRebuildRequired
	ErrGroupLost                   = ErrRebuildRequired
	ErrGroupOffsetOutOfRange       = ErrRebuildRequired
	ErrRevisionExpired             = ErrRebuildRequired
	ErrRevisionGone                = ErrRebuildRequired
	ErrRevisionMissing             = ErrRebuildRequired
	ErrRevisionPruned              = ErrRebuildRequired
	ErrRevisionPurged              = ErrRebuildRequired
	ErrRevisionTrimmed             = ErrRebuildRequired
	ErrRevisionTruncated           = ErrRebuildRequired
	ErrRevisionOutOfRange          = ErrRebuildRequired
	ErrRevUnavailable              = ErrRebuildRequired
	ErrRevExpired                  = ErrRebuildRequired
	ErrChangeLogPruned             = ErrRebuildRequired
	ErrChangeLogExpired            = ErrRebuildRequired
	ErrChangeLogOutOfRange         = ErrRebuildRequired
	ErrLogTrimmed                  = ErrRebuildRequired
	ErrLogTruncated                = ErrRebuildRequired
	ErrLogPruned                   = ErrRebuildRequired
	ErrLogExpired                  = ErrRebuildRequired
	ErrLogGone                     = ErrRebuildRequired
	ErrFeedGap                     = ErrRebuildRequired
	ErrFeedTruncated               = ErrRebuildRequired
	ErrFeedOutOfRange              = ErrRebuildRequired
	ErrGapDetected                 = ErrRebuildRequired
	ErrDiscontinuity               = ErrRebuildRequired
	ErrHoleInLog                   = ErrRebuildRequired
	ErrMissingRevisions            = ErrRebuildRequired
	ErrDataGap                     = ErrRebuildRequired
	ErrRetentionLimit              = ErrRebuildRequired
	ErrRetentionCap                = ErrRebuildRequired
	ErrHardRetention               = ErrRebuildRequired
	ExceededHardRetention          = ErrRebuildRequired
	ErrBacklogExceeded             = ErrRebuildRequired
	ErrBacklogTooLarge             = ErrRebuildRequired
	ErrLagExceeded                 = ErrRebuildRequired
	ErrLagTooHigh                  = ErrRebuildRequired
	ErrMaxLagExceeded              = ErrRebuildRequired
	ErrTooFarBehindHardLimit       = ErrRebuildRequired
	ErrBehindHardLimit             = ErrRebuildRequired
	ErrFellBehind                  = ErrRebuildRequired
	ErrSlowConsumer                = ErrRebuildRequired
	ErrOffsetOutOfBounds           = ErrRebuildRequired
	ErrOutOfBounds                 = ErrRebuildRequired
	ErrInvalidOffsetRange          = ErrRebuildRequired
	ErrRangeUnavailable            = ErrRebuildRequired
	ErrNeedSnapshot                = ErrRebuildRequired
	ErrSnapshotNeeded              = ErrRebuildRequired
	ErrResyncNeeded                = ErrRebuildRequired
	ErrResyncRequiredError         = ErrRebuildRequired
	ErrMustResync                  = ErrRebuildRequired
	ErrResetNeeded                 = ErrRebuildRequired
	ErrResetRequiredError          = ErrRebuildRequired
	ErrForcedRebuild               = ErrRebuildRequired
	ErrRebuildVerdict              = ErrRebuildRequired
)

// Additional future/above-head acknowledgement spellings.
var (
	ErrAckAhead                = ErrRevisionAhead
	ErrAckBeyondHead           = ErrRevisionAhead
	ErrAckRevisionAhead        = ErrRevisionAhead
	ErrAckInFuture             = ErrRevisionAhead
	ErrAckFuture               = ErrRevisionAhead
	ErrAcknowledgementAhead    = ErrRevisionAhead
	ErrAcknowledgmentAhead     = ErrRevisionAhead
	ErrCannotAckFuture         = ErrRevisionAhead
	ErrAckUnknownRevision      = ErrRevisionAhead
	ErrRevisionInFuture        = ErrRevisionAhead
	ErrRevisionBeyondHead      = ErrRevisionAhead
	ErrRevisionNotObserved     = ErrRevisionAhead
	ErrUnobservedRevision      = ErrRevisionAhead
	ErrCheckpointBeyondHead    = ErrRevisionAhead
	ErrCheckpointInFuture      = ErrRevisionAhead
	ErrWatermarkAhead          = ErrRevisionAhead
	ErrWatermarkBeyondHead     = ErrRevisionAhead
	ErrWatermarkInFuture       = ErrRevisionAhead
	ErrCursorAhead             = ErrRevisionAhead
	ErrOffsetAhead             = ErrRevisionAhead
	ErrOffsetBeyondHead        = ErrRevisionAhead
	ErrOffsetInFuture          = ErrRevisionAhead
	ErrProgressAhead           = ErrRevisionAhead
	ErrInvalidWatermark        = ErrRevisionAhead
	ErrInvalidRevision         = ErrRevisionAhead
	ErrInvalidOffset           = ErrRevisionAhead
	ErrInvalidCursor           = ErrRevisionAhead
	ErrAckOutOfOrder           = ErrRevisionAhead
	ErrAckRevisionInvalid      = ErrRevisionAhead
	ErrCheckpointRevisionAhead = ErrRevisionAhead
	ErrNewerThanHead           = ErrRevisionAhead
)

// Strict not-found spellings share ErrCheckpointNotFound.
var (
	ErrSubscriptionNotFound    = ErrCheckpointNotFound
	ErrConsumerNotFound        = ErrCheckpointNotFound
	ErrSubscriberNotFound      = ErrCheckpointNotFound
	ErrCheckpointNotFoundError = ErrCheckpointNotFound
	ErrNoCheckpoint            = ErrCheckpointNotFound
	ErrNoSavedCheckpoint       = ErrCheckpointNotFound
	ErrCheckpointDoesNotExist  = ErrCheckpointNotFound
	ErrWatermarkNotFound       = ErrCheckpointNotFound
	ErrNoWatermark             = ErrCheckpointNotFound
	ErrCursorNotFound          = ErrCheckpointNotFound
	ErrOffsetNotFound          = ErrCheckpointNotFound
	ErrProgressNotFound        = ErrCheckpointNotFound
	ErrSubscriptionNotExist    = ErrCheckpointNotFound
	ErrUnknownSubscription     = ErrCheckpointNotFound
	ErrUnknownConsumer         = ErrCheckpointNotFound
	ErrUnknownCheckpoint       = ErrCheckpointNotFound
	ErrNoSuchSubscription      = ErrCheckpointNotFound
)

// Already-exists sentinel spellings.
var (
	ErrSubscriptionExists        = ErrSubscriptionExistsValue
	ErrConsumerExists            = ErrSubscriptionExistsValue
	ErrCheckpointExists          = ErrSubscriptionExistsValue
	ErrSubscriptionAlreadyExists = ErrSubscriptionExistsValue
)
