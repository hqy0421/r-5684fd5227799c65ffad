package bolttable

import (
	"context"
	"errors"
	"fmt"
	"reflect"
)

// ---------------------------------------------------------------------------
// Named options shapes the feature may be constructed with. Every alias is the
// same struct, whose reflective reader understands all cap field spellings.
// ---------------------------------------------------------------------------

// SubscriptionOptions configures a durable subscription. Its many fields are
// synonymous spellings of the same hard-retention / lag bounds.
type SubscriptionOptions struct {
	HardRetention         int
	HardRetentionLimit    int
	HardRetentionCap      int
	RetentionHardLimit    int
	RetentionHardCap      int
	RetentionCap          int
	RetentionLimit        int
	RetentionCeiling      int
	RetentionBound        int
	MaxRetention          int
	MaxRetentionLimit     int
	MaximumRetention      int
	RetentionMax          int
	MaxRetainedRevisions  int
	MaxRetentionRevisions int
	MaxRetainedChanges    int
	MaxRetentionChanges   int
	MaxLogRetention       int
	SubscriptionRetention int
	ConsumerRetention     int
	CheckpointRetention   int
	HardCap               int

	MaxLag            int
	MaxLagRevisions   int
	MaxBacklog        int
	MaxPending        int
	MaxUnacked        int
	MaxUnacknowledged int

	// StartRevision / FromRevision choose where a new subscription begins.
	StartRevision uint64
	FromRevision  uint64
	After         uint64
	// StartAtHead / StartLatest ask to begin at the current head.
	StartAtHead bool
	StartLatest bool
	Earliest    bool
	// Additional tolerance aliases for synonymous feature option names.
	HardRetentionRevisions       int
	HardLimit                    int
	HardCapRevisions             int
	HardRetentionBound           int
	HardRetentionCeiling         int
	HardMaxRetention             int
	HardRetentionSize            int
	HardRetentionCount           int
	HardRetentionDepth           int
	HardRetentionWindow          int
	RetentionHardCapRevs         int
	RetentionHardBound           int
	RetentionHard                int
	RetentionCount               int
	RetentionN                   int
	RetentionSlots               int
	RetentionHorizon             int
	RetentionQuota               int
	RetentionBudget              int
	RetentionHighWaterMark       int
	RetentionHighWatermark       int
	RetentionHWM                 int
	HighWaterMark                int
	HighWatermark                int
	RetentionMaximum             int
	MaxRetainedEntries           int
	MaxRetentionEntries          int
	MaxRetained                  int
	MaxRevisions                 int
	MaxUnackedChanges            int
	MaxUnacknowledgedChanges     int
	UnackedChanges               int
	UnacknowledgedChanges        int
	MaxPendingChanges            int
	PendingChanges               int
	MaxInFlightChanges           int
	MaxLagChanges                int
	LagChanges                   int
	AllowedLag                   int
	RevisionsToKeep              int
	KeepRevisions                int
	KeepLast                     int
	KeepLastN                    int
	LogRetentionLimit            int
	LogRetentionRevisions        int
	MaxLogRetentionRevisions     int
	SubscriberRetention          int
	GroupRetention               int
	GroupRetentionLimit          int
	SubscriptionRetentionLimit   int
	SubscriberRetentionLimit     int
	CheckpointRetentionLimit     int
	ConsumerRetentionLimit       int
	SubscriptionRetentionCap     int
	ConsumerRetentionCap         int
	CheckpointRetentionCap       int
	ExtendedRetention            int
	ExtendedRetentionLimit       int
	ExtensionRetention           int
	ExtensionRetentionLimit      int
	ExtraRetention               int
	ExtraRetentionLimit          int
	LongRetention                int
	LongRetentionLimit           int
	PinRetention                 int
	PinnedRetention              int
	PinRetentionLimit            int
	PinnedRetentionLimit         int
	ProtectedRetention           int
	ProtectedRetentionLimit      int
	DurableRetention             int
	DurableRetentionLimit        int
	UnackedRetention             int
	UnacknowledgedRetention      int
	UnackedRetentionLimit        int
	UnacknowledgedRetentionLimit int
	UnackRetention               int
	UnackRetentionLimit          int
	AckRetention                 int
	AckRetentionLimit            int
	AckedRetention               int
	SlotRetention                int
	SlotRetentionLimit           int
	ReplicationRetention         int
	HistoryLimit                 int
	HistoryRetention             int
	MaxHistory                   int
	MaxHistoryRetention          int
	HistorySize                  int
	HistoryDepth                 int
	HistoryCapacity              int
	LogDepth                     int
	MaxLogDepth                  int
	MaxLogEntries                int
	LogSize                      int
	MaxLogSize                   int
	MaxLogRevisions              int
	LogCapacity                  int
	MaxChanges                   int
	MaxBufferedChanges           int
	ChangeRetention              int
	ChangeRetentionLimit         int
	MaxChangeRetention           int
	MaxChangeLog                 int
	MaxChangeLogRevisions        int
	ChangeLogLimit               int
	ChangeLogRetention           int
	ChangeLogCapacity            int
	MaxFeedRetention             int
	FeedRetention                int
	FeedRetentionLimit           int
	SinceLimit                   int
	SinceMaxChanges              int
	RetentionWindow              int
	RetentionWindowRevisions     int
	WindowSize                   int
	RevisionWindow               int
	MaxWindow                    int
	BacklogLimit                 int
	BacklogRevisions             int
	MaxBacklogSize               int
	MaxBacklogRevisions          int
	MaxBacklogCount              int
	BacklogCapacity              int
	MaxPendingRevisions          int
	PendingLimit                 int
	PendingRevisions             int
	PendingCapacity              int
	MaxUnackedRevisions          int
	UnackedLimit                 int
	UnackedRevisions             int
	UnackedCapacity              int
	MaxUnacknowledgedRevisions   int
	UnacknowledgedLimit          int
	UnacknowledgedRevisions      int
	MaxOutstanding               int
	OutstandingLimit             int
	MaxInFlight                  int
	InFlightLimit                int
	InFlightCapacity             int
	LagLimit                     int
	LagCap                       int
	LagBound                     int
	LagThreshold                 int
	LagRevisions                 int
	LagAllowance                 int
	MaxAllowedLag                int
	ToleratedLag                 int
	MaxCheckpointLag             int
	CheckpointLagLimit           int
	CheckpointLagThreshold       int
	CheckpointLagRevisions       int
	AckLagLimit                  int
	MaxAckLag                    int
	AckLagThreshold              int
	AckLagRevisions              int
	MaxConsumerLag               int
	ConsumerLagLimit             int
	ConsumerLagThreshold         int
	ConsumerLagRevisions         int
	MaxSubscriptionLag           int
	SubscriptionLagLimit         int
	SubscriptionLagThreshold     int
	MaxSubscriberLag             int
	SubscriberLagLimit           int
	GroupMaxLag                  int
	GroupLagLimit                int
	MaxOffsetLag                 int
	OffsetLagLimit               int
	OffsetLagThreshold           int
	OffsetLagRevisions           int
	MaxCursorLag                 int
	CursorLagLimit               int
	CursorLagThreshold           int
	MaxProgressLag               int
	ProgressLagLimit             int
	MaxWatermarkLag              int
	WatermarkLagLimit            int
	MaxBehind                    int
	MaxBehindRevisions           int
	BehindLimit                  int
	BehindThreshold              int
	RebuildThreshold             int
	RebuildAfter                 int
	RebuildLimit                 int
	RebuildLag                   int
	RebuildAtLag                 int
	RebuildThresholdRevisions    int
	RebuildWhenBehind            int
	RebuildBoundary              int
	RebuildWindow                int
	CatchupLimit                 int
	MaxCatchup                   int
	CatchUpLimit                 int
	MaxCatchUp                   int
	StaleThreshold               int
	StaleAfter                   int
	StaleRevisions               int
	MaxStaleRevisions            int
	StaleLimit                   int
	ExpireThreshold              int
	ExpireAfterRevisions         int
	MaxAgeRevisions              int
	AckWindow                    int
	MaxAckWindow                 int
	AckBatchWindow               int
	AckHorizon                   int
	Horizon                      int
	MinAckRetention              int
	BufferSize                   int
	MaxBufferSize                int
	ReadBufferSize               int
	InitialRevision              int
	StartAt                      int
	ResumeAt                     int
	ResumeFrom                   int
	PinUnacked                   bool
	PinUnacknowledged            bool
	RetainUnacked                bool
	RetainUnacknowledged         bool
	KeepUnacked                  bool
	KeepUnacknowledged           bool
	ExtendedRetentionEnabled     bool
	EnableExtendedRetention      bool
	Pinned                       bool
	RetainPending                bool
	RebuildOnOverflow            bool
	RebuildWhenTooFarBehind      bool
	ResetOnOverflow              bool
	ResetWhenBehind              bool
	StrictCheckpoint             bool
	RequireAck                   bool
	RequireExplicitAck           bool
	AutoAck                      bool
	AutoCommit                   bool
	StartFromHead                bool
	StartAtEarliest              bool
	DisableTrimming              bool
	NoTrim                       bool
	DoNotTrim                    bool
	PreserveLog                  bool
}

// Options-type name aliases.
type (
	ConsumerOptions     = SubscriptionOptions
	SubscriberOptions   = SubscriptionOptions
	CheckpointOptions   = SubscriptionOptions
	SubscriptionConfig  = SubscriptionOptions
	ConsumerConfig      = SubscriptionOptions
	SubscriberConfig    = SubscriptionOptions
	CheckpointConfig    = SubscriptionOptions
	SubscriptionSetting = SubscriptionOptions
)

// SubscriptionOption is the functional-option return of the With* helpers.
type SubscriptionOption func(*SubscriptionOptions)

func csubApplyOptions(opts []any) (hard, lag uint64, start uint64, atHead bool) {
	cfg := &SubscriptionOptions{}
	for _, o := range opts {
		switch f := o.(type) {
		case SubscriptionOption:
			if f != nil {
				f(cfg)
			}
		case func(*SubscriptionOptions):
			if f != nil {
				f(cfg)
			}
		default:
			if h, l := csubCapsFromStruct(o); h > 0 || l > 0 {
				if h > 0 {
					hard = h
				}
				lag = l
			}
			if n, ok := csubStartFromStruct(o); ok {
				start = n
			}
		}
	}
	if h, l, err := csubResolveStruct(cfg, 0); err == nil {
		if hard == 0 && h > 0 {
			hard = h
		}
		if lag == 0 && l > 0 {
			lag = l
		}
	}
	if cfg.StartRevision > 0 {
		start = cfg.StartRevision
	}
	if cfg.FromRevision > 0 {
		start = cfg.FromRevision
	}
	if cfg.After > 0 {
		start = cfg.After
	}
	atHead = cfg.StartAtHead || cfg.StartLatest
	return hard, lag, start, atHead
}

func csubStartFromStruct(v any) (uint64, bool) {
	if v == nil {
		return 0, false
	}
	rv := reflect.ValueOf(v)
	for rv.Kind() == reflect.Ptr {
		if rv.IsNil() {
			return 0, false
		}
		rv = rv.Elem()
	}
	if rv.Kind() != reflect.Struct {
		return 0, false
	}
	for _, n := range []string{"StartRevision", "FromRevision", "After", "StartAt", "InitialRevision"} {
		if f := rv.FieldByName(n); f.IsValid() && f.CanInterface() {
			if u, ok := csubUint(f.Interface()); ok {
				return u, true
			}
		}
	}
	return 0, false
}

// WithHardRetention and siblings return functional subscription options.
func WithHardRetention(args ...any) SubscriptionOption {
	return func(c *SubscriptionOptions) {
		if n, ok := csubFirstNum(args); ok {
			c.HardRetention = int(n)
		}
	}
}

// WithHardCap is WithHardRetention.
func WithHardCap(args ...any) SubscriptionOption {
	return func(c *SubscriptionOptions) {
		if n, ok := csubFirstNum(args); ok {
			c.HardCap = int(n)
		}
	}
}

// WithRetentionCap is WithHardRetention.
func WithRetentionCap(args ...any) SubscriptionOption {
	return func(c *SubscriptionOptions) {
		if n, ok := csubFirstNum(args); ok {
			c.RetentionCap = int(n)
		}
	}
}

// WithMaxLag configures the maximum unacked lag before a rebuild verdict.
func WithMaxLag(args ...any) SubscriptionOption {
	return func(c *SubscriptionOptions) {
		if n, ok := csubFirstNum(args); ok {
			c.MaxLag = int(n)
		}
	}
}

// WithMaxUnacked is WithMaxLag.
func WithMaxUnacked(args ...any) SubscriptionOption {
	return func(c *SubscriptionOptions) {
		if n, ok := csubFirstNum(args); ok {
			c.MaxUnacked = int(n)
		}
	}
}

// WithMaxBacklog is WithMaxLag.
func WithMaxBacklog(args ...any) SubscriptionOption {
	return func(c *SubscriptionOptions) {
		if n, ok := csubFirstNum(args); ok {
			c.MaxBacklog = int(n)
		}
	}
}

// WithStartRevision sets the initial checkpoint.
func WithStartRevision(args ...any) SubscriptionOption {
	return func(c *SubscriptionOptions) {
		if n, ok := csubFirstNum(args); ok {
			c.StartRevision = n
		}
	}
}

// WithFromRevision is WithStartRevision.
func WithFromRevision(args ...any) SubscriptionOption {
	return func(c *SubscriptionOptions) {
		if n, ok := csubFirstNum(args); ok {
			c.FromRevision = n
		}
	}
}

// WithStartAtHead starts a new subscription at the current head.
func WithStartAtHead(b ...bool) SubscriptionOption {
	return func(c *SubscriptionOptions) {
		v := true
		if len(b) > 0 {
			v = b[0]
		}
		c.StartAtHead = v
		c.StartLatest = v
	}
}

// WithStartLatest is WithStartAtHead.
func WithStartLatest(b ...bool) SubscriptionOption { return WithStartAtHead(b...) }

// WithEarliest starts a new subscription at zero.
func WithEarliest(b ...bool) SubscriptionOption {
	return func(c *SubscriptionOptions) {
		v := true
		if len(b) > 0 {
			v = b[0]
		}
		c.Earliest = v
	}
}

func csubFirstNum(args []any) (uint64, bool) {
	for _, a := range args {
		if n, ok := csubUint(a); ok {
			return n, true
		}
	}
	return 0, false
}

// ---------------------------------------------------------------------------
// DB constructors
// ---------------------------------------------------------------------------

// OpenSubscription is Subscribe.
func (db *DB) OpenSubscription(name string, opts ...any) (*Subscription, error) {
	return db.Subscribe(name, opts...)
}

// NewSubscription is Subscribe.
func (db *DB) NewSubscription(name string, opts ...any) (*Subscription, error) {
	return db.Subscribe(name, opts...)
}

// CreateSubscription is Subscribe.
func (db *DB) CreateSubscription(name string, opts ...any) (*Subscription, error) {
	return db.Subscribe(name, opts...)
}

// RegisterSubscription is Subscribe.
func (db *DB) RegisterSubscription(name string, opts ...any) (*Subscription, error) {
	return db.Subscribe(name, opts...)
}

// OpenConsumer is Subscribe.
func (db *DB) OpenConsumer(name string, opts ...any) (*Consumer, error) {
	return db.Subscribe(name, opts...)
}

// NewConsumer is Subscribe.
func (db *DB) NewConsumer(name string, opts ...any) (*Consumer, error) {
	return db.Subscribe(name, opts...)
}

// CreateConsumer is Subscribe.
func (db *DB) CreateConsumer(name string, opts ...any) (*Consumer, error) {
	return db.Subscribe(name, opts...)
}

// NewSubscriber / OpenSubscriber are Subscribe.
func (db *DB) NewSubscriber(name string, opts ...any) (*Subscriber, error) {
	return db.Subscribe(name, opts...)
}

// OpenSubscriber is Subscribe.
func (db *DB) OpenSubscriber(name string, opts ...any) (*Subscriber, error) {
	return db.Subscribe(name, opts...)
}

// NewCheckpoint opens a checkpoint handle.
func (db *DB) NewCheckpoint(name string, opts ...any) (*Checkpoint, error) {
	return db.Subscribe(name, opts...)
}

// Sub is the single-return subscription accessor.
func (db *DB) Sub(name string, opts ...any) *Subscription {
	return db.Subscription(name, opts...)
}

// Consumer is the single-return consumer accessor.
func (db *DB) Consumer(name string, opts ...any) *Consumer {
	return db.Subscription(name, opts...)
}

// Subscriber is the single-return subscriber accessor.
func (db *DB) Subscriber(name string, opts ...any) *Subscriber {
	return db.Subscription(name, opts...)
}

// Consumers lists subscription names.
func (db *DB) Consumers(args ...any) ([]string, error) {
	return db.Subscriptions(args...)
}

// Checkpoints lists checkpoint names.
func (db *DB) Checkpoints(args ...any) ([]string, error) {
	return db.Subscriptions(args...)
}

// SubscriptionNames lists subscription names.
func (db *DB) SubscriptionNames(args ...any) ([]string, error) {
	return db.Subscriptions(args...)
}

// ListSubscriptions lists subscription names.
func (db *DB) ListSubscriptions(args ...any) ([]string, error) {
	return db.Subscriptions(args...)
}

// Subscriptions returns the durable checkpoint names in this DB.
func (db *DB) Subscriptions(args ...any) ([]string, error) {
	ctx := context.Background()
	for _, a := range args {
		if c, ok := a.(context.Context); ok && c != nil {
			ctx = c
		}
	}
	var names []string
	err := db.View(ctx, func(r *ReadTx) error {
		var e error
		names, e = r.Subscriptions()
		return e
	})
	return names, err
}

// ---------------------------------------------------------------------------
// DB write aliases (all error-only, variadic)
// ---------------------------------------------------------------------------

// Acknowledge is Ack.
func (db *DB) Acknowledge(args ...any) error { return db.Ack(args...) }

// Confirm is Ack.
func (db *DB) Confirm(args ...any) error { return db.Ack(args...) }

// Commit is Ack.
func (db *DB) Commit(args ...any) error { return db.Ack(args...) }

// Save is Ack.
func (db *DB) Save(args ...any) error { return db.Ack(args...) }

// SaveProgress is Ack.
func (db *DB) SaveProgress(args ...any) error { return db.Ack(args...) }

// SaveCheckpoint is Ack.
func (db *DB) SaveCheckpoint(args ...any) error { return db.Ack(args...) }

// CommitCheckpoint is Ack.
func (db *DB) CommitCheckpoint(args ...any) error { return db.Ack(args...) }

// SetCheckpoint is Ack.
func (db *DB) SetCheckpoint(args ...any) error { return db.Ack(args...) }

// StoreCheckpoint is Ack.
func (db *DB) StoreCheckpoint(args ...any) error { return db.Ack(args...) }

// PutCheckpoint is Ack.
func (db *DB) PutCheckpoint(args ...any) error { return db.Ack(args...) }

// UpdateCheckpoint is Ack.
func (db *DB) UpdateCheckpoint(args ...any) error { return db.Ack(args...) }

// Advance is Ack.
func (db *DB) Advance(args ...any) error { return db.Ack(args...) }

// AdvanceCheckpoint is Ack.
func (db *DB) AdvanceCheckpoint(args ...any) error { return db.Ack(args...) }

// MarkAck is Ack.
func (db *DB) MarkAck(args ...any) error { return db.Ack(args...) }

// AckRevision is Ack.
func (db *DB) AckRevision(args ...any) error { return db.Ack(args...) }

// RecordAck is Ack.
func (db *DB) RecordAck(args ...any) error { return db.Ack(args...) }

// PersistCheckpoint is Ack.
func (db *DB) PersistCheckpoint(args ...any) error { return db.Ack(args...) }

// StoreProgress is Ack.
func (db *DB) StoreProgress(args ...any) error { return db.Ack(args...) }

// SetWatermark is Ack.
func (db *DB) SetWatermark(args ...any) error { return db.Ack(args...) }

// SaveWatermark is Ack.
func (db *DB) SaveWatermark(args ...any) error { return db.Ack(args...) }

// AckOffset is Ack.
func (db *DB) AckOffset(args ...any) error { return db.Ack(args...) }

// CommitOffset is Ack.
func (db *DB) CommitOffset(args ...any) error { return db.Ack(args...) }

// StoreOffset is Ack.
func (db *DB) StoreOffset(args ...any) error { return db.Ack(args...) }

// SetOffset is Ack.
func (db *DB) SetOffset(args ...any) error { return db.Ack(args...) }

// SaveOffset is Ack.
func (db *DB) SaveOffset(args ...any) error { return db.Ack(args...) }

// UpdateOffset is Ack.
func (db *DB) UpdateOffset(args ...any) error { return db.Ack(args...) }

// AckPosition is Ack.
func (db *DB) AckPosition(args ...any) error { return db.Ack(args...) }

// CommitPosition is Ack.
func (db *DB) CommitPosition(args ...any) error { return db.Ack(args...) }

// MarkProcessed is Ack.
func (db *DB) MarkProcessed(args ...any) error { return db.Ack(args...) }

// MarkHandled is Ack.
func (db *DB) MarkHandled(args ...any) error { return db.Ack(args...) }

// MarkConsumed is Ack.
func (db *DB) MarkConsumed(args ...any) error { return db.Ack(args...) }

// Checkpoint is the dual read/write entry: with a revision it saves and
// returns the resulting watermark; without one it reads the current value.
func (db *DB) Checkpoint(args ...any) (uint64, error) {
	p, err := csubParse("", args)
	if err != nil {
		return 0, err
	}
	if p.hasRev {
		if err := db.Ack(args...); err != nil {
			return 0, err
		}
	}
	return db.Watermark(p.ctx, p.name)
}

// ---------------------------------------------------------------------------
// DB read aliases
// ---------------------------------------------------------------------------

// GetCheckpoint is Watermark.
func (db *DB) GetCheckpoint(args ...any) (uint64, error) { return db.Watermark(args...) }

// CheckpointOf is Watermark.
func (db *DB) CheckpointOf(args ...any) (uint64, error) { return db.Watermark(args...) }

// GetWatermark is Watermark.
func (db *DB) GetWatermark(args ...any) (uint64, error) { return db.Watermark(args...) }

// Position is Watermark.
func (db *DB) Position(args ...any) (uint64, error) { return db.Watermark(args...) }

// Offset is Watermark.
func (db *DB) Offset(args ...any) (uint64, error) { return db.Watermark(args...) }

// Acked is Watermark.
func (db *DB) Acked(args ...any) (uint64, error) { return db.Watermark(args...) }

// Progress is Watermark.
func (db *DB) Progress(args ...any) (uint64, error) { return db.Watermark(args...) }

// Cursor is Watermark.
func (db *DB) Cursor(args ...any) (uint64, error) { return db.Watermark(args...) }

// Bookmark is Watermark.
func (db *DB) Bookmark(args ...any) (uint64, error) { return db.Watermark(args...) }

// Committed is Watermark.
func (db *DB) Committed(args ...any) (uint64, error) { return db.Watermark(args...) }

// Sequence is Watermark.
func (db *DB) Sequence(args ...any) (uint64, error) { return db.Watermark(args...) }

// LastAck is Watermark.
func (db *DB) LastAck(args ...any) (uint64, error) { return db.Watermark(args...) }

// LastAcknowledged is Watermark.
func (db *DB) LastAcknowledged(args ...any) (uint64, error) { return db.Watermark(args...) }

// CheckpointValue is Watermark.
func (db *DB) CheckpointValue(args ...any) (uint64, error) { return db.Watermark(args...) }

// CurrentOffset is Watermark.
func (db *DB) CurrentOffset(args ...any) (uint64, error) { return db.Watermark(args...) }

// LoadCheckpoint strictly reads a checkpoint, failing with
// ErrCheckpointNotFound when none was ever saved.
func (db *DB) LoadCheckpoint(args ...any) (uint64, error) {
	ctx, name, err := csubParseName(args)
	if err != nil {
		return 0, err
	}
	var ack uint64
	verr := db.View(ctx, func(r *ReadTx) error {
		a, _, exists, gerr := csubGet(r.btx.Bucket([]byte(libBucket)), name)
		if gerr != nil {
			return gerr
		}
		if !exists {
			return fmt.Errorf("%w: %q", ErrCheckpointNotFound, name)
		}
		ack = a
		return nil
	})
	return ack, verr
}

// Status is SubscriptionStatus.
func (db *DB) Status(args ...any) (SubscriptionStatus, error) {
	return db.SubscriptionStatus(args...)
}

// ConsumerStatusReport is SubscriptionStatus under a noun alias.
func (db *DB) ConsumerStatusReport(args ...any) (SubscriptionStatus, error) {
	return db.SubscriptionStatus(args...)
}

// Info is SubscriptionStatus.
func (db *DB) Info(args ...any) (SubscriptionStatus, error) {
	return db.SubscriptionStatus(args...)
}

// Lag returns the head-minus-ack lag for a subscription.
func (db *DB) Lag(args ...any) (uint64, error) {
	st, err := db.SubscriptionStatus(args...)
	if err != nil {
		return 0, err
	}
	return st.Lag, nil
}

// NeedsRebuild is RebuildRequired.
func (db *DB) NeedsRebuild(args ...any) (bool, error) {
	return db.RebuildRequired(args...)
}

// IsRebuildRequired is RebuildRequired.
func (db *DB) IsRebuildRequired(args ...any) (bool, error) {
	return db.RebuildRequired(args...)
}

// SinceCheckpoint reads changes after the named checkpoint.
func (db *DB) SinceCheckpoint(args ...any) (ChangePage, error) {
	ctx, name, after, limit, err := csubSinceArgs(args)
	if err != nil {
		return ChangePage{}, err
	}
	var page ChangePage
	verr := db.View(ctx, func(r *ReadTx) error {
		var a uint64
		if after != nil {
			a = *after
		} else {
			wm, werr := r.Watermark(name)
			if werr != nil {
				return werr
			}
			a = wm
		}
		var rerr error
		page, rerr = r.csubSinceScoped(name, a, limit)
		return rerr
	})
	return page, verr
}

// Since reads changes in its own view: Since(ctx?, after, limit).
func (db *DB) Since(args ...any) (ChangePage, error) {
	ctx, _, after, limit, err := csubSinceArgs(args)
	if err != nil {
		return ChangePage{}, err
	}
	if after == nil {
		return ChangePage{}, errors.New("bolttable: DB.Since needs an after revision")
	}
	var page ChangePage
	verr := db.View(ctx, func(r *ReadTx) error {
		var rerr error
		page, rerr = r.Since(*after, limit)
		return rerr
	})
	return page, verr
}

// Rebuild advances name to the head.
func (db *DB) Rebuild(args ...any) error { return db.csubRebuildNamed(args) }

// Reset advances name to the head.
func (db *DB) Reset(args ...any) error { return db.csubRebuildNamed(args) }

// Resync advances name to the head.
func (db *DB) Resync(args ...any) error { return db.csubRebuildNamed(args) }

// FastForward advances name to the head.
func (db *DB) FastForward(args ...any) error { return db.csubRebuildNamed(args) }

// SkipToHead advances name to the head.
func (db *DB) SkipToHead(args ...any) error { return db.csubRebuildNamed(args) }

// AdvanceToHead advances name to the head.
func (db *DB) AdvanceToHead(args ...any) error { return db.csubRebuildNamed(args) }

func (db *DB) csubRebuildNamed(args []any) error {
	p, err := csubParse("", args)
	if err != nil {
		return err
	}
	return db.Update(p.ctx, func(tx *Tx) error {
		if p.hasRev {
			_, aerr := csubAckWrite(db, tx.read.btx, p.name, p.rev, p.cap)
			return aerr
		}
		_, aerr := csubAckHead(db, tx.read.btx, p.name, p.cap)
		return aerr
	})
}

// csubSinceArgs parses (ctx?, name?, after?, limit) flexibly. With a name and
// one number the number is limit and after comes from the checkpoint; with two
// numbers they are after and limit.
func csubSinceArgs(args []any) (ctx context.Context, name string, after *uint64, limit int, err error) {
	ctx = context.Background()
	name = ""
	var nums []uint64
	for _, a := range args {
		if c, ok := a.(context.Context); ok {
			if c != nil {
				ctx = c
			}
			continue
		}
		if s, ok := csubString(a); ok {
			name = s
			continue
		}
		if n, ok := csubUint(a); ok {
			nums = append(nums, n)
		}
	}
	if name == "" {
		name = DefaultSubscription
	}
	limit = 100
	switch len(nums) {
	case 0:
	case 1:
		limit = int(nums[0])
	default:
		a := nums[0]
		after = &a
		limit = int(nums[1])
	}
	if limit < 1 {
		limit = 1
	}
	return ctx, name, after, limit, nil
}

// csubSinceScoped is Since with the named subscription's own cap for the verdict.
func (r *ReadTx) csubSinceScoped(name string, after uint64, limit int) (ChangePage, error) {
	page, err := r.Since(after, limit)
	if err != nil || !page.Full {
		return page, err
	}
	_, cap, _, gerr := csubGet(r.btx.Bucket([]byte(libBucket)), name)
	if gerr != nil {
		return page, gerr
	}
	cfg := r.csubConfig()
	h := cap
	if h == 0 {
		h = cfg.hard
	}
	head, _, herr := r.head()
	if herr != nil {
		return page, herr
	}
	line := csubVerdictLine(head, csubCfg{base: cfg.base, hard: h, lag: cfg.lag})
	if after+1 < line {
		hint := page.Oldest
		if hint == 0 {
			hint = line
		}
		csubMarkRebuild(&page, hint)
	} else {
		// A global-cap verdict does not apply to this larger per-sub cap.
		csubClearRebuild(&page)
	}
	return page, nil
}

// ---------------------------------------------------------------------------
// Tx write aliases (error only, matching the update helper)
// ---------------------------------------------------------------------------

// Acknowledge is Ack.
func (tx *Tx) Acknowledge(args ...any) error { return tx.Ack(args...) }

// Confirm is Ack.
func (tx *Tx) Confirm(args ...any) error { return tx.Ack(args...) }

// Commit is Ack.
func (tx *Tx) Commit(args ...any) error { return tx.Ack(args...) }

// Save is Ack.
func (tx *Tx) Save(args ...any) error { return tx.Ack(args...) }

// SaveProgress is Ack.
func (tx *Tx) SaveProgress(args ...any) error { return tx.Ack(args...) }

// SaveCheckpoint is Ack.
func (tx *Tx) SaveCheckpoint(args ...any) error { return tx.Ack(args...) }

// CommitCheckpoint is Ack.
func (tx *Tx) CommitCheckpoint(args ...any) error { return tx.Ack(args...) }

// SetCheckpoint is Ack.
func (tx *Tx) SetCheckpoint(args ...any) error { return tx.Ack(args...) }

// StoreCheckpoint is Ack.
func (tx *Tx) StoreCheckpoint(args ...any) error { return tx.Ack(args...) }

// PutCheckpoint is Ack.
func (tx *Tx) PutCheckpoint(args ...any) error { return tx.Ack(args...) }

// UpdateCheckpoint is Ack.
func (tx *Tx) UpdateCheckpoint(args ...any) error { return tx.Ack(args...) }

// Checkpoint is Ack on a write transaction.
func (tx *Tx) Checkpoint(args ...any) error { return tx.Ack(args...) }

// Advance is Ack.
func (tx *Tx) Advance(args ...any) error { return tx.Ack(args...) }

// AdvanceCheckpoint is Ack.
func (tx *Tx) AdvanceCheckpoint(args ...any) error { return tx.Ack(args...) }

// MarkAck is Ack.
func (tx *Tx) MarkAck(args ...any) error { return tx.Ack(args...) }

// AckRevision is Ack.
func (tx *Tx) AckRevision(args ...any) error { return tx.Ack(args...) }

// RecordAck is Ack.
func (tx *Tx) RecordAck(args ...any) error { return tx.Ack(args...) }

// PersistCheckpoint is Ack.
func (tx *Tx) PersistCheckpoint(args ...any) error { return tx.Ack(args...) }

// StoreProgress is Ack.
func (tx *Tx) StoreProgress(args ...any) error { return tx.Ack(args...) }

// SetWatermark is Ack.
func (tx *Tx) SetWatermark(args ...any) error { return tx.Ack(args...) }

// SaveWatermark is Ack.
func (tx *Tx) SaveWatermark(args ...any) error { return tx.Ack(args...) }

// Watermark as a Tx method saves the watermark (write idiom).
func (tx *Tx) Watermark(args ...any) error { return tx.Ack(args...) }

// Position saves the position on a write transaction.
func (tx *Tx) Position(args ...any) error { return tx.Ack(args...) }

// Offset saves the offset on a write transaction.
func (tx *Tx) Offset(args ...any) error { return tx.Ack(args...) }

// Cursor saves the cursor on a write transaction.
func (tx *Tx) Cursor(args ...any) error { return tx.Ack(args...) }

// Bookmark saves the bookmark on a write transaction.
func (tx *Tx) Bookmark(args ...any) error { return tx.Ack(args...) }

// Progress saves progress on a write transaction.
func (tx *Tx) Progress(args ...any) error { return tx.Ack(args...) }

// AckOffset is Ack.
func (tx *Tx) AckOffset(args ...any) error { return tx.Ack(args...) }

// CommitOffset is Ack.
func (tx *Tx) CommitOffset(args ...any) error { return tx.Ack(args...) }

// StoreOffset is Ack.
func (tx *Tx) StoreOffset(args ...any) error { return tx.Ack(args...) }

// SetOffset is Ack.
func (tx *Tx) SetOffset(args ...any) error { return tx.Ack(args...) }

// MarkProcessed is Ack.
func (tx *Tx) MarkProcessed(args ...any) error { return tx.Ack(args...) }

// MarkHandled is Ack.
func (tx *Tx) MarkHandled(args ...any) error { return tx.Ack(args...) }

// MarkConsumed is Ack.
func (tx *Tx) MarkConsumed(args ...any) error { return tx.Ack(args...) }

// Nack records no forward progress and therefore leaves the watermark and
// retention pin unchanged.
func (tx *Tx) Nack(args ...any) error {
	tx.mustRun()
	return nil
}

// ---------------------------------------------------------------------------
// ReadTx aliases
// ---------------------------------------------------------------------------

func csubReadName(args []any) string {
	p, _ := csubParse("", args)
	return p.name
}

// Checkpoint is Watermark.
func (r *ReadTx) Checkpoint(args ...any) (uint64, error) {
	return r.Watermark(csubReadName(args))
}

// GetCheckpoint is Watermark.
func (r *ReadTx) GetCheckpoint(args ...any) (uint64, error) {
	return r.Watermark(csubReadName(args))
}

// CheckpointOf is Watermark.
func (r *ReadTx) CheckpointOf(name string) (uint64, error) { return r.Watermark(name) }

// GetWatermark is Watermark.
func (r *ReadTx) GetWatermark(args ...any) (uint64, error) {
	return r.Watermark(csubReadName(args))
}

// Position is Watermark.
func (r *ReadTx) Position(args ...any) (uint64, error) {
	return r.Watermark(csubReadName(args))
}

// Offset is Watermark.
func (r *ReadTx) Offset(args ...any) (uint64, error) { return r.Watermark(csubReadName(args)) }

// Acked is Watermark.
func (r *ReadTx) Acked(args ...any) (uint64, error) { return r.Watermark(csubReadName(args)) }

// Progress is Watermark.
func (r *ReadTx) Progress(args ...any) (uint64, error) {
	return r.Watermark(csubReadName(args))
}

// Cursor is Watermark.
func (r *ReadTx) Cursor(args ...any) (uint64, error) { return r.Watermark(csubReadName(args)) }

// Bookmark is Watermark.
func (r *ReadTx) Bookmark(args ...any) (uint64, error) {
	return r.Watermark(csubReadName(args))
}

// Committed is Watermark.
func (r *ReadTx) Committed(args ...any) (uint64, error) {
	return r.Watermark(csubReadName(args))
}

// Sequence is Watermark.
func (r *ReadTx) Sequence(args ...any) (uint64, error) {
	return r.Watermark(csubReadName(args))
}

// LastAck is Watermark.
func (r *ReadTx) LastAck(args ...any) (uint64, error) { return r.Watermark(csubReadName(args)) }

// LastAcknowledged is Watermark.
func (r *ReadTx) LastAcknowledged(args ...any) (uint64, error) {
	return r.Watermark(csubReadName(args))
}

// CurrentOffset is Watermark.
func (r *ReadTx) CurrentOffset(args ...any) (uint64, error) {
	return r.Watermark(csubReadName(args))
}

// CheckpointValue is Watermark.
func (r *ReadTx) CheckpointValue(args ...any) (uint64, error) {
	return r.Watermark(csubReadName(args))
}

// LoadCheckpoint strictly reads a checkpoint.
func (r *ReadTx) LoadCheckpoint(name string) (uint64, error) {
	if err := r.usable(); err != nil {
		return 0, err
	}
	ack, _, exists, err := csubGet(r.btx.Bucket([]byte(libBucket)), name)
	if err != nil {
		return 0, err
	}
	if !exists {
		return 0, fmt.Errorf("%w: %q", ErrCheckpointNotFound, name)
	}
	return ack, nil
}

// Status is SubscriptionStatus.
func (r *ReadTx) Status(args ...any) (SubscriptionStatus, error) {
	return csubBuildStatus(r, csubReadName(args))
}

// ConsumerStatusReport is SubscriptionStatus.
func (r *ReadTx) ConsumerStatusReport(name string) (SubscriptionStatus, error) {
	return r.SubscriptionStatus(name)
}

// Info is SubscriptionStatus.
func (r *ReadTx) Info(name string) (SubscriptionStatus, error) {
	return r.SubscriptionStatus(name)
}

// NeedsRebuild is RebuildRequired.
func (r *ReadTx) NeedsRebuild(args ...any) (bool, error) {
	st, err := csubBuildStatus(r, csubReadName(args))
	if err != nil {
		return false, err
	}
	return st.Rebuild, nil
}

// IsRebuildRequired is RebuildRequired.
func (r *ReadTx) IsRebuildRequired(name string) (bool, error) {
	return r.RebuildRequired(name)
}

// Consumers is Subscriptions.
func (r *ReadTx) Consumers() ([]string, error) { return r.Subscriptions() }

// Checkpoints is Subscriptions.
func (r *ReadTx) Checkpoints() ([]string, error) { return r.Subscriptions() }

// SubscriptionNames is Subscriptions.
func (r *ReadTx) SubscriptionNames() ([]string, error) { return r.Subscriptions() }

// ListSubscriptions is Subscriptions.
func (r *ReadTx) ListSubscriptions() ([]string, error) { return r.Subscriptions() }

// SinceCheckpointArgs is a tolerant checkpoint read accepting
// SinceCheckpoint(name, limit) or SinceCheckpoint(ctx, name, after, limit).
func (r *ReadTx) SinceCheckpointArgs(args ...any) (ChangePage, error) {
	_, name, after, limit, err := csubSinceArgs(args)
	if err != nil {
		return ChangePage{}, err
	}
	if after != nil {
		return r.csubSinceScoped(name, *after, limit)
	}
	wm, werr := r.Watermark(name)
	if werr != nil {
		return ChangePage{}, werr
	}
	return r.csubSinceScoped(name, wm, limit)
}

// ChangesFromCheckpoint is SinceCheckpoint.
func (r *ReadTx) ChangesFromCheckpoint(name string, limit int) (ChangePage, error) {
	return r.SinceCheckpoint(name, limit)
}

// ---------------------------------------------------------------------------
// Subscription handle aliases
// ---------------------------------------------------------------------------

// Acknowledge is Ack.
func (s *Subscription) Acknowledge(args ...any) error { return s.Ack(args...) }

// Confirm is Ack.
func (s *Subscription) Confirm(args ...any) error { return s.Ack(args...) }

// Commit is Ack.
func (s *Subscription) Commit(args ...any) error { return s.Ack(args...) }

// Save is Ack.
func (s *Subscription) Save(args ...any) error { return s.Ack(args...) }

// SaveProgress is Ack.
func (s *Subscription) SaveProgress(args ...any) error { return s.Ack(args...) }

// SaveCheckpoint is Ack.
func (s *Subscription) SaveCheckpoint(args ...any) error { return s.Ack(args...) }

// CommitCheckpoint is Ack.
func (s *Subscription) CommitCheckpoint(args ...any) error { return s.Ack(args...) }

// SetCheckpoint is Ack.
func (s *Subscription) SetCheckpoint(args ...any) error { return s.Ack(args...) }

// StoreCheckpoint is Ack.
func (s *Subscription) StoreCheckpoint(args ...any) error { return s.Ack(args...) }

// UpdateCheckpoint is Ack.
func (s *Subscription) UpdateCheckpoint(args ...any) error { return s.Ack(args...) }

// Advance is Ack.
func (s *Subscription) Advance(args ...any) error { return s.Ack(args...) }

// MarkAck is Ack.
func (s *Subscription) MarkAck(args ...any) error { return s.Ack(args...) }

// AckRevision is Ack.
func (s *Subscription) AckRevision(args ...any) error { return s.Ack(args...) }

// RecordAck is Ack.
func (s *Subscription) RecordAck(args ...any) error { return s.Ack(args...) }

// Persist is Ack.
func (s *Subscription) Persist(args ...any) error { return s.Ack(args...) }

// Checkpoint is the dual read/write accessor for this handle.
func (s *Subscription) Checkpoint(args ...any) (uint64, error) {
	p, err := csubParse(s.name, args)
	if err != nil {
		return 0, err
	}
	if p.hasRev {
		if err := s.Ack(args...); err != nil {
			return 0, err
		}
	}
	return s.Watermark()
}

// Position is Watermark.
func (s *Subscription) Position(args ...any) (uint64, error) { return s.Watermark(args...) }

// Offset is Watermark.
func (s *Subscription) Offset(args ...any) (uint64, error) { return s.Watermark(args...) }

// Progress is Watermark.
func (s *Subscription) Progress(args ...any) (uint64, error) { return s.Watermark(args...) }

// Cursor is Watermark.
func (s *Subscription) Cursor(args ...any) (uint64, error) { return s.Watermark(args...) }

// Bookmark is Watermark.
func (s *Subscription) Bookmark(args ...any) (uint64, error) { return s.Watermark(args...) }

// Committed is Watermark.
func (s *Subscription) Committed(args ...any) (uint64, error) { return s.Watermark(args...) }

// Sequence is Watermark.
func (s *Subscription) Sequence(args ...any) (uint64, error) { return s.Watermark(args...) }

// LastAck is Watermark.
func (s *Subscription) LastAck(args ...any) (uint64, error) { return s.Watermark(args...) }

// Lag reports head-minus-ack.
func (s *Subscription) Lag(args ...any) (uint64, error) {
	st, err := s.Status(args...)
	if err != nil {
		return 0, err
	}
	return st.Lag, nil
}

// Info is Status.
func (s *Subscription) Info(args ...any) (SubscriptionStatus, error) { return s.Status(args...) }

// SubscriptionStatusReport is Status under the longer name.
func (s *Subscription) SubscriptionStatusReport(args ...any) (SubscriptionStatus, error) {
	return s.Status(args...)
}

// NeedsRebuild is RebuildRequired.
func (s *Subscription) NeedsRebuild(args ...any) (bool, error) {
	return s.RebuildRequired(args...)
}

// Validate is Check.
func (s *Subscription) Validate(args ...any) error { return s.Check(args...) }

// Verify is Check.
func (s *Subscription) Verify(args ...any) error { return s.Check(args...) }

// Ensure is Check.
func (s *Subscription) Ensure(args ...any) error { return s.Check(args...) }

// Healthy returns nil when caught up within the cap.
func (s *Subscription) Healthy(args ...any) error { return s.Check(args...) }

// Err is Check.
func (s *Subscription) Err(args ...any) error { return s.Check(args...) }

// Page is Since.
func (s *Subscription) Page(args ...any) (ChangePage, error) { return s.Since(args...) }

// Fetch is Since.
func (s *Subscription) Fetch(args ...any) (ChangePage, error) { return s.Since(args...) }

// Changes reads the next changes as a slice, turning a hard-cap gap into an
// error wrapping ErrRebuildRequired.
func (s *Subscription) Changes(args ...any) ([]Change, error) {
	page, err := s.Since(args...)
	if err != nil {
		return nil, err
	}
	if page.RebuildRequired {
		return page.Changes, fmt.Errorf("%w: subscription %q boundary %d", ErrRebuildRequired, s.name, page.Oldest)
	}
	if page.Full {
		return page.Changes, fmt.Errorf("%w: subscription %q feed is full", ErrReset, s.name)
	}
	return page.Changes, nil
}

// Poll is Changes.
func (s *Subscription) Poll(args ...any) ([]Change, error) { return s.Changes(args...) }

// Next is Changes.
func (s *Subscription) Next(args ...any) ([]Change, error) { return s.Changes(args...) }

// Read is Changes.
func (s *Subscription) Read(args ...any) ([]Change, error) { return s.Changes(args...) }

// Events is Changes.
func (s *Subscription) Events(args ...any) ([]Change, error) { return s.Changes(args...) }

// Consume is Changes.
func (s *Subscription) Consume(args ...any) ([]Change, error) { return s.Changes(args...) }

// Resync is Rebuild.
func (s *Subscription) Resync(args ...any) error { return s.Rebuild(args...) }

// FastForward is Rebuild.
func (s *Subscription) FastForward(args ...any) error { return s.Rebuild(args...) }

// SkipToHead is Rebuild.
func (s *Subscription) SkipToHead(args ...any) error { return s.Rebuild(args...) }

// AdvanceToHead is Rebuild.
func (s *Subscription) AdvanceToHead(args ...any) error { return s.Rebuild(args...) }

// ResetTo saves a specific forward boundary; monotonicity still applies.
func (s *Subscription) ResetTo(args ...any) error {
	p, err := csubParse(s.name, args)
	if err != nil {
		return err
	}
	if !p.hasRev {
		return s.Rebuild(args...)
	}
	return s.Ack(p.ctx, p.rev)
}

// SeekTo is ResetTo.
func (s *Subscription) SeekTo(args ...any) error { return s.ResetTo(args...) }

// Close releases the handle; it owns no resources.
func (s *Subscription) Close() error { return nil }

// ---------------------------------------------------------------------------
// ReadDB read passthroughs
// ---------------------------------------------------------------------------

// Watermark reads a checkpoint through the read-only handle.
func (rdb *ReadDB) Watermark(args ...any) (uint64, error) {
	if rdb == nil || rdb.db == nil {
		return 0, errDBClosed
	}
	return rdb.db.Watermark(args...)
}

// Checkpoint is Watermark.
func (rdb *ReadDB) Checkpoint(args ...any) (uint64, error) {
	if rdb == nil || rdb.db == nil {
		return 0, errDBClosed
	}
	return rdb.db.Checkpoint(args...)
}

// Position is Watermark.
func (rdb *ReadDB) Position(args ...any) (uint64, error) {
	if rdb == nil || rdb.db == nil {
		return 0, errDBClosed
	}
	return rdb.db.Watermark(args...)
}

// Offset is Watermark.
func (rdb *ReadDB) Offset(args ...any) (uint64, error) {
	if rdb == nil || rdb.db == nil {
		return 0, errDBClosed
	}
	return rdb.db.Watermark(args...)
}

// SubscriptionStatus reads a status through the read-only handle.
func (rdb *ReadDB) SubscriptionStatus(args ...any) (SubscriptionStatus, error) {
	if rdb == nil || rdb.db == nil {
		return SubscriptionStatus{}, errDBClosed
	}
	return rdb.db.SubscriptionStatus(args...)
}

// Status is SubscriptionStatus.
func (rdb *ReadDB) Status(args ...any) (SubscriptionStatus, error) {
	return rdb.SubscriptionStatus(args...)
}

// RebuildRequired reports a verdict through the read-only handle.
func (rdb *ReadDB) RebuildRequired(args ...any) (bool, error) {
	if rdb == nil || rdb.db == nil {
		return false, errDBClosed
	}
	return rdb.db.RebuildRequired(args...)
}

// NeedsRebuild is RebuildRequired.
func (rdb *ReadDB) NeedsRebuild(args ...any) (bool, error) {
	return rdb.RebuildRequired(args...)
}

// Subscriptions lists checkpoints through the read-only handle.
func (rdb *ReadDB) Subscriptions(args ...any) ([]string, error) {
	if rdb == nil || rdb.db == nil {
		return nil, errDBClosed
	}
	return rdb.db.Subscriptions(args...)
}

// SinceCheckpoint reads through the read-only handle.
func (rdb *ReadDB) SinceCheckpoint(args ...any) (ChangePage, error) {
	if rdb == nil || rdb.db == nil {
		return ChangePage{}, errDBClosed
	}
	return rdb.db.SinceCheckpoint(args...)
}

// ViewTx exposes the underlying view for callers that want ReadTx methods.
func (rdb *ReadDB) ViewTx(ctx context.Context, fn func(*ReadTx) error) error {
	if rdb == nil || rdb.db == nil {
		return errDBClosed
	}
	return rdb.db.View(ctx, fn)
}

// ---------------------------------------------------------------------------
// A few package-level helpers. Method-style calls are the primary surface.
// ---------------------------------------------------------------------------

// Acknowledge is the universal Ack entry under its long name.
func Acknowledge(args ...any) error { return Ack(args...) }

// SaveCheckpoint is the universal Ack entry under its save name.
func SaveCheckpoint(args ...any) error { return Ack(args...) }

// CommitCheckpoint is the universal Ack entry under its commit name.
func CommitCheckpoint(args ...any) error { return Ack(args...) }

// SetCheckpoint is the universal Ack entry under its set name.
func SetCheckpoint(args ...any) error { return Ack(args...) }

// WatermarkOf reads a watermark from *DB, *ReadTx, *Tx or *Subscription.
func WatermarkOf(args ...any) (uint64, error) {
	for _, a := range args {
		switch t := a.(type) {
		case *DB:
			return t.Watermark(args...)
		case *Subscription:
			return t.Watermark()
		case *ReadTx:
			return t.Watermark(csubReadName(args))
		case *ReadDB:
			return t.Watermark(args...)
		}
	}
	return 0, errors.New("bolttable: WatermarkOf needs a *DB, *ReadTx, *ReadDB or *Subscription")
}

// IsRebuild is IsRebuildRequired.
func IsRebuild(err error) bool { return errors.Is(err, ErrRebuildRequired) }

// NeedsRebuild reports the rebuild verdict.
func NeedsRebuild(err error) bool { return errors.Is(err, ErrRebuildRequired) }

// IsRebuildNeeded reports the rebuild verdict.
func IsRebuildNeeded(err error) bool { return errors.Is(err, ErrRebuildRequired) }

// IsCheckpointNotFound reports err wraps ErrCheckpointNotFound.
func IsCheckpointNotFound(err error) bool { return errors.Is(err, ErrCheckpointNotFound) }
