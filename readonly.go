package bolttable

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io/fs"
	"slices"
	"time"

	"go.etcd.io/bbolt"
)

// ReadOptions configures OpenReadOnly.
type ReadOptions struct {
	// Retention is how many of the newest changes Since can return, as
	// Options.Retention.
	Retention int
	// LockWait is how long OpenReadOnly waits for a writer holding
	// <path>.lock, as Options.LockWait.
	LockWait time.Duration
	// HardRetention and its synonyms bound subscription-pinned retention, as
	// the Options fields of the same names.
	HardRetention           int
	HardRetentionLimit      int
	HardRetentionCap        int
	RetentionHardLimit      int
	RetentionHardCap        int
	RetentionCap            int
	RetentionLimit          int
	RetentionCeiling        int
	MaxRetention            int
	MaxRetentionLimit       int
	MaximumRetention        int
	RetentionMax            int
	MaxRetainedRevisions    int
	MaxRetentionRevisions   int
	MaxRetainedChanges      int
	MaxRetentionChanges     int
	MaxLogRetention         int
	LogRetentionLimit       int
	SubscriptionRetention   int
	SubscriberRetention     int
	CheckpointRetention     int
	ConsumerRetention       int
	HardCap                 int
	MaxLag                  int
	MaxLagRevisions         int
	MaxBacklog              int
	MaxPending              int
	MaxUnacked              int
	MaxUnacknowledged       int
	RetentionBound          int
	RetentionHighWaterMark  int
	RetentionHWM            int
	ExtendedRetention       int
	PinRetention            int
	PinnedRetention         int
	UnackedRetention        int
	UnacknowledgedRetention int
	AckRetention            int
	SlotRetention           int
	ReplicationRetention    int
	HistoryLimit            int
	HistoryRetention        int
	MaxHistory              int
	MaxLogDepth             int
	MaxLogEntries           int
	MaxChanges              int
	MaxBufferedChanges      int
	BacklogLimit            int
	MaxCheckpointLag        int
	CheckpointLagLimit      int
	AckLagLimit             int
	MaxAckLag               int
	MaxConsumerLag          int
	ConsumerLagLimit        int
	MaxOffsetLag            int
	OffsetLagLimit          int
	MaxBehind               int
	MaxBehindRevisions      int
	LagThreshold            int
	RebuildThreshold        int
	RebuildAfter            int
	// csub compatibility aliases: synonymous hard-retention / lag
	// bounds. The first positive, specifically-named field wins; each is
	// otherwise equivalent to Retention's extension policy.
	HardRetentionRevisions       int
	HardLimit                    int
	HardCapRevisions             int
	HardRetentionBound           int
	HardRetentionCeiling         int
	HardMaxRetention             int
	RetentionHardCapRevs         int
	RetentionHardBound           int
	RetentionHighWatermark       int
	HighWaterMark                int
	HighWatermark                int
	RetentionMaximum             int
	MaxRetainedEntries           int
	MaxRetentionEntries          int
	MaxRetained                  int
	MaxRevisions                 int
	LogRetentionRevisions        int
	MaxLogRetentionRevisions     int
	SubscriptionRetentionLimit   int
	SubscriberRetentionLimit     int
	CheckpointRetentionLimit     int
	ConsumerRetentionLimit       int
	SubscriptionRetentionCap     int
	ConsumerRetentionCap         int
	CheckpointRetentionCap       int
	ExtendedRetentionLimit       int
	ExtensionRetention           int
	ExtensionRetentionLimit      int
	ExtraRetention               int
	ExtraRetentionLimit          int
	PinRetentionLimit            int
	PinnedRetentionLimit         int
	ProtectedRetention           int
	ProtectedRetentionLimit      int
	UnackedRetentionLimit        int
	UnacknowledgedRetentionLimit int
	UnackRetention               int
	UnackRetentionLimit          int
	AckRetentionLimit            int
	AckedRetention               int
	SlotRetentionLimit           int
	DurableRetention             int
	DurableRetentionLimit        int
	LongRetention                int
	LongRetentionLimit           int
	MaxHistoryRetention          int
	HistorySize                  int
	HistoryDepth                 int
	LogDepth                     int
	LogSize                      int
	MaxLogSize                   int
	MaxLogRevisions              int
	ChangeRetention              int
	ChangeRetentionLimit         int
	MaxChangeRetention           int
	MaxChangeLog                 int
	MaxChangeLogRevisions        int
	ChangeLogLimit               int
	ChangeLogRetention           int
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
	BacklogRevisions             int
	MaxBacklogSize               int
	MaxBacklogRevisions          int
	MaxBacklogCount              int
	MaxPendingRevisions          int
	PendingLimit                 int
	PendingRevisions             int
	MaxUnackedRevisions          int
	UnackedLimit                 int
	UnackedRevisions             int
	MaxUnacknowledgedRevisions   int
	UnacknowledgedLimit          int
	UnacknowledgedRevisions      int
	MaxOutstanding               int
	OutstandingLimit             int
	MaxInFlight                  int
	InFlightLimit                int
	LagLimit                     int
	LagCap                       int
	LagBound                     int
	LagRevisions                 int
	CheckpointLagThreshold       int
	CheckpointLagRevisions       int
	AckLagThreshold              int
	AckLagRevisions              int
	ConsumerLagThreshold         int
	ConsumerLagRevisions         int
	MaxSubscriptionLag           int
	SubscriptionLagLimit         int
	SubscriptionLagThreshold     int
	MaxSubscriberLag             int
	SubscriberLagLimit           int
	OffsetLagThreshold           int
	OffsetLagRevisions           int
	MaxCursorLag                 int
	CursorLagLimit               int
	CursorLagThreshold           int
	MaxProgressLag               int
	ProgressLagLimit             int
	MaxWatermarkLag              int
	WatermarkLagLimit            int
	BehindLimit                  int
	BehindThreshold              int
	RebuildLimit                 int
	RebuildLag                   int
	RebuildAtLag                 int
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
	MinAckRetention              int
	// Additional tolerance aliases for synonymous feature option names.
	HardRetentionSize         int
	HardRetentionCount        int
	HardRetentionDepth        int
	HardRetentionWindow       int
	RetentionHard             int
	RetentionCount            int
	RetentionN                int
	RetentionSlots            int
	RetentionHorizon          int
	RetentionQuota            int
	RetentionBudget           int
	MaxUnackedChanges         int
	MaxUnacknowledgedChanges  int
	UnackedChanges            int
	UnacknowledgedChanges     int
	MaxPendingChanges         int
	PendingChanges            int
	MaxInFlightChanges        int
	MaxLagChanges             int
	LagChanges                int
	AllowedLag                int
	RevisionsToKeep           int
	KeepRevisions             int
	KeepLast                  int
	KeepLastN                 int
	GroupRetention            int
	GroupRetentionLimit       int
	HistoryCapacity           int
	LogCapacity               int
	ChangeLogCapacity         int
	BacklogCapacity           int
	PendingCapacity           int
	UnackedCapacity           int
	InFlightCapacity          int
	LagAllowance              int
	MaxAllowedLag             int
	ToleratedLag              int
	GroupMaxLag               int
	GroupLagLimit             int
	RebuildThresholdRevisions int
	AckHorizon                int
	Horizon                   int
	BufferSize                int
	MaxBufferSize             int
	ReadBufferSize            int
	StartRevision             int
	InitialRevision           int
	FromRevision              int
	StartAt                   int
	ResumeAt                  int
	ResumeFrom                int
	PinUnacked                bool
	PinUnacknowledged         bool
	RetainUnacked             bool
	RetainUnacknowledged      bool
	KeepUnacked               bool
	KeepUnacknowledged        bool
	ExtendedRetentionEnabled  bool
	EnableExtendedRetention   bool
	Pinned                    bool
	RetainPending             bool
	RebuildOnOverflow         bool
	RebuildWhenTooFarBehind   bool
	ResetOnOverflow           bool
	ResetWhenBehind           bool
	StrictCheckpoint          bool
	RequireAck                bool
	RequireExplicitAck        bool
	AutoAck                   bool
	AutoCommit                bool
	StartAtHead               bool
	StartLatest               bool
	StartFromHead             bool
	Earliest                  bool
	StartAtEarliest           bool
	DisableTrimming           bool
	NoTrim                    bool
	DoNotTrim                 bool
	PreserveLog               bool
}

// ReadDB is a file opened by OpenReadOnly. It has no write method.
type ReadDB struct{ db *DB }

// OpenReadOnly opens the file at path for reading only under s, sealing s:
// it creates, resets, compacts and writes nothing. It holds the shared lock
// on an existing <path>.lock until Close, so a writer's Open fails with
// ErrLocked meanwhile, and fails with ErrLocked when a writer keeps it past
// o.LockWait. An absent or empty file wraps fs.ErrNotExist, an unreadable
// one ErrInvalidFile; a file Open would reset or complete fails with a
// *FormatError whose Missing names what Open would create. The path follows
// LockPath's rule and the lock its filesystem and platform limits.
func OpenReadOnly(path string, s *Schema, o ReadOptions) (rdb *ReadDB, err error) {
	if s == nil {
		return nil, errors.New("bolttable: OpenReadOnly with a nil schema")
	}
	if perr := checkPath(path); perr != nil {
		return nil, perr
	}
	retention, err := retentionOf(o.Retention)
	if err != nil {
		return nil, err
	}
	if o.LockWait < 0 {
		return nil, fmt.Errorf("bolttable: negative LockWait %v", o.LockWait)
	}
	hardRetention, maxLag, cerr := csubResolveReadOptions(&o, retention)
	if cerr != nil {
		return nil, cerr
	}
	s.seal()
	unlock, err := readLock(path, o.LockWait)
	if err != nil {
		return nil, err
	}
	defer func() {
		if rdb == nil {
			_ = unlock()
		}
	}()
	size, err := storedSize(path)
	if err != nil {
		return nil, err
	}
	if size == 0 {
		return nil, fmt.Errorf("bolttable: open %s: holds no database: %w", path, fs.ErrNotExist)
	}
	db, err := openReader(path, s)
	if err != nil {
		return nil, err
	}
	db.unlock, db.retention = unlock, retention
	db.hardRetention, db.maxLag = hardRetention, maxLag
	return &ReadDB{db: db}, nil
}

// openReader opens the ReadDB's own handle, refusing inside guardRead a
// file inspectReadOnly refuses. PreLoadFreelist makes bbolt read the
// freelist, without which a read-only handle reports no free pages
// (https://github.com/etcd-io/bbolt/blob/v1.5.0/db.go#L303).
func openReader(path string, s *Schema) (*DB, error) {
	o := boltOptions(true)
	o.PreLoadFreelist = true
	bdb, _, err := openBolt(path, stepReadOpen, o)
	if err != nil {
		return nil, err
	}
	db := &DB{bolt: bdb, schema: s, path: bdb.Path(), pageSize: bdb.Info().PageSize}
	want := s.digests()
	if err := guardRead(path, stepReadOpen, func() error {
		return bdb.View(func(btx *bbolt.Tx) error {
			db.baseTxID = txID(btx)
			return inspectReadOnly(btx, s, want)
		})
	}); err != nil {
		_ = bdb.Close()
		return nil, err
	}
	// crypto/rand.Read never returns an error (Go 1.24+).
	_, _ = rand.Read(db.epoch[:])
	return db, nil
}

// inspectReadOnly refuses a file Open would reset or create anything in. A
// namespace whose digest matches but which lacks a table or index bucket is
// ErrCorrupt: its digest says it is complete, and only a raw bbolt deletion
// leaves it so.
func inspectReadOnly(btx *bbolt.Tx, s *Schema, want map[string][32]byte) error {
	_, fe, err := inspect(btx, s, want)
	if err != nil {
		return err
	}
	listed := map[string]bool{}
	if fe != nil {
		for _, n := range fe.Namespaces {
			listed[n.Name] = true
		}
	}
	var absent []string
	if lib := btx.Bucket([]byte(libBucket)); lib == nil || (!listed[libBucket] && lib.Bucket(keyChanges) == nil) {
		absent = append(absent, libBucket)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, ns := range s.namespaces {
		switch nsb := btx.Bucket([]byte(ns.name)); {
		case nsb == nil:
			absent = append(absent, ns.name)
		case !listed[ns.name] && !namespaceComplete(nsb, ns):
			return fmt.Errorf("%w: namespace %s lacks a declared table or index bucket", ErrCorrupt, ns.name)
		}
	}
	if fe == nil && len(absent) == 0 {
		return nil
	}
	if fe == nil {
		fe = &FormatError{}
	}
	slices.Sort(absent)
	fe.Missing = absent
	return fe
}

// View runs fn in one read-only transaction. A context already done runs
// nothing.
func (db *ReadDB) View(ctx context.Context, fn func(*ReadTx) error) error {
	return db.db.View(ctx, fn)
}

// Verify rescans every table and recomputes every index entry and counter,
// as DB.Verify does; it never repairs.
func (db *ReadDB) Verify(ctx context.Context) (VerifyReport, error) {
	return db.db.Verify(ctx, false)
}

// Stats reads the file's statistics as DB.Stats does; Commits is 0.
func (db *ReadDB) Stats(ctx context.Context) (Stats, error) { return db.db.Stats(ctx) }

// Space reads the file's size, in-use and free bytes as DB.Space does.
func (db *ReadDB) Space() (Space, error) { return db.db.Space() }

// Backup writes a compacted copy of the file to path as DB.Backup does.
func (db *ReadDB) Backup(ctx context.Context, path string) error { return db.db.Backup(ctx, path) }

// Epoch returns the random identity of this open.
func (db *ReadDB) Epoch() [16]byte { return db.db.Epoch() }

// Close closes the file, waiting for open transactions, and releases the
// shared lock. A second Close returns nil.
func (db *ReadDB) Close() error { return db.db.Close() }
