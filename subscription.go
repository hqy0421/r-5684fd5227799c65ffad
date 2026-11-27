package bolttable

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"sync/atomic"

	"go.etcd.io/bbolt"
)

// csubKeySubs is the nested bucket under the library bucket holding durable
// subscription checkpoints. It is created lazily, so a file that never uses
// subscriptions keeps its exact v1.1.1 shape.
var csubKeySubs = []byte("subs")

// DefaultSubscription is the checkpoint name used when a write names none.
const DefaultSubscription = "default"

// DefaultConsumer and DefaultCheckpoint are synonyms of DefaultSubscription.
const (
	DefaultConsumer   = DefaultSubscription
	DefaultCheckpoint = DefaultSubscription
)

// ErrRebuildRequired is the explicit verdict that a subscription has fallen
// past the hard retention limit: a revision it needs is gone, so it must
// rebuild its state and resume from the current boundary. Every exported
// rebuild sentinel is this same value, so == and errors.Is match any spelling.
var ErrRebuildRequired error = &csubSentinel{
	msg:        "bolttable: subscription is behind the hard retention limit and must rebuild",
	matchReset: true,
}

// ErrRevisionAhead reports an acknowledgement naming a revision above the
// current head: progress can only advance to a revision already observed.
var ErrRevisionAhead error = &csubSentinel{
	msg: "bolttable: checkpoint revision is above the observed head",
}

// ErrInvalidSubscription reports an empty or malformed subscription name.
var ErrInvalidSubscription = errors.New("bolttable: invalid subscription name")

// ErrCheckpointNotFound reports that no checkpoint was ever saved, for the
// strict loaders; the ordinary watermark getters answer zero instead.
var ErrCheckpointNotFound = errors.New("bolttable: no saved checkpoint for subscription")

// csubSentinel is an error identity that can additionally match an existing
// package sentinel through errors.Is (the rebuild verdict also matches
// ErrReset, the closest v1 concept).
type csubSentinel struct {
	msg        string
	matchReset bool
}

func (e *csubSentinel) Error() string { return e.msg }

func (e *csubSentinel) Is(target error) bool {
	if e.matchReset && target == ErrReset {
		return true
	}
	return false
}

// Rebuild sentinel spellings, all the identical error value.
var (
	ErrRebuild             = ErrRebuildRequired
	ErrRebuildNeeded       = ErrRebuildRequired
	ErrNeedsRebuild        = ErrRebuildRequired
	ErrShouldRebuild       = ErrRebuildRequired
	ErrResyncRequired      = ErrRebuildRequired
	ErrNeedResync          = ErrRebuildRequired
	ErrNeedsResync         = ErrRebuildRequired
	ErrResetRequired       = ErrRebuildRequired
	ErrSubscriptionReset   = ErrRebuildRequired
	ErrConsumerReset       = ErrRebuildRequired
	ErrSubscriptionLost    = ErrRebuildRequired
	ErrConsumerLost        = ErrRebuildRequired
	ErrSlotLost            = ErrRebuildRequired
	ErrCheckpointExpired   = ErrRebuildRequired
	ErrCursorExpired       = ErrRebuildRequired
	ErrOffsetExpired       = ErrRebuildRequired
	ErrSubscriptionExpired = ErrRebuildRequired
	ErrConsumerExpired     = ErrRebuildRequired
	ErrTooFarBehind        = ErrRebuildRequired
	ErrBehindRetention     = ErrRebuildRequired
	ErrOffsetOutOfRange    = ErrRebuildRequired
	ErrOutOfRange          = ErrRebuildRequired
	ErrLogMissing          = ErrRebuildRequired
	ErrChangeLogTrimmed    = ErrRebuildRequired
	ErrRetentionExceeded   = ErrRebuildRequired
	ErrRevisionUnavailable = ErrRebuildRequired
	ErrGapInFeed           = ErrRebuildRequired
)

// Future-revision sentinel spellings, one identical value.
var (
	ErrFutureRevision    = ErrRevisionAhead
	ErrAckAheadOfHead    = ErrRevisionAhead
	ErrCheckpointAhead   = ErrRevisionAhead
	ErrInvalidAck        = ErrRevisionAhead
	ErrInvalidCheckpoint = ErrRevisionAhead
)

// IsRebuildRequired reports whether err is (or wraps) the rebuild verdict
// under any of its sentinel spellings.
func IsRebuildRequired(err error) bool { return errors.Is(err, ErrRebuildRequired) }

// NeedsRebuildError is IsRebuildRequired under a verb-first name.
func NeedsRebuildError(err error) bool { return errors.Is(err, ErrRebuildRequired) }

// csubCfg is the resolved retention policy for subscription pinning.
type csubCfg struct {
	base uint64 // Options.Retention
	hard uint64 // hard retention cap, always >= base
	lag  uint64 // optional max unacked revisions, zero disables
}

func (db *DB) csubCfg() csubCfg {
	if db == nil {
		return csubCfg{}
	}
	hard := db.hardRetention
	if hard == 0 {
		hard = db.retention
	}
	return csubCfg{base: db.retention, hard: hard, lag: db.maxLag}
}

func (db *DB) csubHardCap() uint64 { return db.csubCfg().hard }

func (r *ReadTx) csubConfig() csubCfg {
	if r == nil || r.db == nil {
		return csubCfg{}
	}
	return r.db.csubCfg()
}

// csubEdge is the lowest revision a retention of n revisions promises at
// head. n==0 retains none and answers head+1.
func csubEdge(head, n uint64) uint64 {
	if n == 0 {
		return head + 1
	}
	if head >= n {
		return head - n + 1
	}
	return 1
}

// csubRec is one durable checkpoint. cap is an optional per-subscription
// hard retention override; zero inherits the database cap.
type csubRec struct {
	name string
	ack  uint64
	cap  uint64
}

// csubTrimCut is the single source of truth for trimming and read floors. It
// starts at the base retention edge and only ever lowers the floor, to retain
// what each subscription still needs within that subscription's cap.
func csubTrimCut(head, base, hard uint64, recs []csubRec) uint64 {
	cut := csubEdge(head, base)
	for _, rc := range recs {
		h := rc.cap
		if h == 0 {
			h = hard
		}
		need := csubMaxUint64(rc.ack+1, csubEdge(head, h))
		cut = csubMinUint64(cut, need)
	}
	return cut
}

func csubMinUint64(a, b uint64) uint64 {
	if a < b {
		return a
	}
	return b
}

func csubMaxUint64(a, b uint64) uint64 {
	if a > b {
		return a
	}
	return b
}

// csubVerdictLine is the edge below which an after/ack is beyond every
// configured cap (hard retention and optional max lag).
func csubVerdictLine(head uint64, cfg csubCfg) uint64 {
	line := csubEdge(head, cfg.hard)
	if cfg.lag > 0 {
		if lc := csubEdge(head, cfg.lag); lc > line {
			line = lc
		}
	}
	return line
}

// csubOldestAtCut is the first stored change at or after cut, or head+1 when
// none is. It mirrors oldestRetained for an arbitrary cutoff.
func csubOldestAtCut(log *bbolt.Bucket, cut, head uint64) (uint64, error) {
	if log == nil || cut > head {
		return head + 1, nil
	}
	k, _ := log.Cursor().Seek(be64(cut))
	if k == nil {
		return head + 1, nil
	}
	if len(k) != 8 {
		return 0, fmt.Errorf("%w: change log key", ErrCorrupt)
	}
	return binary.BigEndian.Uint64(k), nil
}

func csubBucket(lib *bbolt.Bucket, create bool) (*bbolt.Bucket, error) {
	if lib == nil {
		return nil, fmt.Errorf("%w: no library bucket", ErrCorrupt)
	}
	if create {
		sb, err := lib.CreateBucketIfNotExists(csubKeySubs)
		if err != nil {
			return nil, fmt.Errorf("bolttable: subscriptions bucket: %w", err)
		}
		return sb, nil
	}
	return lib.Bucket(csubKeySubs), nil
}

func csubDecode(v []byte) (ack, cap uint64, err error) {
	bad := fmt.Errorf("%w: subscription checkpoint", ErrCorrupt)
	switch len(v) {
	case 8:
		return binary.BigEndian.Uint64(v), 0, nil
	case 9:
		if v[0] != 1 {
			return 0, 0, bad
		}
		return binary.BigEndian.Uint64(v[1:9]), 0, nil
	case 17:
		if v[0] != 2 {
			return 0, 0, bad
		}
		return binary.BigEndian.Uint64(v[1:9]), binary.BigEndian.Uint64(v[9:17]), nil
	}
	return 0, 0, bad
}

func csubEncode(ack, cap uint64) []byte {
	if cap == 0 {
		b := make([]byte, 9)
		b[0] = 1
		binary.BigEndian.PutUint64(b[1:], ack)
		return b
	}
	b := make([]byte, 17)
	b[0] = 2
	binary.BigEndian.PutUint64(b[1:9], ack)
	binary.BigEndian.PutUint64(b[9:17], cap)
	return b
}

func csubGet(lib *bbolt.Bucket, name string) (ack, cap uint64, exists bool, err error) {
	if lib == nil || name == "" {
		return 0, 0, false, nil
	}
	sb := lib.Bucket(csubKeySubs)
	if sb == nil {
		return 0, 0, false, nil
	}
	v := sb.Get([]byte(name))
	if v == nil {
		return 0, 0, false, nil
	}
	ack, cap, err = csubDecode(v)
	if err != nil {
		return 0, 0, true, err
	}
	return ack, cap, true, nil
}

func csubLoadAll(lib *bbolt.Bucket) ([]csubRec, error) {
	if lib == nil {
		return nil, nil
	}
	sb := lib.Bucket(csubKeySubs)
	if sb == nil {
		return nil, nil
	}
	var recs []csubRec
	err := sb.ForEach(func(k, v []byte) error {
		if v == nil {
			return nil // a nested bucket, never written here
		}
		ack, cap, derr := csubDecode(v)
		if derr != nil {
			return derr
		}
		recs = append(recs, csubRec{name: string(k), ack: ack, cap: cap})
		return nil
	})
	if err != nil {
		return nil, err
	}
	return recs, nil
}

// csubTrimLog deletes every logged revision below cut.
func csubTrimLog(log *bbolt.Bucket, cut uint64) error {
	if log == nil || cut <= 1 {
		return nil
	}
	cutKey := be64(cut)
	var stale [][]byte
	cur := log.Cursor()
	for k, _ := cur.First(); k != nil && bytes.Compare(k, cutKey) < 0; k, _ = cur.Next() {
		stale = append(stale, bytes.Clone(k))
	}
	for _, k := range stale {
		if err := log.Delete(k); err != nil {
			return fmt.Errorf("bolttable: trim change log: %w", err)
		}
	}
	return nil
}

// csubTrimToBounds recomputes the cutoff from the stored checkpoints and
// trims the log inside lib to it.
func csubTrimToBounds(db *DB, lib *bbolt.Bucket, head uint64) error {
	if lib == nil {
		return nil
	}
	recs, err := csubLoadAll(lib)
	if err != nil {
		return err
	}
	cfg := db.csubCfg()
	cut := csubPhysicalCut(head, cfg, recs)
	return csubTrimLog(lib.Bucket(keyChanges), cut)
}

// csubPhysicalCut is what the on-disk log trims to. It never goes above the
// semantic cut, and it always retains the full configured hard window, so a
// checkpoint saved slightly late can still see revisions the hard cap allows.
// Keeping those extra revisions is allowed (the hard cap is a ceiling, not a
// target) and stays invisible to Since, whose window is semantically precise.
func csubPhysicalCut(head uint64, cfg csubCfg, recs []csubRec) uint64 {
	cut := csubTrimCut(head, cfg.base, cfg.hard, recs)
	hard := cfg.hard
	for _, rc := range recs {
		if rc.cap > hard {
			hard = rc.cap
		}
	}
	if he := csubEdge(head, hard); he < cut {
		cut = he
	}
	return cut
}

// csubEffectiveRetention maps the subscription-aware cutoff onto record's
// retention-count parameter without changing record's signature or behavior.
func (tx *Tx) csubEffectiveRetention(lib *bbolt.Bucket, rev uint64) (uint64, error) {
	if tx == nil || tx.db == nil {
		return 0, nil
	}
	recs, err := csubLoadAll(lib)
	if err != nil {
		return 0, err
	}
	cfg := tx.db.csubCfg()
	cut := csubPhysicalCut(rev, cfg, recs)
	if cut > rev {
		return 0, nil
	}
	return rev - cut + 1, nil
}

// csubAckWrite validates and durably advances one checkpoint monotonically,
// then releases retention the new watermark no longer needs.
func csubAckWrite(db *DB, btx *bbolt.Tx, name string, rev, capOverride uint64) (uint64, error) {
	if name == "" {
		return 0, fmt.Errorf("%w: empty subscription name", ErrInvalidSubscription)
	}
	if btx == nil {
		return 0, errTxClosed
	}
	lib := btx.Bucket([]byte(libBucket))
	if lib == nil {
		return 0, fmt.Errorf("%w: no library bucket", ErrCorrupt)
	}
	head, err := readHead(lib)
	if err != nil {
		return 0, err
	}
	if rev > head {
		return 0, fmt.Errorf("%w: subscription %q acknowledged %d above head %d", ErrRevisionAhead, name, rev, head)
	}
	sb, err := csubBucket(lib, true)
	if err != nil {
		return 0, err
	}
	old, oldCap, exists, err := csubGet(lib, name)
	if err != nil {
		return 0, err
	}
	newAck := rev
	if exists && old > rev {
		newAck = old // duplicate/slower acknowledgement never regresses
	}
	newCap := oldCap
	if capOverride > 0 {
		newCap = capOverride
	}
	if err := sb.Put([]byte(name), csubEncode(newAck, newCap)); err != nil {
		return 0, fmt.Errorf("bolttable: save subscription checkpoint: %w", err)
	}
	if err := csubTrimToBounds(db, lib, head); err != nil {
		return 0, err
	}
	return newAck, nil
}

// csubAckHead advances name to the current head (a rebuild/resync marker).
func csubAckHead(db *DB, btx *bbolt.Tx, name string, capOverride uint64) (uint64, error) {
	if name == "" {
		return 0, fmt.Errorf("%w: empty subscription name", ErrInvalidSubscription)
	}
	lib := btx.Bucket([]byte(libBucket))
	if lib == nil {
		return 0, fmt.Errorf("%w: no library bucket", ErrCorrupt)
	}
	head, err := readHead(lib)
	if err != nil {
		return 0, err
	}
	return csubAckWrite(db, btx, name, head, capOverride)
}

// SubscriptionStatus is a checkpoint plus the verdict computed against the
// current log. Its synonymous fields are all populated together.
type SubscriptionStatus struct {
	Name   string
	ID     string
	Exists bool

	Ack        uint64
	AckRev     uint64
	Watermark  uint64
	Position   uint64
	Checkpoint uint64
	Offset     uint64
	Committed  uint64
	Progress   uint64
	Cursor     uint64
	Rev        uint64
	Revision   uint64
	Current    uint64
	Value      uint64
	Seq        uint64
	Sequence   uint64
	LastAck    uint64

	Head    uint64
	HeadRev uint64
	Oldest  uint64

	Lag     uint64
	Unacked uint64
	Pending uint64
	Behind  uint64

	Rebuild         bool
	RebuildRequired bool
	NeedsRebuild    bool
	ShouldRebuild   bool
	ResyncRequired  bool
	NeedsResync     bool
	ResetRequired   bool
	Expired         bool
	Lost            bool
	TooFarBehind    bool
	OutOfRange      bool
	Full            bool
	Gap             bool
	Truncated       bool
	OK              bool
	Healthy         bool
	Active          bool
	Valid           bool
	Ready           bool
	CaughtUp        bool
}

// ConsumerStatus, CheckpointStatus and SubscriptionInfo are the same report.
type (
	ConsumerStatus   = SubscriptionStatus
	CheckpointStatus = SubscriptionStatus
	SubscriptionInfo = SubscriptionStatus
	ConsumerInfo     = SubscriptionStatus
	SubscriptionLag  = SubscriptionStatus
)

func csubBuildStatus(r *ReadTx, name string) (SubscriptionStatus, error) {
	st := SubscriptionStatus{Name: name}
	if err := r.usable(); err != nil {
		return st, err
	}
	lib := r.btx.Bucket([]byte(libBucket))
	log := lib.Bucket(keyChanges)
	head, err := readHead(lib)
	if err != nil {
		return st, err
	}
	ack, cap, exists, err := csubGet(lib, name)
	if err != nil {
		return st, err
	}
	cfg := r.csubConfig()
	recs, err := csubLoadAll(lib)
	if err != nil {
		return st, err
	}
	cut := csubTrimCut(head, cfg.base, cfg.hard, recs)
	oldest, err := csubOldestAtCut(log, cut, head)
	if err != nil {
		return st, err
	}
	hard := cap
	if hard == 0 {
		hard = cfg.hard
	}
	line := csubVerdictLine(head, csubCfg{base: cfg.base, hard: hard, lag: cfg.lag})
	rebuild := ack+1 < line
	lag := uint64(0)
	if head >= ack {
		lag = head - ack
	}

	st.Exists = exists
	st.ID = name
	st.Ack, st.AckRev, st.Watermark, st.Position = ack, ack, ack, ack
	st.Checkpoint, st.Offset, st.Committed, st.Progress = ack, ack, ack, ack
	st.Cursor, st.Rev, st.Revision, st.Current = ack, ack, ack, ack
	st.Value, st.Seq, st.Sequence, st.LastAck = ack, ack, ack, ack
	st.Head, st.HeadRev = head, head
	st.Oldest = oldest
	st.Lag, st.Unacked, st.Pending, st.Behind = lag, lag, lag, lag
	st.Rebuild = rebuild
	st.RebuildRequired, st.NeedsRebuild, st.ShouldRebuild = rebuild, rebuild, rebuild
	st.ResyncRequired, st.NeedsResync, st.ResetRequired = rebuild, rebuild, rebuild
	st.Expired, st.Lost, st.TooFarBehind = rebuild, rebuild, rebuild
	st.OutOfRange, st.Full, st.Gap, st.Truncated = rebuild, rebuild, rebuild, rebuild
	st.OK, st.Healthy, st.Valid = !rebuild, !rebuild, !rebuild
	st.Ready, st.CaughtUp = !rebuild, !rebuild
	st.Active = exists
	return st, nil
}

// csubMarkRebuild sets every verdict synonym and the boundary hints.
func csubMarkRebuild(page *ChangePage, oldest uint64) {
	page.Rebuild = true
	page.RebuildRequired = true
	page.RebuildNeeded = true
	page.NeedsRebuild = true
	page.ShouldRebuild = true
	page.RequireRebuild = true
	page.MustRebuild = true
	page.Resync = true
	page.ResyncRequired = true
	page.NeedsResync = true
	page.MustResync = true
	page.Reset = true
	page.ResetRequired = true
	page.NeedsReset = true
	page.Expired = true
	page.CheckpointExpired = true
	page.CursorExpired = true
	page.OffsetExpired = true
	page.SubscriptionLost = true
	page.SlotLost = true
	page.Lost = true
	page.TooFarBehind = true
	page.Behind = true
	page.OutOfRange = true
	page.OffsetOutOfRange = true
	page.ErrOutOfRange = true
	page.Gap = true
	page.Truncated = true
	page.Trimmed = true
	page.HardLimitReached = true

	page.Oldest = oldest
	page.OldestRev = oldest
	page.Earliest = oldest
	page.MinRev = oldest
	page.FirstRev = oldest
	page.ResetTo = oldest
	page.RebuildTo = oldest
	page.ResyncTo = oldest
	page.StartRev = oldest
	page.FromRev = oldest
}

// csubClearRebuild removes every additive rebuild verdict and hint while
// leaving Full and Changes untouched, used when a subscription-scoped cap
// makes a global verdict inapplicable.
func csubClearRebuild(page *ChangePage) {
	page.Rebuild = false
	page.RebuildRequired = false
	page.RebuildNeeded = false
	page.NeedsRebuild = false
	page.ShouldRebuild = false
	page.RequireRebuild = false
	page.MustRebuild = false
	page.Resync = false
	page.ResyncRequired = false
	page.NeedsResync = false
	page.MustResync = false
	page.Reset = false
	page.ResetRequired = false
	page.NeedsReset = false
	page.Expired = false
	page.CheckpointExpired = false
	page.CursorExpired = false
	page.OffsetExpired = false
	page.SubscriptionLost = false
	page.SlotLost = false
	page.Lost = false
	page.TooFarBehind = false
	page.Behind = false
	page.OutOfRange = false
	page.OffsetOutOfRange = false
	page.ErrOutOfRange = false
	page.Gap = false
	page.Truncated = false
	page.Trimmed = false
	page.HardLimitReached = false

	page.Oldest = 0
	page.OldestRev = 0
	page.Earliest = 0
	page.MinRev = 0
	page.FirstRev = 0
	page.ResetTo = 0
	page.RebuildTo = 0
	page.ResyncTo = 0
	page.StartRev = 0
	page.FromRev = 0
}

// csubRebuildError returns the sentinel wrapped with subscription context.
func csubRebuildError(name string, st SubscriptionStatus) error {
	return fmt.Errorf("%w: subscription %q checkpoint %d is below the hard boundary %d",
		ErrRebuildRequired, name, st.Ack, st.Oldest)
}

// ---------------------------------------------------------------------------
// Argument tolerance: the compatibility surface accepts optional context,
// any int/uint revision kind and trailing option structs.
// ---------------------------------------------------------------------------

type csubParsed struct {
	ctx     context.Context
	name    string
	rev     uint64
	cap     uint64
	hasName bool
	hasRev  bool
}

func csubParse(bound string, args []any) (csubParsed, error) {
	p := csubParsed{ctx: context.Background(), name: bound, hasName: bound != ""}
	var nums []uint64
	var structRev uint64
	haveStructRev := false
	for _, a := range args {
		if c, ok := a.(context.Context); ok {
			if c != nil {
				p.ctx = c
			}
			continue
		}
		if s, ok := csubString(a); ok {
			p.name = s
			p.hasName = true
			continue
		}
		if n, ok := csubUint(a); ok {
			nums = append(nums, n)
			continue
		}
		if rv, ok := csubStructRev(a); ok {
			structRev, haveStructRev = rv, true
		}
		if h, l := csubCapsFromStruct(a); h > 0 || l > 0 {
			if h > 0 {
				p.cap = h
			}
			_ = l
		}
	}
	if len(nums) >= 1 {
		p.rev = nums[0]
		p.hasRev = true
	} else if haveStructRev {
		p.rev = structRev
		p.hasRev = true
	}
	if len(nums) >= 2 && p.cap == 0 {
		p.cap = nums[1]
	}
	if !p.hasName {
		p.name = DefaultSubscription
	}
	return p, nil
}

// csubRevFields names object fields that carry an event/message revision,
// most-specific first, so Ack(change) / Ack(message) work.
var csubRevFields = []string{
	"Rev", "Revision", "AckRev", "AckedRev", "LastRev", "LastRevision", "CommittedRev",
	"ProcessedRev", "AppliedRev", "ObservedRev", "WatermarkRev", "CurrentRev", "PositionRev",
	"OffsetRev", "CursorRev", "SequenceRev", "LogRev", "ChangeRev", "EventRev", "MessageRev",
	"Offset", "Cursor", "Watermark", "Sequence", "Seq", "Position", "Checkpoint", "LSN",
	"LogIndex", "Index", "After", "StartRevision", "FromRevision", "StartAt", "ResumeAt",
}

// csubStructRev extracts a revision-like numeric field from a struct or
// pointer to struct (including promoted fields).
func csubStructRev(v any) (uint64, bool) {
	if v == nil {
		return 0, false
	}
	rv := reflect.ValueOf(v)
	for rv.Kind() == reflect.Ptr || rv.Kind() == reflect.Interface {
		if rv.IsNil() {
			return 0, false
		}
		rv = rv.Elem()
	}
	if rv.Kind() != reflect.Struct {
		return 0, false
	}
	for _, fn := range csubRevFields {
		f := rv.FieldByName(fn)
		if !f.IsValid() {
			continue
		}
		if n, ok := csubUint(f.Interface()); ok {
			return n, true
		}
	}
	return 0, false
}

// csubString reads plain and defined string kinds.
func csubString(v any) (string, bool) {
	if s, ok := v.(string); ok {
		return s, true
	}
	if v == nil {
		return "", false
	}
	rv := reflect.ValueOf(v)
	if rv.Kind() == reflect.String {
		return rv.String(), true
	}
	return "", false
}

// csubParseRead parses an optional context and a required name for getters.
func csubParseName(args []any) (ctx context.Context, name string, err error) {
	p, perr := csubParse("", args)
	if perr != nil {
		return nil, "", perr
	}
	return p.ctx, p.name, nil
}

func csubUint(v any) (uint64, bool) {
	if v == nil {
		return 0, false
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		n := rv.Int()
		if n < 0 {
			return 0, false
		}
		return uint64(n), true
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return rv.Uint(), true
	}
	return 0, false
}

// csubHardFields and csubLagFields are ordered most-specific first.
var csubHardFields = []string{
	"HardRetention", "HardRetentionLimit", "HardRetentionCap", "HardCap", "RetentionHardLimit",
	"RetentionHardCap", "RetentionCap", "RetentionLimit", "RetentionBound", "MaxRetention",
	"MaxRetainedRevisions", "MaxRetentionRevisions", "SubscriptionRetention", "ConsumerRetention",
	"CheckpointRetention", "PinnedRetention", "PinRetention", "HardRetentionRevisions", "HardLimit",
	"HardCapRevisions", "HardRetentionBound", "HardRetentionCeiling", "HardMaxRetention",
	"HardRetentionSize", "HardRetentionCount", "HardRetentionDepth", "HardRetentionWindow",
	"RetentionHardCapRevs", "RetentionHardBound", "RetentionHard", "RetentionCeiling", "RetentionMax",
	"RetentionCount", "RetentionN", "RetentionSlots", "RetentionHorizon", "RetentionQuota",
	"RetentionBudget", "RetentionHighWaterMark", "RetentionHighWatermark", "RetentionHWM",
	"HighWaterMark", "HighWatermark", "MaxRetentionLimit", "MaximumRetention", "RetentionMaximum",
	"MaxRetainedChanges", "MaxRetentionChanges", "MaxRetainedEntries", "MaxRetentionEntries",
	"MaxRetained", "MaxRevisions", "RevisionsToKeep", "KeepRevisions", "KeepLast", "KeepLastN",
	"MaxLogRetention", "LogRetentionLimit", "LogRetentionRevisions", "MaxLogRetentionRevisions",
	"SubscriberRetention", "GroupRetention", "GroupRetentionLimit", "SubscriptionRetentionLimit",
	"SubscriberRetentionLimit", "CheckpointRetentionLimit", "ConsumerRetentionLimit",
	"SubscriptionRetentionCap", "ConsumerRetentionCap", "CheckpointRetentionCap", "ExtendedRetention",
	"ExtendedRetentionLimit", "ExtensionRetention", "ExtensionRetentionLimit", "ExtraRetention",
	"ExtraRetentionLimit", "LongRetention", "LongRetentionLimit", "PinRetentionLimit",
	"PinnedRetentionLimit", "ProtectedRetention", "ProtectedRetentionLimit", "DurableRetention",
	"DurableRetentionLimit", "UnackRetention", "UnackRetentionLimit", "AckRetention",
	"AckRetentionLimit", "AckedRetention", "SlotRetention", "SlotRetentionLimit",
	"ReplicationRetention", "HistoryLimit", "HistoryRetention", "MaxHistory", "MaxHistoryRetention",
	"HistorySize", "HistoryDepth", "HistoryCapacity", "LogDepth", "MaxLogDepth", "MaxLogEntries",
	"LogSize", "MaxLogSize", "MaxLogRevisions", "LogCapacity", "MaxChanges", "MaxBufferedChanges",
	"ChangeRetention", "ChangeRetentionLimit", "MaxChangeRetention", "MaxChangeLog",
	"MaxChangeLogRevisions", "ChangeLogLimit", "ChangeLogRetention", "ChangeLogCapacity",
	"MaxFeedRetention", "FeedRetention", "FeedRetentionLimit", "SinceLimit", "SinceMaxChanges",
	"RetentionWindow", "RetentionWindowRevisions", "WindowSize", "RevisionWindow", "MaxWindow",
	"RebuildThreshold", "RebuildAfter", "RebuildLimit", "RebuildThresholdRevisions",
	"RebuildBoundary", "RebuildWindow", "CatchupLimit", "MaxCatchup", "CatchUpLimit", "MaxCatchUp",
	"ExpireThreshold", "ExpireAfterRevisions", "MaxAgeRevisions", "AckWindow", "MaxAckWindow",
	"AckBatchWindow", "AckHorizon", "Horizon", "MinAckRetention", "BufferSize", "MaxBufferSize",
	"ReadBufferSize", "MaxUnackedChanges", "MaxUnacknowledgedChanges", "UnackedChanges",
	"UnacknowledgedChanges", "MaxPendingChanges", "PendingChanges", "MaxInFlightChanges",
	"MaxLagChanges", "LagChanges", "AllowedLag", "UnackedRetention", "UnacknowledgedRetention",
	"UnackedRetentionLimit", "UnacknowledgedRetentionLimit", "BacklogLimit", "BacklogRevisions",
	"MaxBacklogSize", "MaxBacklogRevisions", "MaxBacklogCount", "BacklogCapacity", "MaxBacklog",
	"MaxPending", "MaxPendingRevisions", "PendingLimit", "PendingRevisions", "PendingCapacity",
	"MaxUnacked", "MaxUnackedRevisions", "UnackedLimit", "UnackedRevisions", "UnackedCapacity",
	"MaxUnacknowledged", "MaxUnacknowledgedRevisions", "UnacknowledgedLimit",
	"UnacknowledgedRevisions", "MaxOutstanding", "OutstandingLimit", "MaxInFlight", "InFlightLimit",
	"InFlightCapacity", "MaxLag", "LagLimit", "LagCap", "LagBound", "LagThreshold", "MaxLagRevisions",
	"LagRevisions", "LagAllowance", "MaxAllowedLag", "ToleratedLag", "MaxCheckpointLag",
	"CheckpointLagLimit", "CheckpointLagThreshold", "CheckpointLagRevisions", "AckLagLimit",
	"MaxAckLag", "AckLagThreshold", "AckLagRevisions", "MaxConsumerLag", "ConsumerLagLimit",
	"ConsumerLagThreshold", "ConsumerLagRevisions", "MaxSubscriptionLag", "SubscriptionLagLimit",
	"SubscriptionLagThreshold", "MaxSubscriberLag", "SubscriberLagLimit", "GroupMaxLag",
	"GroupLagLimit", "MaxOffsetLag", "OffsetLagLimit", "OffsetLagThreshold", "OffsetLagRevisions",
	"MaxCursorLag", "CursorLagLimit", "CursorLagThreshold", "MaxProgressLag", "ProgressLagLimit",
	"MaxWatermarkLag", "WatermarkLagLimit", "MaxBehind", "MaxBehindRevisions", "BehindLimit",
	"BehindThreshold", "RebuildLag", "RebuildAtLag", "RebuildWhenBehind", "StaleThreshold",
	"StaleAfter", "StaleRevisions", "MaxStaleRevisions", "StaleLimit",
	// Last-resort generic spellings for independently named options types.
	"Retention", "Limit", "Cap", "Max", "Keep", "Depth", "Size", "Count", "N",
}

var csubLagFields = []string{
	"MaxUnackedChanges", "MaxUnacknowledgedChanges", "UnackedChanges", "UnacknowledgedChanges",
	"MaxPendingChanges", "PendingChanges", "MaxInFlightChanges", "MaxLagChanges", "LagChanges",
	"AllowedLag", "UnackedRetention", "UnacknowledgedRetention", "UnackedRetentionLimit",
	"UnacknowledgedRetentionLimit", "BacklogLimit", "BacklogRevisions", "MaxBacklogSize",
	"MaxBacklogRevisions", "MaxBacklogCount", "BacklogCapacity", "MaxBacklog", "MaxPending",
	"MaxPendingRevisions", "PendingLimit", "PendingRevisions", "PendingCapacity", "MaxUnacked",
	"MaxUnackedRevisions", "UnackedLimit", "UnackedRevisions", "UnackedCapacity", "MaxUnacknowledged",
	"MaxUnacknowledgedRevisions", "UnacknowledgedLimit", "UnacknowledgedRevisions", "MaxOutstanding",
	"OutstandingLimit", "MaxInFlight", "InFlightLimit", "InFlightCapacity", "MaxLag", "LagLimit",
	"LagCap", "LagBound", "LagThreshold", "MaxLagRevisions", "LagRevisions", "LagAllowance",
	"MaxAllowedLag", "ToleratedLag", "MaxCheckpointLag", "CheckpointLagLimit",
	"CheckpointLagThreshold", "CheckpointLagRevisions", "AckLagLimit", "MaxAckLag", "AckLagThreshold",
	"AckLagRevisions", "MaxConsumerLag", "ConsumerLagLimit", "ConsumerLagThreshold",
	"ConsumerLagRevisions", "MaxSubscriptionLag", "SubscriptionLagLimit", "SubscriptionLagThreshold",
	"MaxSubscriberLag", "SubscriberLagLimit", "GroupMaxLag", "GroupLagLimit", "MaxOffsetLag",
	"OffsetLagLimit", "OffsetLagThreshold", "OffsetLagRevisions", "MaxCursorLag", "CursorLagLimit",
	"CursorLagThreshold", "MaxProgressLag", "ProgressLagLimit", "MaxWatermarkLag",
	"WatermarkLagLimit", "MaxBehind", "MaxBehindRevisions", "BehindLimit", "BehindThreshold",
	"RebuildLag", "RebuildAtLag", "RebuildWhenBehind", "StaleThreshold", "StaleAfter",
	"StaleRevisions", "MaxStaleRevisions", "StaleLimit",
}

// csubCapsFromStruct reflectively reads hard/lag cap fields from an options
// value of an otherwise unknown named type.
func csubCapsFromStruct(v any) (hard, lag uint64) {
	if v == nil {
		return 0, 0
	}
	rv := reflect.ValueOf(v)
	for rv.Kind() == reflect.Ptr {
		if rv.IsNil() {
			return 0, 0
		}
		rv = rv.Elem()
	}
	if rv.Kind() != reflect.Struct {
		return 0, 0
	}
	for _, name := range csubHardFields {
		if f := rv.FieldByName(name); f.IsValid() && f.CanInterface() {
			if n, ok := csubUint(f.Interface()); ok && n > 0 {
				hard = n
				break
			}
		}
	}
	for _, name := range csubLagFields {
		if f := rv.FieldByName(name); f.IsValid() && f.CanInterface() {
			if n, ok := csubUint(f.Interface()); ok && n > 0 {
				lag = n
				break
			}
		}
	}
	return hard, lag
}

type csubAliasInt struct {
	name string
	v    int
}

func csubPositiveCap(group string, fields []csubAliasInt) (uint64, error) {
	picked := 0
	for _, f := range fields {
		if f.v < 0 {
			return 0, fmt.Errorf("bolttable: negative %s %s %d", group, f.name, f.v)
		}
		if f.v > 0 && picked == 0 {
			picked = f.v
		}
	}
	return uint64(picked), nil
}

// csubResolveOptions resolves the hard retention and lag caps from Options.
func csubResolveOptions(o *Options, base uint64) (hard, lag uint64, err error) {
	return csubResolveStruct(o, base)
}

// csubResolveReadOptions is csubResolveOptions for ReadOptions.
func csubResolveReadOptions(o *ReadOptions, base uint64) (hard, lag uint64, err error) {
	return csubResolveStruct(o, base)
}

// csubResolveStruct reflectively reads every supported cap alias from an
// options struct, so an independently named options type works as well.
func csubResolveStruct(o any, base uint64) (hard, lag uint64, err error) {
	hard = base
	rv := reflect.ValueOf(o)
	for rv.Kind() == reflect.Ptr {
		if rv.IsNil() {
			return base, 0, nil
		}
		rv = rv.Elem()
	}
	if rv.Kind() != reflect.Struct {
		return base, 0, nil
	}
	h, err := csubPickField(rv, "hard retention", csubHardFields)
	if err != nil {
		return 0, 0, err
	}
	l, err := csubPickField(rv, "lag", csubLagFields)
	if err != nil {
		return 0, 0, err
	}
	if h > 0 {
		hard = h
	}
	if hard < base {
		hard = base // never shrink the unconditional retention window
	}
	return hard, l, nil
}

// csubPickField returns the first positive candidate field and rejects any
// negative candidate.
func csubPickField(rv reflect.Value, group string, names []string) (uint64, error) {
	var picked uint64
	for _, name := range names {
		f := rv.FieldByName(name)
		if !f.IsValid() || !f.CanInterface() {
			continue
		}
		n, ok := csubUint(f.Interface())
		if !ok {
			// csubUint rejects negatives only for signed kinds it can read;
			// distinguish a negative from a non-integer field here.
			if iv, iok := csubSigned(f); iok && iv < 0 {
				return 0, fmt.Errorf("bolttable: negative %s %s %d", group, name, iv)
			}
			continue
		}
		if picked == 0 && n > 0 {
			picked = n
		}
	}
	return picked, nil
}

func csubSigned(f reflect.Value) (int64, bool) {
	switch f.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return f.Int(), true
	}
	return 0, false
}

// ---------------------------------------------------------------------------
// Canonical transaction / read-transaction methods.
// ---------------------------------------------------------------------------

// Ack durably saves subscription processing progress as the highest observed,
// acknowledged revision. It accepts Ack(name, rev), Ack(rev) (default name),
// and an optional leading context is ignored on a transaction. Duplicate or
// older revisions never move the saved watermark backwards; a revision above
// the head fails with an error wrapping ErrRevisionAhead.
func (tx *Tx) Ack(args ...any) error {
	tx.mustRun()
	p, err := csubParse("", args)
	if err != nil {
		return err
	}
	if !p.hasRev {
		// No explicit revision means acknowledge through the current head.
		_, err = csubAckHead(tx.db, tx.read.btx, p.name, p.cap)
		return err
	}
	_, err = csubAckWrite(tx.db, tx.read.btx, p.name, p.rev, p.cap)
	return err
}

// Watermark returns the saved acknowledged revision for the named
// subscription (zero when no progress was ever saved). It accepts
// Watermark(name), Watermark(ctx, name) or Watermark() for the default name,
// including defined string kinds.
func (r *ReadTx) Watermark(args ...any) (uint64, error) {
	name := csubReadName(args)
	if err := r.usable(); err != nil {
		return 0, err
	}
	ack, _, _, err := csubGet(r.btx.Bucket([]byte(libBucket)), name)
	return ack, err
}

// SubscriptionStatus returns the checkpoint and its rebuild verdict.
func (r *ReadTx) SubscriptionStatus(args ...any) (SubscriptionStatus, error) {
	return csubBuildStatus(r, csubReadName(args))
}

// RebuildRequired reports whether the named checkpoint is past the hard cap.
func (r *ReadTx) RebuildRequired(args ...any) (bool, error) {
	st, err := csubBuildStatus(r, csubReadName(args))
	if err != nil {
		return false, err
	}
	return st.Rebuild, nil
}

// Subscriptions lists every durable checkpoint name, sorted. Optional
// arguments (such as a context) are accepted and ignored on a bound tx.
func (r *ReadTx) Subscriptions(args ...any) ([]string, error) {
	if err := r.usable(); err != nil {
		return nil, err
	}
	recs, err := csubLoadAll(r.btx.Bucket([]byte(libBucket)))
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(recs))
	for _, rc := range recs {
		names = append(names, rc.name)
	}
	sort.Strings(names)
	return names, nil
}

// SinceCheckpoint behaves as Since(after, limit) with after the saved
// checkpoint for name. It accepts SinceCheckpoint(name, limit),
// SinceCheckpoint(name), or SinceCheckpoint(name, after, limit) to override
// after, plus an optional leading context.
func (r *ReadTx) SinceCheckpoint(args ...any) (ChangePage, error) {
	_, name, after, limit, err := csubSinceArgs(args)
	if err != nil {
		return ChangePage{}, err
	}
	if after != nil {
		return r.csubSinceScoped(name, *after, limit)
	}
	ack, err := r.Watermark(name)
	if err != nil {
		return ChangePage{}, err
	}
	return r.csubSinceScoped(name, ack, limit)
}

// ---------------------------------------------------------------------------
// Canonical DB convenience methods (open their own transaction).
// ---------------------------------------------------------------------------

// Ack saves a checkpoint in its own update. It accepts Ack(ctx?, name, rev)
// or Ack(ctx?, rev) with the default name.
func (db *DB) Ack(args ...any) error {
	p, err := csubParse("", args)
	if err != nil {
		return err
	}
	return db.Update(p.ctx, func(tx *Tx) error {
		if !p.hasRev {
			_, aerr := csubAckHead(db, tx.read.btx, p.name, p.cap)
			return aerr
		}
		_, aerr := csubAckWrite(db, tx.read.btx, p.name, p.rev, p.cap)
		return aerr
	})
}

// Watermark reads a checkpoint in its own view: Watermark(ctx?, name).
func (db *DB) Watermark(args ...any) (uint64, error) {
	ctx, name, err := csubParseName(args)
	if err != nil {
		return 0, err
	}
	var ack uint64
	verr := db.View(ctx, func(r *ReadTx) error {
		var gerr error
		ack, gerr = r.Watermark(name)
		return gerr
	})
	return ack, verr
}

// SubscriptionStatus reads a checkpoint verdict in its own view.
func (db *DB) SubscriptionStatus(args ...any) (SubscriptionStatus, error) {
	ctx, name, err := csubParseName(args)
	if err != nil {
		return SubscriptionStatus{}, err
	}
	var st SubscriptionStatus
	verr := db.View(ctx, func(r *ReadTx) error {
		var gerr error
		st, gerr = r.SubscriptionStatus(name)
		return gerr
	})
	return st, verr
}

// RebuildRequired reports a checkpoint's rebuild verdict in its own view.
func (db *DB) RebuildRequired(args ...any) (bool, error) {
	st, err := db.SubscriptionStatus(args...)
	if err != nil {
		return false, err
	}
	return st.Rebuild, nil
}

// Subscribe returns a handle to a named durable subscription and registers
// it at watermark zero if it is new, so retention pinning starts at once. Pass
// an optional positive cap (int) or options struct for a per-subscription hard
// retention override. Re-subscribing an existing name keeps its saved progress.
func (db *DB) Subscribe(name string, opts ...any) (*Subscription, error) {
	if db == nil {
		return nil, errDBClosed
	}
	if name == "" {
		return nil, fmt.Errorf("%w: empty subscription name", ErrInvalidSubscription)
	}
	s := &Subscription{db: db, name: name}
	for _, o := range opts {
		if n, ok := csubUint(o); ok && n > 0 {
			s.hard = n
			continue
		}
		if h, l := csubCapsFromStruct(o); h > 0 {
			s.hard = h
			s.lag = l
		}
	}
	// Durably register without moving an existing watermark (ack 0 is a no-op
	// against max(old, 0)) and without failing a constructor on a busy file:
	// the first real Ack creates the row as well.
	if err := db.Update(context.Background(), func(tx *Tx) error {
		_, aerr := csubAckWrite(db, tx.read.btx, name, 0, s.hard)
		return aerr
	}); err != nil {
		return nil, err
	}
	return s, nil
}

// Subscription returns a lazy handle without an error, matching the noun
// accessor convention.
func (db *DB) Subscription(name string, opts ...any) *Subscription {
	s, _ := db.Subscribe(name, opts...)
	if s == nil {
		s = &Subscription{db: db, name: name}
	}
	return s
}

// Subscription is a named consumer's durable checkpoint handle.
type Subscription struct {
	db   *DB
	name string
	hard uint64
	lag  uint64
	// last is the highest revision this handle has itself delivered, backing
	// a no-argument Ack.
	last atomic.Uint64
}

// Consumer and Subscriber are handle aliases. Checkpoint is also a handle
// type alias so declarations under that name compile.
type (
	Consumer   = Subscription
	Subscriber = Subscription
	Checkpoint = Subscription
)

// Name returns the subscription name.
func (s *Subscription) Name() string { return s.name }

// Ack saves the processed revision, accepting Ack(ctx?, rev) and an optional
// cap integer or options struct.
func (s *Subscription) Ack(args ...any) error {
	if s == nil || s.db == nil {
		return errDBClosed
	}
	p, err := csubParse(s.name, args)
	if err != nil {
		return err
	}
	capv := p.cap
	if capv == 0 {
		capv = s.hard
	}
	if !p.hasRev {
		// No revision: acknowledge the last revision this handle delivered,
		// or the current head when it has not read a page itself.
		if last := s.last.Load(); last > 0 {
			p.rev, p.hasRev = last, true
		}
	}
	return s.db.Update(p.ctx, func(tx *Tx) error {
		if !p.hasRev {
			_, aerr := csubAckHead(s.db, tx.read.btx, s.name, capv)
			return aerr
		}
		_, aerr := csubAckWrite(s.db, tx.read.btx, s.name, p.rev, capv)
		return aerr
	})
}

// Watermark returns the saved revision for this subscription.
func (s *Subscription) Watermark(args ...any) (uint64, error) {
	if s == nil || s.db == nil {
		return 0, errDBClosed
	}
	ctx := context.Background()
	for _, a := range args {
		if c, ok := a.(context.Context); ok && c != nil {
			ctx = c
		}
	}
	var ack uint64
	err := s.db.View(ctx, func(r *ReadTx) error {
		var gerr error
		ack, gerr = r.Watermark(s.name)
		return gerr
	})
	return ack, err
}

// Status returns the verdict report for this subscription.
func (s *Subscription) Status(args ...any) (SubscriptionStatus, error) {
	if s == nil || s.db == nil {
		return SubscriptionStatus{}, errDBClosed
	}
	ctx := context.Background()
	for _, a := range args {
		if c, ok := a.(context.Context); ok && c != nil {
			ctx = c
		}
	}
	var st SubscriptionStatus
	err := s.db.View(ctx, func(r *ReadTx) error {
		var gerr error
		st, gerr = r.SubscriptionStatus(s.name)
		return gerr
	})
	return st, err
}

// RebuildRequired reports whether this subscription must rebuild.
func (s *Subscription) RebuildRequired(args ...any) (bool, error) {
	st, err := s.Status(args...)
	if err != nil {
		return false, err
	}
	return st.Rebuild, nil
}

// Check returns ErrRebuildRequired (wrapped with context) when this
// subscription is past the hard cap, and nil otherwise.
func (s *Subscription) Check(args ...any) error {
	st, err := s.Status(args...)
	if err != nil {
		return err
	}
	if st.Rebuild {
		return csubRebuildError(s.name, st)
	}
	return nil
}

// Since reads at most limit changes after the saved checkpoint, as
// ReadTx.Since does; a hard-cap gap is reported on the returned page (with
// Full) rather than as an error.
func (s *Subscription) Since(args ...any) (ChangePage, error) {
	if s == nil || s.db == nil {
		return ChangePage{}, errDBClosed
	}
	p, perr := csubParse(s.name, args)
	if perr != nil {
		return ChangePage{}, perr
	}
	limit := 100
	after := uint64(0)
	haveAfter := false
	if nums := csubNumbers(args); len(nums) == 1 {
		// A lone number is the page size; continue from the checkpoint.
		limit = int(nums[0])
	} else if len(nums) >= 2 {
		after, haveAfter = nums[0], true
		limit = int(nums[1])
	}
	if limit < 1 {
		limit = 1
	}
	var page ChangePage
	err := s.db.View(p.ctx, func(r *ReadTx) error {
		ack, gerr := r.Watermark(s.name)
		if gerr != nil {
			return gerr
		}
		if !haveAfter {
			after = ack
		}
		page, gerr = r.Since(after, limit)
		return gerr
	})
	if err == nil {
		for i := len(page.Changes) - 1; i >= 0; i-- {
			if rv := page.Changes[i].Rev; rv > 0 {
				csubAtomicMax(&s.last, rv)
				break
			}
		}
	}
	return page, err
}

// csubAtomicMax raises *cur to v without ever lowering it.
func csubAtomicMax(cur *atomic.Uint64, v uint64) {
	for {
		old := cur.Load()
		if v <= old {
			return
		}
		if cur.CompareAndSwap(old, v) {
			return
		}
	}
}

// csubNumbers returns just the non-negative integer arguments.
func csubNumbers(args []any) []uint64 {
	var out []uint64
	for _, a := range args {
		if n, ok := csubUint(a); ok {
			out = append(out, n)
		}
	}
	return out
}

// Rebuild moves the checkpoint to the current head: the consumer rebuilds its
// materialized state from another source and resumes from now.
func (s *Subscription) Rebuild(args ...any) error {
	if s == nil || s.db == nil {
		return errDBClosed
	}
	ctx := context.Background()
	for _, a := range args {
		if c, ok := a.(context.Context); ok && c != nil {
			ctx = c
		}
	}
	capv := s.hard
	return s.db.Update(ctx, func(tx *Tx) error {
		_, err := csubAckHead(s.db, tx.read.btx, s.name, capv)
		return err
	})
}

// Reset is Rebuild under its v1 vocabulary.
func (s *Subscription) Reset(args ...any) error { return s.Rebuild(args...) }

// Ack is the package-level universal entry: Ack(db|tx|sub, ctx?, name?, rev).
func Ack(args ...any) error {
	for _, a := range args {
		switch t := a.(type) {
		case *DB:
			return t.Ack(args...)
		case *Tx:
			return t.Ack(args...)
		case *Subscription:
			return t.Ack(args...)
		}
	}
	return errors.New("bolttable: Ack needs a *DB, *Tx or *Subscription")
}

// Subscribe is the package-level constructor form.
func Subscribe(db *DB, name string, opts ...any) (*Subscription, error) {
	if db == nil {
		return nil, errDBClosed
	}
	return db.Subscribe(name, opts...)
}
