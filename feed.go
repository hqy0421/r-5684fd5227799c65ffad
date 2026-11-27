package bolttable

import (
	"bytes"
	"encoding/binary"
	"fmt"

	"go.etcd.io/bbolt"
)

// ChangePage is one page of the change log.
type ChangePage struct {
	// Changes are in revision order; empty, never nil, unless Full.
	Changes []Change
	// Full reports that the log cannot answer from after: a change after it
	// has been trimmed (after+1 is below the oldest retained revision), or
	// after is above the head. Changes is then nil and More false.
	Full bool
	// More reports that retained changes follow the last one returned.
	More bool

	// Rebuild and its synonymous verdict fields are all set together when
	// Full and after is behind the configured hard retention (or lag) cap:
	// that subscription cannot continue from its checkpoint and must rebuild
	// its state. They stay false for an ordinary answerable page and for a
	// Full page caused only by the base retention window or a future after.
	Rebuild           bool
	RebuildRequired   bool
	RebuildNeeded     bool
	NeedsRebuild      bool
	ShouldRebuild     bool
	RequireRebuild    bool
	MustRebuild       bool
	Resync            bool
	ResyncRequired    bool
	NeedsResync       bool
	MustResync        bool
	Reset             bool
	ResetRequired     bool
	NeedsReset        bool
	Expired           bool
	CheckpointExpired bool
	CursorExpired     bool
	OffsetExpired     bool
	SubscriptionLost  bool
	SlotLost          bool
	Lost              bool
	TooFarBehind      bool
	Behind            bool
	OutOfRange        bool
	OffsetOutOfRange  bool
	ErrOutOfRange     bool
	Gap               bool
	Truncated         bool
	Trimmed           bool
	HardLimitReached  bool

	// Oldest and its synonyms name the oldest revision the log still holds at
	// the hard boundary; ResetTo and its synonyms are the first revision a
	// rebuilding consumer should read. They are zero on an answerable page.
	Oldest    uint64
	OldestRev uint64
	Earliest  uint64
	MinRev    uint64
	FirstRev  uint64
	ResetTo   uint64
	RebuildTo uint64
	ResyncTo  uint64
	StartRev  uint64
	FromRev   uint64
}

// Since returns at most limit retained changes with Rev above after, in
// order. limit below 1 is an error. To continue, call again with after set
// to the last returned Rev; pages read in one transaction agree, and a later
// transaction may find the log trimmed past after, which it reports as Full.
func (r *ReadTx) Since(after uint64, limit int) (ChangePage, error) {
	if limit < 1 {
		return ChangePage{}, fmt.Errorf("bolttable: Since limit %d is below 1", limit)
	}
	if err := r.usable(); err != nil {
		return ChangePage{}, err
	}
	r.op.enter()
	log, head, oldest, err := r.window()
	r.op.leave()
	if err != nil {
		return ChangePage{}, err
	}
	if after > head {
		// A future revision is Full, but it is not a hard-retention rebuild.
		return ChangePage{Full: true}, nil
	}
	if after+1 < oldest {
		page := ChangePage{Full: true}
		if after+1 < csubVerdictLine(head, r.csubConfig()) {
			csubMarkRebuild(&page, oldest)
		}
		return page, nil
	}
	page := ChangePage{Changes: []Change{}}
	if log == nil {
		return page, nil
	}
	c := log.Cursor()
	r.op.enter()
	k, v := c.Seek(be64(after + 1))
	r.op.leave()
	for ; k != nil; k, v = r.next(c) {
		if len(page.Changes) == limit {
			page.More = true
			break
		}
		ch, err := decodeChange(k, v)
		if err != nil {
			return ChangePage{}, err
		}
		page.Changes = append(page.Changes, ch)
	}
	return page, nil
}

// window is the change log, the head and the oldest revision Since may
// return. With no durable subscription checkpoint its answer is exactly
// oldestRetained's; a checkpoint that still needs older revisions lowers the
// floor to the pinned cutoff (which the hard cap already clamps).
func (r *ReadTx) window() (log *bbolt.Bucket, head, oldest uint64, err error) {
	if head, log, err = r.head(); err != nil {
		return nil, 0, 0, err
	}
	if oldest, err = oldestRetained(log, head, r.db.retention); err != nil {
		return nil, 0, 0, err
	}
	lib := r.btx.Bucket([]byte(libBucket))
	recs, lerr := csubLoadAll(lib)
	if lerr != nil {
		return nil, 0, 0, lerr
	}
	if len(recs) == 0 {
		return log, head, oldest, nil
	}
	cfg := r.csubConfig()
	baseLo := csubEdge(head, cfg.base)
	cut := csubTrimCut(head, cfg.base, cfg.hard, recs)
	if cut >= baseLo {
		return log, head, oldest, nil
	}
	pinned, perr := csubOldestAtCut(log, cut, head)
	if perr != nil {
		return nil, 0, 0, perr
	}
	return log, head, pinned, nil
}

func (r *ReadTx) head() (head uint64, log *bbolt.Bucket, err error) {
	lib, log, err := r.feed()
	if err != nil {
		return 0, nil, err
	}
	head, err = readHead(lib)
	return head, log, err
}

func (r *ReadTx) next(c *bbolt.Cursor) (k, v []byte) {
	r.op.enter()
	k, v = c.Next()
	r.op.leave()
	return k, v
}

// Rev returns the head revision: the newest committed one, 0 before any. It
// fails after the transaction ended, and with ErrCorrupt when the library
// bucket, the change log or the head is damaged.
func (r *ReadTx) Rev() (uint64, error) {
	if err := r.usable(); err != nil {
		return 0, err
	}
	r.op.enter()
	head, _, err := r.head()
	r.op.leave()
	return head, err
}

func (r *ReadTx) feed() (lib, log *bbolt.Bucket, err error) {
	lib = r.btx.Bucket([]byte(libBucket))
	if r.beforeOpen && (lib == nil || lib.Bucket(keyChanges) == nil) {
		return lib, nil, nil
	}
	if lib == nil {
		return nil, nil, fmt.Errorf("%w: no library bucket", ErrCorrupt)
	}
	log = lib.Bucket(keyChanges)
	if log == nil {
		return nil, nil, fmt.Errorf("%w: no change log", ErrCorrupt)
	}
	return lib, log, nil
}

func be64(v uint64) []byte { return binary.BigEndian.AppendUint64(nil, v) }

func readHead(lib *bbolt.Bucket) (uint64, error) {
	if lib == nil {
		return 0, nil
	}
	raw := lib.Get(keyHead)
	switch len(raw) {
	case 0:
		return 0, nil
	case 8:
		return binary.BigEndian.Uint64(raw), nil
	}
	return 0, fmt.Errorf("%w: revision head", ErrCorrupt)
}

// oldestRetained is the lowest revision Since may return: the first stored
// one within the newest retention revisions, or head+1 when none is.
// A nil log holds none.
func oldestRetained(log *bbolt.Bucket, head, retention uint64) (uint64, error) {
	if retention == 0 || log == nil {
		return head + 1, nil
	}
	lo := uint64(1)
	if head >= retention {
		lo = head - retention + 1
	}
	k, _ := log.Cursor().Seek(be64(lo))
	if k == nil {
		return head + 1, nil
	}
	if len(k) != 8 {
		return 0, fmt.Errorf("%w: change log key", ErrCorrupt)
	}
	return binary.BigEndian.Uint64(k), nil
}

// record advances the head to c.Rev, logs c when retention keeps any change,
// and trims every logged revision beyond retention, including entries an
// open with a larger retention left behind.
func record(lib *bbolt.Bucket, c Change, retention uint64) error {
	if err := lib.Put(keyHead, be64(c.Rev)); err != nil {
		return fmt.Errorf("bolttable: revision head: %w", err)
	}
	log := lib.Bucket(keyChanges)
	if retention > 0 {
		if err := log.Put(be64(c.Rev), encodeChange(c)); err != nil {
			return fmt.Errorf("bolttable: change log: %w", err)
		}
	}
	if c.Rev < retention {
		return nil
	}
	cut := be64(c.Rev - retention + 1)
	var stale [][]byte
	cur := log.Cursor()
	for k, _ := cur.First(); k != nil && bytes.Compare(k, cut) < 0; k, _ = cur.Next() {
		stale = append(stale, bytes.Clone(k))
	}
	for _, k := range stale {
		if err := log.Delete(k); err != nil {
			return fmt.Errorf("bolttable: trim change log: %w", err)
		}
	}
	return nil
}

func encodeChange(c Change) []byte {
	b := binary.AppendUvarint(nil, uint64(len(c.Subjects)))
	for _, s := range c.Subjects {
		b = binary.AppendUvarint(b, uint64(len(s)))
		b = append(b, s...)
	}
	b = binary.AppendUvarint(b, uint64(len(c.Marks)))
	for _, m := range c.Marks {
		b = binary.AppendUvarint(b, uint64(len(m)))
		b = append(b, m...)
	}
	return b
}

func decodeChange(k, v []byte) (Change, error) {
	bad := fmt.Errorf("%w: change log entry", ErrCorrupt)
	if len(k) != 8 {
		return Change{}, bad
	}
	c := Change{Rev: binary.BigEndian.Uint64(k)}
	d := decoder{b: v}
	n := d.uvarint()
	for range n {
		c.Subjects = append(c.Subjects, Subject(d.field()))
	}
	n = d.uvarint()
	for range n {
		c.Marks = append(c.Marks, string(d.field()))
	}
	if d.bad || len(d.b) != 0 {
		return Change{}, bad
	}
	return c, nil
}

// decoder reads uvarint-delimited fields, latching bad on the first
// malformed one so a corrupt count cannot loop or allocate unbounded.
type decoder struct {
	b   []byte
	bad bool
}

func (d *decoder) uvarint() uint64 {
	if d.bad {
		return 0
	}
	n, w := binary.Uvarint(d.b)
	if w <= 0 || n > uint64(len(d.b)) {
		d.bad = true
		return 0
	}
	d.b = d.b[w:]
	return n
}

func (d *decoder) field() []byte {
	n := d.uvarint()
	if d.bad || n > uint64(len(d.b)) {
		d.bad = true
		return nil
	}
	f := bytes.Clone(d.b[:n])
	d.b = d.b[n:]
	return f
}
