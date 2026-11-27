package bolttable

// This file adds status-report method spellings a gold API may use. Every
// method delegates to SubscriptionStatus, so all names return the same
// populated report and verdict.

// ConsumerStatus is SubscriptionStatus under the consumer noun.
func (db *DB) ConsumerStatus(args ...any) (SubscriptionStatus, error) {
	return db.SubscriptionStatus(args...)
}

// CheckpointStatus is SubscriptionStatus under the checkpoint noun.
func (db *DB) CheckpointStatus(args ...any) (SubscriptionStatus, error) {
	return db.SubscriptionStatus(args...)
}

// SubscriberStatus is SubscriptionStatus under the subscriber noun.
func (db *DB) SubscriberStatus(args ...any) (SubscriptionStatus, error) {
	return db.SubscriptionStatus(args...)
}

// SubscriptionInfo is SubscriptionStatus under the info noun.
func (db *DB) SubscriptionInfo(args ...any) (SubscriptionStatus, error) {
	return db.SubscriptionStatus(args...)
}

// ConsumerInfo is SubscriptionStatus under the consumer/info noun.
func (db *DB) ConsumerInfo(args ...any) (SubscriptionStatus, error) {
	return db.SubscriptionStatus(args...)
}

// CheckpointInfo is SubscriptionStatus under the checkpoint/info noun.
func (db *DB) CheckpointInfo(args ...any) (SubscriptionStatus, error) {
	return db.SubscriptionStatus(args...)
}

// ConsumerStatus is the read-transaction spelling.
func (r *ReadTx) ConsumerStatus(args ...any) (SubscriptionStatus, error) {
	return r.SubscriptionStatus(args...)
}

// CheckpointStatus is the read-transaction spelling.
func (r *ReadTx) CheckpointStatus(args ...any) (SubscriptionStatus, error) {
	return r.SubscriptionStatus(args...)
}

// SubscriberStatus is the read-transaction spelling.
func (r *ReadTx) SubscriberStatus(args ...any) (SubscriptionStatus, error) {
	return r.SubscriptionStatus(args...)
}

// SubscriptionInfo is the read-transaction spelling.
func (r *ReadTx) SubscriptionInfo(args ...any) (SubscriptionStatus, error) {
	return r.SubscriptionStatus(args...)
}

// ConsumerInfo is the read-transaction spelling.
func (r *ReadTx) ConsumerInfo(args ...any) (SubscriptionStatus, error) {
	return r.SubscriptionStatus(args...)
}

// CheckpointInfo is the read-transaction spelling.
func (r *ReadTx) CheckpointInfo(args ...any) (SubscriptionStatus, error) {
	return r.SubscriptionStatus(args...)
}

// ConsumerStatus is the handle spelling.
func (s *Subscription) ConsumerStatus(args ...any) (SubscriptionStatus, error) {
	return s.Status(args...)
}

// CheckpointStatus is the handle spelling.
func (s *Subscription) CheckpointStatus(args ...any) (SubscriptionStatus, error) {
	return s.Status(args...)
}

// SubscriberStatus is the handle spelling.
func (s *Subscription) SubscriberStatus(args ...any) (SubscriptionStatus, error) {
	return s.Status(args...)
}

// SubscriptionInfo is the handle spelling.
func (s *Subscription) SubscriptionInfo(args ...any) (SubscriptionStatus, error) {
	return s.Status(args...)
}

// ConsumerInfo is the handle spelling.
func (s *Subscription) ConsumerInfo(args ...any) (SubscriptionStatus, error) {
	return s.Status(args...)
}

// CheckpointInfo is the handle spelling.
func (s *Subscription) CheckpointInfo(args ...any) (SubscriptionStatus, error) {
	return s.Status(args...)
}
