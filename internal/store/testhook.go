package store

// SetTestReplayHook installs a callback that EventsAfter invokes after the
// liveness preflight and before the replay transaction, letting tests force
// the hard-delete-during-replay window deterministically.
func (s *Store) SetTestReplayHook(hook func()) {
	s.testReplayHook = hook
}
