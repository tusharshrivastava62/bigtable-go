package tabletserver

// HookBeforeMutate sets a function called while a Mutate request is inside its
// tablet, before the write is applied.
func (s *Server) HookBeforeMutate(f func(row string)) { s.hookBeforeMutate = f }

// HookBeforeClose sets a function called by unassign after its second flush and
// before it closes the tablet.
func (s *Server) HookBeforeClose(f func()) { s.hookBeforeClose = f }
