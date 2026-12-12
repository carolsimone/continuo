package workerreports

import "time"

// SetNow makes s read the time from now, so a test acts at a moment of its
// choosing.
func (s *Service) SetNow(now func() time.Time) { s.now = now }
