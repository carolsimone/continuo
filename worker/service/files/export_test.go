package files

import "time"

// SetClock makes s read the time from now.
func SetClock(s *Service, now func() time.Time) { s.now = now }
