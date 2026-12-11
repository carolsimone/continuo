package attempts

import "time"

// WithNow makes the owner read the time from now.
func WithNow(now func() time.Time) Option { return func(o *Owner) { o.now = now } }
