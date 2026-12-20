// Package filefolder is the worker's model of its file folder
// (WORKER_FILE_DIR): the parts the folder is made of, what each part holds
// against the folder's limit, and when the folder is too full for the worker
// to take work.
//
// Kubernetes evicts the worker's pod once the folder outgrows the size limit
// of its emptyDir, and every file only the folder held is lost with it. So the
// worker counts the folder full at FullPercent of its limit, before that
// happens, and takes no new Run until it holds less than RoomPercent again.
package filefolder

import (
	"fmt"
	"math"
	"math/bits"
	"slices"
	"strconv"
)

// The parts of the file folder: one per top-level folder the worker keeps,
// and Other for every file outside them.
const (
	// Cache holds the copies of the inputs that never change.
	Cache = "cache"
	// Buffers holds the inputs the worker buffers to check their stamps.
	Buffers = "buffers"
	// Outputs holds the outputs the worker holds until it hands them on.
	Outputs = "outputs"
	// Logs holds the log backup of each log the worker follows, from the
	// log's first byte until the customer's bucket holds the log.
	Logs = "logs"
	// FailedLogs holds the failed-log copy of each log the worker follows,
	// until its attempt's exit record is sealed.
	FailedLogs = "failed-logs"
	// Other is every file outside the folders above.
	Other = "other"
)

// FullPercent is the share of its limit at which the folder is full, and
// RoomPercent the share under which a full folder has room again.
const (
	FullPercent = 90
	RoomPercent = 75
)

// Folders are the parts that are top-level folders of the file folder, in the
// order the worker lists its parts.
func Folders() []string { return []string{Cache, Buffers, Outputs, Logs, FailedLogs} }

// Parts are every part of the file folder: Folders, then Other.
func Parts() []string { return append(Folders(), Other) }

// PartOf is the part a top-level folder named name belongs to: its own when
// it is one of Folders, Other otherwise.
func PartOf(name string) string {
	if slices.Contains(Folders(), name) {
		return name
	}
	return Other
}

// Use is what the file folder holds: the bytes each part takes on the disk,
// and the folder's limit in bytes, above zero.
type Use struct {
	Bytes map[string]int64
	Limit int64
}

// Total is the bytes every part takes together.
func (u Use) Total() int64 {
	var total int64
	for _, b := range u.Bytes {
		total += b
	}
	return total
}

// Largest is the part that takes the most bytes, the first in Parts' order on
// a tie, and empty for a folder that holds nothing.
func (u Use) Largest() string {
	largest, most := "", int64(0)
	for _, p := range Parts() {
		if b := u.Bytes[p]; b > most {
			largest, most = p, b
		}
	}
	return largest
}

// Percent is the share of its limit the folder holds, in whole percent,
// rounded down, so a folder at 90 holds 90% of its limit at least. A limit
// that is not above zero reads as a full folder.
func (u Use) Percent() int64 {
	if u.Limit <= 0 {
		return math.MaxInt64
	}
	hi, lo := bits.Mul64(uint64(max(u.Total(), 0)), 100)
	if hi >= uint64(u.Limit) {
		return math.MaxInt64
	}
	q, _ := bits.Div64(hi, lo, uint64(u.Limit))
	if q > math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(q)
}

// AboveRoom is how many bytes the folder must free to hold less than
// RoomPercent of its limit, the share under which a full folder has room
// again; 0 when it holds less already.
func (u Use) AboveRoom() int64 {
	if u.Limit <= 0 {
		return max(u.Total(), 0)
	}
	// line is the fewest bytes that hold RoomPercent of the limit or more.
	line := u.Limit/100*RoomPercent + (u.Limit%100*RoomPercent+99)/100
	return max(u.Total()-line+1, 0)
}

// Text says how full the folder is and which part holds the most: "the file
// folder holds 5.5 GiB of its 6 GiB limit (91%), most in logs".
func (u Use) Text() string {
	text := fmt.Sprintf("the file folder holds %s of its %s limit (%d%%)", Size(u.Total()), Size(u.Limit), u.Percent())
	if largest := u.Largest(); largest != "" {
		text += ", most in " + largest
	}
	return text
}

// Problem is the problem of the check of a full folder that holds u: how
// full it is, and that the worker takes new Runs again only once it holds
// less than RoomPercent.
func Problem(u Use) string {
	return fmt.Sprintf("%s; the worker takes new Runs again once it holds less than %d%%", u.Text(), RoomPercent)
}

// Full reports whether the folder that holds u is too full for the worker to
// take work, given whether it was at the last measure: it becomes full at
// FullPercent of its limit or more, and stays full until it holds less than
// RoomPercent, so a folder that hovers near FullPercent does not make the
// worker take work and refuse it in turn.
func Full(u Use, wasFull bool) bool {
	if wasFull {
		return u.Percent() >= RoomPercent
	}
	return u.Percent() >= FullPercent
}

// Size is bytes for a person, in binary units with at most one decimal,
// rounded down: "1023 B", "1.5 KiB", "6 GiB".
func Size(bytes int64) string {
	units := []string{"B", "KiB", "MiB", "GiB", "TiB", "PiB", "EiB"}
	if bytes < 1024 {
		return strconv.FormatInt(bytes, 10) + " B"
	}
	f, unit := float64(bytes), 0
	for f >= 1024 && unit < len(units)-1 {
		f /= 1024
		unit++
	}
	return strconv.FormatFloat(math.Floor(f*10)/10, 'f', -1, 64) + " " + units[unit]
}
