//go:build race

package attempts_test

// raceEnabled is true under the race detector, which makes sync.Pool drop
// what it holds at random, so a count of bytes allocated means nothing there,
// and makes regular expressions many times slower.
const raceEnabled = true
