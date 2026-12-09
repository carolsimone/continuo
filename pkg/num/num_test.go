package num

import (
	"math"
	"testing"
)

func TestClampInt32_IntInput(t *testing.T) {
	tests := []struct {
		name string
		in   int
		want int32
	}{
		{"in-range positive value round-trips", 42, 42},
		{"in-range negative value round-trips", -42, -42},
		{"value above int32 max clamps to MaxInt32", int(math.MaxInt32) + 1, math.MaxInt32},
		{"value below int32 min clamps to MinInt32", int(math.MinInt32) - 1, math.MinInt32},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := ClampInt32(tt.in); got != tt.want {
				t.Errorf("ClampInt32(%d) = %d, want %d", tt.in, got, tt.want)
			}
		})
	}
}

func TestClampInt32_Int64Input(t *testing.T) {
	tests := []struct {
		name string
		in   int64
		want int32
	}{
		{"in-range positive value round-trips", 42, 42},
		{"in-range negative value round-trips", -42, -42},
		{"value above int32 max clamps to MaxInt32", int64(math.MaxInt32) + 1, math.MaxInt32},
		{"value below int32 min clamps to MinInt32", int64(math.MinInt32) - 1, math.MinInt32},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := ClampInt32(tt.in); got != tt.want {
				t.Errorf("ClampInt32(%d) = %d, want %d", tt.in, got, tt.want)
			}
		})
	}
}

func TestClampInt64_Uint64Input(t *testing.T) {
	tests := []struct {
		name string
		in   uint64
		want int64
	}{
		{"zero round-trips", 0, 0},
		{"in-range value round-trips", 1_759_665_600_123, 1_759_665_600_123},
		{"int64 max round-trips", math.MaxInt64, math.MaxInt64},
		{"value above int64 max clamps to MaxInt64", uint64(math.MaxInt64) + 1, math.MaxInt64},
		{"uint64 max clamps to MaxInt64", math.MaxUint64, math.MaxInt64},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := ClampInt64(tt.in); got != tt.want {
				t.Errorf("ClampInt64(%d) = %d, want %d", tt.in, got, tt.want)
			}
		})
	}
}

func TestClampInt64_UintInput(t *testing.T) {
	if got := ClampInt64(uint(42)); got != 42 {
		t.Errorf("ClampInt64(42) = %d, want 42", got)
	}
}
