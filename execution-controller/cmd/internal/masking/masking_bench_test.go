package masking

import (
	"fmt"
	"io"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// BenchmarkMaskOutput writes 10 MB of dbt-like output (table rows and log
// lines) through a Writer, with mask's line limit (LineLimit), holding the
// five values of a warehouse Secret and one extra pattern ("masked"), then a
// sixth value that four of five lines hold ("secrets"), and through a plain
// copy, what a container's output costs without mask ("plain"). Run it with:
//
//	cd execution-controller && go test ./cmd/internal/masking -run '^$' -bench BenchmarkMaskOutput -count 10 -benchmem
func BenchmarkMaskOutput(b *testing.B) {
	var sb strings.Builder
	for i := 0; sb.Len() < 10<<20; i++ {
		if i%5 == 0 {
			fmt.Fprintf(&sb, "10:02:%02d  %d of 500 START sql table model analytics.fct_orders_%d ............ [RUN]\n", i%60, i%500, i)
		} else {
			fmt.Fprintf(&sb, "| %8d | customer-%06d@acme.example | DE | %10.2f | 2026-12-%02d |\n", i, i, float64(i)*1.17, i%28+1)
		}
	}
	output := []byte(sb.String())
	values := []string{"db.acme.internal", "5432", "continuo_dbt", "continuo_wh_service_1", "local-continuo_wh_service_1"}
	patterns := []*regexp.Regexp{regexp.MustCompile(`tok-[0-9a-f]{32}`)}
	chunk := 32 << 10
	b.Run("plain", func(b *testing.B) {
		b.SetBytes(int64(len(output)))
		for b.Loop() {
			for i := 0; i < len(output); i += chunk {
				_, _ = io.Discard.Write(output[i:min(i+chunk, len(output))])
			}
		}
	})
	for _, c := range []struct {
		name   string
		values []string
	}{
		{"masked", values},
		{"secrets", append([]string{"@acme.example\n"}, values...)},
	} {
		b.Run(c.name, func(b *testing.B) {
			list, err := NewList(c.values, patterns, filepath.Join(b.TempDir(), "no-pod-token"))
			if err != nil {
				b.Fatal(err)
			}
			b.SetBytes(int64(len(output)))
			for b.Loop() {
				w := NewWriter(io.Discard, list, LineLimit)
				for i := 0; i < len(output); i += chunk {
					_, _ = w.Write(output[i:min(i+chunk, len(output))])
				}
				_ = w.Flush()
			}
		})
	}
}
