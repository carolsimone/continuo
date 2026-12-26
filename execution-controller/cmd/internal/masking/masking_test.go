package masking

import (
	"bytes"
	"encoding/base64"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const password = "S3cr3t!pa ss/word" //nolint:gosec // G101: a made-up value the tests mask, no credential

// newTestList is the list of values in a container with no pod token.
func newTestList(values ...string) *List {
	list, err := NewList(values, nil, "no-such-file")
	if err != nil {
		panic(err)
	}
	return list
}

func newTestMasker(t *testing.T, values []string, patterns ...string) *Masker {
	t.Helper()
	var compiled []*regexp.Regexp
	for _, p := range patterns {
		compiled = append(compiled, regexp.MustCompile(p))
	}
	return New(values, compiled)
}

func TestTheMaskerReplacesAValueAndItsEncodedForms(t *testing.T) {
	m := newTestMasker(t, []string{password})
	for name, form := range map[string]string{
		"as it is":          password,
		"Base64":            base64.StdEncoding.EncodeToString([]byte(password)),
		"Base64 unpadded":   base64.RawStdEncoding.EncodeToString([]byte(password)),
		"URL Base64":        base64.URLEncoding.EncodeToString([]byte(password)),
		"URL Base64 no pad": base64.RawURLEncoding.EncodeToString([]byte(password)),
		"query escaped":     url.QueryEscape(password),
		"path escaped":      url.PathEscape(password),
	} {
		t.Run(name, func(t *testing.T) {
			got := m.Mask("connecting with " + form + " to the warehouse")
			assert.Equal(t, "connecting with [MASKED] to the warehouse", got)
		})
	}
}

func TestTheMaskerFindsAValueInsideALongerBase64Text(t *testing.T) {
	m := newTestMasker(t, []string{password})
	for _, prefix := range []string{"user:", "a user:", "the user:"} {
		for _, enc := range []*base64.Encoding{base64.StdEncoding, base64.URLEncoding} {
			blob := enc.EncodeToString([]byte(prefix + password + "@db.acme.internal"))
			got := m.Mask("Authorization: Basic " + blob)
			assert.Contains(t, got, "[MASKED]", "prefix %q", prefix)
			// No run of the value's encoding is left that decodes back to the value.
			assert.NotContains(t, got, enc.EncodeToString([]byte(password))[:8], "prefix %q", prefix)
		}
	}
}

func TestTheMaskerLeavesAValueShorterThanEightCharactersAlone(t *testing.T) {
	m := newTestMasker(t, []string{"5432", "postgres", "1234567"})
	assert.Equal(t, "host db:5432, user [MASKED], pin 1234567", m.Mask("host db:5432, user postgres, pin 1234567"))
}

func TestTheMaskerMasksAPasswordThatHoldsTheUserNameWhole(t *testing.T) {
	m := newTestMasker(t, []string{"continuo_wh_service_1", "local-continuo_wh_service_1"})
	assert.Equal(t, "login [MASKED] with [MASKED]", m.Mask("login continuo_wh_service_1 with local-continuo_wh_service_1"))
}

// In a text of several lines, such as a termination message, a value that ends
// in a line break is masked wherever it stands, and every line stays a line.
func TestTheMaskerMasksAValueWithAndWithoutItsTrailingNewline(t *testing.T) {
	m := newTestMasker(t, []string{password + "\n"})
	assert.Equal(t, "a [MASKED] b", m.Mask("a "+password+" b"))
	assert.Equal(t, "a [MASKED]\nb", m.Mask("a "+password+"\nb"))
	assert.Equal(t, "a [MASKED]\n[MASKED]\nb", m.Mask("a "+password+"\n"+password+"\nb"))
}

func TestTheMaskerMasksEveryMatchOfAnExtraPattern(t *testing.T) {
	m := newTestMasker(t, nil, `tok-[0-9a-f]{6}`)
	assert.Equal(t, "first [MASKED], then [MASKED].", m.Mask("first tok-12ab3f, then tok-ffffff."))
}

func TestAWriterMasksASecretSplitAcrossTwoWrites(t *testing.T) {
	var out bytes.Buffer
	w := NewWriter(&out, newTestList(password), 1<<16)
	line := "dbt connects with " + password + "\n"
	cut := strings.Index(line, password) + 4
	_, err := w.Write([]byte(line[:cut]))
	require.NoError(t, err)
	_, err = w.Write([]byte(line[cut:]))
	require.NoError(t, err)
	require.NoError(t, w.Flush())
	assert.Equal(t, "dbt connects with [MASKED]\n", out.String())
}

func TestAWriterWritesEachLineOnceItEnds(t *testing.T) {
	var out bytes.Buffer
	w := NewWriter(&out, newTestList(password), 1<<16)
	_, err := w.Write([]byte("one\ntwo " + password + "\nthree"))
	require.NoError(t, err)
	assert.Equal(t, "one\ntwo [MASKED]\n", out.String(), "a line with no newline yet waits")
	require.NoError(t, w.Flush())
	assert.Equal(t, "one\ntwo [MASKED]\nthree", out.String(), "the last line is written at the end")
}

// A Secret made from a file often ends in a line break. Its value at the end
// of a line leaves the line's own break, whichever of the two each has.
func TestAWriterKeepsTheLineBreakAfterASecretThatEndsInOne(t *testing.T) {
	for _, end := range []string{"\n", "\r\n"} {
		for _, lineBreak := range []string{"\n", "\r\n"} {
			t.Run(fmt.Sprintf("the Secret ends in %q, the line in %q", end, lineBreak), func(t *testing.T) {
				var out bytes.Buffer
				w := NewWriter(&out, newTestList(password+end), LineLimit)
				_, err := w.Write([]byte("login " + password + lineBreak + "next line" + lineBreak))
				require.NoError(t, err)
				assert.Equal(t, "login [MASKED]"+lineBreak+"next line"+lineBreak, out.String())
			})
		}
	}
}

// A writer looks for secrets in the line with its break, so it also finds what
// needs the break to match, and leaves the break itself as it is.
func TestAWriterLooksForSecretsInTheLineWithItsBreak(t *testing.T) {
	for name, c := range map[string]struct {
		value, pattern, line, want string
	}{
		"the value in the middle of a line": {value: password + "\n",
			line: "login " + password + " as loader\n", want: "login [MASKED] as loader\n"},
		"the Base64 form of the value and its break": {value: password + "\n",
			line: "basic " + base64.StdEncoding.EncodeToString([]byte(password+"\n")) + "\n", want: "basic [MASKED]\n"},
		"a value of 7 characters and a break":  {value: "1234567\n", line: "pin 1234567\n", want: "pin [MASKED]\n"},
		"a pattern that ends in white space":   {pattern: `tok-[0-9a-f]+\s`, line: "token tok-12ab3f\r\n", want: "token [MASKED]\r\n"},
		"a pattern for the end of a line":      {pattern: `tok-[0-9a-f]+\s*$`, line: "token tok-12ab3f\n", want: "token [MASKED]\n"},
		"a pattern for the end of a CRLF line": {pattern: `tok-[0-9a-f]+\s*$`, line: "token tok-12ab3f\r\n", want: "token [MASKED]\r\n"},
		"a pattern that matches the break":     {pattern: `\s`, line: "a b\n", want: "a[MASKED]b\n"},
	} {
		t.Run(name, func(t *testing.T) {
			var patterns []*regexp.Regexp
			if c.pattern != "" {
				patterns = append(patterns, regexp.MustCompile(c.pattern))
			}
			list, err := NewList([]string{c.value}, patterns, "no-such-file")
			require.NoError(t, err)
			var out bytes.Buffer
			_, err = NewWriter(&out, list, LineLimit).Write([]byte(c.line))
			require.NoError(t, err)
			assert.Equal(t, c.want, out.String())
		})
	}
}

func TestAWriterCutsALongLineWithoutCuttingASecret(t *testing.T) {
	const limit = 64
	for offset := 0; offset < limit+len(password); offset++ {
		var out bytes.Buffer
		w := NewWriter(&out, newTestList(password), limit)
		text := strings.Repeat("x", offset) + password + strings.Repeat("y", 3*limit)
		for i := 0; i < len(text); i += 7 {
			_, err := w.Write([]byte(text[i:min(i+7, len(text))]))
			require.NoError(t, err)
		}
		require.NoError(t, w.Flush())
		want := strings.Repeat("x", offset) + "[MASKED]" + strings.Repeat("y", 3*limit)
		require.Equal(t, want, out.String(), "the secret at offset %d", offset)
	}
}

func TestTheSecretsAreReadFromEveryRoleFolderAsKubernetesLaysThemOut(t *testing.T) {
	root := t.TempDir()
	// Kubernetes writes a Secret volume as a timestamped folder, a ..data link
	// to it and one link per key into ..data.
	for role, keys := range map[string]map[string]string{
		"warehouse":                     {"POSTGRES_PASSWORD": "pg-password-1", "POSTGRES_PORT": "5432"},
		"api_secret/continuo-api-probe": {"API_TOKEN": "api-token-123"},
	} {
		dir := filepath.Join(root, role)
		stamped := filepath.Join(dir, "..2026_12_16_10_00_00.000000001")
		require.NoError(t, os.MkdirAll(stamped, 0o750))
		require.NoError(t, os.Symlink(filepath.Base(stamped), filepath.Join(dir, "..data")))
		for key, value := range keys {
			require.NoError(t, os.WriteFile(filepath.Join(stamped, key), []byte(value), 0o600))
			require.NoError(t, os.Symlink(filepath.Join("..data", key), filepath.Join(dir, key)))
		}
	}
	values, err := ReadSecretValues(root)
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"pg-password-1", "5432", "api-token-123"}, values)
}

func TestAMissingSecretsFolderIsAnError(t *testing.T) {
	_, err := ReadSecretValues(filepath.Join(t.TempDir(), "absent"))
	require.Error(t, err)
}

// Two secrets whose matches overlap are both masked whole: the text that
// either covers becomes one [MASKED], and no tail of the later one is left.
func TestTheMaskerMasksOverlappingSecretsWhole(t *testing.T) {
	m := newTestMasker(t, []string{"12345678", "5678ABCDEFGH"})
	assert.Equal(t, "x [MASKED] y", m.Mask("x 12345678ABCDEFGH y"))
}

// A secret of several lines, such as a private key (a made-up block here), is masked line by line,
// since each line leaves the pod on its own, and so is its JSON-escaped form,
// which a program that prints JSON writes on one line.
func TestTheMaskerMasksEachLineOfAMultiLineSecretAndItsJSONForm(t *testing.T) {
	key := "-----BEGIN TEST BLOCK-----\nMIIEvQIBADANBgkqhkiG9w0BAQEFAASC\nk9w0BAQEFAASCBKcwggSjAgEAAoIBAQ\n-----END TEST BLOCK-----\n"
	m := newTestMasker(t, []string{key})
	var out bytes.Buffer
	w := NewWriter(&out, newTestList(key), 1<<16)
	_, err := w.Write([]byte("key:\n" + key))
	require.NoError(t, err)
	require.NoError(t, w.Flush())
	assert.Equal(t, "key:\n[MASKED]\n[MASKED]\n[MASKED]\n[MASKED]\n", out.String())
	assert.Equal(t, "key:\n[MASKED]\nno more", m.Mask("key:\n"+key+"no more"), "a text that holds the whole key")

	quoted := `{"private_key": "-----BEGIN TEST BLOCK-----\nMIIEvQIBADANBgkqhkiG9w0BAQEFAASC\nk9w0BAQEFAASCBKcwggSjAgEAAoIBAQ\n-----END TEST BLOCK-----\n"}`
	assert.Equal(t, `{"private_key": "[MASKED]"}`, m.Mask(quoted))
	assert.Equal(t, `{"password": "[MASKED]"}`, newTestMasker(t, []string{`pa"ss\word1`}).Mask(`{"password": "pa\"ss\\word1"}`))
}

// A line with no line break that secrets cover end to end is still written
// in pieces past the limit: a piece is cut after a whole match, never inside
// one.
func TestAWriterCutsALineThatSecretsCoverEndToEnd(t *testing.T) {
	var out bytes.Buffer
	w := NewWriter(&out, newTestList("aaaaaaaa"), 64)
	_, err := w.Write([]byte(strings.Repeat("a", 4096)))
	require.NoError(t, err)
	assert.NotEmpty(t, out.String(), "a piece is written before the line ends")
	assert.NotContains(t, out.String(), "a", "no part of a secret is written")
	require.NoError(t, w.Flush())
	assert.NotContains(t, out.String(), "a")
}

// A long line that secrets cover from its start, whose last secret only ends
// in a later write, leaks no part of that secret where the writer cuts it.
func TestAWriterCutAtACoveredStartLeaksNoTailOfALaterSecret(t *testing.T) {
	for name, c := range map[string]struct {
		secrets []string
		writes  []string
	}{
		"a longer secret that starts inside the covered run": {[]string{"12345678", "5678ABCDEFGH"},
			[]string{strings.Repeat("12345678", 6), "ABCDEFGH\n"}},
		"a secret that repeats its own pattern": {[]string{"aaaaaaaa"}, []string{strings.Repeat("a", 97), "aaa\n"}},
	} {
		t.Run(name, func(t *testing.T) {
			var out bytes.Buffer
			w := NewWriter(&out, newTestList(c.secrets...), 16)
			for _, s := range c.writes {
				_, err := w.Write([]byte(s))
				require.NoError(t, err)
			}
			require.NoError(t, w.Flush())
			got := strings.ReplaceAll(out.String(), "[MASKED]", "")
			assert.Equal(t, "\n", got, "only [MASKED] and the line break are written, got %q", out.String())
		})
	}
}

// An extra pattern is matched on the text as printed, not on the text with
// the secret values already masked: a match that holds a secret value is
// masked whole, and so is a run where a value's match and a pattern's
// overlap.
func TestAPatternMatchThatHoldsASecretIsMaskedWhole(t *testing.T) {
	m := newTestMasker(t, []string{"abcdefgh"}, `abcdefgh-[0-9]+`)
	assert.Equal(t, "id [MASKED] done", m.Mask("id abcdefgh-123456 done"))
	m = newTestMasker(t, nil, `tok-[a-z]+`, `[a-z]+-42`)
	assert.Equal(t, "x [MASKED] y", m.Mask("x tok-abc-42 y"))
}
