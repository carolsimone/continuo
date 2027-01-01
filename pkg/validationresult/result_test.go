package validationresult

import (
	"reflect"
	"slices"
	"strings"
	"testing"
)

func TestSplit(t *testing.T) {
	log := "line a\nline b\n" +
		SentinelBegin + "\n" +
		`{"schema_version":1,"status":"error","message":"boom","failures":0,"unique_id":"model.svc.x"}` + "\n" +
		SentinelEnd + "\n"
	clean, structured := Split(log)
	if strings.Contains(clean, "CONTINUO_VALIDATION_RESULT") {
		t.Fatalf("clean log still contains sentinel: %q", clean)
	}
	if !strings.Contains(structured, `"status":"error"`) {
		t.Fatalf("structured JSON not extracted: %q", structured)
	}

	clean2, structured2 := Split("just a normal log\n")
	if structured2 != "" {
		t.Fatalf("expected no structured block, got %q", structured2)
	}
	if clean2 != "just a normal log\n" {
		t.Fatalf("clean log altered when no block present: %q", clean2)
	}
}

// assertNoBlock checks that Split finds no block in log and gives it back
// unchanged.
func assertNoBlock(t *testing.T, log string) {
	t.Helper()
	clean, structured := Split(log)
	if structured != "" {
		t.Errorf("Split(%q) found the block %q, want none", log, structured)
	}
	if clean != log {
		t.Errorf("Split(%q) changed the log to %q", log, clean)
	}
}

// The markers both start and end with "===", so an end marker can start in
// the last three characters of the begin marker. Such an end marker is not
// the block's end: with no other end marker after the begin marker, the log
// has no block.
func TestSplit_EndMarkerInsideTheBeginMarkerIsNoBlock(t *testing.T) {
	assertNoBlock(t, "===CONTINUO_VALIDATION_RESULT_BEGIN===CONTINUO_VALIDATION_RESULT_END===")
	assertNoBlock(t, "===CONTINUO_VALIDATION_RESULT_BEGIN====CONTINUO_VALIDATION_RESULT_END===")
	assertNoBlock(t, "===CONTINUO_VALIDATION_RESULT_BEGIN=====CONTINUO_VALIDATION_RESULT_END===\n")
}

// An end marker that starts inside the begin marker is text: the block runs
// to the first end marker that starts after the begin marker ends, and holds
// what is left of the overlapping end marker.
func TestSplit_LooksPastAnEndMarkerInsideTheBeginMarker(t *testing.T) {
	for _, tc := range []struct{ markers, leftover string }{
		{"===CONTINUO_VALIDATION_RESULT_BEGIN===CONTINUO_VALIDATION_RESULT_END===", "CONTINUO_VALIDATION_RESULT_END==="},
		{"===CONTINUO_VALIDATION_RESULT_BEGIN====CONTINUO_VALIDATION_RESULT_END===", "=CONTINUO_VALIDATION_RESULT_END==="},
		{"===CONTINUO_VALIDATION_RESULT_BEGIN=====CONTINUO_VALIDATION_RESULT_END===", "==CONTINUO_VALIDATION_RESULT_END==="},
	} {
		log := "Running\n" + tc.markers + "\n" +
			`{"status":"error"}` + "\n" +
			"===CONTINUO_VALIDATION_RESULT_END===\n" +
			"Done\n"
		clean, structured := Split(log)
		if want := tc.leftover + "\n" + `{"status":"error"}`; structured != want {
			t.Errorf("Split(%q): block = %q, want %q", log, structured, want)
		}
		if want := "Running\n\nDone\n"; clean != want {
			t.Errorf("Split(%q): clean log = %q, want %q", log, clean, want)
		}
	}
}

// An end marker that starts before the first begin marker means the log has
// no block, even when an end marker follows the begin marker.
func TestSplit_EndMarkerBeforeTheBeginMarkerIsNoBlock(t *testing.T) {
	assertNoBlock(t, "===CONTINUO_VALIDATION_RESULT_END===\n===CONTINUO_VALIDATION_RESULT_BEGIN===\n{}\n===CONTINUO_VALIDATION_RESULT_END===\n")
	assertNoBlock(t, "===CONTINUO_VALIDATION_RESULT_END===CONTINUO_VALIDATION_RESULT_BEGIN===\n{}\n===CONTINUO_VALIDATION_RESULT_END===\n")
}

func TestParse(t *testing.T) {
	r, err := Parse([]byte(`{"schema_version":1,"status":"error","message":"relation \"x\" does not exist","failures":0,"unique_id":"model.svc.x"}`))
	if err != nil {
		t.Fatal(err)
	}
	if r.Status != "error" || r.UniqueID != "model.svc.x" {
		t.Fatalf("parsed = %+v", r)
	}
}

// TestParse_StderrPreamble guards the #203 stderr-preamble regression: the
// validation pod's uploaded object can carry a stderr/log preamble before the
// JSON contract. A strict whole-body unmarshal fails on it, which made a
// classifier reading this contract degrade to the text log and emit
// "unknown" for genuine logic failures. Parse must locate the JSON object
// instead of unmarshalling the whole body.
func TestParse_StderrPreamble(t *testing.T) {
	raw := []byte("Running with dbt=1.12.0b1\n[WARNING]: deprecated config\n" +
		`{"schema_version":1,"status":"error","message":"relation \"x\" does not exist","failures":0,"unique_id":"model.svc.x"}` + "\n")
	r, err := Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	if r.Status != "error" || r.UniqueID != "model.svc.x" {
		t.Fatalf("parsed = %+v", r)
	}
}

// TestParse_BraceInPreambleAndTrailing verifies a '{' in the preamble does
// not derail the scan, and trailing output after the JSON object is ignored.
func TestParse_BraceInPreambleAndTrailing(t *testing.T) {
	raw := []byte("log line with {a brace} that is not json\n" +
		`{"schema_version":1,"status":"error","message":"compilation error in model","unique_id":"m.x"}` + "\ntrailing stderr noise\n")
	r, err := Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	if r.Status != "error" || r.Message != "compilation error in model" {
		t.Fatalf("parsed = %+v", r)
	}
}

// TestParse_NoJSONIsError verifies a body with no decodable structured object
// is a real error, so the caller falls back to the text log rather than
// misclassifying.
func TestParse_NoJSONIsError(t *testing.T) {
	if _, err := Parse([]byte("just stderr, no json object here\n")); err == nil {
		t.Fatal("expected error for body with no JSON object")
	}
}

// TestParse_DecoyStatusBearingPreambleIgnored guards the contract-validation
// guard: because the scan tolerates arbitrary preamble text, an unrelated
// status-bearing JSON object in that preamble (e.g. a sidecar diagnostic with
// no schema_version field) must not be mistaken for the contract's result
// block. The real, schema_version-carrying block must win.
func TestParse_DecoyStatusBearingPreambleIgnored(t *testing.T) {
	raw := []byte("running node analytics.orders -> analytics.orders\n" +
		`{"status":"error","message":"sidecar: connection reset"}` + "\n" +
		`{"schema_version":1,"status":"error","message":"ConformError: column 'id' cannot be safely cast to INTEGER","failures":1,"unique_id":"analytics.orders"}` + "\n")
	r, err := Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	want := "ConformError: column 'id' cannot be safely cast to INTEGER"
	if r.Message != want {
		t.Fatalf("expected the real contract block's message %q, got the decoy or something else: %q", want, r.Message)
	}
}

// TestParse_DecoyWrongSchemaVersionIgnored proves schema_version specifically
// is what discriminates a real contract block from a decoy, not mere field
// presence: a decoy carrying a well-formed but wrong schema_version must
// still be skipped in favor of the real (schema_version:1) block.
func TestParse_DecoyWrongSchemaVersionIgnored(t *testing.T) {
	raw := []byte("running node analytics.orders -> analytics.orders\n" +
		`{"schema_version":2,"status":"error","message":"decoy: wrong schema version"}` + "\n" +
		`{"schema_version":1,"status":"error","message":"ConformError: column 'id' cannot be safely cast to INTEGER","failures":1,"unique_id":"analytics.orders"}` + "\n")
	r, err := Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	want := "ConformError: column 'id' cannot be safely cast to INTEGER"
	if r.Message != want {
		t.Fatalf("expected the schema_version:1 block's message %q, got %q", want, r.Message)
	}
}

// TestParse_UnsupportedStatusIgnored verifies a candidate with a
// schema_version match but a status outside the contract's vocabulary is
// rejected and the scan continues — schema_version alone is not sufficient.
func TestParse_UnsupportedStatusIgnored(t *testing.T) {
	raw := []byte(`{"schema_version":1,"status":"bogus","message":"not a real status"}` + "\n" +
		`{"schema_version":1,"status":"error","message":"the real failure"}` + "\n")
	r, err := Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	if r.Message != "the real failure" {
		t.Fatalf("expected the supported-status block's message, got %q", r.Message)
	}
}

func TestParse_ReadsTheReason(t *testing.T) {
	r, err := Parse([]byte(`{"schema_version":1,"status":"error","message":"m","failures":1,"unique_id":"u","reason":"image_contract_mismatch"}`))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if r.Reason != "image_contract_mismatch" {
		t.Fatalf("Reason = %q, want image_contract_mismatch", r.Reason)
	}
}

func TestParse_ReasonIsEmptyWhenAbsent(t *testing.T) {
	r, err := Parse([]byte(`{"schema_version":1,"status":"error","message":"m","failures":0,"unique_id":"u"}`))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if r.Reason != "" {
		t.Fatalf("Reason = %q, want empty", r.Reason)
	}
}

func TestParseWarehouseRead_ReadsTheDependentsCheckBlock(t *testing.T) {
	// A check-mode stop: status "error", failures 1, a message that starts with the reason.
	raw := `{"schema_version":1,"status":"error","message":"unowned_dependents: bi.fx_rates_report (view, owner bi)","failures":1,"unique_id":"analytics.seed_fx_rates_eur","reason":"unowned_dependents","op":"dependents_check","mode":"check","engine_family":"schema_bound","checked":true,"drop_semantics":"cascade","completeness":"exact","dependents":[{"schema":"analytics","name":"fx_rates_current","kind":"view","owner":"dbt","depth":1,"allowed":true},{"schema":"bi","name":"fx_rates_report","kind":"view","owner":"bi","depth":1,"allowed":false}]}`
	p, err := ParseWarehouseRead([]byte("stderr noise\n" + raw))
	if err != nil {
		t.Fatal(err)
	}
	if p.Op != OpDependentsCheck || p.Status != "error" || p.Failures != 1 {
		t.Fatalf("parsed = %+v", p)
	}
	// Reason is the embedded Result's field.
	if p.Reason != "unowned_dependents" || p.DropSemantics != "cascade" || p.Completeness != "exact" || !p.Checked {
		t.Fatalf("parsed = %+v", p)
	}
	if want := (Dependent{Schema: "bi", Name: "fx_rates_report", Kind: "view", Owner: "bi", Depth: 1}); len(p.Dependents) != 2 || p.Dependents[1] != want {
		t.Fatalf("dependents = %+v", p.Dependents)
	}
}

// The block of drop_dependents (continuo-python-runtime 0.16.0 and later)
// names each acknowledged object it dropped, skipped or failed to drop.
func TestParseWarehouseRead_ReadsADropDependentsBlock(t *testing.T) {
	p, err := ParseWarehouseRead([]byte(`{"schema_version":1,"status":"error","message":"drop_failed: could not drop bi.fx_report (permission denied); not dropped, they do not read analytics.seed_fx: bi.other","failures":1,"unique_id":"analytics.seed_fx","reason":"drop_failed","op":"drop_dependents","drop_semantics":"late_binding","dropped":[{"schema":"bi","name":"fx_daily","kind":"view","depth":2}],"skipped":["bi.other"],"failed":[{"schema":"bi","name":"fx_report","kind":"view","depth":1,"error":"permission denied"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	if p.Op != OpDropDependents || p.Reason != ReasonDropFailed || p.DropSemantics != "late_binding" {
		t.Fatalf("parsed = %+v", p)
	}
	if want := []DroppedObject{{Schema: "bi", Name: "fx_daily", Kind: "view", Depth: 2}}; len(p.Dropped) != 1 || p.Dropped[0] != want[0] {
		t.Fatalf("dropped = %+v", p.Dropped)
	}
	if len(p.Skipped) != 1 || p.Skipped[0] != "bi.other" {
		t.Fatalf("skipped = %+v", p.Skipped)
	}
	if want := (FailedDrop{Schema: "bi", Name: "fx_report", Kind: "view", Depth: 1, Error: "permission denied"}); len(p.Failed) != 1 || p.Failed[0] != want {
		t.Fatalf("failed = %+v", p.Failed)
	}
}

func TestParseWarehouseRead_SkipsABlockWithNoWarehouseReadOp(t *testing.T) {
	if _, err := ParseWarehouseRead([]byte(`{"schema_version":1,"status":"success","message":"","failures":0,"unique_id":"x"}`)); err == nil {
		t.Fatal("a block with no warehouse-read op is not a warehouse-read block")
	}
	// A result block ahead of the dependents check block does not hide it.
	raw := `{"schema_version":1,"status":"success","message":"","failures":0,"unique_id":"x"} {"schema_version":1,"status":"success","message":"","failures":0,"unique_id":"x","op":"dependents_check","checked":true}`
	if p, err := ParseWarehouseRead([]byte(raw)); err != nil || p.Op != OpDependentsCheck {
		t.Fatalf("parsed = %+v, err = %v", p, err)
	}
}

// WarehouseRead leaves the reason to the embedded Result: a field of its own would
// shadow it and read empty.
func TestWarehouseRead_DeclaresNoReasonOfItsOwn(t *testing.T) {
	p := WarehouseRead{Result: Result{Reason: "engine_mismatch"}}
	if p.Reason != "engine_mismatch" {
		t.Fatalf("Reason = %q, want the embedded Result's", p.Reason)
	}
}

// The block of tables_exist (continuo-python-runtime 0.19.0 and later) answers,
// for each table asked about, whether the warehouse holds it.
func TestParseTablesExist_ReadsTheAnswer(t *testing.T) {
	raw := `{"schema_version":1,"status":"success","message":"1 of 2 tables are not there: finance.table_b","failures":0,"unique_id":"finance","op":"tables_exist","tables":[{"schema":"finance","name":"table_a","present":true},{"schema":"finance","name":"table_b","present":false}]}`
	p, err := ParseTablesExist([]byte("stderr noise\n" + raw))
	if err != nil {
		t.Fatal(err)
	}
	want := []TableAnswer{{Schema: "finance", Name: "table_a", Present: true}, {Schema: "finance", Name: "table_b", Present: false}}
	if p.Op != OpTablesExist || p.Status != "success" || len(p.Tables) != 2 || p.Tables[0] != want[0] || p.Tables[1] != want[1] {
		t.Fatalf("parsed = %+v", p)
	}
}

// A block of any other op is no answer, and a failed lookup carries no table.
func TestParseTablesExist_RefusesAnotherOp(t *testing.T) {
	if _, err := ParseTablesExist([]byte(`{"schema_version":1,"status":"success","message":"","failures":0,"unique_id":"x","op":"dependents_check","checked":true}`)); err == nil {
		t.Fatal("a dependents check block is no table answer")
	}
	p, err := ParseTablesExist([]byte(`{"schema_version":1,"status":"error","message":"warehouse_unreachable: refused","failures":1,"unique_id":"finance","reason":"warehouse_unreachable","op":"tables_exist","tables":[]}`))
	if err != nil || p.Status != "error" || p.Reason != "warehouse_unreachable" || len(p.Tables) != 0 {
		t.Fatalf("parsed = %+v, err = %v", p, err)
	}
}

// A block a Go program prints is cut out of its log and read back as it was
// written, whatever characters its message holds.
func TestBlock_IsReadBackAsItWasWritten(t *testing.T) {
	want := Result{SchemaVersion: SchemaVersion, Status: "error", Message: "Database Error\n  \"a\" < 'b' & ===", Failures: 1,
		UniqueID: "model.finance.a", Reason: "why"}
	log, block := Split("before\n" + Block(Result{Status: want.Status, Message: want.Message, Failures: 1, UniqueID: want.UniqueID, Reason: want.Reason}))
	if log != "before\n\n" {
		t.Errorf("the log keeps %q", log)
	}
	got, err := Parse([]byte(block))
	if err != nil || !reflect.DeepEqual(*got, want) {
		t.Errorf("got %+v, %v, want %+v", got, err, want)
	}
	if !strings.Contains(block, `< 'b' & ===`) {
		t.Errorf("the message is escaped for HTML, which hides a secret from the masking: %s", block)
	}
}

// An op's warnings travel in its block, whether the op failed or not, and a
// block with none has no list.
func TestParse_ReadsTheWarnings(t *testing.T) {
	for _, status := range []string{"success", "error"} {
		r, err := Parse([]byte(`{"schema_version":1,"status":"` + status + `","message":"","failures":0,"unique_id":"analytics.orders",` +
			`"op":"read_columns","columns":[{"name":"total","data_type":"numeric(7,2)","nullable":true}],"warnings":["orders.total: one","orders.code: two"]}`))
		if err != nil || !slices.Equal(r.Warnings, []string{"orders.total: one", "orders.code: two"}) {
			t.Errorf("%s: parsed = %+v, err = %v", status, r, err)
		}
	}
	if block := Block(Result{Status: "success"}); strings.Contains(block, "warnings") {
		t.Errorf("a block with no warning names the list: %s", block)
	}
}
