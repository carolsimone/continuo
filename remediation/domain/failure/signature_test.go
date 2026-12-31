package failure

import "testing"

func TestNormalizeSignatureStableAcrossReleases(t *testing.T) {
	// Same underlying error, two different candidate schemas (release ids).
	errA := `Database Error in model orders (models/orders.sql)
  column "custmer_id" does not exist
  compiled Code at target/run/proj/models/orders.sql
  schema "candidate_a1b2c3d4"`
	errB := `Database Error in model orders (models/orders.sql)
  column "custmer_id" does not exist
  compiled Code at target/run/proj/models/orders.sql
  schema "candidate_99887766"`

	sigA := NormalizeSignature(CategoryLogic, errA)
	sigB := NormalizeSignature(CategoryLogic, errB)
	if sigA != sigB {
		t.Fatalf("signatures differ across releases:\n A=%s\n B=%s", sigA, sigB)
	}
	if sigA == "" {
		t.Fatal("signature must not be empty")
	}
}

func TestNormalizeSignatureRowCountsCanonicalized(t *testing.T) {
	a := NormalizeSignature(CategoryTest, "Failure in test not_null_orders (got 14 results, configured to fail if != 0)")
	b := NormalizeSignature(CategoryTest, "Failure in test not_null_orders (got 9 results, configured to fail if != 0)")
	if a != b {
		t.Fatalf("row counts not canonicalized: a=%s b=%s", a, b)
	}
}

func TestNormalizeSignatureCategorySensitive(t *testing.T) {
	line := "something failed"
	if NormalizeSignature(CategoryLogic, line) == NormalizeSignature(CategoryTest, line) {
		t.Fatal("signature must incorporate category")
	}
}

// Two sibling models broken by one upstream change must sign identically, or
// the shared-upstream grouping in agent-remediation can never cluster them and
// the cause is repaired once per victim instead of once at the source.
//
// These are the verbatim messages an e2e release produced for ftable_v and
// ftable_w — two models with byte-identical bodies, both reading a column their
// shared ancestor had dropped. They differ only inside the statement Postgres
// echoes back after "LINE 1:", which names the relation being created.
func TestNormalizeSignatureIgnoresEchoedStatementContext(t *testing.T) {
	lineV := "column u.amount does not exist\n" +
		"LINE 1: ..._e2e_rem_up_b9c41909\".\"ftable_v\" AS (SELECT u.id, u.amount F...\n" +
		"                                                             ^"
	lineW := "column u.amount does not exist\n" +
		"LINE 1: ..._e2e_rem_up_b9c41909\".\"ftable_w\" AS (SELECT u.id, u.amount F...\n" +
		"                                                             ^"

	sigV := NormalizeSignature(CategoryLogic, lineV)
	sigW := NormalizeSignature(CategoryLogic, lineW)
	if sigV != sigW {
		t.Fatalf("two nodes failing on the same dropped column must share one signature:\n ftable_v=%s\n ftable_w=%s", sigV, sigW)
	}
	if sigV == "" {
		t.Fatal("signature must not be empty")
	}
}

// Cutting the echoed statement must not blur genuinely different failures into
// one signature: everything the database says before the line marker is the
// diagnosis, and it is what the signature has to keep distinguishing.
func TestNormalizeSignatureStillSeparatesDifferentErrors(t *testing.T) {
	missingColumn := "column u.amount does not exist\nLINE 1: ...\"ftable_v\" AS (SELECT u.id, u.amount F...\n     ^"
	missingRelation := "relation \"e2e_schema.wrong_name\" does not exist\nLINE 1: ...\"ftable_v\" AS (SELECT u.id, u.amount F...\n     ^"

	if NormalizeSignature(CategoryLogic, missingColumn) == NormalizeSignature(CategoryLogic, missingRelation) {
		t.Fatal("a missing column and a missing relation must not collapse onto one signature")
	}
}

// The diagnosis often names the offending token before the line marker
// ("syntax error at or near \"x\""). That part is the error, not echoed
// context, so it must survive and keep two different offenders apart.
func TestNormalizeSignatureKeepsDiagnosticBeforeTheLineMarker(t *testing.T) {
	nearSelect := "syntax error at or near \"select\"\nLINE 1: ...\"ftable_v\" AS (SELECT u.id F...\n     ^"
	nearFrom := "syntax error at or near \"from\"\nLINE 1: ...\"ftable_v\" AS (SELECT u.id F...\n     ^"

	if NormalizeSignature(CategoryLogic, nearSelect) == NormalizeSignature(CategoryLogic, nearFrom) {
		t.Fatal(`the token named in "at or near" precedes the line marker and must stay in the signature`)
	}
}

// Only a marker that opens its own line is the database's echoed statement.
// Trino states its position inline — "Query failed: line 5:8: <diagnosis>" —
// so an unanchored cut deleted the diagnosis itself and every Trino failure of
// one model signed identically, clustering unrelated faults into one fix.
func TestNormalizeSignatureKeepsAnInlineTrinoPosition(t *testing.T) {
	header := "Database Error in model ftable_v (models/ftable_v.sql)\n"
	missingColumn := header + "  Query failed: line 5:8: Column 'u.amount' cannot be resolved"
	badOperator := header + "  Query failed: line 5:8: '=' cannot be applied to varchar, integer"

	if NormalizeSignature(CategoryLogic, missingColumn) == NormalizeSignature(CategoryLogic, badOperator) {
		t.Fatal("a Trino diagnosis stated after an inline position marker must stay in the signature")
	}
}

// The same Trino fault hit by two sibling models must still collapse to one
// signature: the inline position is normalized like any other line/column
// number, so only the diagnosis text decides.
func TestNormalizeSignatureGroupsTheSameTrinoFaultAcrossNodes(t *testing.T) {
	forV := "Query failed: line 5:8: Column 'u.amount' cannot be resolved"
	forW := "Query failed: line 7:3: Column 'u.amount' cannot be resolved"

	if NormalizeSignature(CategoryLogic, forV) != NormalizeSignature(CategoryLogic, forW) {
		t.Fatal("the same Trino fault at two positions must share one signature")
	}
}

// dbt opens its message with the node that failed and closes it with that
// node's compiled file. Two sibling models broken by one upstream change differ
// in both, and must still sign identically: the names say which node failed, not
// why.
//
// The Trino and DuckDB messages have no "LINE n:" marker on a line of its own
// ahead of the closing line, so nothing else cuts that line.
func TestNormalizeSignatureIgnoresTheNodeDbtNames(t *testing.T) {
	for name, diagnosis := range map[string]string{
		"postgres": "  column u.amount does not exist\n" +
			"  LINE 13: SELECT u.id, u.amount FROM \"continuo\".\"_candidate_b9c41909\".\"ftable_u\" u\n" +
			"                        ^\n",
		"trino": "  TrinoUserError(type=USER_ERROR, name=COLUMN_NOT_FOUND, message=\"line 14:8: " +
			"Column 'u.amount' cannot be resolved\", query_id=20261231_115103_00023_abcde)\n",
		"duckdb": "  Binder Error: Table \"u\" does not have a column named \"amount\"\n",
	} {
		t.Run(name, func(t *testing.T) {
			messageOf := func(node string) string {
				return "Database Error in model " + node + " (models/" + node + ".sql)\n" + diagnosis +
					"  compiled code at /work/project/target/run/service_2/models/" + node + ".sql"
			}
			if NormalizeSignature(CategoryLogic, messageOf("ftable_v")) != NormalizeSignature(CategoryLogic, messageOf("ftable_w")) {
				t.Fatal("two nodes that failed for the same reason must share one signature")
			}
		})
	}
}

// dbt lists the node and the macros a failure came through under the message.
// The node is dropped there too, and the macros stay: they are part of the
// reason.
func TestNormalizeSignatureIgnoresTheNodeInDbtsCallStack(t *testing.T) {
	messageOf := func(node, macro string) string {
		path := "(models/" + node + ".sql)"
		return "Compilation Error in model " + node + " " + path + "\n" +
			"  'cents' is undefined\n" +
			"  \n" +
			"  > in macro " + macro + " (macros/" + macro + ".sql)\n" +
			"  > called by model " + node + " " + path
	}

	v := NormalizeSignature(CategoryLogic, messageOf("ftable_v", "to_cents"))
	if v != NormalizeSignature(CategoryLogic, messageOf("ftable_w", "to_cents")) {
		t.Fatal("two nodes that failed in the same macro must share one signature")
	}
	if v == NormalizeSignature(CategoryLogic, messageOf("ftable_v", "to_euros")) {
		t.Fatal("two failing macros must not collapse onto one signature")
	}
}

// A heading alone says nothing but the node's name, so the name stays: without
// it, every failure whose log ends at the heading would share one signature.
func TestNormalizeSignatureKeepsTheNodeOfAHeadingWithNoMessage(t *testing.T) {
	v := NormalizeSignature(CategoryLogic, "Database Error in model ftable_v (models/ftable_v.sql)")
	w := NormalizeSignature(CategoryLogic, "Database Error in model ftable_w (models/ftable_w.sql)")
	if v == w {
		t.Fatal("two headings with no message must not collapse onto one signature")
	}
}

// Dropping what dbt says about the node must keep the kind of error and the
// diagnosis.
func TestNormalizeSignatureKeepsTheErrorUnderDbtsHeading(t *testing.T) {
	const tail = "\n  compiled code at /work/project/target/run/service_2/models/ftable_v.sql"
	signatures := map[string]string{}
	for _, message := range []string{
		"Database Error in model ftable_v (models/ftable_v.sql)\n  column u.amount does not exist" + tail,
		"Database Error in model ftable_v (models/ftable_v.sql)\n  column u.price does not exist" + tail,
		"Runtime Error in model ftable_v (models/ftable_v.sql)\n  column u.amount does not exist" + tail,
	} {
		signature := NormalizeSignature(CategoryLogic, message)
		if other, taken := signatures[signature]; taken {
			t.Fatalf("different errors share one signature:\n%s\n%s", other, message)
		}
		signatures[signature] = message
	}
}
