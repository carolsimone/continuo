package deploycheck

import (
	"testing"
)

// declares is the first line of a file that declares the rule.
const declares = "One sentence per line, so git merges edits to different sentences.\n"

// sentenceFindingsIn runs the guard over a repository holding files and
// returns each finding as the line the test reports.
func sentenceFindingsIn(t *testing.T, files map[string]string) []string {
	t.Helper()
	found, err := checkOneSentencePerLine(trackedRepo(t, files))
	if err != nil {
		t.Fatal(err)
	}
	var lines []string
	for _, f := range found {
		lines = append(lines, f.String())
	}
	return lines
}

func TestOneSentencePerLine_TwoSentencesOnALineFailNamingFileLineAndRule(t *testing.T) {
	got := sentenceFindingsIn(t, map[string]string{
		"svc/AGENTS.md": declares + "# svc\nThe service reads a stream. It writes a table.\nIt keeps one line.\n",
	})
	assertFindings(t, got,
		`svc/AGENTS.md:3: a second sentence starts at "It writes a table."; this file declares "One sentence per line", so give it a line of its own`)
}

func TestOneSentencePerLine_EverySentenceEndOfALineIsNamed(t *testing.T) {
	got := sentenceFindingsIn(t, map[string]string{
		"AGENTS.md": declares + "Is it read? Yes! `go test` runs it.\n",
	})
	assertFindings(t, got,
		`AGENTS.md:2: a second sentence starts at "Yes! `+"`go test`"+` runs it."; this file declares "One sentence per line", so give it a line of its own`,
		`AGENTS.md:2: a second sentence starts at "`+"`go test`"+` runs it."; this file declares "One sentence per line", so give it a line of its own`)
}

func TestOneSentencePerLine_FileThatDoesNotDeclareTheRuleIsNotChecked(t *testing.T) {
	got := sentenceFindingsIn(t, map[string]string{
		"README.md":       "The service reads a stream. It writes a table.\n",
		"docs/STYLE.md":   "Write one sentence per line. Keep it short.\n",
		"svc/AGENTS.md":   "Prose that says One sentence per line mid-line. It is no declaration.\n",
		"svc/notes.txt":   "First. Second.\n",
		"other/AGENTS.md": declares + "One sentence.\n",
	})
	assertFindings(t, got)
}

func TestOneSentencePerLine_AbbreviationsDoNotEndASentence(t *testing.T) {
	got := sentenceFindingsIn(t, map[string]string{
		"AGENTS.md": declares +
			"Some stores, e.g. Postgres, keep rows.\n" +
			"A key names a table, i.e. A table of the run.\n" +
			"Runs, tasks, etc. Are stored.\n" +
			"Push vs. Pull is a choice, e.g. `go vet` first.\n",
	})
	assertFindings(t, got)
}

func TestOneSentencePerLine_CodeInBackticksDoesNotEndASentence(t *testing.T) {
	got := sentenceFindingsIn(t, map[string]string{
		"AGENTS.md": declares +
			"Run `make guards. Then CI` before you push.\n" +
			"A span of two backticks ``a `b. C` d`` stays code.\n" +
			"```sh\n" +
			"make guards. Then push.\n" +
			"```\n" +
			"~~~\n" +
			"First. Second.\n" +
			"~~~\n",
	})
	assertFindings(t, got)
}

func TestOneSentencePerLine_AFenceClosesOnlyAtItsOwnKind(t *testing.T) {
	got := sentenceFindingsIn(t, map[string]string{
		"AGENTS.md": declares +
			"~~~md\n" +
			"```\n" +
			"Still code. Not prose.\n" +
			"~~~\n" +
			"````md\n" +
			"```sh\n" +
			"Code. Too.\n" +
			"```\n" +
			"More code. Here.\n" +
			"````\n" +
			"Prose again. Checked.\n",
	})
	assertFindings(t, got,
		`AGENTS.md:12: a second sentence starts at "Checked."; this file declares "One sentence per line", so give it a line of its own`)
}

func TestOneSentencePerLine_MoreSpaceAndOpeningMarksStillStartASentence(t *testing.T) {
	got := sentenceFindingsIn(t, map[string]string{
		"AGENTS.md": declares +
			"It reads a stream.  It writes a table.\n" +
			"It reads a stream.\tIt writes a table.\n" +
			"Read it first. **Then** change it.\n" +
			"It runs. (Then it stops.)\n" +
			"It runs. [The docs](x) say so.\n" +
			"It ends.” Then more.\n" +
			"It ends. “Then” more.\n" +
			"It ends.’ Then more.\n" +
			"It ends. ‘Then’ more.\n",
	})
	assertFindings(t, got,
		`AGENTS.md:2: a second sentence starts at "It writes a table."; this file declares "One sentence per line", so give it a line of its own`,
		`AGENTS.md:3: a second sentence starts at "It writes a table."; this file declares "One sentence per line", so give it a line of its own`,
		`AGENTS.md:4: a second sentence starts at "**Then** change it."; this file declares "One sentence per line", so give it a line of its own`,
		`AGENTS.md:5: a second sentence starts at "(Then it stops.)"; this file declares "One sentence per line", so give it a line of its own`,
		`AGENTS.md:6: a second sentence starts at "[The docs](x) say so."; this file declares "One sentence per line", so give it a line of its own`,
		`AGENTS.md:7: a second sentence starts at "Then more."; this file declares "One sentence per line", so give it a line of its own`,
		`AGENTS.md:8: a second sentence starts at "“Then” more."; this file declares "One sentence per line", so give it a line of its own`,
		`AGENTS.md:9: a second sentence starts at "Then more."; this file declares "One sentence per line", so give it a line of its own`,
		`AGENTS.md:10: a second sentence starts at "‘Then’ more."; this file declares "One sentence per line", so give it a line of its own`)
}

func TestOneSentencePerLine_ASentenceMayOpenWithALowercaseName(t *testing.T) {
	got := sentenceFindingsIn(t, map[string]string{
		"run-controller/AGENTS.md": declares +
			"A check without a digest fails. run-controller refuses it.\n" +
			"It reads the table. continuo never builds it.\n" +
			"It reads the table. continuo's own copy is kept.\n" +
			"It reads the table. continuo’s own copy is kept.\n" +
			"Two read it. run-controller, catalog and others skip it.\n" +
			"A run is stored, e.g. run-controller keeps it.\n" +
			"It writes a row. continuous data is not a name.\n" +
			"It writes a row. e2e is a folder, not a component.\n" +
			"It reads it. catalog. Then it stops.\n" +
			"It runs. “continuo” stops.\n",
		"catalog/AGENTS.md":   "# catalog\n",
		"tests/e2e/AGENTS.md": "# e2e\n",
	})
	assertFindings(t, got,
		`run-controller/AGENTS.md:2: a second sentence starts at "run-controller refuses it."; this file declares "One sentence per line", so give it a line of its own`,
		`run-controller/AGENTS.md:3: a second sentence starts at "continuo never builds it."; this file declares "One sentence per line", so give it a line of its own`,
		`run-controller/AGENTS.md:4: a second sentence starts at "continuo's own copy is kept."; this file declares "One sentence per line", so give it a line of its own`,
		`run-controller/AGENTS.md:5: a second sentence starts at "continuo’s own copy is kept."; this file declares "One sentence per line", so give it a line of its own`,
		`run-controller/AGENTS.md:6: a second sentence starts at "run-controller, catalog and others skip it."; this file declares "One sentence per line", so give it a line of its own`,
		`run-controller/AGENTS.md:10: a second sentence starts at "catalog. Then it stops."; this file declares "One sentence per line", so give it a line of its own`,
		`run-controller/AGENTS.md:10: a second sentence starts at "Then it stops."; this file declares "One sentence per line", so give it a line of its own`,
		`run-controller/AGENTS.md:11: a second sentence starts at "“continuo” stops."; this file declares "One sentence per line", so give it a line of its own`)
}

func TestOneSentencePerLine_ANameThatStartsAnotherDoesNotHideIt(t *testing.T) {
	got := sentenceFindingsIn(t, map[string]string{
		"db/AGENTS.md":  declares + "It ends. dbt runs it.\n",
		"dbt/AGENTS.md": "# dbt\n",
	})
	assertFindings(t, got,
		`db/AGENTS.md:2: a second sentence starts at "dbt runs it."; this file declares "One sentence per line", so give it a line of its own`)
}

func TestOneSentencePerLine_FencesInListsAndQuotesAreCode(t *testing.T) {
	got := sentenceFindingsIn(t, map[string]string{
		"AGENTS.md": declares +
			"- A step:\n" +
			"      ```sh\n" +
			"      make guards. Then push.\n" +
			"      ```\n" +
			"> ```\n" +
			"> Quoted code. Here.\n" +
			"> ```\n" +
			"- ```sh\n" +
			"  make guards. Then push.\n" +
			"  ```\n" +
			"1. ~~~\n" +
			"   Numbered code. Here.\n" +
			"   ~~~\n" +
			"```a``` is code. Then prose.\n" +
			"Still prose. Checked.\n",
	})
	assertFindings(t, got,
		`AGENTS.md:15: a second sentence starts at "Then prose."; this file declares "One sentence per line", so give it a line of its own`,
		`AGENTS.md:16: a second sentence starts at "Checked."; this file declares "One sentence per line", so give it a line of its own`)
}

func TestOneSentencePerLine_AQuotedFenceEndsWithItsQuote(t *testing.T) {
	got := sentenceFindingsIn(t, map[string]string{
		"AGENTS.md": declares +
			"> ```\n" +
			"> Quoted code. Here.\n" +
			"Prose after the quote. Checked.\n",
	})
	assertFindings(t, got,
		`AGENTS.md:4: a second sentence starts at "Checked."; this file declares "One sentence per line", so give it a line of its own`)
}

func TestOneSentencePerLine_InlineCodeMaySpanALineBreak(t *testing.T) {
	got := sentenceFindingsIn(t, map[string]string{
		"AGENTS.md": declares +
			"Run `make\n" +
			"guards. Then` before you push.\n" +
			"\n" +
			"- An item with `an open\n" +
			"- item. Then` a second sentence.\n" +
			"A paragraph with `an open\n" +
			"\n" +
			"span. Then` a second sentence.\n",
	})
	assertFindings(t, got,
		`AGENTS.md:6: a second sentence starts at "Then`+"`"+` a second sentence."; this file declares "One sentence per line", so give it a line of its own`,
		`AGENTS.md:9: a second sentence starts at "Then`+"`"+` a second sentence."; this file declares "One sentence per line", so give it a line of its own`)
}

func TestOneSentencePerLine_AnInlineCodeSpanStopsAtTheEndOfItsParagraph(t *testing.T) {
	got := sentenceFindingsIn(t, map[string]string{
		"AGENTS.md": declares +
			"An open `span\n" +
			"> quoted. Then` a second sentence.\n" +
			"\n" +
			"An open `span\n" +
			"# A heading\n" +
			"heading. Then` a second sentence.\n" +
			"\n" +
			"An open `span\n" +
			"```\n" +
			"code\n" +
			"```\n" +
			"fence. Then` a second sentence.\n",
	})
	assertFindings(t, got,
		`AGENTS.md:3: a second sentence starts at "Then`+"`"+` a second sentence."; this file declares "One sentence per line", so give it a line of its own`,
		`AGENTS.md:7: a second sentence starts at "Then`+"`"+` a second sentence."; this file declares "One sentence per line", so give it a line of its own`,
		`AGENTS.md:13: a second sentence starts at "Then`+"`"+` a second sentence."; this file declares "One sentence per line", so give it a line of its own`)
}

func TestOneSentencePerLine_AnUnquotedLineContinuesTheQuotesParagraph(t *testing.T) {
	got := sentenceFindingsIn(t, map[string]string{
		"AGENTS.md": declares +
			"> Use `a\n" +
			"b` here. Then `c` more.\n",
	})
	assertFindings(t, got,
		`AGENTS.md:3: a second sentence starts at "Then `+"`c`"+` more."; this file declares "One sentence per line", so give it a line of its own`)
}

func TestOneSentencePerLine_ListMarkerIsNoSentenceEnd(t *testing.T) {
	got := sentenceFindingsIn(t, map[string]string{
		"AGENTS.md": declares +
			"1. Write the file.\n" +
			"  12. Run the check.\n" +
			"- A bullet.\n" +
			"> A quote.\n" +
			"> 1. A numbered step in a quote.\n" +
			"- 1. A nested step.\n" +
			">1. A step in a quote with no space.\n" +
			"## 1. Overview\n" +
			"### 1.2. Setup\n" +
			"## Step 1. Install\n" +
			"> ## A quoted heading. With a dot\n" +
			"> > ## A. B\n" +
			"> 1. Step one. Step two.\n",
	})
	assertFindings(t, got,
		`AGENTS.md:14: a second sentence starts at "Step two."; this file declares "One sentence per line", so give it a line of its own`)
}

func TestOneSentencePerLine_ClosingMarksAfterTheEndStillEndIt(t *testing.T) {
	got := sentenceFindingsIn(t, map[string]string{
		"AGENTS.md": declares + "**Read it first.** Then change it.\n",
	})
	assertFindings(t, got,
		`AGENTS.md:2: a second sentence starts at "Then change it."; this file declares "One sentence per line", so give it a line of its own`)
}

// Every tracked file that declares "One sentence per line" keeps it: no line
// holds a second sentence. A failure names the file, the line and where the
// second sentence starts.
func TestOneSentencePerLine(t *testing.T) {
	findings, err := checkOneSentencePerLine(repoRoot(t))
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range findings {
		t.Error(f)
	}
}

// A table row cannot be split over lines, so a row is no prose: the guard
// reads none of its cells, in a quote or after indentation too, while the prose
// around the table is checked.
func TestOneSentencePerLine_ATableRowIsNotChecked(t *testing.T) {
	got := sentenceFindingsIn(t, map[string]string{
		"AGENTS.md": declares +
			"Before the table. Then prose.\n" +
			"\n" +
			"| Name | What it does |\n" +
			"|---|---|\n" +
			"| `a` | Reads a stream. Writes a table. |\n" +
			"  | `b` | Indented. Row. |\n" +
			"> | `c` | Quoted. Row. |\n" +
			"\n" +
			"After the table. A second sentence.\n",
	})
	assertFindings(t, got,
		`AGENTS.md:2: a second sentence starts at "Then prose."; this file declares "One sentence per line", so give it a line of its own`,
		`AGENTS.md:10: a second sentence starts at "A second sentence."; this file declares "One sentence per line", so give it a line of its own`)
}

// Every Markdown file of the architecture pack declares the rule on the line
// under its title, so a new file of the pack cannot start with paragraphs on one
// line, and a declaration that only an example shows does not count.
func TestArchFilesWithoutTheRule_NamesEveryMarkdownFileThatDoesNotDeclareIt(t *testing.T) {
	root := trackedRepo(t, map[string]string{
		"docs/arch/a.md":            "# A\n" + declares + "\nText.\n",
		"docs/arch/components/b.md": "# B\n\nText.\n",
		"docs/arch/components/c.md": "# C\nProse that says One sentence per line mid-line.\n",
		"docs/arch/components/e.md": "# E\n\nThe rule reads:\n\n```text\n" + declares + "```\n",
		"docs/arch/components/f.md": "# F\n\n" + declares,
		"docs/arch/components/g.md": declares + "\nNo title.\n",
		"docs/arch/diagrams/d.html": "<p>Not Markdown.</p>\n",
		"docs/guide.md":             "# Outside the pack\n",
	})
	got, err := archFilesWithoutTheRule(root)
	if err != nil {
		t.Fatal(err)
	}
	assertFindings(t, got, "docs/arch/components/b.md", "docs/arch/components/c.md",
		"docs/arch/components/e.md", "docs/arch/components/f.md", "docs/arch/components/g.md")
}

// Every Markdown file of the architecture pack declares oneSentenceRule on the
// line under its title, so TestOneSentencePerLine checks it.
func TestEveryArchPackFileDeclaresOneSentencePerLine(t *testing.T) {
	missing, err := archFilesWithoutTheRule(repoRoot(t))
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range missing {
		t.Errorf("%s: this file of the architecture pack does not declare %q on the line under its title; put the line %q there",
			f, oneSentenceRule, oneSentenceRule+", so git merges edits to different sentences.")
	}
}
