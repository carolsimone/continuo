# continuo UI design guidelines

Forward-looking reference for any change in `ui/`. Describes the
design system as it stands once the
`2026-05-23-ui-button-and-layout-standardization` work has landed. If a
new page or component does not fit one of these patterns, add to the
system; do not invent a parallel one.

## Page shell

Every top-level route renders the same shell. No exceptions.

```jsx
<div className="page">
  <PageHeader actions={/* page-level badges */}>
    {/* the page's own identity: back link, title, status pill, chips */}
  </PageHeader>
  <main className="page-content">{/* full-width */}</main>
</div>
```

`PageHeader` (`ui/src/client/PageHeader.tsx`) renders the one header every
page shares:

```html
<header class="page-header">
  <a class="brand" href="/">◆ continuo</a>       <!-- h1-wrapped on the home page -->
  <span class="page-header__divider"></span>    <!-- only when the page has an identity -->
  ← Back   page-title   [STATUS]   ⚠ context chip
  <div class="page-actions">…actions…  <UserMenu /></div>
</header>
```

```css
.page         { min-height: 100vh; background: #f8f9fa; padding: 20px 24px; }
.page-header  { display: flex; flex-wrap: wrap; align-items: center;
                gap: 12px; row-gap: 8px;
                padding-bottom: 16px; margin-bottom: 16px;
                border-bottom: 1px solid #e2e8f0; }
.page-header__divider { width: 1px; height: 22px; background: #e2e8f0; flex-shrink: 0; }
.page-content {} /* full-width */
.page-content--readable { max-width: 960px; margin: 0 auto; }
```

Rules:

- The brand comes first on every page, in the same place, and links home.
  A back link never stands in for it: the page's own identity (back link,
  title, status pill, chips) follows the brand after `.page-header__divider`.
- The home page has no identity of its own — the brand is its title, so
  `PageHeader` wraps it in the `h1` (`brandAsTitle`) and draws no divider.
- `.page-actions` is right-aligned and always ends with the user menu, so
  sign-out is reachable from every page. Page-level badges (the home page's
  live badge) go in the `actions` slot before it.
- The row wraps on a narrow viewport (`flex-wrap: wrap`): `.page-actions`
  drops to its own line, the title shrinks and breaks (`min-width: 0;
  overflow-wrap: anywhere`) rather than widening the page, and the email is
  capped at 240px with an ellipsis. A header never makes the page scroll
  sideways; `ui/tests/client/styles-page-header-wrap.test.ts` pins this.
- Same top padding (20px) and side padding (24px) on every page.
- Use `.page-content--readable` only for list/feed pages where row width
  should stay scannable on wide monitors (e.g. the homepage schedule
  list). The shell itself stays full-width.
- The header bar separator (`border-bottom`) is always present; it
  anchors the page visually.

### Full-viewport surfaces

When a page's primary surface is spatial — a dependency graph, a map, a
canvas, a long timeline — it must fill the viewport height regardless
of the size of any secondary panel beside it. Empty secondary panels
must not shrink the primary surface.

Concretely: any multi-column layout container that hosts a spatial
primary surface anchors itself to the viewport instead of sizing to
content, and every column inside it stretches to that height.

```css
.detail-layout {
  display: flex;
  gap: 16px;
  min-height: calc(100vh - 160px); /* viewport minus page chrome */
  align-items: stretch;
}

.detail-right-col > .detail-card { flex: 1; min-height: 0; }
```

The `160px` chrome budget is the page padding + `.page-header` +
`.page-action-row` on DetailPage. Pages with different chrome should
keep the same pattern (viewport-anchored container + stretched
children) and adjust the offset.

### Direct manipulation outranks a background refresh

Spatial surfaces are usually fed by a poll, and their contents are
usually placed by a layout algorithm. Whenever the user can move, size
or reorder something on such a surface, that placement is **user state**
and the poll must not overwrite it. A layout recomputed from server data
applies to the elements the user has not touched; the ones they have
touched keep where they were put. Anything else silently discards
deliberate work seconds after it is done, and the surface reads as
broken rather than automatic.

This covers **how the surface is framed**, not just what sits on it.
Zoom and pan are placements too. An automatic fit exists to give a
sensible *starting* view; the moment the user zooms or pans, it has done
its job and must stop firing. Watch for the indirect triggers, which are
the ones that actually bite: a `ResizeObserver` re-fitting because a
neighbouring column changed height as data arrived, or a piece of state
that "arms" a fit for later so it lands seconds after the interaction
that caused it. Prefer a discriminator the framework already gives you —
a pointer/DOM event present on user-driven callbacks and absent on
programmatic ones — over trying to infer intent from the values.

Rules:

- Hold the user's placements in a map keyed by element id and overlay
  them on each recomputed layout, rather than trying to suppress the
  recomputation. The automatic layout stays correct for everything else,
  including elements that appear later.
- Pair it with a **`Reset layout`** `.btn--secondary` that drops every
  override, restores the automatic framing, and lets automatic behaviour
  resume. Render it only once there is something to reset — which
  includes the user having only re-framed the surface, with nothing
  moved — so the control does not sit dead in the chrome.
- An explicit reset is exempt from whatever suppression keeps automatic
  re-framing from yanking the view — the user asked for the default
  back, so give them all of it.
- Scope the overrides to the mounted surface unless the user asked for
  more. Placement that silently outlives a reload is its own surprise.

Opening a box on a schedule's latest graph is such a placement: the open
boxes survive the poll, and `Reset layout` closes them (see "Project
boxes").

## Buttons

One class for the shape, three variants, two orthogonal states. A split
button joins a `.btn` to a chooser (see "Split button").

```css
.btn            { display: inline-flex; align-items: center; gap: 6px;
                  padding: 4px 12px;
                  font-weight: 500; font-size: 12px; line-height: 1.4;
                  border-radius: 4px; border: 1px solid transparent;
                  background: #fff; color: #374151; cursor: pointer;
                  white-space: nowrap; text-decoration: none;
                  transition: background .15s, border-color .15s, color .15s; }

.btn--secondary { border-color: #d1d5db; }
.btn--primary   { background: #4338ca; border-color: #4338ca; color: #fff; }
.btn--danger    { border-color: #fca5a5; color: #dc2626; }

.btn.is-loading { opacity: .6; cursor: progress; }
.btn.is-success { color: #16a34a; border-color: #86efac; }
.btn:disabled   { opacity: .4; cursor: not-allowed; }
```

Variant rules:

- **`btn--secondary`** is the default. Use it for almost everything:
  Start run, Rerun, Update Graph, Cancel-in-a-dialog.
- **`btn--primary`** only for the single confirming action inside a
  modal (e.g. the `Rerun` button in the Rerun dialog).
- **`btn--danger`** for destructive actions (Cancel an active run).
- Never inline `<button style="…">` or introduce a new `.foo-btn` class.
  If a new use case appears, add it to this file first.
- **`btn--icon`** is a square, icon-only `.btn` for an action on an element
  too small for a labelled button: the `▶` that runs a dormant node on the
  graph (see "Nodes of no schedule"), and the `×` that clears the selection
  in the `Selected node` card (see "Project boxes"). It holds one glyph, its
  `aria-label` and `title` name the action (`Run orders`, `Run orders by
  hand`, `Clear selection`), and it
  takes the same `.is-loading` / `.is-success` states, with the glyph
  unchanged since there is no room for words.

  ```css
  .btn--icon { justify-content: center; flex-shrink: 0; width: 20px; height: 20px;
               padding: 0; font-size: 9px; line-height: 1; }
  ```
- **`btn--compact`** is a small labelled `.btn` for one of many short
  choices in a list, such as the nodes the `Selected node` card lists (see
  "Project boxes"). It changes only the padding and the font size.

  ```css
  .btn--compact { padding: 1px 6px; font-size: 11.5px; }
  ```
- A surface the user clicks as a whole keeps its own class instead of
  `.btn`, because it is a panel, not an action button: a closed project box
  (`button.rows-box`) and the folded Past Runs bar (`.past-runs-bar`, see
  "Project boxes").

State rules (apply to every action button without exception):

| State | Label | Class |
|---|---|---|
| idle | `▶ Start run` / `Update Graph` / `↺ Rerun` / `↪ Rebase onto live release` (`Start run`, with no glyph, in a split button) | `.btn .btn--secondary` |
| loading | `Starting…` / `Updating…` | adds `.is-loading`, disabled |
| success (~3s) | `Started` / `Updated` / `Reran` / `Rebased` | adds `.is-success` |

- **No checkmarks** in the success label. The green colour IS the cue.
- **Past-tense single word** for success. Not "✓ Rerun started".
- **No separate text feedback element** next to a button to say "✓
  started". The button colour says it.
- Success state reverts to idle after ~3s (same timeout the homepage
  Update Graph already uses).
- Errors do NOT live next to the button as inline text. They render
  below the action row as an `.info-strip--error` (see below).
- **Greyed out, not hidden.** An action of the schedule page's action row
  (`.page-action-row`) that cannot act on what the page shows stays in the
  row, disabled, and its hover `title` says why in one sentence: `Nothing to
  rerun: every node of this run succeeded`, `A newer run has ended. Rerun only
  the latest run`, `This run is already on the live release`, `A run is
  already active`. An enabled one's `title` says what the press does. So the
  operator always sees that the action exists and what it waits for. The
  schedule card's run control follows its own rule (see "One run control at a
  time").

### Split button

An action and, joined to its right edge, the native `<select>` that chooses
its variant. The schedule card's `Start run ⌄` is the reference: the same
two steps as a labelled select and a button, in under half the width, and on a
list the word `Operation` is not repeated on every row.

```jsx
<div className="btn-group">
  <button type="button" className="btn btn--secondary" title="Start a manual run of the whole schedule">Start run</button>
  <label className="btn btn--secondary btn--caret" title="Operation">
    <span className="sr-only">Operation</span>
    <select value={operation} onChange={…}>
      <option value="run">Run</option>
      <option value="test">Test</option>
      <option value="build">Build</option>
    </select>
    <svg className="btn__ico" width="8" height="5" viewBox="0 0 8 5" aria-hidden="true">
      <path d="M1 1l3 3 3-3" fill="none" stroke="currentColor" strokeWidth="1.25" strokeLinecap="round" strokeLinejoin="round" />
    </svg>
  </label>
</div>
```

```css
.btn-group        { display: inline-flex; }
.btn-group > .btn:first-child { border-top-right-radius: 0; border-bottom-right-radius: 0; }
.btn-group > .btn:last-child  { margin-left: -1px; border-top-left-radius: 0; border-bottom-left-radius: 0; }
.btn--caret       { position: relative; justify-content: center; width: 28px;
                    padding-left: 0; padding-right: 0; color: #6b7280; }
.btn--caret > select { position: absolute; inset: 0; width: 100%; height: 100%;
                       opacity: 0; cursor: pointer; }
.btn-group > .btn:focus-visible,
.btn--caret:has(select:focus-visible) { outline: 2px solid #a5b4fc; outline-offset: 1px; }
.btn--caret:where(:has(select:disabled)) { opacity: .4; pointer-events: none; }
```

Rules:

- One selector per page stays a labelled `.form-field` (the node page). A
  selector repeated on every item of a list is a split button.
- The chooser is the native control, spread invisibly over a chevron, so a click
  opens the browser's own menu. Never a custom dropdown.
- The button's label follows the choice (`Start test`), so the chosen variant
  is always on screen. A variant that needs explaining before it runs does not
  belong in a split button.
- The label is `.sr-only` beside the control, and the same word is the `title`
  on the chooser, because nothing else names it.
- The chooser is at least 28px wide, and joined by a single divider, because the
  action beside it may have no confirmation.
- While the action is in flight or showing its success, both halves are disabled
  and carry the same `.is-loading` or `.is-success`. The `:where()` keeps the
  disabled rule's specificity low, so those states read the same on both.
- `opacity: 0` hides a select's own focus ring and disabled look, so both sit on
  the label.
- Tab reaches the action first, then the chooser. On Windows and Linux, arrow
  keys on the chooser change the value without opening the menu; the button's
  label shows the new choice.

## Info-strips

One class, four colour variants. Used for any persistent or transient
status notice (drift warnings, past-run banners, error messages, info
hints inside dialogs).

```css
.info-strip          { display: flex; align-items: center; gap: 8px;
                       padding: 7px 12px; border-radius: 6px;
                       font-size: 12px; border: 1px solid transparent; }
.info-strip__icon    { flex-shrink: 0; font-size: 13px; }
.info-strip__action  { margin-left: auto; }  /* optional .btn slot */

.info-strip--warning { background: #fef3c7; border-color: #fde68a; color: #92400e; }
.info-strip--error   { background: #fef2f2; border-color: #fca5a5; color: #dc2626; }
.info-strip--info    { background: #eef2ff; border-color: #c7d2fe; color: #4338ca; }
.info-strip--neutral { background: #f3f4f6; border-color: #e5e7eb; color: #374151; }
```

When in doubt:

- **warning** = something the user should know but the system is still
  functioning (drift, viewing a past run, fresh image not yet
  rolled out).
- **error** = a request just failed.
- **info** = neutral context (e.g. tooltip-ish in-page hint).
- **neutral** = unknown / no signal yet.

Compact inline use is allowed (e.g. drift chip in the topbar — same
class, just sitting in a flex row).

Strips that follow one another under a page's header keep a gap of 8px
(`.page > .info-strip + .info-strip`).

A strip that lists several facts of one kind (the release check warnings of
a release) takes `.info-strip--list` beside its variant: the first line says
how many there are and what they mean, and an `.info-strip__list` under it
holds one line each, its name in `.info-strip__id`. Both sit in one
`.info-strip__body`. A long list scrolls inside the strip, so it never pushes
the page's own content away, and a long name breaks, so it never makes the
page wider:

```css
.info-strip--list { align-items: flex-start; }
.info-strip__body { flex: 1; min-width: 0; overflow-wrap: anywhere; }
.info-strip__list { margin: 4px 0 0; padding: 0; list-style: none;
                    max-height: 220px; overflow: auto; }
.info-strip__list > li + li { margin-top: 4px; }
.info-strip__id   { margin-right: 8px; font-weight: 600;
                    font-family: 'SF Mono', 'Fira Mono', monospace; }
```

For chip-style usage (drift warning, release, etc.), apply the
`.info-strip--inline` modifier in addition to the variant class:

```css
.info-strip--inline { padding: 2px 8px; font-size: 11px; }
```

Example: `<span className="info-strip info-strip--info info-strip--inline">topology v12</span>`.

## Action layout in topbars

When a page has more than two action buttons in its header:

```
Row 1: identity   ◆ continuo │ ← Back  page-title  [STATUS]  ⚠ context chip     user menu
Row 2: actions                                        [Action]  [Action]  [Action]
```

- Identity row is `PageHeader`: the brand, then back navigation, page
  title, status pill, *compact* info-strips (chips), then the user menu.
- A run that failed without a failed task says why in an inline
  `.info-strip--error` right after its status pill: `failed: stalled`,
  `failed: empty selection`, `failed: invalid node type`
  (`runFailureLabel`). A run whose task failed shows no such chip.
- A node page's task-timeout chip is `.info-strip--neutral` and always names
  the length and its source: `task timeout 8 h · declared` or
  `task timeout 24 h · install default`.
- Action row sits below it, right-aligned, containing only `.btn`
  elements.
- Errors from any action button render full-width directly below row 2
  as an `.info-strip--error`.
- If you find yourself wanting four or more buttons in the action row,
  collapse the closely-related ones into a single button that opens a
  modal with the choice.

## Modals

- Reuse the existing `.dialog-overlay` + `.dialog` shell. Dialog header
  uses `.dialog-title`. Dialog buttons MUST be `.btn` — no
  `.dialog-btn--*` siblings.
- Confirmation modals (e.g. the Rerun and Rebase dialogs) have:
  - Optional context info-strip at the top (e.g. drift warning).
  - Option rows — radio choices, or a checkbox for an on/off setting —
    each with a short description (see "Option rows").
  - Optionally, what the confirming verb will touch, as a preview list
    (see "Preview list").
  - Status strips (loading, a failed request) directly above the footer,
    next to the button they explain.
  - Footer: `Cancel` (`.btn--secondary`) on the left, the confirming
    verb (`.btn--primary`) on the right, with the standard
    `.is-loading` (e.g. `Rerunning…`; both buttons disabled while the
    request is in flight) and `.is-success` states. Escape and an overlay
    click close the modal unless its request is in flight.
- The confirming verb is the action the modal performs (`Rerun`,
  `Cancel run`, `Start run`). Not "OK" or "Submit".
- The `.dialog` is 360px by default. A picker/list dialog that needs more
  room uses the `.dialog--wide` modifier (480px); it still caps at
  `calc(100vw - 32px)` so it never overflows a narrow viewport. Do not
  hand a dialog a bespoke width. A `.dialog--wide` also caps its height at
  `calc(100vh - 32px)` and scrolls inside, so a list-carrying dialog never
  pushes its footer off a short viewport:

  ```css
  .dialog--wide { width: 480px; max-height: calc(100vh - 32px); overflow-y: auto; }
  ```
- A muted one-line explanation directly under the `.dialog-title` uses
  `.dialog-subtitle` (12px gray). One line; longer guidance is an
  `.info-strip` instead.

### Release pick list

A **select-to-act** list inside a modal: each row is the action (clicking
it commits the choice and closes), so the footer carries only `Cancel` —
there is no confirming verb. The release picker (`RunSourcePickerDialog`,
opened by `Run on an older release`) is the reference: it collapses a node's
runs into the distinct images it can be re-run with — one row per
`image_tag` — and picking one runs the node
on the release of that image's most-recent terminal run.

```jsx
<div className="section-header">
  <div className="section-header__main">
    <span className="section-header__title">Images</span>
    <span className="section-header__count">8</span>
  </div>
  <div className="section-header__sub">35 runs total</div>
</div>
<ul className="pick-list">
  <li>
    <button type="button" className="pick-row" onClick={() => onPick(id)}>
      <span className="pick-row__main">
        <span className="pick-row__id">dfee104</span>
        <span className="pill-sm pill-sm--succeeded">succeeded</span>
      </span>
      <span className="pick-row__meta">
        <span>2 runs</span><span className="pick-row__sep">·</span>
        <span>last 11 Sep 2026</span>
      </span>
    </button>
  </li>
</ul>
```

```css
.pick-list { list-style: none; margin: 0; padding: 0; display: flex;
             flex-direction: column; gap: 4px;
             max-height: min(52vh, 420px); overflow-y: auto; }
.pick-row  { width: 100%; display: flex; flex-direction: column; gap: 4px;
             padding: 8px 10px; border: 1px solid #e2e8f0; border-radius: 6px;
             background: #fff; text-align: left; cursor: pointer; font: inherit; }
.pick-row:hover { background: #f8f9fa; border-color: #c7d2fe; }
.pick-row__id   { font-family: 'SF Mono', 'Fira Mono', monospace; font-size: 12.5px;
                  font-weight: 600; color: #111827; }
.pick-row__meta { font-size: 11.5px; color: #6b7280; font-variant-numeric: tabular-nums; }
```

Rules:

- The list scrolls inside its own `max-height` region so a long history
  stays inside the dialog instead of pushing the title and `Cancel` off
  the viewport. This bounded scroll is the whole point of the pattern.
- Precede the list with a `.section-header` whose count is the number of
  rows and whose sub-line counts what they roll up (e.g. `35 runs total`).
- Each row is a `.pick-row` button — the whole row is the click target,
  keyboard-operable for free. The primary line pairs a monospace
  identifier (`.pick-row__id`) with the rolled-up status `pill-sm`; a
  muted `.pick-row__meta` line follows, its facts separated by
  `.pick-row__sep` (`·`), never punctuation inside the text. A meta fact
  that is only sometimes known (e.g. a completion time on an in-flight
  run) is simply absent, never an empty label.
- Empty state is an `.info-strip--neutral`, not a bare paragraph.

### Preview list

The **read-only** sibling of the release pick list: a list inside a
modal that names what the confirming verb will touch, so the user can
judge it before confirming. Rows are facts, not choices — nothing happens
on click, and the footer keeps its confirming verb. The Rebase dialog is
the reference: as it opens it previews the rebase —
how many nodes will run and why — and lists the changed nodes upstream of
the failure ("Changed upstream").

```jsx
<section className="preview-section">
  <div className="section-header">
    <div className="section-header__main">
      <span className="section-header__title">Will run</span>
      <span className="section-header__count">41</span>
    </div>
    <div className="section-header__sub">of 2,000 nodes · 1,959 inherited</div>
  </div>
  <span className="preview-facts preview-facts--summary">
    <span>3 failed or skipped</span><span className="preview-facts__sep">·</span>
    <span>1 new</span><span className="preview-facts__sep">·</span>
    <span>2 changed upstream</span><span className="preview-facts__sep">·</span>
    <span>35 downstream</span>
  </span>
</section>

<section className="preview-section">
  <div className="section-header">
    <div className="section-header__main">
      <span className="section-header__title">Changed upstream</span>
      <span className="section-header__count">2</span>
    </div>
  </div>
  <ul className="preview-list">
    <li className="preview-row">
      <span className="preview-row__main">
        <span className="nodes-group-dot" style={{ background: accent }} />
        <span className="preview-row__id" title="core.stg.orders">stg.orders</span>
      </span>
      <span className="preview-facts">
        <span>+18 downstream</span><span className="preview-facts__sep">·</span>
        <span>last run 4m 12s</span>
      </span>
    </li>
  </ul>
</section>
```

Past twelve rows the list groups them by project; each group is one
`li.preview-group` holding a header and, while open, its rows:

```jsx
<li className="preview-group">
  <div className="nodes-group-header preview-group__header"
       role="button" tabIndex={0} aria-expanded={isOpen}>
    <span className="nodes-group-chevron">▸</span>
    <span className="nodes-group-dot" style={{ background: accent }} />
    <span className="nodes-group-name">core</span>
    <span className="nodes-group-count">9</span>
  </div>
  {isOpen && <ul className="preview-group__rows">{/* .preview-row … */}</ul>}
</li>
```

The list, the row box and the row's text share their rules with the
release pick list by selector grouping — one declaration block per
shared rule, never a copy. Only what differs is declared apart: a pick
row's button behaviour (`cursor`, `:hover`, `:focus-visible`), each
list's height, and the preview's own section, summary and group rules.

```css
.pick-list, .preview-list   { list-style: none; margin: 0; padding: 0; display: flex;
                              flex-direction: column; gap: 4px; overflow-y: auto; }
.pick-list                  { max-height: min(52vh, 420px); }
.preview-list               { max-height: min(32vh, 280px); }
.pick-row, .preview-row     { display: flex; flex-direction: column; gap: 4px;
                              padding: 8px 10px; border: 1px solid #e2e8f0;
                              border-radius: 6px; background: #fff; }
.pick-row__main, .preview-row__main { display: flex; align-items: center; gap: 8px; }
.pick-row__id, .preview-row__id     { font-family: 'SF Mono', 'Fira Mono', monospace;
                                      font-size: 12.5px; font-weight: 600; color: #111827; }
.pick-row__meta, .preview-facts     { font-size: 11.5px; color: #6b7280;
                                      font-variant-numeric: tabular-nums; }
.pick-row__sep, .preview-facts__sep { color: #cbd5e1; }
.preview-section            { display: flex; flex-direction: column; gap: 8px; }
.preview-facts--summary     { padding: 0 16px; font-size: 12px; }
.preview-group__header      { padding: 7px 10px; border-radius: 6px; background: #f8fafc;
                              cursor: pointer; }
.preview-group__header:hover { background: #f1f5f9; }
.preview-group__rows        { list-style: none; margin: 4px 0 0; padding: 0 0 0 18px;
                              display: flex; flex-direction: column; gap: 4px; }
```

Rules:

- The list scrolls inside its own `max-height` region, as `.pick-list`
  does. It is shorter than a pick list because it shares its dialog with
  option rows and counts; the dialog is a `.dialog--wide`, which itself
  scrolls when a short viewport cannot hold it.
- Rows are **not buttons**: a `.preview-row` is an `<li>` with no hover
  state, no pointer cursor and no click handler. If picking a row is the
  action, use the release pick list instead.
- Precede the list with a `.section-header`: its title names what the
  rows are, its count pill is the number of rows, and its sub-line
  qualifies them when needed (e.g. `Left out of this rebase` when an
  option leaves them out, so the list never reads as "will run").
- A totals section ("Will run") states its total in the count pill and
  what it is out of in the sub-line; a breakdown of the same total is one
  `.preview-facts--summary` line directly under the header, never a
  second sub-line. A count that is zero is left out of the breakdown.
- Each row: the project accent dot (`.nodes-group-dot`, colour from the
  page's own `buildProjectColors` map so a project is painted as
  everywhere else on the page, slate `#94a3b8` for a project the page
  does not show — the sanctioned style exception, see Project accent
  colors), then the monospace identifier (`.preview-row__id`, ellipsised,
  with the full id in `title`). A muted `.preview-facts` line follows,
  its facts separated by `.preview-facts__sep` (`·`), never punctuation
  inside the text. Numbers carry thousands separators (`2,000`); a
  duration uses `formatDuration`, and a sub-second one reads `<1s`.
- A fact that is not known (the duration of a node that never succeeded)
  is absent, never an empty label or a dash; a row with no known fact
  has no facts line.
- Past twelve rows, rows group under collapsible per-project headers,
  sorted by project name and collapsed by default. The header is the
  Grouped table rows header (`.nodes-group-header`: accent dot, project
  name, `.nodes-group-count`) with a chevron of its own before the dot
  (`.nodes-group-chevron`). It is no table row and holds only text, so the
  whole header is the button (`role="button"`, `tabIndex={0}`, Enter/Space,
  `aria-expanded`). There is no rolled-up status pill: preview
  rows carry no status.
- Empty state: no section at all when an empty list would say nothing the
  counts above have not said; otherwise an `.info-strip--neutral`.
- While a preview that an explicit action started loads (the modal
  opening, a click on an option), an `.info-strip--neutral` says so and
  the confirming verb is disabled; a failed preview is an
  `.info-strip--error` and the confirming verb stays disabled until a
  preview arrives. A preview that follows a field the operator types has
  no loading strip (see "Dialog fields"), and the region that holds its
  `.preview-section` (`.dialog-live`, `aria-live="polite"`) is in the dialog
  from the start, empty and taking none of the dialog's gap (`:empty` takes
  it back), because a live region inserted together with its content is not
  reliably announced. A reload (an option changed)
  keeps the last preview on screen until the next one replaces it, so the
  option the user just clicked does not move. When the confirmation is
  refused because what was previewed is no longer true, the modal previews
  again and says so in an `.info-strip--warning`.

A row that is one fact and its value — a date and a time in the cron
dialog's "Next runs" — sits on one line: `.preview-row--line` lays the row
out as a row, the fact on the left and its value (`.preview-facts`) on the
right, with no identifier or accent dot.

```jsx
<li className="preview-row preview-row--line">
  <span>Wed 28 Oct 2026</span>
  <span className="preview-facts">01:00</span>
</li>
```

```css
.preview-row--line { flex-direction: row; align-items: center; justify-content: space-between;
                     padding: 6px 10px; font-size: 12px; color: #111827; }
```

### Option rows

A choice inside a modal — one of several radio choices, or an on/off
checkbox — is a `.rerun-mode-option` row: the control, a bold title, and
one muted line saying what the option does. The whole row is the label,
so clicking anywhere on it toggles the control.

```jsx
<label className="rerun-mode-option">
  <input type="checkbox" checked={include} onChange={…} />
  <span className="rerun-mode-option__title">Include changed upstream nodes</span>
  <span className="rerun-mode-option__desc">
    Unchecked, only the failed part re-runs; a failure caused by one of these changes fails again
  </span>
</label>
```

```css
.rerun-mode-option { display: grid; grid-template-columns: auto 1fr;
                     grid-template-rows: auto auto; column-gap: 10px; row-gap: 2px;
                     padding: 10px 12px; border: 1px solid #e2e8f0; border-radius: 6px;
                     cursor: pointer; }
.rerun-mode-option:hover { background: #f8fafc; }
.rerun-mode-option > input[type="radio"],
.rerun-mode-option > input[type="checkbox"] { grid-row: 1 / span 2; align-self: center; }
.rerun-mode-option__title { font-size: 13px; font-weight: 600; color: #0f172a; }
.rerun-mode-option__desc  { font-size: 12px; color: #475569; }
```

Rules:

- Radios for mutually exclusive choices, a checkbox for one setting that
  is on or off. Never a toggle switch or a custom control.
- The title is a short noun phrase or imperative ("Include changed
  upstream nodes"); the description is one line and says
  what happens, including what is lost when the option is off.
- A checkbox defaults to the choice most users want (the Rebase
  dialog includes changed upstream nodes by default). An option that
  changes what a preview list shows previews again when it changes.
- Show a checkbox only when it changes something: the Rebase
  dialog hides "Include changed upstream nodes" when nothing upstream
  changed.

### Dialog fields

A labelled text input or select inside a modal is a `.dialog-field`: the
label, the native control, and optional muted lines under the control. It
shares its typography with `.dialog-label` (the label that wraps its
control, as in the cancel dialog) by selector grouping; use `.dialog-field`
when the label is tied by `htmlFor` or the field carries lines under its
control.

```jsx
<div className="dialog-field">
  <label htmlFor="cron">Cron</label>
  <input id="cron" className="dialog-input dialog-input--mono" aria-invalid={refused || undefined}
         aria-describedby={refused ? 'cron-hint cron-words cron-refusal' : 'cron-hint cron-words'} />
  <span className="dialog-field__hint" id="cron-hint">minute · hour · day of month · month · day of week</span>
  <span className="dialog-field__words" id="cron-words" aria-live="polite">every day at 01:00</span>
</div>
{refused && <div className="info-strip info-strip--error" id="cron-refusal" role="alert">…</div>}
```

```css
.dialog-label, .dialog-field { display: flex; flex-direction: column; gap: 5px;
                               font-size: 12px; font-weight: 600; color: #475569; }
.dialog-input, .dialog-select, .dialog-textarea { padding: 7px 10px; border: 1px solid #e2e8f0;
                               border-radius: 6px; font-size: 13px; color: #1e293b; }
.dialog-input--mono          { font-family: 'SF Mono', 'Fira Mono', monospace; }
.dialog-input[aria-invalid="true"] { border-color: #fca5a5; background: #fffafa; }
.dialog-field__hint          { font-size: 11px; font-weight: 400; color: #94a3b8; }
.dialog-field__words         { font-size: 12px; font-weight: 400; color: #374151; }
.dialog-field__words:empty   { margin-top: -5px; }  /* the field's gap, taken back */
```

Rules:

- One label and one native control per field. An optional field says so
  in its placeholder (`Optional`), not in its label.
- `--mono` is for a value a parser reads (a cron), never for prose.
- The hint names the format the field expects, on one line; the words line
  says what the value means, in the server's words, and is empty until the
  server has read the value. It is a polite live region (`aria-live`) that
  is in the page from the start, so its first answer is announced; empty, it
  takes no room (`:empty` takes the field's gap back; never `display: none`,
  which drops the region from the accessibility tree).
- A field the server reads is previewed as the operator types, 300 ms after
  the last change. The previous answer stays on screen while the next one
  loads (no loading strip, which would flash at every keystroke; the
  "Preview list" rule of a loading strip is for previews an explicit action
  started), an answer for an older value never replaces a newer one, and
  the confirming verb is disabled until the preview of the value as typed
  has come back.
- A value the server refused sets `aria-invalid` on its control and shows
  the server's message in an `.info-strip--error` with `role="alert"`; the
  confirming verb is disabled. The control's `aria-describedby` names the
  hint, the words line and, while it is shown, that strip, so a screen
  reader reads the refusal with the field.
- In a dialog that previews a field the operator types (the cron dialog),
  the other failure strips (a refused save, a change made by someone else)
  are `role="alert"` too. When a request ends and the dialog stays open,
  focus goes back to the first field if it was inside the dialog when the
  request started and a disabled control dropped it; focus that moved
  elsewhere stays there. The dialogs that confirm an action (cancelling a
  run, opening a fix PR) keep their error strips as they are.

### Remove row

An action that undoes what an edit dialog edits — `Remove cron` — is not a
way of confirming the edit, so it does not sit in the footer beside the
confirming verb. It has a row of its own above the footer, set apart by a
top rule, with one muted line saying what is left once it is done.

```jsx
<div className="dialog-remove-row">
  <button type="button" className="btn btn--danger">Remove cron</button>
  <span className="dialog-remove-row__note">daily then runs only when someone starts it.</span>
</div>
```

```css
.dialog-remove-row       { display: flex; align-items: center; gap: 10px;
                           padding-top: 12px; border-top: 1px solid #f1f5f9; }
.dialog-remove-row > .btn { flex-shrink: 0; }
.dialog-remove-row__note { min-width: 0; font-size: 11.5px; color: #6b7280; }
```

Rules:

- `.btn--danger`, with the standard loading and success states
  (`Removing…`, `Removed`); the dialog closes once it succeeds. The note
  sits beside the button and wraps its own text when it is long.
- It asks for no second confirmation: its own row and its note are the
  safeguard, and what it removes can be added again.
- Only an edit of something that exists has a remove row; an add dialog has
  none.
- Status strips (a refused request, a stale version) sit above the remove
  row, so the footer stays the dialog's last row.

## Section headers

Used as the leading row of any `.detail-card` or any content section
inside `.page-content`. One markup pattern for every page.

```jsx
<div className="section-header">
  <div className="section-header__main">
    <span className="section-header__title">Node history</span>
    <span className="section-header__count">13</span>
  </div>
  <div className="section-header__sub">75% succeeded · median 8.000s (last 10 succeeded runs)</div>
</div>
```

```css
.section-header              { padding: 10px 16px; border-bottom: 1px solid #f1f5f9; }
.section-header__main        { display: flex; align-items: center; gap: 8px; }
.section-header__title       { font-size: 11px; font-weight: 700; color: #94a3b8;
                               text-transform: uppercase; letter-spacing: 0.7px; }
.section-header__count       { background: #f1f3f5; color: #555; font-size: 11px;
                               padding: 1px 7px; border-radius: 999px; font-weight: 500; }
.section-header__sub         { font-size: 12px; color: #6b7280; margin-top: 2px; }
```

Rules:

- Count pill is optional. Use it whenever the section contains a
  countable collection (cards, rows, runs). Omit when the content is
  a single artifact (one graph, one form).
- Sub-line is optional. Use for one short metadata string. Never put
  actions in the sub-line — actions go in their own right-aligned
  slot containing only `.btn` elements.
- A header with actions adds `.section-header--with-actions` (a flex row
  with less vertical padding, so a `.btn` keeps the header's height) and
  puts the buttons in `.section-header__actions` after
  `.section-header__main`: `Hide ›` on Past Runs, `×` on the `Selected
  node` card.

  ```jsx
  <div className="section-header section-header--with-actions">
    <div className="section-header__main">
      <span className="section-header__title">Past Runs</span>
      <span className="section-header__count">12</span>
    </div>
    <div className="section-header__actions">
      <button className="btn btn--secondary" title="Hide Past Runs">Hide ›</button>
    </div>
  </div>
  ```
- The existing `.detail-card-header` class is a back-compat alias for
  the title styling and is still allowed on card headers that have
  no count or sub-line.

## Tabs

Two scales: **page-level** tabs live directly under `.page-header`;
**panel-level** tabs live inside a `.detail-card` and replace the
section header on cards that host multiple peer panels.

```jsx
<nav className="tabs" role="tablist">
  <a className="tabs__tab tabs__tab--active" role="tab" aria-selected="true">
    Runs <span className="tabs__count">3</span>
  </a>
  <a className="tabs__tab" role="tab" aria-selected="false">
    Topology <span className="tabs__count">3</span>
  </a>
</nav>
```

```css
.tabs                  { display: flex; gap: 24px; border-bottom: 1px solid #e2e8f0;
                         margin-bottom: 16px; }
.tabs__tab             { padding: 10px 0; font-size: 13px; color: #6b7280;
                         border-bottom: 2px solid transparent; cursor: pointer;
                         display: inline-flex; align-items: center; gap: 8px;
                         text-decoration: none; }
.tabs__tab--active     { color: #111827; border-bottom-color: #111827; font-weight: 500; }
.tabs__count           { background: #f1f3f5; color: #555; font-size: 11px;
                         padding: 1px 7px; border-radius: 999px; font-weight: 500; }
.tabs__tab--active .tabs__count { background: #111827; color: #fff; }

.tabs--panel           { padding: 0 16px; border-bottom-color: #f1f5f9; }
.tabs--panel .tabs__tab { padding: 10px 0; font-size: 12px; }
```

Rules:

- Active state is the inverted-pill + dark underline + 500-weight
  label. Inactive tabs are gray with a transparent underline.
- Labels are short nouns (`Runs`, `Topology`, `Nodes`, `Past Runs`).
  No verbs, no icons, no truncation.
- A tab is a real link (`<Link>` in `Tabs.tsx`) to the page's own address with
  that tab in it, so a ⌘- or Ctrl-click opens the tab in a new browser tab. It
  passes on the navigation state the page was opened with.
- Active tab is encoded in the URL. Use `?tab=<slug>` for page-level
  tabs and `?panel=<slug>` for panel-level tabs. The default tab
  emits no query string. Unknown values fall back to the default.
- Maximum five tabs per row at either scale. The dashboard's fifth tab
  is `Remediation` — the cross-cutting healing surface that spans all
  services and releases. Above five, the surface needs a different
  pattern — propose it in this file first.
- Always paired with `.tabs__count` when the tabs index a countable
  collection. Same rule as `.section-header__count`.

## Form fields

The sanctioned wrapper for a labelled native control (e.g. a filter
`<select>`). One label plus one control per `.form-field`. The chooser of a
split button (see Buttons) is the one native control that is not in one.

```jsx
<div className="form-field">
  <label htmlFor="release-status-filter">Status</label>
  <select id="release-status-filter">{/* … */}</select>
</div>
```

```css
.form-field          { display: flex; align-items: center; gap: 8px; margin: 8px 0 12px; }
.form-field > label  { font-size: 11px; font-weight: 700; color: #94a3b8;
                       text-transform: uppercase; letter-spacing: 0.7px; }
.form-field > select { font-weight: 500; font-size: 12px; line-height: 1.4;
                       padding: 4px 8px;
                       border: 1px solid #d1d5db; border-radius: 4px;
                       background: #fff; color: #374151; cursor: pointer; }

/* Inline in an action row, the block margin is wrong: it inflates the flex
   row and (being asymmetric) shifts the select off the buttons' centre line. */
.page-action-row .form-field { margin: 0; }
```

Rules:

- The label is the uppercase gray micro-label — same treatment as
  `.section-header__title`.
- Use a native control. Do not build a custom dropdown widget.
- For a filter that drives a list, the `.form-field` sits above the
  `.section-header` of the list it filters. There the `8px 0 12px`
  block margin gives it breathing room.
- When the `.form-field` is used *inline* as an operation selector inside
  an action row (`.page-action-row`), that block margin must be zeroed.
  Otherwise it makes the field taller than its sibling `.btn`s and pushes the
  `<select>` above their shared centre line — the field and the buttons must
  sit on one baseline.
- A filter that is on or off is a native checkbox after its micro-label, in
  the same row as the list's other filters: the Nodes tab's `Dormant only`
  (`<label htmlFor="node-dormant">Dormant only</label><input type="checkbox">`).
  A filter a link can open is kept in the URL (`dormant=1`), so the link opens
  the list filtered and the box keeps its state across the page's tabs; a
  toggle replaces the URL rather than adding a history entry.

## Tables

- Reuse `.nodes-table` shape. Header row is uppercase 10.5px gray. The head of a
  system's column (`.system-head`) keeps the case of the system's name, because
  `continuo` is never written in capitals.
  Body rows have hover background and pointer cursor when clickable.
- Long error/log text NEVER expands a row to multiple visual lines by
  default. Truncate with `.nodes-error-short` (single-line ellipsis,
  ~280px). Provide a `more` toggle that expands inline via
  `.nodes-error-full--visible`. Always also link out to the full log
  source.
- A cell may carry a secondary metadata line under its primary value with
  `.nodes-node-subpath` (11.5px gray monospace) — e.g. the offending source
  `file_path` under a compile/seed node id. One line only; never actions.
- A table may carry an optional muted-text qualifier cell (`.nodes-reason`,
  12px slate gray) for a per-row attribute present only on some rows — e.g.
  the failed stage on a rejected release. Rows without the attribute render
  the `.nodes-dash` marker (`—`), never a coloured info-strip. Do not use
  `info-strip--error` as a persistent per-row label.
- The Nodes tab lists every node of the live release, unknown-external nodes
  aside. A node that never ran reads `never` under Last run (`.nodes-ts`, no
  status pill) and `.nodes-dash` for Success, Runs and Median / p95, never `0`
  or an empty pill. A dormant node carries a `dormant` `.pill-sm--muted`
  after its name in the Node cell, titled with the dormant tooltip (see
  "Nodes of no schedule"). With no row, the empty strip reads `No node in
  the live release matches this filter.` while a filter narrows the list (a
  search, a service, `Dormant only`, or the Test operation, which lists only
  nodes with tests), and `No release has been promoted yet.` otherwise.

### Load more

A paged table whose loaded row count is less than the server `total_count`
shows a single centered **Load more** button below the rows:

```jsx
{loaded < total && (
  <div className="nodes-loadmore">
    <button type="button" className="btn btn--secondary" onClick={loadMore}>
      Load more
    </button>
  </div>
)}
```

```css
.nodes-loadmore { display: flex; justify-content: center; padding: 12px; }
```

Rules:

- Render the wrapper only while `loaded < total`. When all rows are
  loaded the wrapper is absent — no disabled button, no "end of list"
  message.
- Use the existing `.btn .btn--secondary` — no new button class.
- No full pagination controls (page numbers, prev/next). Incremental
  append ("load more") is the only sanctioned pattern for this surface.

## Log block

For showing fetched log or code text inline (e.g. a per-node dbt log on
the release detail page). A light, scrollable, monospace surface — never
a dark terminal box.

```jsx
<button type="button" className="btn btn--secondary" onClick={toggle}>view</button>
<a className="btn btn--secondary" href={logUrl} target="_blank" rel="noreferrer">open full log ↗</a>
{open && <pre className="log-block">{content}</pre>}
```

```css
.log-block { margin-top: 8px; background: #f8fafc; border: 1px solid #e2e8f0;
             border-radius: 6px; padding: 10px 12px; max-height: 220px;
             overflow: auto; white-space: pre-wrap;
             font-family: 'SF Mono', 'Fira Mono', monospace;
             font-size: 11.5px; color: #334155; }
```

Rules:

- A toggle (`view` / `hide`, a `.btn--secondary`) reveals the block
  inline; collapsed by default so rows stay scannable.
- Always pair it with a link-out to the full source (`open full log ↗`,
  also a `.btn--secondary`). The inline block is a preview, not the
  system of record.
- A failed fetch renders below as an `.info-strip--error`, not inside
  the `.log-block`.
- This is distinct from the Tables truncate-with-`more` rule, which
  covers short inline error text inside a single cell.
- A block that is the main content of its card is open by default and sits
  flush in the card, with no toggle and no link-out: the node page's Contract
  tab shows the contract as YAML in `.log-block.contract-yaml`, which drops
  the margin, border and radius and scrolls past 480px.

### Live output

A running attempt's output, as its containers print it (`LiveOutputPanel`).
It is the Log block's live form: open by default, with no toggle and no
link-out, since the full log exists only once the attempt ended.

```jsx
<div className="live-output">
  <div className="live-output__head">
    <span className="section-header__title">Live output</span>
    <span className="nodes-ts">accepted …</span>
    {/* the attempt's end: a .pill-sm in its status colour */}
  </div>
  {/* the worker's connection down: an .info-strip--warning */}
  <div className="live-output__container">
    <div className="live-output__container-head">
      <code>dbt-job</code><span className="nodes-ts">started …</span>
      <span className="pill-sm pill-sm--running">running</span>
    </div>
    <pre className="log-block live-output__text">…</pre>
  </div>
</div>
```

```css
.live-output { display: flex; flex-direction: column; gap: 8px; padding: 10px 14px; }
.live-output__head { display: flex; align-items: center; gap: 10px; }
.live-output__container-head { display: flex; align-items: center; gap: 10px; font-size: 12px; }
.live-output__text { margin-top: 4px; max-height: 320px; }
.live-output__cut { color: #94a3b8; }
```

Rules:

- One `.log-block` per container, in the order the containers started,
  under a row with its name in `<code>`, its start, and a pill: `running`
  (`.pill-sm--running`), `exit 0` (`.pill-sm--succeeded`) or
  `exit <n> · <reason>` (`.pill-sm--failed`).
- The block keeps its newest line in view while the reader has not
  scrolled up; scrolling up stops that until the reader is back at the end.
- Output the buffer no longer held reads `… earlier output cut …` at the
  top, or `… output cut …` where it was, in `.live-output__cut`.
- The worker's connection down is an `.info-strip--warning`
  (`Connection to worker <id> down since <time>`); waiting for the attempt
  to start, or an attempt that printed nothing, is an `.info-strip--neutral`.
- On the node page, the attempt's Stages card stands above it with its live numbers
  (see "Stage bars"), `.live-attempt` holding the two together.

## Project accents and grouped rows

The run detail page groups both of its panels by project. Two patterns
support this; reuse them for any future project-scoped surface.

### Project accent colors

Each project gets a stable accent color from the fixed 8-color palette in
`ui/src/client/project-helpers.ts` (`buildProjectColors`), assigned
by sorted project name so the same project is painted identically on every
surface in a view. Accents are identity cues, deliberately distinct from
the status hues (indigo/green/red) — never use an accent to convey state,
and never use a status hue as an identity accent.

Accents render as a 10px rounded square dot (`.nodes-group-dot`,
`.rows-label__dot`) and, on a project box, as a 5px left border. Because
the color is data-driven (resolved per project at runtime) it is applied
via the `style` attribute; this is the sanctioned exception to the
no-inline-style rule. A node chip's look on the latest graph is
data-driven the same way (see "Project boxes").

### Node type icons

Every topology node belongs to one of three families — dbt
(`dbt-model` / `dbt-seed` / `dbt-snapshot`), `python-node`, `python-csv` —
and surfaces that render a single node mark it with the family's icon via
the `NodeTypeIcon` component (`ui/src/client/NodeTypeIcon.tsx`):

- **dbt** — the dbt Labs mark in its brand orange (`#FF694A`).
- **python** — the Python logo in its brand blue (`#3776AB`).
- **python-csv** — the Python logo with a small slate table badge overlaid
  bottom-right on a white plate (`.node-type-csv` / `.node-type-csv-badge`);
  no official mark exists, and the badge says "this node loads a file, it
  does not run a script".

The SVG paths are vendored in the component (dbt mark from dbt Labs'
dbt-docs repository, Python logo from simple-icons) so no network fetch is
involved. An empty or unknown `node_type` renders no icon.

Rules:

- The icon is an **identity cue for the tool that owns the node**, like the
  project accent is for the project. It never conveys state: status keeps
  the fill/border, and the project accent keeps a project box's left bar.
- It renders wherever a *single* node is shown: a node chip of the latest
  graph (`.rows-chip`, 14px), the `Selected node` card's name (14px), the node
  detail header (15px). An aggregate surface — a closed project box — never
  carries it: a box holding dbt and Python nodes would claim to be one
  tool.
- The node detail header pairs the icon with the **exact** `node_type` in a
  neutral inline chip (`.info-strip--neutral .info-strip--inline`); the
  graph shows family only. A dormant node adds a `dormant` chip right after
  it, the same neutral inline chip, titled with the dormant tooltip (see
  "Nodes of no schedule"); the page offers it the run it offers any node.
- A python-csv node's detail header also carries a `source: <uri>` line
  under the title (`.detail-node-source`, the `.nodes-node-subpath`
  monospace treatment). It renders only when the URI is known — no empty
  `source:` label, and no such line on any other node type.

### Nodes of no schedule

Two kinds of node on a schedule's graph belong to no schedule: an
**unknown-external** node (a table continuo reads and does not build) and a
**dormant** node (a node continuo builds that has no schedule tag). A run
started by hand executes a dormant node, and any run whose task creates
the table of a seed or of a Python node again rebuilds a dormant view or materialized
view below that node. The schedule's latest view paints no run status, so
each carries one fixed look in place of the status fill, a chip on its top
border that names it, and a hover title on the whole node. A run's own view
(`RunSwimlane`, `RunNodeTable`) never takes this look: a dormant view that
the run rebuilds is one of its tasks, painted by the task's status like any
other.

```jsx
{/* A node chip of the latest graph; nodeLookOf gives its colours, label, tag and title */}
<div className="rows-chip" onClick={select}
     title="No schedule tag: you run it by hand. Last run 2h ago."
     style={{ '--chip-fill': '#f1f5f9', '--chip-border': '#94a3b8', '--chip-text': '#475569' }}>
  <NodeTypeIcon nodeType="dbt-model" />
  <button className="rows-chip__name" title="orders_backfill" onClick={select}
          aria-description="No schedule tag: you run it by hand. Last run 2h ago.">orders_backfill</button>
  <span className="graph-node-chip graph-node-chip--dormant">dormant</span>
  <button className="btn btn--secondary btn--icon" aria-label="Run orders_backfill"
          title="Run orders_backfill by hand">▶</button>
</div>
```

```css
.graph-node-chip           { position: absolute; top: 0; right: 8px; transform: translateY(-50%);
                           z-index: 1; font-size: 9.5px; font-weight: 600; line-height: 12px;
                           padding: 0 6px; white-space: nowrap; background: #fff;
                           border: 1px solid; border-radius: 999px; box-shadow: 0 0 0 2px #fff; }
.graph-node-chip--external { border-color: #94a3b8; color: #475569; }
.graph-node-chip--dormant  { border-color: #64748b; color: #334155; }
.graph-run-error           { margin: 8px 12px 0; flex-shrink: 0; }
```

| Kind | Fill | Border | Text | Label | Chip | Title |
|---|---|---|---|---|---|---|
| unknown-external | `#e2e8f0` | `#94a3b8` solid | default | `schema.table`, no icon | `external` | `A table continuo reads and does not build. continuo does not know who builds it.` |
| dormant | `#f1f5f9` | `#94a3b8` solid | `#475569` | type icon + table | `dormant` | `No schedule tag: you run it by hand. Last run 2h ago.` or `… Last run: never.` |

Rules:

- **Never a dashed border**, whatever the graph colours by: the dashed border
  means "a node of the graph that is not in the run on screen", and the fixed
  look stands in for any run status.
- A focus role (selected, depends on, required by, unrelated) overrides the
  fill and border as on any node; the chip stays.
- An unknown-external node has no project, so it is in no project box: it
  sits in the graph's `read from outside` row. A dormant node sits in its
  project's box like any node, and its name in the box's hover title is
  followed by `(dormant)`.
- The dormant title's time is `formatRelative` of the node's latest run
  (`just now` under a minute), from `dormantTitle` (`node-helpers.ts`); the
  same text titles the `dormant` chip on the node page and the Nodes tab.
- **The `▶` on a dormant node** (`.btn--icon`) starts a run of that node alone
  from the live release, as the node page's `Run this node` does
  (`useSingleNodeRun`), with no confirmation. It stands beside the button that
  names the node, never inside it. Its press is its own: it does
  not select the node (its click stops at the button). A click
  elsewhere on the node selects it as on any node, and the `Selected node`
  card's `Open node detail →` opens its node page; an unknown-external node
  has no node page.
- The press is one action: a press repeated after no answer sends the same
  request id until the server has given its final answer (the run started, or
  was refused). The graph names no run by its id, and its poll can show the
  run an unanswered press made, as a later last run in the title, before the
  press's error appears, so a newer last run never makes the next press a new
  one. The schedule page holds each dormant node's request id
  (`RequestIdHolder`, by node id, above the schedule boundary like Start
  run's), so it survives the `▶` being unmounted with a closed box, or with
  the graph while a past run loads, and drawn again.
- A run that did not start says why in one `.info-strip--error`
  (`role="alert"`, since it appears away from the button pressed) between the
  search strip and the graph, naming the node (`Could not run
  orders_backfill: …`). The next press of any `▶` clears it.

### Grouped table rows

A `.nodes-table` may group its rows under collapsible per-group header rows:

```jsx
<tr className="nodes-group-row" onClick={toggle}>
  <td colSpan={8}>
    <RowToggle label="Nodes of core" isOpen={isExpanded} onToggle={toggle}>
      <div className="nodes-group-header">
        <span className="nodes-group-dot" style={{ background: accent }} />
        <span className="nodes-group-name">core</span>
        <span className="nodes-group-count">8</span>
        <span className="pill-sm pill-sm--failed">failed</span>
      </div>
    </RowToggle>
  </td>
</tr>
```

Rules:

- The header row spans every column. A click anywhere on it, or Enter or Space
  on the button at its start, opens and closes its group.
- **A row that acts stays a table row**, here and in every table a page draws. The
  `<tr>` has its `onClick` and no `role`, no `tabIndex` and no `onKeyDown`: with
  `role="button"` on a `<tr>` a screen reader finds neither the row nor its cells,
  and the row's links and buttons stand inside a button. The keyboard and the
  screen reader use a control in the row's first cell, which does what a click on
  the row does and keeps its own click to itself, so one press does one thing:
  - a row that opens the rows beneath it has a button there, `RowToggle`, whose
    name says what it opens (`Nodes of core`) and whose chevron darkens while the
    pointer is on the row;
  - a row that opens a page has a `<Link>` there, on the name of what it opens
    (a node on the Nodes tab, a release on the Releases tab).
- **A row can open rows and lead to a page.** Its chevron, and a click on the row,
  open what is beneath it; the name in the row is a `<Link>` to the page and keeps
  its click to itself. A node's row on the run page works so (attempts, node page),
  and so does a run's row on the node page (attempts, the run by its date).
- **A header that cannot close has no toggle.** The only project of a run is always
  open, and so is every project while the table is filtered or searched: the header
  has no `onClick`, its `RowToggle` gets no `onToggle` and so draws no button, and
  the class `nodes-row--static` takes away the pointer and the hover fill.
- `.nodes-group-count` uses the same count-pill treatment as
  `.section-header__count` / `.tabs__count` (bare number, `#f1f3f5` pill).
- The trailing status pill is the group's rolled-up status using the
  existing `.pill-sm--*` vocabulary (failed > running > pending >
  skipped > succeeded > cancelled).
- Node rows inside an expanded group keep the table's normal columns
  unchanged — grouping never alters row content.

### Names that open a page

A name, or the date of a run, that opens a page is a `<Link>` in the link colour,
underlined under the pointer, with the focus ring of the buttons:

```css
.nodes-node-name  { font-weight: 600; color: #1e293b; font-size: 12.5px; }
a.nodes-node-name, .nodes-node-name a, .nodes-run-date { color: #4338ca; text-decoration: none; }
a.nodes-node-name:hover, .nodes-node-name a:hover, .nodes-run-date:hover { text-decoration: underline; }
```

Rules:

- The colour says that a click leaves the page. A name that opens nothing stays
  dark (`#1e293b`), such as a release on the Remediation tab, whose row opens its
  tries in place.
- A node box of the run's graph (`.swim-node`) is one link. Its fill and border say
  the status, so its name stays dark and is underlined under the pointer.
- A link from a schedule's page to a node is a `ScheduleNodeLink`, which passes on
  the page's address so that `← Back to <schedule>` returns to the same view.
- A date that is a link has the schedule's name under it in the grey second line
  (`.nodes-node-schema`), which says where the click leads. In a node's history the
  reason why the run built the node stands on the line below (`.task-reason`), as it
  does under a node's name in the run's list. A row without one has no such line.

### Nested child rows

When a group row expands into rows that are its *children* — the
remediation tries of one (release, round) — the children render inside
one contained block hosted by the group's expansion row, never as a second
full-width table whose header competes with the group table's:

```jsx
<tr className="remediation-group remediation-group--open nodes-row--no-border" onClick={toggle}>
  <td>
    <RowToggle label="Tries of rel-…, round 2" isOpen onToggle={toggle}>
      <div className="nodes-node-name">rel-…</div>
    </RowToggle>
  </td>
  {/* … round · services · nodes · <StatusPill/> · count · PR chips */}
</tr>
<tr className="remediation-group__body nodes-row--static">
  <td colSpan={7}>
    <div className="remediation-tries">
      <table className="nodes-table remediation-tries__table">…</table>
    </div>
  </td>
</tr>
```

```css
.remediation-tries, .run-attempts { background: #f8fafc; border-left: 3px solid #c7d2fe;
                                     border-radius: 0 8px 8px 0; padding: 2px 4px 6px; }
.remediation-tries__table > thead > tr > th,
.run-attempts__table > thead > tr > th { position: static; background: transparent;
                                         font-size: 10px; color: #a8b3c2; }
```

Rules:

- The expansion row's cell indents the block under the release id (34px),
  the block is tinted and carries a 3px left accent rail, and an open group
  row is tinted the same and drops its divider — so the block reads as the
  group row's continuation.
- The inner column labels are a **muted sub-label** of the block (10px,
  lighter than `.nodes-table thead th`, never sticky, no background, never
  wrapped onto a second line), not a peer header. Inner rows keep the table row contract (hover, selected,
  static) and use `.pill-sm` for status.
- The rules of the block's table reach its own rows only (`>` in every selector),
  so a table inside a card of the block, such as an attempt's query list, has the
  look of every table.
- Per-item detail lines under a row (a release check, say) are a
  `.remediation-subrow` sub-row: a 10px uppercase label followed by compact
  12px lines, each with its `.btn--secondary` link-out.
  The sub-row keeps the 7px a cell has at its top, so the label never touches the
  colour of the row before it, open or under the mouse, or that row's divider.
- The expander is `RowToggle` in the first cell, before the release id: a 14px
  chevron (`.row-toggle__chevron`) that rotates to point down while the group is
  open, with the whole row as the click target (see "Grouped table rows").
- A try's row opens its card the same way, from a `RowToggle` before the try's
  name (`Details of round 2, try 1`).
- Pull-request states are `.pr-chip` chips (`--merged` green, `--rejected`
  red, `--open` indigo, anything else the grey base), prefixed by their
  service via `.pr-chip-labeled` (11px muted `__service` + chip, never split
  across lines) and laid out in one wrapping `.remediation-prs` row — a
  fix split across many services stays one compact cell.
- A try's row names it by its round and number (`round 2, try 1`, from
  `tryLabel`), a round's hand-over row `round 2, hand-over`.
- Status pills for remediation tries come from `fixPillClass`
  (`release-helpers.ts`), not `releasePillClass`: `proposed` → succeeded,
  `verifying` → running, `generating` → pending, `failed`/`handed_over` →
  failed, `skipped` → skipped. Do not map a new lifecycle vocabulary through
  the release fallback and let everything land on grey.

A task killed for its memory has a note (`MemoryNote`), in one place at a time:

- **The task is closed:** in a row of its own under the task's row
  (`.memory-note-row`), which spans the table. The task's row drops its bottom
  border (`nodes-row--no-border`), so the two read as one.
- **The task is open:** at the head of its `.run-attempts` block, above the
  attempts.

It is plain text (`.memory-note__text`) behind the small label `memory`, never a
banner: the task may have succeeded. The setting to change stands in `code`.

The run page's node table uses the same block, as `.run-attempts`, for the
attempts of one task, and so does the node page's history table; both render the
expansion row with `AttemptsRow`. The task's row is the parent, and the expansion
row spans every column of the table it stands in, eight on the run page and eleven
on the node page:

```jsx
<tr className="remediation-group remediation-group--open nodes-row--no-border" onClick={toggle}>
  <td>
    <RowToggle label="Attempts of orders" isOpen onToggle={toggle}>
      <div className="nodes-node-name">orders</div>
      <div className="nodes-node-schema">core · sales</div>
    </RowToggle>
  </td>
  {/* … Status · Attempt (2 / 3) · Time · Error · Started · Completed · Logs */}
</tr>
<tr className="remediation-group__body nodes-row--static">
  <td colSpan={8}>
    <div className="run-attempts">
      <table className="nodes-table run-attempts__table">
        {/* # · Status · Class · reason · Time · continuo · Kubernetes · dbt · warehouse · Log */}
        <tr className="attempt-row attempt-row--open nodes-row--no-border" onClick={toggle}>
          <td className="nodes-attempt">
            <RowToggle label="Stages of attempt 2" isOpen onToggle={toggle}>2</RowToggle>
          </td>
          {/* … the other cells */}
        </tr>
        <tr className="nodes-row--static"><td colSpan={9}>{/* the attempt's Stages card */}</td></tr>
      </table>
    </div>
  </td>
</tr>
```

Rules:

- The expander is a button in the row's first cell (`RowToggle`,
  `.row-toggle__button`): the chevron alone, with no border and no fill, a name
  that says what it opens (`Attempts of orders`, `Attempts in the run created …`,
  `Stages of attempt 2`, and `Queries of attempt 2` on a line of the card) and
  `aria-expanded`. It takes the focus, with the usual focus ring.
- The row itself stays a table row (see "Grouped table rows"). The row's `onClick`
  is the button's `onToggle`, so the whole row is the click target. Each control in
  the row keeps its click to itself (`RowToggle`, `LogLink`, `ErrorCell`).
- The expander sits in the Node cell, before the node name, not in a column of
  its own: the node table keeps its eight columns, and the expansion row has
  `colSpan={8}`. The block's indent lines it up under the node name. On the node
  page it sits before the time the run was created, and in the block before the
  attempt's number.
- The inner columns are `#`, `Status`, `Class · reason`, `Time`, one per
  system (`continuo`, `Kubernetes`, `dbt` or `Python`, `warehouse`) and `Log`. `#`
  is the 1-based attempt number; `Class · reason` joins the failure class and
  reason (`.nodes-reason`, either alone when only one is known, `.nodes-dash`
  when neither is); `Time` and the systems say where the attempt's time went
  (see "Stage bars"); `Log` is an `open log ↗` link-out (`.nodes-log-link`)
  when the attempt has a log, `—` otherwise.
- An inner row opens and closes its attempt's Stages card beneath it, the way its
  parent row opens the block. An attempt that was never dispatched has no card:
  its row is `nodes-row--static`, with no expander.
- The newest attempt's card is open when the block opens, and every query list
  closed. From then on only a person opens or closes a row, a card or a list. A
  poll does not (see "Direct manipulation outranks a background refresh"), and
  neither does a filter, a closed project group, another view or another tab that
  hides the task for a while: what is open is kept by the component that holds the
  page's tabs and views (`useOpenAttempts`).
- Status pills for task attempts come from `attemptPillClass`
  (`detail-page-helpers.ts`): `dispatched` and `queued` get the pending
  pill; `running`, `succeeded`, `failed`, `cancelled` and `stopped` get their own.
- Task status pills (`.pill-sm--dispatched`, `.pill-sm--queued`) are neutral,
  like pending: nothing of the task runs yet. A `queued` pill carries the
  title "waiting for Job capacity" (`taskStatusTitle`). Wherever task statuses are
  ordered or counted (the nodes table, the run-progress header, the swimlane
  legend, a service's rolled-up status, the dashboard run card's counts)
  dispatched and queued come just before running.
- Two statuses mean a cancel is in progress, and both are neutral-warning
  (`#fef3c7` fill, `#92400e` text, the `.info-strip--warning` palette): a run
  is `cancelling` (title "cancelling — waiting for its Jobs to stop") and a
  task is `stopping` (title "stopping — its Job is being deleted"). Neither has
  ended: a cancelling run counts as active (the run page keeps polling it, the
  dashboard card keeps its Cancel button and is not offered a rerun), and a
  stopping task is not counted complete. Wherever tasks are ordered or counted
  `stopping` comes between queued and running (a service containing one rolls
  up to `stopping`, above running); on the swimlane it is a dashed amber node.
  An attempt whose Job is gone after a cancel is `stopped` and reads with the
  muted `.pill-sm--stopped`, like cancelled. Map task and run statuses to pills
  with `taskPillClass`, never a template string, so an unknown status reads
  pending instead of an unstyled pill.
- A pending task that waits for another run to finish writing its node
  (`wait_reason` `node_lease`) carries a "waiting for node" pill
  (`LeaseWaitPill`, `.pill-sm--waiting`) beside its `pending` pill, never in
  place of it: the status stays what is counted and filtered, the pill says
  why. It is neutral like queued (`#f1f5f9` fill, `#475569` text) with a
  1px dashed `#94a3b8` border, the pending node's dash. Its title is
  `leaseWaitTitle`: "waiting for run <first 8 characters of the run id> to
  finish writing this node since <time>", or "waiting for its turn to write
  this node since <time>" while no run holds the node. While a run holds the
  node the pill is a link to `/run/<run id>` (`runPagePath`), which opens
  that run on its schedule's run page; its click never reaches the row
  beneath. On the node table the two pills share the status cell
  (`.nodes-pills`, 4px gap); on the swimlane the pill (`.swim-wait`, 9.5px)
  sits on the node's top border, right-aligned, and a collapsed lane puts
  the same title on the node's cell.
- A node page's run row shows the failure class and reason of its latest
  attempt (`.nodes-reason`, joined with ` · `) under its status pill.
- The node row's own cells stay the task's summary: its Attempt cell reads
  `attempt + 1 / max_retries + 1`, its Time cell adds up all its attempts, and
  its Error, Started, Completed and Logs cells come from the task's
  highest-numbered attempt. A task whose
  `max_retries` is 0 shows the attempt number alone (`1`, not `1 / 1`):
  0 is what a task with no stored retry budget, or the default one,
  carries, so a denominator would claim a single allowed attempt it may
  not have.
- A task without attempts (pending, or skipped before it ran) has no
  expander: no button and no click handler. Its first cell keeps a chevron-wide
  space (`RowToggle` without `onToggle`), so the names stay aligned.
- A node row whose click already selects the node (the nodes panel beside
  a graph) never doubles as an attempts toggle; only a table whose rows select
  nothing expands into attempts: the run page's node table and the node page's
  history.

### Inline actionable rows

A row whose item still needs a human decision renders its `.detail-card`
expanded, in place, inside the table — never in a separate section above
or below it. There is no separate "first row" or "top of list" special
case: the trigger is a predicate over the item's own fields, evaluated per
row. **The card's primary action button is gated by that same predicate**
— define it once and route both the expansion check and the button gate
through it, so the two can never drift apart. The remediation panel is the
reference implementation:

```jsx
// isActionable is the single source of truth for "this item still needs a
// human decision." Both the row's auto-expansion and the card's primary
// action button read it — never duplicate the condition inline. Express
// the predicate in terms of the server's own precondition for the action
// (here, the same '' / 'failed' claim-state check BeginPullRequest's
// compare-and-set enforces) rather than inferring it from a side effect
// like an unset URL field — a field that goes from empty to set on the
// happy path might also stay empty while the item is claimed but not yet
// resolved, which would wrongly read as still-actionable.
function isActionable(p) {
  return p.status === 'proposed' && p.source_resolved
    && (p.pr_state === '' || p.pr_state === 'failed');
}

const showCard = isActionable(p) || isSelected;
// A card that is open because its item waits for a person has no toggle.
const toggle = isActionable(p) ? undefined : () => onToggleTry(p);
// Whichever row sits directly above its own card — auto-expanded or
// manually selected — drops its border so it doesn't draw a hairline
// against that card. The card row keeps its own border; that's what
// separates it from the next fix.
const compactRowClass = [
  isActionable(p) ? 'nodes-row--static' : '',
  isSelected ? 'nodes-row--selected' : '',
  showCard ? 'nodes-row--no-border' : '',
].filter(Boolean).join(' ');

<Fragment key={p.id}>
  <tr className={compactRowClass} onClick={toggle}>
    <td className="nodes-try">
      <RowToggle label={`Details of ${name}`} isOpen={showCard} onToggle={toggle}>{name}</RowToggle>
    </td>
    {/* the other compact cells, unchanged */}
  </tr>
  {showCard && (
    <tr className="nodes-row--static">
      <td colSpan={4}>
        <div className="detail-card">
          {/* rationale */}
          {isOperator && isActionable(p) && <button className="btn btn--secondary">{/* primary action */}</button>}
        </div>
      </td>
    </tr>
  )}
</Fragment>
```

```css
/* Non-interactive row: an auto-expanded actionable row, or the row hosting
   an expanded detail card. Neither responds to click, so neither gets the
   table's default pointer cursor or hover affordance. */
.nodes-table tbody tr.nodes-row--static { cursor: default; }
.nodes-table tbody tr.nodes-row--static:hover { background-color: transparent; }
/* Applied to whichever row sits directly above its own expanded card —
   auto-expanded or manually selected, either way — so the two don't draw a
   hairline against each other. The card row itself keeps its border,
   which is what separates it from the next fix row. */
.nodes-table tbody tr.nodes-row--no-border { border-bottom: none; }
```

Rules:

- **Expansion depends only on item state, never on viewer role.** Everyone
  sees the card and its rationale; only the action button inside stays
  role-gated (`currentUser?.role === 'operator'`, unchanged from the
  ordinary button-gating rule) in addition to `isActionable`.
- **One predicate function, two call sites.** Do not write the expansion
  condition and the button gate as separately-maintained boolean
  expressions, even if they look identical today — that's exactly the setup
  that lets them silently diverge later. Extract `isActionable` (or
  equivalent) and call it from both places.
- **Collapse on resolution.** The moment `isActionable` goes false — the
  claim moves out of its retryable state (e.g. `pr_state` leaving `''` /
  `failed` for `opening`), or the item's own lifecycle field moves it off
  the actionable state (e.g. `status` leaving `proposed` for `skipped` or
  `handed_over`, or `pr_state` resolving further to `open`, `merged` /
  `rejected`) — the row reverts to a normal compact row on the next render.
  No transition, no manual dismiss. Know which field on your domain object
  actually carries "resolved" — don't assume outcome and lifecycle state
  live in the same column, and don't gate on a field (like a URL) that is
  merely a side effect of the state transition rather than the state itself.
- **Creating the PR from an auto-expanded row must not collapse it into
  nothing.** The action inside the card mutates the same field the
  predicate reads (e.g. the server-side claim moving `pr_state` off `''`/
  `failed`), so the row stops being auto-expanded in the same render the
  action completes. Only set locally what the client actually knows to be
  true — the claim step guarantees `pr_state='opening'`, so that is the
  value to mirror locally, not a terminal state like `open` that a
  best-effort recording step further downstream has not yet confirmed;
  follow up with a refetch of the authoritative list so the row settles on
  whatever the server actually recorded. If the "selected"
  state that keeps a manually-opened row open is a separate piece of state
  from the auto-expand predicate, the completing action must explicitly set
  that selected state too — otherwise the row collapses at the exact moment
  it should show the result (the new `open PR ↗` link) and the operator's
  one action looks like it did nothing.
- **Manual selection still works for collapsed rows**, using the same
  click-to-toggle behaviour tables already have. Mark the selected row with
  `.nodes-row--selected` (already defined for the Nodes table) and scroll
  its detail row into view (`ref` + `scrollIntoView({ behavior: 'smooth',
  block: 'nearest' })`) — an auto-expanded row needs neither, since it is
  already in place and already visible.
- **Collapsed rows open from a `RowToggle` in their first cell** (see "Grouped
  table rows"). An auto-expanded row has no `onClick`, and its `RowToggle` no
  `onToggle`: it isn't a toggle, so it shows no chevron, only the chevron-wide
  space that keeps its first cell in line with the other rows. The same holds for
  the group row around it.
- **`.nodes-row--static`** removes the table's default pointer cursor and
  hover background from any row that isn't a click target: the auto-expanded
  compact row, and the `<tr>` hosting any expanded detail card (auto or
  manual). Use it whenever a `.nodes-table` row exists but isn't
  interactive.
- **`.nodes-row--no-border`** removes the row divider from whichever compact
  row sits directly above its own expanded card — this is independent of
  `.nodes-row--static`/`.nodes-row--selected`, since a manually-selected row
  needs the no-border treatment too, not just an auto-expanded one. Never
  put `border-bottom: none` on the card row itself; the card row's border is
  what separates one fix's card from the next fix's row.

## Project boxes

A schedule's latest graph (`ProjectRowsGraph`, `/schedule/<name>/latest`)
draws its nodes as **project boxes** in **project rows**. Reuse this
pattern for any page that draws groups of nodes in the order the work runs.

- A box holds the nodes of one project that run in one stretch of the
  flow, and a project gets a new box each time the flow leaves it and comes
  back. `buildBoxes(nodes, edges, groupOf)` (`graph-boxes.ts`) decides the
  boxes from the graph alone; `groupOf` returns the project, or null for an
  unknown-external node, which is never boxed.
- `layoutProjectRows` (`project-rows-layout.ts`) computes every position
  (rows, columns, boxes, chips and arrow ends) from the boxes, the open
  boxes and fixed sizes. Nothing is measured from the page, so the same
  graph always gives the same picture.

```jsx
<div className="rows-scroll" style={{ scrollPaddingLeft: labelWidth }}>
  <div className="rows-stage" style={{ width, height }}>
    <div className="rows-band" style={{ left, top, width, height }} />
    <div className="rows-labels" style={{ width: labelWidth, height }}>
      <div className="rows-label" data-group="core" style={{ top, height }}>
        <span className="rows-label__dot" style={{ background: accent }} />
        <span className="rows-label__name">core</span>
      </div>
    </div>
    <svg className="rows-arrows">
      <path className="rows-arrow rows-arrow--base" d="M…" markerEnd="url(#rows-arrowhead-base)" />
    </svg>
    <button className="rows-box" aria-expanded={false} title={'seed_fx_transactions\nseed_users'}
            style={{ left, top, width, height, borderLeftColor: accent }}>
      <span className="rows-box__count">2 nodes</span>
      <span className="rows-box__preview">seed_fx_transactions, seed_users</span>
    </button>
    <div className="rows-open" style={{ left, top, width, height, borderLeftColor: accent }}>
      <button className="rows-open__header" aria-expanded>
        <span>6 nodes</span> <span className="rows-open__close">close ▴</span>
      </button>
    </div>
    <div className="rows-chip rows-chip--upstream" onClick={select} title="fx_transactions_eur"
         style={{ left, top, width, height, '--chip-fill': '#fff', '--chip-border': '#d1d5db' }}>
      <NodeTypeIcon nodeType="dbt-model" />
      <button className="rows-chip__name" title="fx_transactions_eur" onClick={select}>fx_transactions_eur</button>
    </div>
  </div>
</div>
```

Rules:

- **Rows.** One row per project, ordered by the project's earliest box (its
  lowest switch count), then by name. The label column (`.rows-labels`)
  shows the project's accent dot and name, and sticks to the left edge while
  the rows scroll sideways. It is as wide as its longest name, up to 200 px,
  so it never covers a narrow graph; a longer name is cut with an ellipsis
  and titled with its full text. When the graph has unknown-external nodes, a first
  row, `read from outside`, holds them as chips in the first column.
- **Columns.** One column per switch count, left to right in the order the
  work runs, with no header. Every second column has a `#f8fafc` band, so a
  column reads as one step of the flow.
- **Closed box.** Fixed width, its left border in the project's accent. It
  shows `<n> nodes` (`1 node`), the table names of its first two nodes in
  the order the work runs on one line cut with an ellipsis, then
  `+<n> more` when it holds more. It does not repeat the project name, which
  its row gives, and carries no node type icon and no status.
- **Hover title.** A closed box's title lists up to 10 table names in id
  order, a dormant node's followed by `(dormant)`, then `and <n> more`.
- **Open box.** A click opens a box in its place: its column widens, its
  row grows, and every other box keeps its row and column. The header shows
  `<n> nodes` and `close ▴`; a click on it closes the box. A toggle that had
  focus hands it to the box's other toggle, so a keyboard user keeps their
  place. Its nodes are
  chips in columns by their depth inside the box, and its light fill lets
  the arrows under it show. A graph whose nodes all fall into one box shows
  that box open with no close control.
- **Chips.** A chip is one node: its type icon and table name, cut with an
  ellipsis, the name titled with its full text. The name is the button that
  selects the node (`.rows-chip__name`), its focus ring goes round the whole
  chip, and a hover title that says more than the name is also the button's
  description (`aria-description`). A click anywhere else on the chip selects
  the node too, but the chip has no `role`: it can hold a second button, and a
  screen reader can skip a button inside a button. `nodeLookOf`
  (`node-look.ts`) gives its fill, border, text colour, label, tag and hover
  title; a node type adds one entry there. The colours are resolved per
  node, so the view sets them inline like an accent, as the custom
  properties `--chip-fill`, `--chip-border` and `--chip-text` that
  `.rows-chip` paints with. A focus role is a class (`.rows-chip--selected`,
  `--upstream`, `--downstream`, `--dim`) that overrides them. A chip carries
  no project accent: its row and box say the project.
- **Arrows.** Curves in one SVG layer under the boxes and chips, from the
  right side of their start to the left side of their end. An arrow ends at
  a chip, or at a closed box as a whole, and two arrows with the same ends
  are drawn as one. When two ends have no room side by side, the arrow runs
  down.
- **The gutter.** When the graph has a `read from outside` row, the first
  column starts 36 px right of the label column (4 px more for each outside
  chip past three). An arrow from an outside chip to an end it has no room
  to run beside (a closed box of the first column, or a chip in the first
  column inside an open box there) leaves the chip's left side, runs down
  the chip's own lane of the gutter and turns right into its end's left
  side at the end's middle. The lanes are 4 px apart, the top chip's
  furthest left, and an arrow's corners are tight (a radius of half the
  lane gap).
  The arrows of one chip share its lane and branch off at their ends.
  Arrows of two chips share no lane: they cross straight, never inside a
  bend, and run together only into an end both feed. So each end gets its own
  arrowhead, no arrow passes behind a node, and no reader takes one node or
  one outside table for another's source.
- **Focus roles.** A chip takes the roles every node has. A closed box that
  holds a direct upstream node of the selected node reads "depends on"
  (`.rows-box--upstream`, an indigo ring), one that holds a direct
  downstream node "required by" (`.rows-box--downstream`, a green ring), one
  that holds both "depends on", and every other closed box is dimmed. An
  arrow into the selected node takes the "depends on" colour, one out of it
  "required by", and every other arrow is dimmed. The `Selected node` card
  counts and lists nodes, not boxes.
- **Open boxes are user state.** They survive the poll, and a box that no
  longer exists drops out. The selected node's box opens, a search for a
  node opens its box and scrolls the graph's own area (never the page) to
  centre the node right of the label column, and closing the box of the
  selected node unselects it. A selection made outside the graph, such as
  in the `Selected node` card, scrolls to the node the same way; a click
  on a chip scrolls nothing. `Reset layout` shows once a box is open;
  it closes every box and scrolls back to the start, and focus a keyboard
  press left on it moves to the search box (a click or tap leaves focus
  alone, so no phone keyboard opens).
- **A search opens one box at a time.** Search runs on every keystroke, so
  a box it opened closes once the match leaves it (the next keystroke
  matches a node elsewhere, matches nothing, or empties the search box or
  leaves only spaces in it). Ending the search drops the selection it made,
  but not a selection the user made since, with a chip or the card. A
  box that was open before the search, or that the user opened, closed or
  clicked a chip in since, is the user's and stays open. A poll that takes
  the search's box away and brings it back does not make it the user's.
- **The selected node is named beside the graph, never over it.** Nothing
  floats over the graph. The `Selected node` card (`SelectedNodeCard`)
  sits at the top of the right column, above Past Runs, and its height
  follows its content. It shows while a node is selected on the latest
  graph (no past run selected) and the schedule has a last run. Its header
  has `×` (`.btn--icon`), which clears the selection. It shows the node's
  type icon and the name its chip shows, then `Depends on (<n>)` and
  `Required by (<n>)`, each with the focus role's colour dot and up to 10
  of those nodes in id order, then `+<n> more`. A listed node is a
  `.btn .btn--secondary .btn--compact` named as its chip is, a long name
  cut with an ellipsis, and titled with its full id;
  a click selects it as a click on its chip does. `Open node detail →`
  ends the card, except for an unknown-external node, which has no node
  page.

```jsx
<section className="detail-card selected-node-card">
  <div className="section-header section-header--with-actions">…Selected node … ×</div>
  <div className="selected-node-card__body">
    <div className="selected-node-card__name"><NodeTypeIcon nodeType="dbt-model" size={14} />fx_transactions_eur</div>
    <div>
      <div className="selected-node-card__label"><span className="graph-focus-dot graph-focus-dot--upstream" />Depends on (2)</div>
      <ul className="selected-node-card__nodes" data-side="upstream">
        <li><button className="btn btn--secondary btn--compact" title="core.analytics.seed_fx_transactions">seed_fx_transactions</button></li>
        <li><button className="btn btn--secondary btn--compact" title="finance.analytics.seed_fx_rates_eur">seed_fx_rates_eur</button></li>
      </ul>
    </div>
    <a className="selected-node-card__link" href="/node/…">Open node detail →</a>
  </div>
</section>
```

- **The right column is 320 px, and it folds.** A past run's row needs
  about 320 px, so the column is fixed at that width
  (`flex: 0 0 320px`) and the graph card takes the rest. `Hide ›` in the
  Past Runs header folds the whole column, the card with it, into a 40 px
  bar (`.past-runs-bar`) as tall and as sticky as the graph card, reading
  `Past Runs (<n>)` vertically; a click on the bar shows the column again.
  The graph keeps its focus colours while the column is hidden. The hidden
  state lasts until the page is left or reloaded and is stored nowhere.
  The toggle that had focus hands it to the one that replaces it. Only the
  latest view has this column; the run view keeps its layout.
  On a window 800 px wide or narrower the column would leave the graph too
  little width, so it moves under the graph at full width, the folded bar
  lies flat under the graph (40 px high), and neither sticks.
- Nothing on the view is dragged or zoomed, and it has no minimap: it
  scrolls inside its card when it is larger than the card.

## Run status bar and counts

A run's tasks, as one bar and one row of counts, on the run page's header and
on the schedule card (`TaskStatusBar`, `TaskStatusCounts`,
`ui/src/client/TaskStatusProgress.tsx`). `summarizeTasks` counts the tasks and
gives one percentage, and `nodesComplete` and `nodeTotal` give the words for them,
so the two surfaces always agree. The percentage reads 100 only once every task has
ended: 1,999 of 2,000 reads 99%.

```jsx
<div className="run-progress-bar" aria-hidden="true">
  <span className="rp-seg rp-succeeded" style={{ width: '68.3%' }} title="28 succeeded" />
  <span className="rp-seg rp-running" style={{ width: '14.6%' }} title="6 running" />
  <span className="rp-seg rp-pending" style={{ width: '17.1%' }} title="7 pending" />
</div>
<div className="run-progress-counts">
  <span className="rp-count"><span className="rp-dot rp-succeeded" /><b>28</b> succeeded</span>
  <span className="rp-count rp-count--alert"><span className="rp-dot rp-failed" /><b>1</b> failed</span>
</div>
```

```css
.rp-seg           { display: block; height: 100%; min-width: 3px; transition: width .4s ease; }
.rp-pending       { background: transparent; }
.rp-dot.rp-pending { background: transparent; box-shadow: inset 0 0 0 1.5px #94a3b8; }
.rp-seg.rp-running { animation: rp-pulse 2s ease-in-out infinite; }
.rp-count--alert  { color: #dc2626; }
```

Rules:

- A status is a square dot, never an emoji. The dot, the bar segment and the
  swimlane legend paint a status with the same colour, in the same order:
  succeeded, dispatched, queued, stopping, running, failed, skipped, cancelled,
  pending. The order is the swimlane legend's, so they read as one.
- **The bar has one segment per status that has tasks**, sized by its share. A
  segment keeps a `min-width`, so one failure among 2,000 tasks stays visible;
  a status with no tasks draws no segment.
- **Pending is hollow**, because nothing has happened yet: its segment leaves the
  track showing, and its dot, the legend key and a collapsed swimlane cell are
  outlines, as a pending node on the swimlane is.
- **The running segment pulses gently**, and stops under
  `prefers-reduced-motion`. Its dot in the counts does not pulse.
- **A failed count is red once a task has failed**, and only then.
- **Counts** group their thousands (`1,999`). `hideZero` leaves out a status with
  no tasks; the schedule card uses it, where a row of zeros would outweigh the
  counts that matter. The run page shows every status. A queued or stopping count
  carries `taskStatusTitle` on hover.
- The bar repeats the counts, so it is `aria-hidden` and assistive technology
  reads the counts.
- Under the counts, the run page's header shows the run's node time (see "Stage
  bars"). The schedule card does not.

## Stage bars

Where the time of an attempt, a task or a run went, on the run page and the node
page (`ui/src/client/attempt-stages/`). run-controller works the stages of an
attempt out, and the ui adds them up and draws them. While an attempt runs, its pod
tells how the time of its runtime splits up so far, and the node page draws that.

```jsx
{/* A Time cell. The bar fills the row's share of the longest row beside it. */}
<div className="time-cell">
  <div className="time-cell__track">
    <div className="stage-bar" role="img" style={{ width: '64%' }}
         aria-label="continuo 2.920s; Kubernetes 3.380s; dbt 6.400s; warehouse 35.600s">
      <span className="stage-part stage-part--continuo" style={{ flexGrow: 2920 }} title="continuo 2.920s" />
      <span className="stage-part stage-part--kubernetes" style={{ flexGrow: 3380 }} title="Kubernetes 3.380s" />
      <span className="stage-part stage-part--runtime" style={{ flexGrow: 6400 }} title="dbt 6.400s" />
      <span className="stage-part stage-part--warehouse" style={{ flexGrow: 35600 }} title="warehouse 35.600s" />
    </div>
  </div>
  <div className="time-cell__text"><b>48.300s</b> · 2 attempts</div>
</div>
```

```css
.stage-bar                { display: flex; gap: 2px; height: 8px; border-radius: 4px; overflow: hidden; }
.stage-part               { flex: 0 1 0; min-width: 3px; }
.stage-part--continuo     { background: #257de0; }
.stage-part--kubernetes   { background: #f47230; }
.stage-part--runtime      { background: #00b894; }
.stage-part--warehouse    { background: #f2a600; }
.stage-part--no-breakdown { background: #99e3d4; box-shadow: inset 0 0 0 1.5px #00b894; }
.stage-part--unknown      { background: transparent; box-shadow: inset 0 0 0 1.5px #94a3b8; }
.stage-part--current      { animation: rp-pulse 2s ease-in-out infinite; }
```

Rules:

- **One colour per system, always in one order**: continuo, Kubernetes, the
  node's runtime, the warehouse. Keep the order: the runtime's green stands between
  the orange and the amber, which are hard to tell apart side by side.
  A colour names a system and never says good or bad. All but the blue are
  light on white, so colour is never alone: `SystemsLegend` stands above every
  table of bars (beside the filters on the run page, at the right of the section
  header on the node page) and on every Stages card, and each part says its name
  and time on hover.
- **A task's bar and a run's bar have one part per system**, with every attempt
  added up. **An attempt's bar has one part per stage**, in the order the stages
  happened, so a colour can come back in it.
- **Bars beside each other share one scale.** The track has one width in every
  row, and the longest row fills it. A part keeps a `min-width`, so a short stage
  stays visible; a stage that took no time draws no part.
- **A time is written to the millisecond** (`formatMilliseconds`: `850ms`,
  `41.027s`, `1m 22.310s`) in tabular figures, always beside its bar. Where the
  column is narrow, the words go under the bar, in every row alike.
- **The run's node time is an overview**, and the one place with shares. Its legend
  leads with each system's share in bold and gives the time after it in the muted
  grey (`.system-name__time`): `continuo 29% · 18m 44s`. A share has one decimal
  below 10%, and never reads `0%` for time that was spent (`<0.1%`). Its times are to
  the second (`formatSeconds`). No other bar, and no table, card or chart, shows a share.
- **The runtime goes by its own name**, `dbt` or `Python` (`runtimeName`, from the
  node's type): in the legend, at the head of its column and in the names of its
  stages, `dbt start` and `Python work`. It reads `runtime` where one word stands
  for several nodes (the run page's legend, the node time, a history that holds
  both) and for a node whose type is not known.
- **Time with no breakdown looks like neither**: one part for the runtime and the
  warehouse together, a pale green with the runtime's green as its outline. While
  the attempt goes on, only its live numbers tell the split. Without them, or when
  they do not tell it, the part reads `dbt (no breakdown yet)`, and `dbt (no breakdown)` when the attempt has ended and nobody told the
  split (`noBreakdownName`): in the legend, on its line of the Stages card
  and in its hover text. In the columns, the runtime's cell reads
  `41.027s (no breakdown)` and the warehouse's `no breakdown`, or
  `35.600s + no breakdown` beside attempts that have a split. In a bar that adds up
  attempts, and in every legend, the part takes the runtime's place when it is all
  there is of the runtime, and otherwise stands after the warehouse (`splitParts`).
- **What is missing never looks like zero.** A stage of unknown length reads
  `unknown` and is hollow, as a pending node is; a system that has such a part,
  and a whole time that leaves a time out nobody recorded, read `+ unknown`; a CPU
  time or a memory peak nobody measured reads `not measured`. `0ms` is a number like
  any other, and `—` (`.nodes-dash`) a system the attempt never got to.
- **What goes on pulses**, and stops under `prefers-reduced-motion`. Its time reads
  `so far`, and the words end with the stage the attempt is in: `57.300s so far ·
  2 attempts · in Kubernetes start`.
- **Numbers that change every second move nothing else.** What comes, goes or gets
  bold has a place with room for its longest words from the start: the stage
  at the end of a Time cell (`.time-cell__stage`), the whole time, the names and the
  times of a live Stages card (`.stages-card--live`), and each number of the line under
  its head (`.stages-card__live`), the query it waits for included
  (`.stages-card__waiting`).
- **Nothing says that a node got slower**: no chip, no alert, no colour and no
  percentage of change. The numbers stand below each other on one scale, with the
  node's median beside them, and the reader judges.
- **A median is quieter than the number it stands beside**: the muted grey of the
  other words (`#64748b`), never bold and never a colour that says more or less. It
  is of the node's last 10 succeeded runs (`medians.ts`). On a Stages card of the
  node page it has a column of its own beside the time (`median`, right-aligned), it
  stands after the whole time in the head (`median 41.500s (last 10 succeeded runs)`)
  and in brackets behind the CPU time and the memory peak (`6.100s (median 5.900s)`).
  While the attempt runs, those two medians stand behind the machine
  (`median CPU time 5.900s`), since the line of its live numbers has no room for them.
  When only some of those runs have the number, it says how many, `6.100s (3 runs)`.
  When none has, the column reads `—`, the head reads `median —`, and nothing stands
  behind the CPU time and the memory peak. A node none of whose runs succeeded has no median anywhere on its
  cards. The run page has none.
- **The Stages card** (`StagesCard`, `.stages-card`) is a white card in the block
  of attempts: a head like a section header's (`Stages`, the count, the attempt and
  its whole time, the legend, which has a line of its own on a card with medians, whose
  text leaves it too little room beside it), one line per stage with its name, its time and a bar
  where the stage lies in the whole time, over an axis of at most six round times,
  and, under a hairline, the names of the pod and the machine in monospace and, once
  the attempt has ended, its CPU time and its memory peak (`393.8 MiB`, always in
  MiB, so that two attempts compare) with the memory limit of that attempt behind it
  (`393.8 MiB of 1 GiB`). The limit is grey, not bold, and in the unit it was set in: whole
  GiB, else MiB. When it is not known, the peak stands alone. The median of the node has no
  limit. The stage a running attempt
  is in has a tinted line (`.stage-row--current`, `#f5f3ff`). When the task's first
  attempt has a continuo lease wait, a later attempt keeps its line, which reads
  `—` and `first attempt only`. The hollow bar of an unknown stage covers the time
  it lies in, and a note says how long the unknown stages took together.
- **The card draws when, and its picture says so without a sentence.** The queries lie
  inside the runtime's other two stages, so the line of the warehouse time has a mark
  for each query at its place, and `dbt start` and `dbt work` a hole there. The green
  parts and the marks add up to the times beside their names. Marks are at least 2px
  wide (`.stage-row__bar--one-of-many`), and only the last one of the stage a running
  attempt is in pulses. The times show at once, and these three lines get their bars
  when the card has read the queries.
  - When the list holds fewer queries than were sent, or they waited less than the
    warehouse time, the time outside the marks has the look of time with no breakdown,
    and reads `dbt and warehouse` on hover and in the legend. Its outline has no sides
    there, which would fill a short part with solid green.
  - Without a list, nobody knows when a query waited: the warehouse time then shows its
    time and no bar, and the two green bars have no holes. A stage whose place nobody
    knows has its time and no bar too, and one of unknown length stays hollow.
- **The live Stages card** stands above the live output on the node page, for the
  attempt that runs. Its runtime is split as the pod tells it, and one line under the
  head (`.stages-card__live`) says what the main container uses: `memory now 151.0 MiB`,
  `memory peak so far 210.0 MiB of 2 GiB`, `CPU so far 12.605s`, `read at 12:06:54` and `query 15
  (INSERT) running 610ms`. Where the card has no room for all five, the last ones go to
  the next line, each as a whole. The history row of the attempt beneath shows the same
  numbers. Its query list is open from the start, the slowest first. When the reader
  closes it or chooses its order, that holds for this attempt alone, so the list of the
  next attempt is open again. Under it stands that a query is listed once it has ended.
  The run page has the same card, with new numbers every 5 seconds, in the attempt's own
  row: its query list is closed until the reader opens it, as on every other card there.
- **Where a running attempt has 780px or less** (`.live-attempt`), such as on a phone
  or with the assistant beside the page, each bar of its card stands under the name and
  the time of its stage, so that it keeps a length worth reading, and the median stands
  under the time with its word before it (`median 5.790s`). A long name wraps
  there. It is never bold, and the number of queries stands under it, so that a name
  takes the same lines whether the attempt is in its stage or not. At 352px or less the
  place of the query it waits for is two lines high, since its longest text needs 290px
  and the card's sides take 62px.
- **The query list** (`QueryList`, `.query-list`) opens beneath the card's line of
  the warehouse time, which says how many queries there are
  (`warehouse time · 312 queries`) and has the card's one chevron. The other lines
  of the card keep the chevron's space, so all names start at the same x. The list is
  a tinted block with the 3px accent rail of a nested block, and holds two
  `.nodes-table`s, each in a white box as wide as its table, side by side where there
  is room: the queries added up per kind, and the queries one by one.
  - The second box scrolls by itself (`max-height: min(52vh, 420px)`) under a head
    that stays, so 300 queries leave the rest of the card in reach.
  - Numbers stand at the right of their column, in tabular figures. A column no
    query fills, such as the table of a dbt query, is not there. `Sent at` is a moment
    on the axis of the card's stages (`23.465s`), and `Took` a length. Where nobody
    knows the moment, `Sent at` has a `—` and the column that draws the queries is not
    there.
  - One column draws the queries (`QuerySteps.tsx`, `.query-steps`), on an axis of its
    own from the first query sent to the last answer, under the round times of the
    card's axis. A row has the time before its query in which none waited, in the
    runtime's green, and then the query in the warehouse's amber, so that `As sent` makes
    a staircase; a query keeps its place in both orders. A dashed line through all rows,
    `model starts`, stands where the node's code started. Each part says what it is and
    how long it took on hover: `dbt 661ms`, `INSERT 42ms`. The column takes the width
    the others leave, and is never narrower than 300px: on a phone the box scrolls
    sideways.
  - Both tables start with what took longest. An `Order` select beside the heading
    (`Slowest first`, `As sent`) orders the second, and keeps its choice while
    another view hides the list, on the live Stages card also while the list is closed.
  - A query that failed has the `.pill-sm` `failed`, and another one in the same list
    a `—`.
  - A list that is not whole says so beside the count, `300 of 312 queries shown:
    the slowest`. A list that is not there leaves a neutral `.info-strip` in its
    place that says why, and the numbers per kind stay.
  - No SQL stands anywhere. One line under the list says that continuo never keeps it.
    No line explains the drawing.
- **The run's node time** (`NodeTime`) stands under the counts of the run's status
  bar, below a hairline: the run's length once the run has completed, the node time,
  a bar 12px high over the whole width, the legend with each system's time, and one
  sentence that says why the node time can be longer than the run.
- **A table too wide for its window scrolls in a box of its own**, never the page.
  The run page's table has that box only while it is narrower than 1,000px
  (`.run-table-wrap`, a container query), since a box that scrolls stops the table's
  sticky head; the node page's history and the Performance tab's table always have it
  (`.times-table-wrap`).
- **A table whose rows hold the time of each system is as narrow as it can be**
  (`.times-table`: the history of a node and the nodes of the Performance tab), so that
  its last column, such as `Logs`, the eleventh of a node's history, is in sight in a
  window of 1,440px with the assistant open. Four rules hold in these two tables alone:
  - The time of a system breaks before `(no breakdown)` and `+ unknown`, never
    inside one of them: `SystemCells` gives each part a `.nodes-ts__part`. Every other
    table keeps such a time on one line.
  - Its cells have 8px at their sides, not 14px. The attempts beneath a row start at
    28px, under the words of its first cell.
  - `Image tag` shows the tag alone, with the whole reference as its `title`. A tag
    alone, and a reference without a tag, show as they are.
  - The reason why a run built the node (`.task-reason`) is at most 280px wide and
    breaks anywhere, so it makes no column wider than its date does.

### The chart of a node's runs

`RunChart` stands above the history table and draws the same runs. `RunBars`
(`.run-chart`) draws it, as it draws every chart of runs.

- **One bar per run**, the oldest at the left, on one scale that starts at 0. A bar
  has the parts and the colours of a task's bar, from the baseline up: continuo,
  Kubernetes, the runtime, the warehouse, 2px apart. It is at most 24px wide, rounded
  at its end and square at the baseline.
- **The dot under a bar is the status of the node's task in that run**, not of the
  whole run, in the colours of the run's status bar (`.rp-dot`). A run whose task never
  started has its dot and no bar, and so has a rerun or a rebase that inherited the
  node's success. The words above the bars say which it is: `never started`, `not
  started yet` or `inherited from an earlier run`.
- **The numbers of one run stand above the bars** (`.run-chart__shown`): the run the
  pointer is on, whose place has a tint, or else the newest one that started. There is
  no tooltip. The place keeps its height, so nothing moves with the pointer. A place
  is as high as the plot, so a short bar is as easy to point at as a long one.
- **The median is a dashed line** across the bars in a text colour, with its name and
  number right of it, or on the line where the chart has 560px or less. A bar above
  the line looks like any other.
- **Few words**: at most six round times on the scale, 0 included, and at most six dates under
  the bars. A run on the same day as the date before it shows its time. A chart of
  300px or less has every second date, and a run there shows its time only when the
  date before it in that chart has the same day.
- **The bars take no focus.** The table beneath holds every number of theirs, and a
  screen reader gets each bar as an item of a list, with its time and its parts.

### The Performance tab of a schedule

`PerformanceView` (`.performance-view`) stands under the third tab of the schedule
page. It answers two questions, one card each, 16px apart: how long does the schedule
take when it runs to its end, and which of its nodes take that time. A `Show` select above both cards (`last 7
runs`, `last 14 runs`, `last 30 runs`) sets the runs of both. The numbers on screen
stay until those of a new choice are read, and a muted line beside the select says so
(`Still shown: last 14 runs.`), after 0.3s, so that a quick read shows none. Its
`role="status"` element stands in the tab also while the line has no words.

- **The chart** (`ScheduleRunChart`) is `RunBars`, with five differences from the
  chart of a node:
  - **A bar is one complete run of the schedule**: a run in which every node of the
    schedule succeeded, or a failed run with the reruns and rebases that finished it.
    The words above the bars name the first run and count the others, `Cron run ·
    2 reruns`.
  - A bar has no dot, since the schedule got to its end in each, and the dates stand
    right under the bars. One in which no node started has its line and no bar, and
    reads `no node started`.
  - **A dark line across each bar is the length of the run** (`.run-chart__length`), on
    the scale of the bars. It is 3px high, in the ink of the text and never in the colour
    of a system, with a white edge that keeps it apart from the bar. The same line stands
    before `run length` in the words above the bars.
  - It is the main thing on its page (`.run-chart--tall`): a plot 220px high, and up to
    80px for the place of a run.
  - **Each run takes the focus**, since its numbers stand nowhere else on the tab. When
    the pointer rests on one run and the keyboard comes to another, the one that came
    last counts, and the other again once it leaves.
- **The numbers of one run have room for those of any run**, at each width of the
  chart, so the bars never move with the pointer.
- **The table** (`NodeTimesTable`) has a row per node, the slowest first. The median of
  the whole time is bold and the time of each system stands under the name of the
  system. `Medians of` says how many of the runs count for the node, `5 of 14 runs`,
  and a median that only some of those have a number for says how many, `6.400s (3
  runs)`. A row opens nothing (`.nodes-row--static`): the name of the node is the link.
- **No run and no node is marked as slower than usual**: no arrow, no percentage, no
  colour. The numbers stand below each other and the reader judges.

## Schedule cards

Each schedule on the home page's Runs tab is a `SchedulerCard`
(`ui/src/client/SchedulerCard.tsx`). Every card has the same shape, so a list of
them scans as one: its name, status and controls, one line of facts, then the bar
and counts of its last run. One rule runs through it: quiet when healthy, loud
when broken. Colour appears only where it means something, so a failure stands
out.

```jsx
<div className="detail-card scheduler-card">
  <div className="scheduler-card-header">
    <Link className="schedule-name" to="/schedule/daily" state={{ last_run_id }}>daily</Link>
    <span className="pill-sm pill-sm--running">running</span>
    <span className="info-strip info-strip--warning info-strip--inline">…source 2 releases behind latest</span>
    <div className="scheduler-card-actions" role="group" aria-label="daily controls" tabIndex={-1}>
      {/* split button or Cancel, then Edit cron */}
    </div>
  </div>
  <div className="preview-facts schedule-facts">
    <span className="schedule-cron" title="0 3 * * *">At 03:00</span>
    <span className="preview-facts__sep" aria-hidden="true">·</span>
    <span>Europe/Berlin</span>
    <span className="preview-facts__sep" aria-hidden="true">·</span>
    <span>next 7 Nov 03:00</span>
    <span className="preview-facts__sep" aria-hidden="true">·</span>
    <span title="11/6/2026, 10:56:07 AM">started 2m ago</span>
  </div>
  {/* no-models strip, start error strip */}
  <div className="scheduler-card-body">
    {/* TaskStatusBar */}
    <div className="scheduler-card-summary">
      {/* TaskStatusCounts hideZero */}
      <div className="preview-facts schedule-facts scheduler-card-total">
        <span>28 of 41 nodes complete</span>
        <span className="preview-facts__sep" aria-hidden="true">·</span>
        <span>68%</span>
      </div>
    </div>
  </div>
</div>
```

```css
.scheduler-card         { gap: 10px; padding: 14px 16px; margin-bottom: 12px; cursor: pointer;
                          transition: background .15s, border-color .15s; }
.scheduler-card:hover   { background: #f8f9fa; border-color: #c7d2fe; }
.scheduler-card--failed { box-shadow: inset 3px 0 0 #dc2626, 0 1px 3px rgba(0, 0, 0, .05); }
.scheduler-card-header  { display: flex; flex-wrap: wrap; align-items: center; gap: 8px 12px; }
.scheduler-card-actions { display: flex; flex-wrap: wrap; align-items: center; gap: 8px;
                          margin-left: auto; cursor: default; }
.schedule-cron--paused  { text-decoration: line-through; }
.schedule-cron--raw     { font-family: 'SF Mono', 'Fira Mono', monospace; }
```

Rules:

- **The surface is `.detail-card`**, the card of the Nodes tab. Its hover is that
  of the other clickable surfaces (`.schedule-tile`, `.pick-row`).
- **The status is a `.pill-sm`** through `taskPillClass`, with `taskStatusTitle` on
  hover: the last run's status, or `never run`. It sits beside the name, as on the
  run page's header. A stale run adds the drift chip after it, the same
  `.info-strip--inline` the run page shows.
- **The only rail is a failed run's**: 3px of red, drawn inside the card by an inset
  shadow, so the card's content lines up with its neighbours'. A running or
  succeeded card has none.
- **The facts line says when the schedule runs, then how old its last run is.** The
  cron in the server's words comes first, its raw form in `title` (`.schedule-cron`);
  with no words, the raw cron in monospace (`.schedule-cron--raw`). Then its
  timezone, then `next 28 Oct 01:00` in that timezone, or
  `paused by bob@example.com · 27 Oct 14:02` in the viewer's. A manual schedule
  shows `No cron: runs only when someone starts it`. `started 18m ago` (`formatRelative`,
  `started just now` under a minute) ends the line, with the exact time in `title`;
  it reads `started` because the time is when the run was created. A fact that is
  not known is absent. The line is the `.preview-facts` line of a list, set at the
  card's 12px, its facts joined by `joinFacts` (`PreviewList.tsx`); they wrap between
  each other, and long cron words also wrap within themselves.
- **A paused schedule's one pill**, `.pill-sm--paused` (the neutral-warning palette),
  starts the facts line, and its cron is struck through (`.schedule-cron--paused`). A
  scheduled or manual schedule has no such pill: the facts line already says so.
- **The name is the real link**, with the last run in its navigation state. A click
  anywhere else on the card is a mouse shortcut for it, as a row is on the Releases
  table: it leaves a modified click to the browser and ignores the click that ends a
  text selection. The controls, the drift chip and the no-models strip do not
  navigate. A browser starts no text selection on a link, so a drag on the name drags
  the link; never set it `draggable={false}`, which turns that drag into a click. To
  copy a name, start the drag just left of it.
- **One run control at a time.** While no run is active the card offers the split
  button (Run, Test, Build). While a run is active it offers `Cancel`
  (`.btn--danger`): a run cannot be started then, so there is no disabled button
  saying so. A press stays on screen until its request has answered and `Started`
  has shown, and `Cancel` appears as soon as a run is active, so it is never hidden
  while there is a run to cancel; for a moment both show. Their order is Start,
  Cancel, Edit cron, so `Cancel` does not move once it appears.
- **When the focused run control leaves**, the focus moves to the group of controls
  (`.scheduler-card-actions`, `role="group"`, `tabIndex={-1}`, no ring), which holds the
  keyboard's place: the next Tab reaches the control that remains. It never moves to
  that control itself, because a key meant for `Cancel` must not land on Start, which
  has no confirmation. Focus the operator moved elsewhere stays there. Whether the focus
  is on a control that is leaving is read in the render before it goes: a removal fires
  `blur` too, so tracking blur cannot tell it from a move.
- **`Edit cron`** (scheduled or paused) / **`Add cron`** (manual) is a
  `.btn--secondary`, last of the card's controls, and opens the cron dialog. Only an
  operator sees it, by the session's role (`useCurrentUser()`); a viewer
  sees no button rather than a disabled one.
- **The body is the last run's status bar and counts** (see "Run status bar and
  counts"), with `hideZero`. Beside the counts, `28 of 41 nodes complete · 68%` while
  a run is active, and `41 nodes` once it has ended, so a failed run never reads
  `100%`. Until the first read of a run settles, the body holds its height as an empty
  track, so the card does not grow when the tasks arrive. Tasks are held with the run
  they belong to, so a new run never shows the counts of the one before. A failed first
  read, a run with no tasks and a schedule that never ran have no body.
- **A scheduled name with no models** (no model of the live release has its
  tag) carries an `.info-strip--warning` under the facts: "No model in the
  live release has the tag **daily**. Each fire records a failed run until a
  release brings them back, or you remove its cron." A paused or manual
  schedule fires nothing and has no such strip. A refused start's
  `.info-strip--error` sits in the same place, does not navigate, and goes once the
  card shows a newer run, since there is no Start to press and clear it during that
  run.
- **The rows wrap** when they do not fit: the controls move to the next line as one
  group, right-aligned, and the facts and counts wrap between their items.
  `ui/tests/client/styles-schedule-card-header.test.ts` pins this.
- **No schedules** is an `.info-strip--neutral` saying how one appears, not a bare
  paragraph.

## Schedule tiles

Used inside the homepage `Topology` tab. One tile per schedule
with at least one active topology node, then one **Dormant** tile when the
live release has dormant nodes (nodes with no schedule tag). Clicking the
tile navigates; the whole tile IS the click target.

```css
.schedule-tile-grid { display: flex; flex-wrap: wrap; gap: 12px; margin-top: 12px; }

.schedule-tile      { display: flex; flex-direction: column; align-items: flex-start;
                      gap: 4px; min-width: 180px; padding: 12px 16px;
                      background: #fff; border: 1px solid #e2e8f0;
                      border-radius: 6px; cursor: pointer; text-align: left;
                      font: inherit;
                      transition: background .15s, border-color .15s; }

.schedule-tile:hover { background: #f8f9fa; border-color: #c7d2fe; }

.schedule-tile__name { font-weight: 600; font-size: 13px; color: #111827; }
.schedule-tile__meta { font-size: 12px; color: #6b7280; }
```

Content rules:

- One bold title line (the schedule name).
- Exactly one metadata line: `N nodes · updated Xm ago`.
- The Dormant tile (`DormantTile`) is the same `.schedule-tile`, last in the
  grid: the title `Dormant` and the line `N dormant nodes · run by hand`
  (`1 dormant node` for one). It opens the Nodes tab filtered to dormant
  nodes (`/?tab=nodes&dormant=1`). With no dormant node there is no tile, not
  a tile reading 0.
- Never embed action buttons inside a tile. The tile is the action.
- For "no topology yet" states render an `.info-strip--neutral` in
  place of the grid — do not render empty tiles. A live release whose every
  node is dormant shows the grid with the Dormant tile alone.

## Provenance line

One line directly under the header of a detail page saying what the page
is about, before any strip or section. Used on the release page
(`Changes core · acme/demo @ c2d1add ↗`) and the release-check page
(`Release check for release rel-1 · round 1, try 2 · project core · dbt`).

```jsx
<p className="page-sub">
  Changes <strong>core</strong>
  <span className="page-sub__sep">·</span>
  <a href={rel.commit_url} target="_blank" rel="noopener noreferrer">acme/demo @ c2d1add ↗</a>
</p>
```

```css
.page-sub      { display: flex; flex-wrap: wrap; align-items: center; gap: 6px;
                 margin: -6px 0 14px; font-size: 12.5px; color: #6b7280; }
.page-sub strong { color: #1e293b; font-weight: 600; }
.page-sub a    { color: #4338ca; text-decoration: none; }
.page-sub__sep { color: #cbd5e1; }
```

Rules:

- One line, plain words; `strong` marks the subject, never a status.
- A link-out ends with `↗` and opens in a new tab; a fact that cannot be
  linked (no repo or commit recorded) is simply absent, never a dead link.
  The client never builds an external URL itself: the ui server attaches
  `commit_url` under the install's GitHub host (derived from
  `GITHUB_API_BASE_URL`), so a GitHub Enterprise install links to its own
  host.
- Separate facts with `.page-sub__sep`, not punctuation inside the text.

## Service tiles

The set of service images a run executes with, on the release and
release-check detail pages (`ProjectTiles`, `ui/src/client/ProjectTiles.tsx`).
One tile per service. Tiles are identity, not navigation: nothing happens
on click, so there is no hover state.

```jsx
<div className="section-header">
  <div className="section-header__main">
    <span className="section-header__title">Services</span>
    <span className="section-header__count">7</span>
  </div>
  <div className="section-header__sub">core is new in this release · 6 carried over from production</div>
</div>
<div className="service-tile-grid">
  <div className="service-tile service-tile--changed">
    <div className="service-tile__head">
      <span className="nodes-group-dot" style={{ background: accent }} />
      <span className="service-tile__name">core</span>
      <span className="pill-sm pill-sm--changed">changed</span>
    </div>
    <div className="service-tile__tag">c2d1add</div>
  </div>
  …
</div>
```

```css
.service-tile-grid  { display: grid; gap: 10px; margin: 12px 0 18px;
                      grid-template-columns: repeat(auto-fill, minmax(210px, 1fr)); }
.service-tile       { display: flex; flex-direction: column; gap: 5px; min-width: 0;
                      padding: 10px 12px; background: #fff;
                      border: 1px solid #e2e8f0; border-radius: 6px; }
.service-tile__head { display: flex; align-items: center; gap: 8px; min-width: 0; }
.service-tile__name { flex: 1; font-size: 13px; font-weight: 600; color: #111827;
                      overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.service-tile__tag  { font-family: 'SF Mono', 'Fira Mono', monospace; font-size: 11.5px;
                      color: #6b7280; word-break: break-all; }
.service-tile--changed { border-color: #c7d2fe; background: #fbfbff; }
.pill-sm--changed   { background: #eef2ff; color: #4338ca; }
```

Rules:

- Tiles sort by service name so a service sits in the same spot on every
  release; the accent dot is the service's colour from `buildProjectColors`
  (see Project accents), never a status hue.
- Exactly one tile carries `--changed` and the `changed` chip: the service
  whose image is new in this run. The section sub-line says so and counts
  the rest as carried over, naming the kind of run the page shows
  (`subject`: "release", or "release check") and where the rest came
  from (`carriedFrom`: "production" for a candidate, whose other images come
  from the production pointers; for a release check, the
  release it verifies, since its image set is that release's with the fixed
  project swapped in). When the changed project is the only one, the
  sub-line stops after "is new in this release". Unknown changed project:
  no chip, no sub-line.
- The image tag is whatever the release recorded — a short tag or a full
  registry reference — in monospace, wrapping inside its tile.
- No images recorded yet: render nothing, not an empty section.

## Release check timeline

A release check's path through its legs, on the release and release-check
detail pages (`ReleaseCheckTimeline`, `ui/src/client/ReleaseCheckTimeline.tsx`):
one step per recorded transition, in order, joined by connectors.

```jsx
<div className="section-header">…Timeline…</div>
<ol className="release-timeline">
  <li className="release-timeline__step">
    <span className="release-timeline__connector" aria-hidden="true" />
    <div className="release-timeline__body">
      <span className="pill-sm pill-sm--running">compiling</span>
      <span className="release-timeline__at">2026-09-05 14:25:36</span>
    </div>
  </li>
  <li className="release-timeline__step release-timeline__step--upcoming">
    <span className="release-timeline__connector" aria-hidden="true" />
    <div className="release-timeline__body">
      <span className="pill-sm">seed_building<span className="sr-only"> (upcoming)</span></span>
      <span className="release-timeline__hint">if seeds changed</span>
    </div>
  </li>
</ol>
```

```css
.release-timeline           { display: flex; align-items: flex-start; list-style: none;
                              margin: 14px 0 18px; padding: 0 0 4px; overflow-x: auto; }
.release-timeline__step     { display: flex; align-items: flex-start; }
.release-timeline__connector { width: 28px; height: 1px; margin-top: 9px; background: #cbd5e1;
                              flex-shrink: 0; }
.release-timeline__step:first-child .release-timeline__connector { display: none; }
.release-timeline__body     { display: flex; flex-direction: column; gap: 4px; }
.release-timeline__at,
.release-timeline__line     { font-size: 11.5px; color: #64748b;
                              font-variant-numeric: tabular-nums; }
.release-timeline__at       { white-space: nowrap; }
.release-timeline__line     { max-width: 32ch; }
.release-timeline__step--upcoming .pill-sm { background: transparent; color: #94a3b8;
                              border: 1px dashed #cbd5e1; }
.release-timeline__step--upcoming .release-timeline__connector { height: 0; background: transparent;
                              border-top: 1px dashed #cbd5e1; }
.release-timeline__hint     { font-size: 11px; color: #94a3b8; white-space: nowrap; }
```

Rules:

- Each step's pill is the same `pill-sm` the header pill uses for that
  status (`releasePillClass`), with the transition's timestamp beneath it.
- While the run is still in flight, the stages it has not reached yet
  follow as ghosted, undated steps, so a two-step timeline reads as
  progress rather than as a list. The ghosts are the path the run's kind
  takes (`upcomingStages`, fed `manifest_kind` and `bootstrap`): a python
  run has no `compiling` and no `seed_building`; a bootstrap release ends
  at `parsing`. A stage that does not run on every path carries a caption
  saying what it depends on (`.release-timeline__hint`: "if seeds changed",
  "unless nothing changed"), so the preview never promises a stage the run
  will silently skip. A ghost's pill carries a visually hidden
  " (upcoming)" (`.sr-only`) so a screen reader does not hear it as a
  completed step. A finished run has no ghosts.
- A step may carry facts of its own under its timestamp, one
  `.release-timeline__line` each (muted, and wrapping inside `32ch` so a long
  line does not push the later steps out of view). The `parsing` step of a
  release whose parse reported its timings carries two, from `parseLines`:
  `parsing 2.1 s` and `generating contracts 0.6 s · 48 contracts (dbt 45,
  python 3)`. Seconds have one decimal, rounded half up, and a long parse
  stays in seconds (`125.4 s`). The count follows the parse: a family with no
  contracts is left out of the parentheses, a release with none says
  `0 contracts` with no parentheses, one contract is `1 contract`, and a parse
  that reported its durations but no count leaves the count out. A release
  whose parse reported nothing has no such line, and a ghost step never has
  one.
- The list scrolls horizontally inside its own container on narrow
  viewports; it never wraps and never scrolls the page sideways.

## Sign-in page

The only page rendered to an unauthenticated user. Uses the standard `.page`
shell; the single surface is a centered card.

```css
.signin-card        { max-width: 360px; margin: 96px auto 0; background: #fff;
                      border: 1px solid #e2e8f0; border-radius: 6px; padding: 24px;
                      display: flex; flex-direction: column; gap: 12px;
                      align-items: flex-start; }
.signin-card__hint  { font-size: 12px; color: #6b7280; margin: 0; }
```

Rules:

- The card title uses the `.section-header__title` micro-label treatment.
- The sign-in action is the page's single confirming action and uses
  `.btn--primary` (same rationale as a modal's confirming verb). It is an
  anchor to `/auth/login`, not a JavaScript handler.
- Login errors (`no_role`, `login_failed`) render as an `.info-strip--error`
  inside the card, above the button.
- No password fields, ever — authentication is delegated to the deployer's
  identity provider.

## User menu

Identity + sign-out, the last item of `.page-actions` in every page's
`.page-header` (`PageHeader` renders it; pages never place it themselves).

```css
.user-menu          { margin-left: auto; display: flex; align-items: center; gap: 8px; }
.user-menu__email   { font-size: 12px; color: #6b7280; max-width: 240px;
                      overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
```

The sign-out action is a `.btn--secondary` following the standard button state
rules (`Sign out` → `Signing out…` with `.is-loading`).

## Assistant panel

The agent-chat chat, docked as a fixed 360px right-hand sidebar. It reuses
the system's buttons and info-strips; the only things it adds are message
bubbles, an inline confirm prompt, and an input row. It introduces no new
button or banner language.

```css
.chat-panel          { flex: 0 0 360px; display: flex; flex-direction: column;
                       border-left: 1px solid #e2e8f0; background: #f8f9fa;
                       height: 100vh; position: sticky; top: 0; }
.chat-panel__header  { display: flex; align-items: center; gap: 8px;
                       padding: 12px 14px; border-bottom: 1px solid #e2e8f0;
                       background: #fff; }
.chat-panel__title   { /* .section-header__title treatment */
                       font-size: 11px; font-weight: 700; color: #94a3b8;
                       text-transform: uppercase; letter-spacing: 0.7px;
                       margin-right: auto; }
.chat-msg            { padding: 8px 12px; border-radius: 6px; font-size: 13px;
                       line-height: 1.45; max-width: 88%; }
.chat-msg--user      { align-self: flex-end; background: #4338ca; color: #fff; }
.chat-msg--assistant { align-self: flex-start; background: #fff;
                       border: 1px solid #e2e8f0; }
.chat-msg--tool      { align-self: flex-start; color: #6b7280; font-size: 12px; }
```

Rules:

- **Header** carries the `Assistant` title using the `.section-header__title`
  micro-label treatment. `Stop` (only while streaming) and `New chat` are
  `.btn .btn--secondary`, right-aligned.
- **Message bubbles.** User messages are solid indigo, right-aligned; assistant
  messages are white cards with an `#e2e8f0` border, left-aligned; both use a
  6px radius. The tool line (`running <code>…</code>…`) is gray 12px,
  left-aligned. Inline `code` inside a bubble renders at 11.5px monospace, the
  same idiom as the log block.
- **Confirm prompt.** When the assistant asks to run a tool, the prompt renders
  inline as an `.info-strip--info` followed by a `.chat-confirm__actions` row
  with `Confirm` (`.btn--primary`, the confirming verb) and `Deny`
  (`.btn--secondary`). Once resolved it collapses to muted italic outcome text
  (`.chat-confirm__outcome`: `confirmed` / `denied`) with no active buttons.
  This is a deliberate, bounded exception to the Modals rule: a conversational
  agent must not throw a full-screen overlay for every tool it wants to run, so
  the confirmation stays in the message flow. It does not license inline
  confirmations anywhere else — outside the chat panel, confirmations are still
  modals.
- **Errors** render as a standard `.info-strip--error`, left-aligned in the
  message column. The panel has no bespoke error style.
- **Notices.** A notice is a line continuo writes into the thread, not the
  model: a Model refusal (`model_refusal`) or an answer cut off at its length
  limit (`cut_off`). It renders as an `.info-strip--warning` with the `ⓘ` icon,
  stretched across the message column (`.chat-notice`, `role="note"`), its
  Markdown text in `.chat-notice__text`, so it never reads as an assistant
  bubble. A `model_refusal` notice takes the place of the refused answer's
  half-written text; a `cut_off` notice follows the answer it is about.
- **Input row.** A bordered input (4px radius, 12px control font) with a
  trailing `Send` (`.btn--secondary`). The input and `Send` are disabled while
  the assistant is streaming or a confirm is pending.

## Things to avoid

- New `.foo-btn` or `.foo-banner` classes — extend `.btn` / `.info-strip`
  variants instead, and update this file.
- `style="…"` inline overrides on visual elements.
- Checkmark glyphs in button labels (`✓ Done`). Use the green
  `.is-success` state.
- Emoji, as a status marker or in a button label. A status is a pill or a square
  dot (`.rp-dot`), whose colour says the same thing everywhere; an action is its verb.
- Inline red error text next to buttons. Use `.info-strip--error`
  below the action row.
- Fixed widths that break responsive flow (other than the
  `.page-content--readable` opt-in cap and the schedule latest page's
  320 px right column, which moves under the graph on a window narrower
  than 800 px, see "Project boxes").
- Toast notifications, snackbars, or any feedback layer that doesn't
  match the button-colour + info-strip language.

## Adding to the system

If a need arises that doesn't fit:

1. First check whether an existing pattern fits with a different copy
   choice.
2. If not, propose the addition here (new variant, new pattern) BEFORE
   shipping the UI change. The whole point of this file is to keep
   ui feeling like the same product.
