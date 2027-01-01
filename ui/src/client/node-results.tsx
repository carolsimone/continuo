import { ReactNode, useState } from 'react';
import { NodeValidationResult } from './types';
import { groupByStage, fixKey, releasePillClass, stageLabel } from './release-helpers';
import { attemptLogByIDHref } from './attempt-log';

// PREVIEW_BYTES is how much of a log the inline viewer shows: a full log from
// the customer's bucket can be far longer than a page holds, and the link
// opens the whole of it.
const PREVIEW_BYTES = 256 * 1024;

// LogPreview is what the inline viewer shows of a log: its first
// PREVIEW_BYTES at most, and whether the log goes on past them.
interface LogPreview {
  text: string;
  cut: boolean;
}

// readPreview reads at most PREVIEW_BYTES of a log's body and cancels the
// rest of the read, so a long log neither fills the page's memory nor keeps
// the worker sending it. A multi-byte character the limit splits is left out.
async function readPreview(r: Response): Promise<LogPreview> {
  if (!r.body) {
    const text = await r.text();
    return { text, cut: false };
  }
  const reader = r.body.getReader();
  const decoder = new TextDecoder();
  let text = '';
  let read = 0;
  for (;;) {
    const { done, value } = await reader.read();
    if (done) return { text: text + decoder.decode(), cut: false };
    const room = PREVIEW_BYTES - read;
    if (value.length > room) {
      text += decoder.decode(value.subarray(0, room), { stream: true });
      await reader.cancel();
      return { text, cut: true };
    }
    text += decoder.decode(value, { stream: true });
    read += value.length;
  }
}

// LogView renders a node's log: a toggle that fetches and shows the log
// inline on first open, and a link to the full log in a new tab. href is
// where the log opens: continuo's copy of a failed node's log, or the full
// log the worker reads from the customer's bucket. Inline it shows the log's
// first 256 KiB (readPreview), and says so when the log goes on. A log that
// cannot be read shows the route's own text, such as where the log lies in
// the bucket while the worker is offline. Shared by the release detail page
// and the release check detail page — both show the same per-node results
// table.
export function LogView({ href }: { href: string }) {
  const [open, setOpen] = useState(false);
  const [content, setContent] = useState<LogPreview | null>(null);
  const [err, setErr] = useState<string | null>(null);

  const toggle = () => {
    if (open) { setOpen(false); return; }
    setOpen(true);
    if (content === null) {
      setErr(null);
      fetch(href)
        .then(async r => {
          if (!r.ok) {
            const text = await r.text();
            throw new Error(text.trim() || `HTTP ${r.status}`);
          }
          return readPreview(r);
        })
        .then(setContent)
        .catch(e => setErr(e.message));
    }
  };

  return (
    <>
      <button type="button" className="btn btn--secondary" onClick={toggle}>{open ? 'hide' : 'view'}</button>{' '}
      <a className="btn btn--secondary" href={href} target="_blank" rel="noreferrer">open full log ↗</a>
      {open && (err
        ? <div className="info-strip info-strip--error"><span className="info-strip__icon">⚠</span>{err}</div>
        : <>
            <pre className="log-block">{content ? content.text : 'loading…'}</pre>
            {content?.cut && <p className="empty">Only the first 256 KiB of the log is shown here; open the full log for the rest.</p>}
          </>)}
    </>
  );
}

// logHref is where a node's log opens: continuo's copy of it (dbt_log_uri), or
// the log its attempt wrote to the customer's bucket (attempt_id), a succeeded
// one's, which the worker reads from there. Undefined for a node with neither,
// such as a parse failure, which happens before any Job runs.
function logHref(n: NodeValidationResult): string | undefined {
  if (n.dbt_log_uri) return `/api/logs?key=${encodeURIComponent(n.dbt_log_uri)}`;
  if (n.attempt_id) return attemptLogByIDHref(n.attempt_id);
  return undefined;
}

// logCell renders a node's Log column: what the leg said of the node, word for
// word, since that text names what to change, and the fetch-on-open viewer of
// the node's log.
function logCell(n: NodeValidationResult) {
  const href = logHref(n);
  if (!n.detail && !href) return '—';
  return (
    <>
      {n.detail && <pre className="node-detail-block">{n.detail}</pre>}
      {href && <LogView href={href} />}
    </>
  );
}

// NodeResultsTable renders a release check's per-node results grouped by
// stage: the same table for a candidate release and a fix's release check.
// fixCell, when given, adds the Fix column the release page fills with each
// node's remediation state; a release check has no fixes of its own, so
// its page omits it.
export function NodeResultsTable({ perNode, fixCell }: {
  perNode: NodeValidationResult[];
  fixCell?: (stage: string, node: NodeValidationResult) => ReactNode;
}) {
  if (perNode.length === 0) {
    return (
      <>
        <div className="section-header">
          <div className="section-header__main">
            <span className="section-header__title">Per-node results</span>
          </div>
        </div>
        <p className="empty">No per-node results.</p>
      </>
    );
  }
  return (
    <>
      {groupByStage(perNode).map(({ stage, nodes }) => (
        <div key={stage}>
          <div className="section-header">
            <div className="section-header__main">
              <span className="section-header__title">{stageLabel(stage)}</span>
              <span className="section-header__count">{nodes.length}</span>
            </div>
          </div>
          <table className="nodes-table">
            <thead>
              <tr><th>Node</th><th>Status</th><th>Duration</th><th>Log</th>{fixCell && <th>Fix</th>}</tr>
            </thead>
            <tbody>
              {nodes.map(n => {
                const isTest = n.node_type === 'dbt-test';
                const statusWord = isTest
                  ? (n.status === 'ok' ? 'binds' : n.status === 'failed' ? 'does not bind' : n.status)
                  : n.status;
                return (
                  <tr key={fixKey(stage, n.node_id)}>
                    <td>
                      <div className="nodes-node-name">
                        {n.node_id}
                        {isTest && <span className="pill-sm pill-sm--muted">test</span>}
                      </div>
                      {n.file_path && <div className="nodes-node-subpath">{n.file_path}</div>}
                    </td>
                    <td>
                      <span className={`pill-sm ${releasePillClass(n.status).replace('pill--', 'pill-sm--')}`}>{statusWord}</span>
                    </td>
                    <td>{n.duration_ms ? `${n.duration_ms} ms` : '—'}</td>
                    <td>{logCell(n)}</td>
                    {fixCell && <td>{fixCell(stage, n)}</td>}
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      ))}
    </>
  );
}
