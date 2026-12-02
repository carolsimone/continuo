import { useEffect, useState } from 'react';

// DiffView mirrors the LogView component in ReleaseDetailPage: toggle view/hide,
// fetch content from /api/logs?key=<uri>, and link out to the full source.
// The first edit of a fix opens by default — the diff is what a
// reviewer judges first — and the rest stay one click away.
export default function DiffView({ uri, defaultOpen = false }: { uri: string; defaultOpen?: boolean }) {
  const [open, setOpen] = useState(defaultOpen);
  const [content, setContent] = useState<string | null>(null);
  const [err, setErr] = useState<string | null>(null);
  const logUrl = `/api/logs?key=${encodeURIComponent(uri)}`;

  const load = () => {
    setErr(null);
    fetch(logUrl)
      .then(r => (r.ok ? r.text() : Promise.reject(new Error(`HTTP ${r.status}`))))
      .then(setContent)
      .catch(e => setErr(e.message));
  };
  useEffect(() => { if (defaultOpen) load(); }, []); // eslint-disable-line react-hooks/exhaustive-deps

  const toggle = () => {
    if (open) { setOpen(false); return; }
    setOpen(true);
    if (content === null) load();
  };

  return (
    <>
      <button type="button" className="btn btn--secondary" onClick={toggle}>
        {open ? 'hide' : 'view'}
      </button>{' '}
      <a className="btn btn--secondary" href={logUrl} target="_blank" rel="noreferrer">
        open full ↗
      </a>
      {open && (err
        ? <div className="info-strip info-strip--error"><span className="info-strip__icon">⚠</span>{err}</div>
        : <pre className="log-block">{content ?? 'loading…'}</pre>)}
    </>
  );
}
