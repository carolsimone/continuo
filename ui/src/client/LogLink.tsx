// LogLink opens a log in a new tab, or is a dash while there is no log to open. Its
// click and key events stop here, so the row around it does not open or close.
export default function LogLink({ href, label }: { href: string | null | undefined; label: string }) {
  if (!href) return <span className="nodes-dash">—</span>;
  return (
    <a
      href={href}
      target="_blank"
      rel="noopener noreferrer"
      className="nodes-log-link"
      onClick={e => e.stopPropagation()}
      onKeyDown={e => e.stopPropagation()}
    >
      {label}
    </a>
  );
}
