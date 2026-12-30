// MemoryNote shows what memoryNote says of a task: under the task's row, and on top of its
// attempts while they are open. The setting between backticks is code.
export default function MemoryNote({ note }: { note: string }) {
  return (
    <div className="memory-note">
      <span className="remediation-subrow__label">memory</span>
      <p className="memory-note__text">
        {note.split('`').map((part, i) => (i % 2 === 1 ? <code key={i}>{part}</code> : part))}
      </p>
    </div>
  );
}
