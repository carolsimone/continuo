import type { ReactNode } from 'react';
import { MemoryRouter, Route, Routes, useLocation } from 'react-router';

// RunPage shows its children as the page of the schedule daily at the given address. A link
// to a node leads to a page that says where it was opened: see openedNodePage.
export default function RunPage({ address = '/schedule/daily', children }: { address?: string; children: ReactNode }) {
  return (
    <MemoryRouter initialEntries={[address]}>
      <Routes>
        <Route path="/schedule/:name" element={children} />
        <Route path="/node/:fqn" element={<NodePage />} />
      </Routes>
    </MemoryRouter>
  );
}

function NodePage() {
  const { pathname, search, state } = useLocation();
  return <div data-testid="node-page">{JSON.stringify({ address: pathname + search, state })}</div>;
}

// openedNodePage gives the address and the navigation state of the node page a link opened.
export function openedNodePage(): { address: string; state: unknown } {
  return JSON.parse(document.querySelector('[data-testid="node-page"]')!.textContent!);
}
