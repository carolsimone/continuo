import { useLocation, useSearchParams } from 'react-router';

// useAddressParam is one query parameter of the page's address: its value, null when the
// address has none, and what sets it, where null takes it out. A change keeps the other
// parameters and what the page was opened with; setting the value it has changes nothing.
// history says what a change does to the browser's history: 'push' adds an entry, so Back
// undoes it, and 'replace' adds none.
export function useAddressParam(param: string, history: 'push' | 'replace'): [string | null, (value: string | null) => void] {
  const [searchParams, setSearchParams] = useSearchParams();
  const { state } = useLocation();
  const current = searchParams.get(param) || null;
  const setValue = (value: string | null) => {
    if ((value || null) === current) return;
    const next = new URLSearchParams(searchParams);
    if (value) next.set(param, value);
    else next.delete(param);
    setSearchParams(next, { replace: history === 'replace', state });
  };
  return [current, setValue];
}
