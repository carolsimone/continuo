import { useLayoutEffect, useRef, useState } from 'react';
import { useAddressParam } from './useAddressParam';

// useAddressText is the text of an input that the page's address keeps in a query parameter.
// The router draws a new address after the key press that wrote it, and an input that waited
// for it would lose what a person types in between, so the input has its own text. It takes
// the text of the address when something else changed that, such as the browser's Back.
export function useAddressText(param: string): [string, (text: string) => void] {
  const [named, setNamed] = useAddressParam(param, 'replace');
  const inAddress = named ?? '';
  const [text, setText] = useState(inAddress);
  const written = useRef(inAddress);

  useLayoutEffect(() => {
    if (inAddress === written.current) return;
    written.current = inAddress;
    setText(inAddress);
  }, [inAddress]);

  const type = (next: string) => {
    written.current = next;
    setText(next);
    setNamed(next);
  };
  return [text, type];
}
