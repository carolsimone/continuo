// @vitest-environment jsdom
import { afterEach, beforeEach, expect, it } from 'vitest';
import { act, render, screen } from '@testing-library/react';
import { MemoryRouter, useLocation } from 'react-router';
import { useAddressText } from '../../src/client/useAddressText';

// React draws as a browser would, not at the end of each step of the test, so the router's
// new address comes after the key press that wrote it.
const environment = globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean };
beforeEach(() => { environment.IS_REACT_ACT_ENVIRONMENT = false; });
afterEach(() => { environment.IS_REACT_ACT_ENVIRONMENT = true; });

function Input() {
  const [text, setText] = useAddressText('search');
  return <><input value={text} onChange={e => setText(e.target.value)} /><p>{useLocation().search}</p></>;
}

// Adds one character to what the input shows, as a key press does.
function pressKey(input: HTMLInputElement, character: string) {
  const setValue = Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, 'value')!.set!;
  setValue.call(input, input.value + character);
  input.dispatchEvent(new Event('input', { bubbles: true }));
}

it('keeps every character a person types before the router has drawn the new address', async () => {
  environment.IS_REACT_ACT_ENVIRONMENT = true;
  await act(async () => { render(<MemoryRouter><Input /></MemoryRouter>); });
  environment.IS_REACT_ACT_ENVIRONMENT = false;
  const input = screen.getByRole('textbox') as HTMLInputElement;

  for (const character of 'orders') pressKey(input, character);
  expect(input.value).toBe('orders');
  await expect.poll(() => document.querySelector('p')!.textContent).toBe('?search=orders');
  expect(input.value).toBe('orders');
});
