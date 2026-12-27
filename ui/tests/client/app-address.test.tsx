// @vitest-environment jsdom
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { act, render, screen } from '@testing-library/react';
import App from '../../src/client/App';
import { RunServer } from './fixtures/run-server';

// A person's presses and keys can come faster than a page is drawn. The test sends them
// with nothing in between but what a browser does between two events, which is to run the
// microtasks. React draws as in a browser, not at the end of each step of the test.
const environment = globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean };
const betweenEvents = () => Promise.resolve();

beforeEach(async () => {
  const server = new RunServer();
  server.add('first', 'succeeded', { tasks: [{ node: 'orders', status: 'succeeded' }, { node: 'customers', status: 'succeeded' }] });
  vi.stubGlobal('fetch', async (input: RequestInfo | URL) => {
    if (String(input) === '/auth/me') {
      return new Response(JSON.stringify({ userId: 'u', email: 'a@x', name: 'A', role: 'viewer' }));
    }
    return server.fetch(input);
  });
  window.history.replaceState(null, '', '/schedule/daily');
  environment.IS_REACT_ACT_ENVIRONMENT = true;
  await act(async () => { render(<App />); });
  await screen.findByRole('link', { name: 'orders' });
  environment.IS_REACT_ACT_ENVIRONMENT = false;
});
afterEach(() => {
  environment.IS_REACT_ACT_ENVIRONMENT = true;
  vi.unstubAllGlobals();
  window.history.replaceState(null, '', '/');
});

const filterBox = () => screen.getByPlaceholderText('Filter nodes…') as HTMLInputElement;
const viewShown = () => document.querySelector('.seg-toggle .on')!.textContent;

// Makes the text of the filter box what a key press would make it.
async function type(change: (shown: string) => string) {
  const input = filterBox();
  Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, 'value')!.set!.call(input, change(input.value));
  input.dispatchEvent(new Event('input', { bubbles: true }));
  await betweenEvents();
}
async function press(name: string | RegExp) {
  screen.getByRole('button', { name }).click();
  await betweenEvents();
}

it('keeps every character typed in the filter', async () => {
  for (const character of 'orders') await type(shown => shown + character);
  expect(filterBox().value).toBe('orders');
  expect(window.location.search).toBe('?search=orders');
  expect(screen.queryByRole('link', { name: 'customers' })).toBeNull();
});

it('takes back a character that is typed and deleted at once', async () => {
  await type(shown => `${shown}o`);
  await type(shown => shown.slice(0, -1));
  expect(filterBox().value).toBe('');
  expect(window.location.search).toBe('');
});

it('keeps two changes of the address that follow each other at once', async () => {
  await type(() => 'orders');
  await press(/^Failed/);
  expect(window.location.search).toBe('?search=orders&status=failed');
});

it('goes back to the List with a press right after the one on Graph', async () => {
  await press('Graph');
  await press('List');
  expect(viewShown()).toBe('List');
  expect(window.location.search).toBe('');
});
