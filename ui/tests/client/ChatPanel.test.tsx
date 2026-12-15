// @vitest-environment jsdom
import { describe, it, expect, vi } from 'vitest';
import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import ChatPanel from '../../src/client/chat/ChatPanel';
import type { ChatItem } from '../../src/client/chat/chat-state';

const noopConfirm = () => {};
const noopInterrupt = () => {};

describe('ChatPanel', () => {
  it('renders user, tool, assistant (markdown), and error items', () => {
    const items: ChatItem[] = [
      { kind: 'user', text: 'how is daily?' },
      { kind: 'tool', command: 'continuo schedule status daily' },
      { kind: 'assistant', text: '**All** green', done: true },
      { kind: 'error', message: 'agent failed' },
    ];
    render(
      <ChatPanel
        items={items}
        connected
        pendingConfirm={null}
        streaming={false}
        onSend={() => {}}
        onNewChat={() => {}}
        onConfirm={noopConfirm}
        onInterrupt={noopInterrupt}
      />,
    );
    expect(screen.getByText('how is daily?')).toBeInTheDocument();
    expect(screen.getByText('continuo schedule status daily')).toBeInTheDocument();
    expect(screen.getByText('All').tagName).toBe('STRONG');
    expect(screen.getByText('agent failed')).toBeInTheDocument();
  });

  it('sends the trimmed draft and clears the input', async () => {
    const onSend = vi.fn();
    render(
      <ChatPanel
        items={[]}
        connected
        pendingConfirm={null}
        streaming={false}
        onSend={onSend}
        onNewChat={() => {}}
        onConfirm={noopConfirm}
        onInterrupt={noopInterrupt}
      />,
    );
    const input = screen.getByLabelText('Message') as HTMLInputElement;
    await userEvent.type(input, '  hello  ');
    await userEvent.click(screen.getByRole('button', { name: 'Send' }));
    expect(onSend).toHaveBeenCalledWith('hello');
    expect(input.value).toBe('');
  });

  it('keeps the input enabled when connected and no pending confirm', () => {
    render(
      <ChatPanel
        items={[]}
        connected
        pendingConfirm={null}
        streaming={false}
        onSend={() => {}}
        onNewChat={() => {}}
        onConfirm={noopConfirm}
        onInterrupt={noopInterrupt}
      />,
    );
    expect(screen.getByLabelText('Message')).toBeEnabled();
  });

  it('disables input while a confirm is pending', () => {
    render(
      <ChatPanel
        items={[]}
        connected
        pendingConfirm="a1"
        streaming={false}
        onSend={() => {}}
        onNewChat={() => {}}
        onConfirm={noopConfirm}
        onInterrupt={noopInterrupt}
      />,
    );
    expect(screen.getByLabelText('Message')).toBeDisabled();
    expect(screen.getByRole('button', { name: 'Send' })).toBeDisabled();
  });

  it('calls onNewChat when the New chat button is clicked', async () => {
    const onNewChat = vi.fn();
    render(
      <ChatPanel
        items={[]}
        connected
        pendingConfirm={null}
        streaming={false}
        onSend={() => {}}
        onNewChat={onNewChat}
        onConfirm={noopConfirm}
        onInterrupt={noopInterrupt}
      />,
    );
    await userEvent.click(screen.getByRole('button', { name: 'New chat' }));
    expect(onNewChat).toHaveBeenCalledOnce();
  });

  it('shows Stop button while streaming and calls onInterrupt', async () => {
    const onInterrupt = vi.fn();
    render(
      <ChatPanel
        items={[]}
        connected
        pendingConfirm={null}
        streaming={true}
        onSend={() => {}}
        onNewChat={() => {}}
        onConfirm={noopConfirm}
        onInterrupt={onInterrupt}
      />,
    );
    const stopBtn = screen.getByRole('button', { name: 'Stop' });
    expect(stopBtn).toBeInTheDocument();
    await userEvent.click(stopBtn);
    expect(onInterrupt).toHaveBeenCalledOnce();
  });

  it('does not show Stop button when not streaming', () => {
    render(
      <ChatPanel
        items={[]}
        connected
        pendingConfirm={null}
        streaming={false}
        onSend={() => {}}
        onNewChat={() => {}}
        onConfirm={noopConfirm}
        onInterrupt={noopInterrupt}
      />,
    );
    expect(screen.queryByRole('button', { name: 'Stop' })).not.toBeInTheDocument();
  });

  it('renders confirm item with Confirm and Deny buttons when unresolved', async () => {
    const onConfirm = vi.fn();
    const items: ChatItem[] = [
      { kind: 'confirm', actionId: 'a1', summary: 'Run the daily schedule?', resolved: null },
    ];
    render(
      <ChatPanel
        items={items}
        connected
        pendingConfirm="a1"
        streaming={false}
        onSend={() => {}}
        onNewChat={() => {}}
        onConfirm={onConfirm}
        onInterrupt={noopInterrupt}
      />,
    );
    expect(screen.getByText('Run the daily schedule?')).toBeInTheDocument();
    await userEvent.click(screen.getByRole('button', { name: 'Confirm' }));
    expect(onConfirm).toHaveBeenCalledWith('a1', true);
  });

  it('renders resolved confirm item as italic text', () => {
    const items: ChatItem[] = [
      { kind: 'confirm', actionId: 'a1', summary: 'Run the daily schedule?', resolved: true },
    ];
    render(
      <ChatPanel
        items={items}
        connected
        pendingConfirm={null}
        streaming={false}
        onSend={() => {}}
        onNewChat={() => {}}
        onConfirm={noopConfirm}
        onInterrupt={noopInterrupt}
      />,
    );
    expect(screen.getByText('confirmed')).toBeInTheDocument();
  });

  it('renders all action buttons with the .btn design-system classes', () => {
    render(
      <ChatPanel
        items={[]}
        connected
        pendingConfirm={null}
        streaming={true}
        onSend={() => {}}
        onNewChat={() => {}}
        onConfirm={noopConfirm}
        onInterrupt={noopInterrupt}
      />,
    );
    for (const name of ['New chat', 'Stop', 'Send']) {
      const btn = screen.getByRole('button', { name });
      expect(btn).toHaveClass('btn', 'btn--secondary');
    }
  });

  it('renders the header title with the micro-label class', () => {
    render(
      <ChatPanel
        items={[]}
        connected
        pendingConfirm={null}
        streaming={false}
        onSend={() => {}}
        onNewChat={() => {}}
        onConfirm={noopConfirm}
        onInterrupt={noopInterrupt}
      />,
    );
    expect(screen.getByText('Assistant')).toHaveClass('chat-panel__title');
  });

  it('renders an unresolved confirm as an info-strip with primary/secondary buttons', () => {
    const items: ChatItem[] = [
      { kind: 'confirm', actionId: 'a1', summary: 'Run finance.fx_transactions_eur?', resolved: null },
    ];
    const { container } = render(
      <ChatPanel
        items={items}
        connected
        pendingConfirm="a1"
        streaming={false}
        onSend={() => {}}
        onNewChat={() => {}}
        onConfirm={noopConfirm}
        onInterrupt={noopInterrupt}
      />,
    );
    expect(container.querySelector('.chat-confirm .info-strip--info')).toBeTruthy();
    expect(screen.getByRole('button', { name: 'Confirm' })).toHaveClass('btn', 'btn--primary');
    expect(screen.getByRole('button', { name: 'Deny' })).toHaveClass('btn', 'btn--secondary');
  });

  it('renders an error item as an info-strip--error and not the legacy chat-msg--error', () => {
    const items: ChatItem[] = [{ kind: 'error', message: 'agent failed' }];
    const { container } = render(
      <ChatPanel
        items={items}
        connected
        pendingConfirm={null}
        streaming={false}
        onSend={() => {}}
        onNewChat={() => {}}
        onConfirm={noopConfirm}
        onInterrupt={noopInterrupt}
      />,
    );
    expect(container.querySelector('.info-strip--error')).toBeTruthy();
    expect(container.querySelector('.chat-msg--error')).toBeNull();
    expect(screen.getByText('agent failed')).toBeInTheDocument();
  });

  it('renders a resolved confirm as muted outcome text with no active buttons', () => {
    const items: ChatItem[] = [
      { kind: 'confirm', actionId: 'a1', summary: 'Run finance.fx_transactions_eur?', resolved: false },
    ];
    const { container } = render(
      <ChatPanel
        items={items}
        connected
        pendingConfirm={null}
        streaming={false}
        onSend={() => {}}
        onNewChat={() => {}}
        onConfirm={noopConfirm}
        onInterrupt={noopInterrupt}
      />,
    );
    expect(container.querySelector('.chat-confirm__outcome')?.textContent).toBe('denied');
    expect(screen.queryByRole('button', { name: 'Deny' })).toBeNull();
  });

  it("renders a notice in its own style, apart from the model's answers", () => {
    const items: ChatItem[] = [
      { kind: 'user', text: 'a refused question' },
      { kind: 'notice', code: 'model_refusal', text: '**Model refusal:** the model provider declined to answer.' },
    ];
    const { container } = render(
      <ChatPanel
        items={items}
        connected
        pendingConfirm={null}
        streaming={false}
        onSend={() => {}}
        onNewChat={() => {}}
        onConfirm={noopConfirm}
        onInterrupt={noopInterrupt}
      />,
    );
    const notice = container.querySelector('.chat-notice');
    expect(notice).not.toBeNull();
    expect(notice).toHaveAttribute('data-code', 'model_refusal');
    expect(notice).toHaveAttribute('role', 'note');
    expect(notice?.classList.contains('info-strip--warning')).toBe(true);
    expect(notice?.classList.contains('chat-msg--assistant')).toBe(false);
    expect(screen.getByText('Model refusal:').tagName).toBe('STRONG');
    expect(container.querySelectorAll('.chat-msg--assistant')).toHaveLength(0);
  });

  it('disables input while an answer streams', () => {
    render(
      <ChatPanel
        items={[{ kind: 'user', text: 'q' }]}
        connected
        pendingConfirm={null}
        streaming
        onSend={() => {}}
        onNewChat={() => {}}
        onConfirm={noopConfirm}
        onInterrupt={noopInterrupt}
      />,
    );
    expect(screen.getByLabelText('Message')).toBeDisabled();
    expect(screen.getByRole('button', { name: 'Send' })).toBeDisabled();
  });
});
