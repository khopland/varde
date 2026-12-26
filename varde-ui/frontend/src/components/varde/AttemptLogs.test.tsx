import { describe, expect, it } from 'vitest';
import { render, screen } from '@testing-library/react';
import type { AttemptSummary } from '@/api/types';
import { AttemptLogs } from './AttemptLogs';

const attempt: AttemptSummary = {
  attempt: 2,
  nodeId: 'node-1',
  failedAt: '2026-12-26T10:00:00Z',
  outcome: 'RETRY',
  error: 'boom',
  trace: null,
  logs: [{ at: '2026-12-26T09:59:59.007Z', level: 'WARN', logger: 'com.shop.Mail', message: 'No answer from <smtp>' }],
  logsHidden: false,
};

describe('AttemptLogs', () => {
  it('shows level, short logger and message', () => {
    render(<AttemptLogs attempt={attempt} />);
    expect(screen.getByText('Last log line')).toBeInTheDocument();
    expect(screen.getByRole('listitem')).toHaveTextContent(/:59\.007 WARN Mail No answer from <smtp>$/);
  });

  it('says that lines are hidden, and nothing when there are none', () => {
    const { container, rerender } = render(<AttemptLogs attempt={{ ...attempt, logs: [], logsHidden: true }} />);
    expect(container).toHaveTextContent('only those who may see payloads');
    rerender(<AttemptLogs attempt={{ ...attempt, logs: [] }} />);
    expect(container).toBeEmptyDOMElement();
  });
});
