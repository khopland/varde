import { describe, expect, it } from 'vitest';
import { render, screen } from '@testing-library/react';
import { StatusBadge } from './StatusBadge';

describe('StatusBadge', () => {
  it('renders the state label and applies state-specific classes', () => {
    render(<StatusBadge state="FAILED" />);
    const el = screen.getByText('FAILED');
    expect(el).toBeInTheDocument();
    expect(el.className).toContain('text-red-700');
  });

  it('handles running and paused states', () => {
    const { rerender } = render(<StatusBadge state="RUNNING" />);
    expect(screen.getByText('RUNNING').className).toContain('text-emerald-700');

    rerender(<StatusBadge state="PAUSED" showDot={false} />);
    expect(screen.getByText('PAUSED').className).toContain('text-purple-700');
  });
});
