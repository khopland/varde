import { describe, expect, it } from 'vitest';
import { render, screen } from '@testing-library/react';
import type { Diagnostic } from '@/api/types';
import { DiagnosticDetails } from './DiagnosticCard';

describe('DiagnosticDetails', () => {
  it('renders error code, headline, comparisons table, notes, fixes, and doc link', () => {
    const diagnostic: Diagnostic = {
      code: 'VRD-W201',
      severity: 'WARNING',
      headline: 'topic "orders" options differ from database',
      location: { kind: 'RUNTIME', label: 'topic: orders', detail: null },
      summary: null,
      comparisons: [
        {
          field: 'ordering',
          leftLabel: 'Code (this node)',
          left: 'FAIR',
          rightLabel: 'Database (stored)',
          right: 'SINGULAR',
        },
        {
          field: 'replaceable',
          leftLabel: 'Code (this node)',
          left: 'true',
          rightLabel: 'Database (stored)',
          right: 'false',
        },
      ],
      notes: ['Expected during a rolling deploy.'],
      fixes: [
        {
          title: 'Bump settingsVersion to 3',
          snippet: 'varde.topics.orders.settings-version=3',
          language: 'properties',
        },
      ],
      docPath: 'docs/tasks.md#options',
      since: null,
    };

    render(<DiagnosticDetails diagnostic={diagnostic} />);

    expect(screen.getByText('VRD-W201')).toBeInTheDocument();
    expect(screen.getByText('topic "orders" options differ from database')).toBeInTheDocument();
    expect(screen.getByText('topic: orders')).toBeInTheDocument();
    expect(screen.getByText('Code (this node)')).toBeInTheDocument();
    expect(screen.getByText('Database (stored)')).toBeInTheDocument();
    expect(screen.getByText('ordering')).toBeInTheDocument();
    expect(screen.getByText('FAIR')).toBeInTheDocument();
    expect(screen.getByText('SINGULAR')).toBeInTheDocument();
    expect(screen.getByText(/Expected during a rolling deploy/)).toBeInTheDocument();
    expect(screen.getByText('varde.topics.orders.settings-version=3')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Copy snippet' })).toBeInTheDocument();
    expect(screen.getByRole('link', { name: /docs\/tasks\.md#options/ })).toHaveAttribute(
      'href',
      'https://github.com/khopland/varde/blob/main/docs/tasks.md#options',
    );
  });
});
