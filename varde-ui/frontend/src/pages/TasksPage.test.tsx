import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { api } from '@/api/client';
import { AppProvider } from '@/lib/app-context';
import { TasksPage } from './TasksPage';

const search = { topic: 'mail', state: 'READY' };
vi.mock('@tanstack/react-router', () => ({ useSearch: () => search, useNavigate: () => () => {} }));

describe('TasksPage', () => {
  beforeEach(() => {
    vi.spyOn(api, 'tasks').mockResolvedValue([]);
    vi.spyOn(api, 'capabilities').mockResolvedValue({ schedules: false, canMutate: true, seesPayloads: true });
  });
  afterEach(() => {
    cleanup();
    vi.restoreAllMocks();
  });

  it('confirms no bulk action on a count from the last time, when the tasks can no longer be counted', async () => {
    const preview = vi.spyOn(api, 'bulkPreview').mockResolvedValue({ count: 3, ids: [1, 2, 3] });
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    render(
      <QueryClientProvider client={client}>
        <AppProvider>
          <TasksPage />
        </AppProvider>
      </QueryClientProvider>,
    );
    const confirm = () => screen.getByRole('button', { name: /^Confirm cancel/ });

    const bulkCancel = screen.getByRole('button', { name: 'Bulk cancel' });
    await waitFor(() => expect(bulkCancel).toBeEnabled());
    fireEvent.click(bulkCancel);
    await waitFor(() => expect(confirm()).toBeEnabled());
    fireEvent.click(screen.getByRole('button', { name: 'Cancel' }));

    preview.mockRejectedValue(new Error('the database is down'));
    fireEvent.click(bulkCancel);
    expect(await screen.findByText(/Could not count the affected tasks: the database is down/)).toBeInTheDocument();
    expect(confirm()).toBeDisabled();
  });
});
