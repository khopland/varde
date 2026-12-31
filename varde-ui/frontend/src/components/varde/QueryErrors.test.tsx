import { afterEach, describe, expect, it } from 'vitest';
import { cleanup, render, screen, waitFor } from '@testing-library/react';
import { QueryClient, QueryClientProvider, useQuery } from '@tanstack/react-query';
import { QueryErrors } from './QueryErrors';

function Page({ name, load, showsItsError }: { name: string; load: () => Promise<string>; showsItsError?: boolean }) {
  useQuery({ queryKey: [name], queryFn: load, meta: { showsItsError } });
  return null;
}

describe('QueryErrors', () => {
  afterEach(cleanup);

  it('shows each error once, until the request succeeds', async () => {
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    let up = false;
    const load = async () => {
      if (!up) throw new Error('503 the database is down');
      return 'ok';
    };
    render(
      <QueryClientProvider client={client}>
        <QueryErrors />
        <Page name="a" load={load} />
        <Page name="b" load={load} />
      </QueryClientProvider>,
    );

    expect(await screen.findByRole('alert')).toHaveTextContent('503 the database is down');
    expect(screen.getAllByText('503 the database is down')).toHaveLength(1);

    up = true;
    await client.invalidateQueries();
    await waitFor(() => expect(screen.queryByRole('alert')).toBeNull());
  });

  it('stays while a query that never worked is tried again', async () => {
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    let attempts = 0;
    let fail: (error: Error) => void = () => {};
    const load = () =>
      new Promise<string>((_, reject) => {
        attempts++;
        fail = reject;
      });
    render(
      <QueryClientProvider client={client}>
        <QueryErrors />
        <Page name="a" load={load} />
      </QueryClientProvider>,
    );
    await waitFor(() => expect(attempts).toBe(1));
    fail(new Error('down'));
    const alert = await screen.findByRole('alert');

    for (let attempt = 2; attempt < 4; attempt++) {
      void client.invalidateQueries();
      await waitFor(() => expect(attempts).toBe(attempt));
      expect(client.getQueryState(['a'])?.status).toBe('pending');
      expect(screen.getByRole('alert')).toBe(alert);
      fail(new Error('down'));
      await waitFor(() => expect(client.getQueryState(['a'])?.status).toBe('error'));
      expect(screen.getByRole('alert')).toBe(alert);
    }
  });

  it('leaves out an error that is shown where it belongs', async () => {
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    render(
      <QueryClientProvider client={client}>
        <QueryErrors />
        <Page name="a" load={() => Promise.reject(new Error('not_found'))} showsItsError />
        <Page name="b" load={() => Promise.reject(new Error('down'))} />
      </QueryClientProvider>,
    );
    expect(await screen.findByRole('alert')).toHaveTextContent('down');
    await waitFor(() => expect(client.getQueryState(['a'])?.status).toBe('error'));
    expect(screen.queryByText(/not_found/)).toBeNull();
  });

  it('forgets an error of a page that is no longer open', async () => {
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    const page = (open: boolean) => (
      <QueryClientProvider client={client}>
        <QueryErrors />
        {open && <Page name="a" load={() => Promise.reject(new Error('gone'))} />}
      </QueryClientProvider>
    );
    const { rerender } = render(page(true));
    expect(await screen.findByRole('alert')).toHaveTextContent('gone');

    rerender(page(false));
    await waitFor(() => expect(screen.queryByRole('alert')).toBeNull());
  });
});
