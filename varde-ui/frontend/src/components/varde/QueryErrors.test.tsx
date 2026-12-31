import { afterEach, describe, expect, it } from 'vitest';
import { cleanup, render, screen, waitFor } from '@testing-library/react';
import { QueryClient, QueryClientProvider, useQuery } from '@tanstack/react-query';
import { QueryErrors } from './QueryErrors';

function Page({ name, load }: { name: string; load: () => Promise<string> }) {
  useQuery({ queryKey: [name], queryFn: load });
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
