import * as React from 'react';
import { useQueryClient } from '@tanstack/react-query';
import { TriangleAlert } from 'lucide-react';

/**
 * Says so when something on the page could not be loaded. Without it a page shows "none" or old numbers, which looks the
 * same as when all is well.
 */
export function QueryErrors() {
  const cache = useQueryClient().getQueryCache();
  const messages = React.useSyncExternalStore(
    React.useCallback((changed: () => void) => cache.subscribe(changed), [cache]),
    // One string, as React compares what it gets each time
    () =>
      [
        ...new Set(
          cache
            .findAll({ type: 'active', predicate: (query) => query.state.status === 'error' })
            .map((query) => query.state.error?.message || 'Unknown error'),
        ),
      ].join('\n'),
  );
  if (!messages) return null;

  return (
    <div
      role="alert"
      className="mb-4 flex items-start gap-2.5 rounded-md border border-red-500/40 bg-red-500/10 px-3 py-2 text-xs text-red-700 dark:text-red-300"
    >
      <TriangleAlert className="mt-0.5 h-3.5 w-3.5 shrink-0" />
      <div className="min-w-0">
        <p className="font-medium">Some of this page could not be loaded. What it shows can be old or missing.</p>
        <p className="whitespace-pre-line break-words font-mono text-[11px]">{messages}</p>
      </div>
    </div>
  );
}
