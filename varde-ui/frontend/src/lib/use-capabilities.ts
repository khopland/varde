import { useQuery } from '@tanstack/react-query';
import { api } from '@/api/client';

/** What this dashboard may do, shared by every page under one query; it rarely changes. */
export function useCapabilities() {
  return useQuery({
    queryKey: ['capabilities'],
    queryFn: api.capabilities,
    staleTime: 60_000,
  });
}
