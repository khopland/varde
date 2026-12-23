import { useQuery } from '@tanstack/react-query';
import { api } from '@/api/client';
import type { Diagnosis } from '@/api/types';
import { useAppContext } from './app-context';

/** What the server could not check, rather than something that it knows to be wrong. */
export const NOT_CHECKED = 'NOT_CHECKED';

export function countProblems(diagnosis: Diagnosis | undefined): number {
  return diagnosis?.findings.filter((f) => f.problem !== NOT_CHECKED).length ?? 0;
}

/** What is wrong, asked now and then rather than with every refresh, as it takes the server a handful of queries. */
export function useDiagnosis() {
  const { refreshMs } = useAppContext();
  return useQuery({
    queryKey: ['diagnosis'],
    queryFn: api.diagnosis,
    refetchInterval: refreshMs > 0 ? Math.max(refreshMs * 4, 20_000) : false,
    staleTime: 5_000,
    retry: false,
  });
}
