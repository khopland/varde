import { fixturesClient } from './fixtures-client';
import { httpClient, type ApiClient } from './http-client';

export {
  ApiError,
  getAuthToken,
  mapBackendState,
  QUEUE_STATES,
  rateToPermitsPerMs,
  resolveBulkTarget,
  setAuthToken,
  toQueueStateParam,
  type BulkTarget,
} from './shared';
export type { ApiClient } from './http-client';

export const IS_FIXTURES_MODE = import.meta.env.VITE_FIXTURES === 'true';

/** The dashboard's API: the server's, or demo data when built with `VITE_FIXTURES=true`. */
export const api: ApiClient = IS_FIXTURES_MODE ? fixturesClient : httpClient;
