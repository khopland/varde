/**
 * The search parameters of a link that are text, whatever they look like: the router reads `?identifier=42` as a number,
 * and a page that expects text from it fails.
 */
export function textParams<K extends string>(...keys: K[]) {
  return (search: Record<string, unknown>): Partial<Record<K, string>> => {
    const found: Partial<Record<K, string>> = {};
    for (const key of keys) {
      const value = search[key];
      if (typeof value === 'string' || typeof value === 'number' || typeof value === 'boolean') found[key] = String(value);
    }
    return found;
  };
}
