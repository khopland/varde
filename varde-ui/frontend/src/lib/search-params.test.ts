import { describe, expect, it } from 'vitest';
import { textParams } from './search-params';

describe('textParams', () => {
  it('keeps what it is asked for as text', () => {
    const read = textParams('topic', 'identifier');
    expect(read({ topic: 'mail', identifier: 42, other: 'x' })).toEqual({ topic: 'mail', identifier: '42' });
    expect(read({ topic: true, identifier: { a: 1 } })).toEqual({ topic: 'true' });
  });
});
