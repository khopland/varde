import { afterEach, describe, expect, it, vi } from 'vitest';
import { cleanup, fireEvent, render, screen } from '@testing-library/react';
import { ClickableTableRow } from './table';

describe('ClickableTableRow', () => {
  afterEach(cleanup);

  it('opens with the mouse, Enter and Space, but not with a key on a button inside it', () => {
    const open = vi.fn();
    render(
      <table>
        <tbody>
          <ClickableTableRow onOpen={open}>
            <td>
              <button type="button">Retry</button>
            </td>
          </ClickableTableRow>
        </tbody>
      </table>,
    );
    const row = screen.getByRole('row');
    expect(row).toHaveAttribute('tabindex', '0');

    fireEvent.click(row);
    fireEvent.keyDown(row, { key: 'Enter' });
    fireEvent.keyDown(row, { key: ' ' });
    expect(open).toHaveBeenCalledTimes(3);

    fireEvent.keyDown(row, { key: 'a' });
    fireEvent.keyDown(row, { key: 'Enter', repeat: true }); // held down
    fireEvent.keyDown(screen.getByRole('button'), { key: 'Enter' });
    expect(open).toHaveBeenCalledTimes(3);
  });
});
