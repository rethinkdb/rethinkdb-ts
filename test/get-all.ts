import assert from 'assert';
import { r, RSelection } from '../src';

describe('r.getAll', () => {
  const table = r.table<{ id: number }>('users');

  it('accepts more than four keys and preserves the row type', () => {
    const rows: RSelection<{ id: number }> = r.getAll(table, 1, 2, 3, 4, 5);
    assert.strictEqual(
      r.serialize(rows),
      r.serialize(table.getAll(1, 2, 3, 4, 5)),
    );
  });

  it('accepts spread keys followed by an index', () => {
    const keys = ['a', 'b', 'c', 'd', 'e'];
    const options = { index: 'name' };
    assert.strictEqual(
      r.serialize(r.getAll(table, ...keys, options)),
      r.serialize(table.getAll(...keys, options)),
    );
  });
});
