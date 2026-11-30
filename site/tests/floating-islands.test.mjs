import test from 'node:test';
import assert from 'node:assert/strict';
import { fitCityItems } from '../src/lib/desktopFloatingIslands.mjs';
import { cityEntries } from '../src/lib/islandSurface.mjs';
import { shellOccupiedSpace } from '../src/lib/shellOccupiedSpace.mjs';

test('city disclosure retains the largest whole set that fits', () => {
  const widths = [50, 115, 96, 88];
  const disclosure = [0, 40, 40, 40, 40];
  for (let available = 65; available < 480; available++) {
    const count = fitCityItems(available, widths, disclosure);
    assert.ok(count >= 0 && count <= widths.length);
    if (count < widths.length) {
      const next = count + 1;
      const used = 16 + widths.slice(0, next).reduce((a, b) => a + b, 0)
        + 6 * (next - 1) + (next < widths.length ? 6 + disclosure[widths.length - next] : 0);
      assert.ok(used > available, `another whole item fits at ${available}px`);
    }
  }
});

test('mobile island uses the existing city filter action and selected state', () => {
  let clicks = 0;
  const label = {
    dataset: { mobileV23City: 'city' },
    querySelector: selector => selector === 'input' ? null : { textContent: selector === 'span' ? 'Город' : '3' },
    getAttribute: () => 'true',
    click: () => clicks++,
  };
  const [entry] = cityEntries({ querySelectorAll: () => [label] });
  assert.equal(entry.name, 'Город');
  assert.equal(entry.input.checked, true);
  assert.equal(entry.countText(), '3');
  entry.input.dispatchEvent();
  assert.equal(clicks, 1);
});

test('separate islands expose actual occupied space without filling their gap', () => {
  const result = shellOccupiedSpace({ x: 0, y: 0, width: 390, height: 844 }, [
    { id: 'brand', rect: { x: 12, y: 0, width: 100, height: 84 } },
    { id: 'context', rect: { x: 142, y: 8, width: 236, height: 44 } },
  ]);
  assert.equal(result.rects.length, 2);
  assert.equal(result.rects[0].width, 100);
  assert.equal(result.rects[1].x, 142);
  assert.ok(Object.isFrozen(result.rects));
});

test('keyboard clips occupied rectangles and duplicate owner updates replace the old position', () => {
  const result = shellOccupiedSpace({ x: 0, y: 0, width: 390, height: 400 }, [
    { id: 'nav', rect: { x: 12, y: 370, width: 366, height: 66 } },
    { id: 'nav', rect: { x: 12, y: 378, width: 366, height: 66 } },
    { id: 'invalid', rect: { x: NaN, y: 0, width: 1, height: 1 } },
  ]);
  assert.equal(result.rects.length, 1);
  assert.equal(result.rects[0].height, 22);
});
