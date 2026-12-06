import test from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';

const read = (file) => readFile(new URL('../' + file, import.meta.url), 'utf8');

test('restored For Me retains account, explicit profile and participant tools', async () => {
  const page = await read('src/pages/dlya-menya/index.astro');
  assert.match(page, /data-static-auth-login/u);
  assert.match(page, /<InterestProfile recommendations=/u);
  assert.match(page, /data-focus-personal-tools hidden/u);
  assert.match(page, /noindex/u);
});

test('restored date listings retain date context for their shared island', async () => {
  assert.match(await read('src/components/listings/DateListingSurface.astro'), /dateContext=\{\{ date: mobileDate, weekday: mobileWeekday \}\}/u);
});

test('single Home island wraps at intermediate widths without cloning the DOM', async () => {
  const nav = await read('src/components/HomeQuickNav.astro');
  assert.match(nav, /display:\s*flex;\s*flex-wrap:\s*wrap;/u);
  assert.equal((nav.match(/<nav class="home-quick-nav"/gu) || []).length, 1);
});

test('accepted desktop detail retains the sticky header geometry', async () => {
  const detail = await read('src/components/DesktopEventPage.astro');
  assert.match(detail, /desktop-clean-event-page \.site-header\) \{ position:sticky;/u);
  const layout = await read('src/layouts/EventLayout.astro');
  assert.match(layout, /\.site-header__inner \{[\s\S]*?height: 56px;\s*min-height: 56px;/u);
});

test('archive detail pages receive the same existing JSON route as current details', async () => {
  const source = await read('src/pages/data/discovery/[eventId].json.ts');
  assert.match(source, /return getEventDetailEvents\(\)\.map/u);
  assert.match(source, /buildEventDetailRelatedManifest\(event, 30\)/u);
});

test('background share asset rejection is consumed without converting image-copy to text', async () => {
  const source = await read('src/lib/service-share/controller.js');
  assert.match(source, /prepared\.pngPromise = loadAsset\(manifest\.assets\.png\)\.catch\(\(\) => null\)/u);
  assert.match(source, /throw new Error\('png_invalid'\)/u);
});

test('restored Home retains mosaic HeroTalk and conversational Search', async () => {
  const [home, hero, search] = await Promise.all([
    read('src/pages/index.astro'), read('src/components/HomeHeroTalk.astro'),
    read('src/pages/poisk/index.astro'),
  ]);
  assert.match(home, /<HomeHeroTalk/u);
  assert.match(hero, /data-home-hero-mosaic/u);
  assert.match(hero, /data-home-hero-tile/u);
  assert.match(search, /<ConversationalEventSearch/u);
});
