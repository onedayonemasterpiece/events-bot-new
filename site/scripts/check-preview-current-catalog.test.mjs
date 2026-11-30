import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { join, resolve } from 'node:path';
import test from 'node:test';
import vm from 'node:vm';

const source = readFileSync(new URL('./check-preview.mjs', import.meta.url), 'utf8')
  .replace(/^import .*;\n/gmu, '')
  .replace("resolve(new URL('..', import.meta.url).pathname)", "'/site'");
const css = '.ke-listing-shell .ke-listing-discovery-rail .ke-listing-card '
  + '.site-header{position:sticky;top:0; .ke-listing-discovery-rail{position:sticky;top:var(--ke-site-header-bar-height); '
  + '.ke-listing-card__media{position:relative; @media(max-width:720px) '
  + '.ke-mobile-listing-rails--v23.event-row{height:112px .ke-mobile-listing-rails--v23.rail-window{ '
  + 'width:100vw;height:112px .ke-mobile-listing-rails--v23.track-start{flex:005px;width:5px '
  + '.ke-mobile-listing-rails--v23.event-summary{ flex:00296px;width:296px;height:112px';
const listing = '<link rel="stylesheet" href="/_astro/list.css"><main class="ke-listing-page" data-mobile-listing-rails data-mobile-listing-row>';
const eventHtml = 'data-mobile-event-production data-mobile-review-variant="accepted-v8" '
  + 'data-mobile-review-revision="v4" data-mobile-parallax-profile="photo-continuous-crop" '
  + 'mobile-event-production__continuation event-hero__meta-line--weekday-panel';

function check({ stylesheet = css, html = eventHtml, transportFiles = [] } = {}) {
  const complete = {};
  const context = {
    join, resolve,
    process: { env: { PREVIEW_BUILD_ID: 'preview-test' }, exit: (code) => {
      assert.equal(code, 0);
      throw complete;
    } },
    console: { log() {} },
    eventsData: { events: [{ id: 42, slug: 'current-42' }], build: {} },
    relatedData: {}, interestClubsData: { clubs: [] },
    festivalTimelineData: { schema_version: 'festival-timeline-static-v1' },
    templateContract: { lab_scenarios: [] },
    existsSync: () => true,
    statSync: () => ({ isFile: () => true }),
    readdirSync: () => transportFiles,
    localPreviewRuntimePath: () => '_astro/list.css',
    readFileSync: (path) => {
      if (path.endsWith('preview-build.json')) return '{}';
      if (path.endsWith('.css')) return stylesheet;
      if (path.includes('/sobytiya/')) return html;
      return listing;
    },
  };
  try { vm.runInNewContext(source, context, { timeout: 1000 }); }
  catch (error) { if (error !== complete) throw error; }
}

test('current catalog without July control retains listing CSS and per-event contracts', () => {
  check();
  assert.throws(() => check({ stylesheet: '' }), /misses design-system CSS/);
  assert.throws(() => check({ html: '' }), /accepted mobile-v8 production contract/);
  assert.throws(() => check({ transportFiles: ['rzd-test-20261130-1200.ics'] }), /transport ICS files must match/);
});
