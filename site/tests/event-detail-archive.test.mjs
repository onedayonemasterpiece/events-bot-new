import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import test from 'node:test';
import vm from 'node:vm';

const read = (path) => readFile(new URL(`../${path}`, import.meta.url), 'utf8');

test('ID lookup keeps the final archived identity without materializing unrelated details', async () => {
  const source = await read('src/lib/events.ts');
  const details = source.match(/export function getEventDetailEvents\(\): PreviewEvent\[\] \{[\s\S]*?\n\}/u)[0]
    .replace('export ', '').replace('(): PreviewEvent[]', '()').replace('new Map<number, PreviewEvent>()', 'new Map()');
  const lookup = source.match(/export function getEventById\(id: number\): PreviewEvent \| undefined \{[\s\S]*?\n\}/u)[0]
    .replace('export ', '').replace('(id: number): PreviewEvent | undefined', '(id)');
  let unrelatedReads = 0;
  const unrelated = { get id() { unrelatedReads += 1; return 1; }, start_date: '2026-01-01' };
  const active = { id: 7, start_date: '2026-02-01', revision: 'active' };
  const previous = { ...active, revision: 'previous archive' };
  const final = { ...active, revision: 'final archive' };
  const context = { data: { events: [unrelated, active] }, archivedDetails: { events: [previous, final] } };
  vm.runInNewContext(`${details}\n${lookup}\nresult = getEventById(7);`, context);
  assert.equal(context.result, final);
  assert.equal(unrelatedReads, 0, 'point lookup must not rebuild the complete sorted detail catalog');
});

test('recently elapsed events extend detail routes without entering listing catalog', async () => {
  const [events, page, ics, exporter, productionBuild, productionCheck, candidateCheck] = await Promise.all([
    read('src/lib/events.ts'),
    read('src/pages/sobytiya/[slug].astro'),
    read('src/pages/sobytiya/[slug]/event.ics.ts'),
    read('scripts/export-production-preview-data.py'),
    read('scripts/build-production.mjs'),
    read('scripts/check-production.mjs'),
    read('scripts/check-secret-candidate.mjs'),
  ]);
  assert.match(events, /import archivedEventData from '\.\.\/data\/preview-event-archive\.json'/u);
  assert.match(events, /export function getEvents\(\)[\s\S]*return \[\.\.\.data\.events\]/u);
  assert.match(events, /export function getEventDetailEvents\(\)/u);
  assert.match(events, /for \(const event of \[\.\.\.data\.events, \.\.\.archivedDetails\.events\]\)/u);
  assert.match(events, /export function isArchivedEventDetail/u);
  assert.match(page, /getEventDetailEvents\(\)\.map/u);
  assert.match(page, /noindex=\{archivedDetail\}/u);
  assert.match(ics, /getEventDetailEvents\(\)\.map/u);
  assert.match(exporter, /EVENT_DETAIL_ARCHIVE_DAYS = 30/u);
  assert.match(exporter, /detail\/ICS only; excluded from listings, Search, Popular and recommendations/u);
  assert.match(productionBuild, /event_detail_archive/u);
  assert.match(productionCheck, /archived detail leaked into sitemap/u);
  assert.match(candidateCheck, /eventArchiveData\.events/u);
});
