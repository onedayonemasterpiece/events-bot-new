# INC-2026-12-26 Yandex CDN resource inactive and custom-domain TLS mismatch

Status: monitoring
Severity: sev1
Service: Yandex CDN custom-domain TLS, event media materialization, VK event publishing
Opened: 2026-12-26
Closed: —
Owners: runtime / Yandex Cloud operations / media and publishing
Related incidents: `INC-2026-09-01-yandex-storage-cdn-media-outage`, `INC-2026-09-27-static-cdn-tls-regression`
Related docs: `docs/reports/incidents/INC-2026-09-01-yandex-storage-cdn-media-outage.md`, `docs/features/event-media/README.md`, `docs/features/static-site-pages/cdn-asset-delivery.md`

## Summary

On 2026-12-26, the public edge for `static.kenigevents.ru` intermittently served Yandex CDN's default certificate `*.yccdn.cloud.yandex.net` instead of the valid custom-domain certificate. Strict TLS clients therefore failed with `CERTIFICATE_VERIFY_FAILED: Hostname mismatch`, preventing event media consumers from downloading canonical poster and thumbnail URLs.

The certificate itself was not missing, expired, or incorrectly bound. Certificate Manager already contained the issued `kenigevents-static` certificate for the exact hostname, and CDN control-plane readback showed `CM / READY`. DNS also pointed to the correct provider CNAME. The missing operational state was CDN resource activation: the pre-activation resource readback at 2026-12-26 14:32:17 UTC did not contain `active: true`. Re-applying the certificate binding alone did not restore delivery. A separate update with `--active` made the API return `active: true`, after which serving workers converged and strict HTTPS/image requests from the production container succeeded.

The exact event that changed the resource's activation state is **UNKNOWN** because current Yandex audit events and the resource's last-request timestamp were not retrieved. There is, however, an important timing clue: the existing `INC-2026-09-27-static-cdn-tls-regression.md` records that the same custom domain was already serving the wrong certificate on 2026-09-27 and remained open with no proven recovery; 2026-12-26 is exactly 90 calendar days later. Yandex documents automatic transition to `Not active` after 90 days without user requests. If the September TLS failure prevented successful HTTP requests from reaching the CDN for that interval, automatic inactivity is a plausible explanation for the activation state seen today. This remains a hypothesis until last-request metrics or an audit event confirms it. The separate 2026-09-01 billing suspension is an earlier known failure path, not proof of a new billing suspension on 2026-12-26.

## User / Business Impact

- Production consumers using `https://static.kenigevents.ru/...` failed strict TLS validation while the edge served a certificate for a different hostname.
- `event_media_review` could not download canonical image URLs; dependent publication jobs could not proceed without approved/materialized media.
- At the start of investigation, `vk_sync` contained a backlog of `vk_sync_missing_media` failures. These are historical queue entries and were not all automatically repaired by restoring CDN TLS.
- No TLS verification bypass was introduced. No production database rows were mass-retried or deleted, and no duplicate VK publication was intentionally created.

## Detection

- Production runtime logs and `JobOutbox` rows reported `SSLCertVerificationError: Hostname mismatch` for `static.kenigevents.ru`.
- A strict TLS handshake from the RunCoveer host initially showed subject `CN=*.yccdn.cloud.yandex.net` and SANs only for `*.yccdn.cloud.yandex.net` / `yccdn.cloud.yandex.net`.
- Control-plane inspection alone was misleading: the correct certificate existed and was `READY`, but that did not prove that the CDN resource was active or that serving workers were presenting it.
- Earlier project incident records already required public-edge verification rather than treating `CM / READY` as proof of delivery. The present recurrence exposed that the activation-state check also needed to be explicit.

## Timeline

All timestamps below are UTC; Tallinn local time on this date was UTC+02:00.

- 2026-06-28 15:48:24: Yandex created CDN resource `bc8rani5q2j4yfpl7oge`.
- 2026-09-01: the earlier billing-suspension incident on this resource was mitigated by reapplying the certificate and active state; the record reported public TLS/HTTP recovery.
- 2026-09-27 14:15–14:17: `INC-2026-09-27-static-cdn-tls-regression.md` recorded the same default-certificate/hostname-mismatch symptom on this domain. That incident remained open; its underlying cause and a durable public recovery were not proven.
- 2026-12-26 13:45:31: the production snapshot recorded a fresh hostname-mismatch failure for `event_media_review` (job `198584`, event `12437`). This is 90 days after the September 27 detection. The interval aligns with Yandex's documented inactivity threshold but does not, by itself, prove the last successful CDN request or the automatic-deactivation event.
- 2026-12-26 14:32:05: `yc cdn resource update` re-applied the existing Certificate Manager certificate. Readback at 14:32:17 showed the certificate as `CM / READY`, but did not show `active: true`; strict hostname verification was still failing.
- 2026-12-26 14:39:35: a separate resource update explicitly enabled the CDN resource with `--active`, preserving the existing certificate binding. Readback at 14:39:47 showed `active: true` and `ssl_certificate: CM / READY` for certificate `fpqs4u9csqlo3qlldgjb`.
- 2026-12-26 14:50:41: the first new RunCoveer TLS probe returned the correct SAN. A strict HTTPS probe 18 seconds later still saw a hostname mismatch, demonstrating that propagation was not yet uniform.
- 2026-12-26 14:53:21: three consecutive TLS handshakes returned SAN `static.kenigevents.ru`; three strict HTTPS HEAD requests returned HTTP 200.
- 2026-12-26 14:55:24–14:55:36: production `event_media_review` job `198591` for event `12614` completed `done / ok`; dependent `vk_sync` job `198593` completed `done` with public VK receipt `https://vk.com/wall-231920894_18292`.
- 2026-12-26 14:57:25–14:57:27: from inside production container `deployment-events-1`, three independent verified TLS handshakes returned the exact SAN and three strict HTTPS HEAD requests returned HTTP 200.
- 2026-12-26 14:57:27: 14 HEAD checks against actual canonical image and thumbnail URLs for events `12437` and `12614` returned HTTP 200 with `Content-Type: image/webp`.
- 2026-12-26 15:00:43: event `12454` media review remained blocked by a separate materialization/AI-provider failure; logs showed a Google AI 503 high-demand response. Event `12437` also had a Google AI provider timeout during media-role processing. These are not TLS failures.

## Root Cause

1. The CDN resource `bc8rani5q2j4yfpl7oge` was not active for serving content. Before remediation, the API snapshot did not include `active: true`; the public edge served the provider default certificate rather than the resource's assigned custom-domain certificate.
2. The valid certificate was already present and correctly assigned. Certificate `fpqs4u9csqlo3qlldgjb` (`kenigevents-static`) had status `ISSUED`, subject/domain `static.kenigevents.ru`, Let's Encrypt issuer, and expiry `2027-03-25T12:13:04Z`. The CDN resource showed `ssl_certificate.type=CM`, `status=READY`, and the same certificate ID.
3. DNS was not the cause. `static.kenigevents.ru` CNAME resolved to `d1dbb74e06652ac7.topology.gslb.yccdn.ru`, exactly matching the CDN resource's `provider_cname`.
4. The first update repeated the certificate assignment but did not activate the resource. The separate `--active` update changed the serving state. During propagation, individual checks briefly disagreed; repeated probes were required.
5. The precise trigger that made the resource inactive is **UNKNOWN** pending last-request metrics or Yandex audit history. Automatic inactivity after 90 days without requests is the leading hypothesis because the same TLS regression was already recorded on 2026-09-27, exactly 90 days before this recovery; a manual deactivation remains possible. The 2026-09-01 billing-related incident is related history, not proof of a new billing suspension. The 90-day timing may explain the inactive state seen on 2026-12-26, but it does not independently explain why the wrong certificate was first observed on 2026-09-27.

## Contributing Factors

- The operational check treated `CM / READY` as if it were sufficient evidence of a working CDN endpoint.
- Resource activation and certificate assignment are separate state dimensions; the initial remediation only repeated the latter.
- CDN worker propagation was temporarily inconsistent, so one successful handshake was not sufficient to declare recovery.
- Queue errors persist after the external dependency is restored and must be distinguished from fresh failures.

## Automation Contract

### Treat as regression guard when

- changing Yandex CDN resource activation, certificate assignment, billing recovery, or custom-domain routing;
- changing `static.kenigevents.ru` image and thumbnail delivery;
- changing `event_media_review`, `vk_sync`, `tg_event_publish`, or any downstream consumer of canonical CDN media.

### Affected surfaces

- Yandex Cloud CDN resource `bc8rani5q2j4yfpl7oge` in folder `b1g5tck18cgqtjb7rn3s`;
- Certificate Manager certificate `fpqs4u9csqlo3qlldgjb`;
- DNS CNAME `static.kenigevents.ru` → `d1dbb74e06652ac7.topology.gslb.yccdn.ru`;
- origin group `2441718089878078307`, origin `kenigevents.ru.website.yandexcloud.net`, origin protocol HTTP;
- production `JobOutbox` tasks `event_media_review` and `vk_sync`, plus dependent publishing tasks.

### Mandatory checks before closure or another CDN change

- Yandex API readback explicitly reports the resource as active and the expected Certificate Manager certificate ID as `CM / READY`.
- At least 10/10 fresh strict TLS handshakes from the production container serve SAN `static.kenigevents.ru`; no TLS verification is disabled.
- At least 20/20 strict GET requests for representative existing image and thumbnail objects return HTTP 200 with expected image content types.
- DNS CNAME matches the resource's provider CNAME.
- Inspect fresh `event_media_review` and dependent `vk_sync` rows after recovery; distinguish old TLS errors from new materialization, AI-provider, and VK-upload errors.
- Reconcile affected publication backlog by exact event/job identity and publication receipts; do not blanket-retry or create duplicate posts.
- For any claimed code change, use the repository's release-governance path and prove deployed SHA reachability from `origin/main`. This incident's immediate mitigation was a Yandex control-plane change, not a production code deploy.

### Required evidence

- Yandex resource and certificate readbacks, including activation state;
- timestamped DNS, strict TLS and HTTPS samples from the production container;
- exact object URL/status/content-type samples;
- read-only database aggregates and per-job results, including the `event_media_review → vk_sync` success chain;
- audit evidence identifying why the resource became inactive, when available;
- targeted backlog-recovery receipts and authenticated VK/TG readback.

## Immediate Mitigation

- Kept the existing DNS CNAME, origin group, origin and storage topology unchanged.
- Kept the existing issued Certificate Manager certificate; did not create a replacement.
- Re-applied the existing certificate binding, then separately activated the CDN resource with `--active`.
- Waited for serving-worker convergence and verified strict TLS and HTTPS from the production container.
- Verified existing image and thumbnail objects directly; all 14 tested HEAD requests returned HTTP 200.
- Kept database inspection read-only; did not disable TLS checks, mass-retry the queue, or modify public posts.

## Corrective Actions

- Yandex CDN resource `bc8rani5q2j4yfpl7oge` now reads `active: true`.
- Existing certificate `fpqs4u9csqlo3qlldgjb` remains bound with `CM / READY`.
- Production container strict TLS and HTTPS requests pass repeatedly; actual static image URLs return HTTP 200.
- No application code was changed as part of this mitigation.

## Follow-up Actions

- [ ] Retrieve Yandex audit events and determine whether deactivation was manual, 90-day inactivity, billing-related, or another provider action.
- [ ] Add/verify an alert for CDN resource `active != true`, alongside strict public TLS/SAN and representative object-delivery probes.
- [ ] Run the full 10/10 TLS and 20/20 strict object-GET closure sample from production.
- [ ] Reconcile the historical `event_media_review` TLS-error cohort only after checking job identity, approved media state, and current publication receipts.
- [ ] Investigate event `12437` media-role provider timeout and event `12454` image-geometry provider 503; these are separate from TLS.
- [ ] Investigate the observed `vk_sync_partial_media_upload` and `vk_sync_relation_card_upload_failed` errors separately.
- [ ] Complete targeted VK/TG backlog catch-up and verify public receipts without duplicate publication.

## Release And Closure Evidence

- deployed SHA: not applicable to the Yandex control-plane mitigation; no production code deploy performed
- deploy path: Yandex Cloud CLI from authenticated DevCoveer operator environment; nothing installed on RunCoveer
- regression checks completed:
  - CDN resource readback: `active: true`, certificate `CM / READY`;
  - production-container strict TLS: 3/3 successful handshakes with exact SAN;
  - production-container HTTPS: 3/3 HEAD requests returned 200;
  - representative image/thumbnail delivery: 14/14 HEAD requests returned 200;
  - SQLite `PRAGMA quick_check`: `ok`;
  - event `12614`: media review job `198591` completed, then VK job `198593` completed with public receipt `wall-231920894_18292`.
- outstanding before closure:
  - full 10/10 TLS and 20/20 object GET acceptance sample;
  - root-cause audit for the activation-state loss;
  - controlled reconciliation of historical media and publication backlog;
  - resolution/triage of independent AI provider and VK upload failures.

## Prevention

Treat the control-plane certificate state, resource activation state, and public serving behavior as separate checks. An incident is not recovered until the resource is active, production clients verify the exact custom-domain SAN, representative canonical image objects are retrievable, and dependent job queues show successful media-to-publication receipts. Preserve the fail-closed TLS verification behavior.
