## 2026-11-30 — restore publication through the existing bucket/CDN

- Ordinary checked Kaggle full builds can publish public pages with existing
  site-bucket credentials, without the unused ALB inventory. Retain the home
  stub and its assets, private reviews and old hashed dependencies; upload
  dependencies before HTML and use the ordinary job retry on failures.
- Record the owner's rejection of new infrastructure/ALB expenses in the current
  release plan and publication runbook. This is source, not live acceptance.

## [Unreleased]

- Extended `GenerateContentResult` with the exact original first-candidate `Content` object by identity for structured tool-call responses. The opaque `candidate_content` is transient for the same-turn roundtrip and omitted from `repr`; it is not logged, serialized or persisted, and the legacy `(text, UsageInfo)` tuple remains unchanged.

- Fixed: VK publication reconciliation now accepts an exact completed `vk_sync` URL as ownership evidence only after a fresh public readback of that same post ID; existing unmatched/imported cooldown and title/date matching remain unchanged, and reconciliation never creates a post.

- Operations: prepare the immutable whole-islands Events image, enable its existing public publisher while preserving the home stub, and forward the current Live endpoint to ordinary builds.

- Restore the owner-selected R8 floating-island composition with R9 conversational Search across the existing page families, retaining current data and Live transport. Canonical festival exports now keep ended editions in the restored archive. Production delivery and live acceptance remain separate.

- Fixed: Kaggle Dataset create/version SDK error responses now raise through the ordinary failure path; status-input preparation errors terminate their unsubmitted run instead of retaining a created owner.

- Fixed: a permanently rejected static-build owner with an exact failed remote no longer deadlocks vector sync and the next ordinary build. Live and recoverable runs keep their single-flight protection.

- Fixed: the existing related-event verifier receives event end dates and start times; time edits invalidate only its request cache while preserving the catalog fingerprint and incremental anchor scope. Live semantic quality remains to be checked.

- Fixed: atomic publication smoke preserves the existing prelaunch home and its assets while verifying the new listing pages, instead of rolling back a correct release because the home is intentionally held.

- Fixed: frozen production/related exports use the vector producer's probe-free image projection so network image dimensions cannot change the exact Search catalog revision; prepare the matching immutable Events image pin.

- Fixed: event detail ID lookup preserves the final archived record without rebuilding and sorting the entire detail catalog for every recommendation lookup.

- Fixed: static occurrence rendering avoids sorting the full catalog and rebuilding its identity index when an event has no linked dates; occurrence validation and card results remain unchanged.

- Operations: prepare the immutable Events image for reviewed gallery recovery and NFC production validation fixes.

- Fixed: production validation preserves the standalone NFC VK page’s required noindex/no-referrer policy while keeping public listings indexable.
- Fixed: gallery review respects due times, keeps publication waiting for pending source images and resumes failed downloads through the existing retry after transport recovery; no seed-only first carousel or discarded originals.

- Operations: prepare the Events image pin for the current-catalog validation release and include its no-control regression in the existing browser-gate test command; public site acceptance remains separate.

- Fixed: retain listing CSS, accepted mobile event markup and transport ICS/link checks for current catalogs without the historical preview control event; browser spatial-keyboard checks use the selected current-catalog specimen.

- Fixed: current full-catalog preview checks no longer demand expired historical control events; the synthetic occurrence lab keeps its frozen schedule after its example dates pass. Production and candidate browser gates remain required.

- Tests: static handoff forwarding uses an explicit source revision so it also runs in the Git-free production image.

- Fixed: source refresh removes unsupported automatic collection facts while preserving manual decisions and historical receipts for warm restoration.
- Fixed: permanent recovery rejection finishes the exact terminal failed static-site claim, allowing the ordinary queue to continue.
- Fixed: atomic root publication creates shared immutable Astro assets before switching root weights.

- Fixed: восстановление full production-candidate Smart Update с сохранением related cache, VK readiness и bounded debounce.

- Fixed: отложенные VK-комментарии ищут пост по фактически отправленному заголовку, сохраняя корректную связь при последующем изменении названия события.

- Fixed: фоновая BGE-проверка возраста события больше не удерживает общую очередь календарных и похожих VK-комментариев; прежние batch, повторы и прогресс сохранены.

- Fixed: похожие события и другие даты для нового VK-поста проверяются относительно выбранного времени публикации; карточка, текст и комментарий сохраняют одну выборку и один слот.

- Fixed: общие PNG/WebP медальона Третьяковки сохраняют круглый фон и прозрачные углы канонического SVG; новые VK/TG карточки больше не получают кремовый квадрат.

- Fixed: Telegram import сохраняет подтверждённый адрес с дробным номером дома и не заменяет корректную извлечённую площадку соседней; конфликт известного имени и адреса по-прежнему исправляется по исходному сообщению и OCR.

- Fixed: подбор видео больше не присваивает событию сырые фотографии общего поста в обход назначения афиш; недостающая галерея обрабатывается существующим media worker с сохранением срока повтора.

- Fixed: просроченное задание первичной VK-публикации завершается до ожидания похожих событий и проверки VK-доступа; будущие и продолжающиеся события сохраняют прежнее ожидание готовой карточки.

- Fixed: восстановлены утверждённые состояния «Для меня» и панели «Сегодня»; единый остров главной не обрезает ссылки на планшете, архивные карточки получают свой JSON, ошибка фоновой загрузки share не оставляет необработанное исключение. Существующий поиск и шаблон события сохранены.

- Fixed: зависший первичный вызов проверки идентичности события завершается раньше общего срока, оставляя возможность штатной резервной модели; общий лимит, число попыток и сохранение неопределённого результата не меняются. Таймаут отдельного запроса не меняет настройки параллельных вызовов.

- Fixed: новые VK-анонсы без точного времени не резервируются после последнего подтверждённого дня события; тот же срок применяется к первичной CTA-публикации. Точный срок начала событий со временем сохранён; отказ без URL не помечает первую публикацию выполненной.

- Fixed: ожидающая общей heavy-блокировки фестивальная страница не занимает outbox worker; другие готовые задания проходят, а страница сохраняет прежнюю сериализацию создания и обработки.

- Fixed: поиск поста для однократного VK-комментария учитывает фактическую публикацию внутри зарезервированной минуты, сохраняя отказ при соседнем слоте и неоднозначном совпадении.

- Fixed: однократные VK-комментарии без готового published receipt находят свой пост по сохранённому времени публикации, даже если время события после подготовки изменилось; соседний одноимённый анонс не выбирается.

- Fixed: медальон площадки и аватар того же VK-источника больше не дублируются в TG/VK и на сайте; точная привязка owner сохраняет аватары других организаторов.

- Observability: предупреждение об отказе VK upload календаря сохраняет только ограниченный числовой код ошибки, если он присутствует; содержимое ответа и секреты не записываются.

- Fixed: восстановление изображений учитывает сохранённый разбор общего VK-источника, даже когда соседние события отклонены при импорте; чужие афиши больше не подставляются вместо отсутствующего изображения события.

- Observability: повторная ошибка загрузки VK-календаря записывает HTTP-статус и форму ответа без содержимого, адресов или upload ticket; повторы и единичная отправка комментария сохраняются.

- Fixed: единичные комментарии календаря и похожих событий используют сохранённый публичный ID анонса после смены отложенного ID, даже если канонический заголовок события изменился; состав календаря и frozen выборка сохраняются без правок поста.

- Fixed: сборка ответа Google AI сохраняет слова, пробелы и пустые строки между видимыми частями ответа, не добавляя переносы внутри текста или JSON; скрытые рассуждения по-прежнему исключены.

- Fixed: публичный SQLite-снимок получает индексы для повторных запросов экспортёра; при равных временах метрик сохраняется прежний порядок, без копирования служебной схемы production.

- Fixed: векторный экспорт заканчивается после файла событий, не задерживая общий worker ненужными ему выгрузками площадок, клубов и фестивалей.

- Fixed: ожидающие очереди VK-запросы учитывают flood предыдущего запроса: cooldown проверяется непосредственно перед отправкой, без лишнего обращения тем же credential.

- Fixed: канонические диапазоны дат входят в общий каталог похожих событий; первая VK-публикация больше не ждёт отсутствующую из-за формата даты запись графа. Исходные даты и часы не переписываются.

- Fixed: новые карточки похожих событий используют живой VK-адрес из журнала публикаций после смены отложенного ID; публичность поста по-прежнему проверяется перед включением, а комментарий сохраняет ту же выборку.

- Fixed: поиск опубликованного VK-поста сохраняет короткие слова внутри заголовка; точное «Мозаика в формах» распознаётся одинаково штатным reader и Kaggle collector при прежних проверках даты, времени и места.

- Fixed: синхронизация поиска использует компактный public snapshot вместо полной копии SQLite; контроль диска сохраняет ограниченную разбивку каталогов и writable layers при нехватке места.

- Fixed: собственные Telegram-каналы `kldevents` и `kenigevents` исключены из добавления источников, подготовки мониторинга и импорта его результатов, даже если запись источника случайно включена в БД.

## 2026-11-19

- Telegraph передаёт принятое описание в HTML без повторного LLM-редактирования: сохраняются льготные тарифы, ограничения, контакты для бронирования и объединённая программа; краткий блок даты, места и цены остаётся.
- Перенос события без нового описания проверяет прежний текст против новых реквизитов до подготовки изменения, включая подтверждение времени и возобновление отложенного события. При конфликте требуется исправленное описание; сам текст не переписывается.
- Штатный ручной импорт уже известного URL не сталкивается с `candidate_key_identity_collision` только из-за перехода `vk` → `manual`: источник и сеанс сохраняют общий ключ, способ входа остаётся в отпечатке текущей попытки. Проверки иного URL/сеанса/намерения, активной lease и прав на изменение события сохранены.
- Smart Update сохраняет принятую программу при повторном импорте: существующий merge проверяется относительно прежнего описания и источника, без второго writer по неполному ledger. Явные исправления и отмены разрешены; пустой или некорректный ответ coverage больше не означает PASS.
- Пакетный VK-импорт отправляет один итоговый отчёт с исходом, ссылками на карточки и источники и причинами ошибок. Удалены промежуточные сообщения по постам; одиночный ручной импорт сохраняет свои ответы. Длинный отчёт делится существующим механизмом без потери строк.
- Публичные summary Telegraph, связанные даты, подписи календарных событий и ежедневные рекомендации скрывают неподтверждённое время с `time_is_default`.
- Неизвестная платность не передаётся в writer как подтверждённая; производные поля из отвергнутого списка фактов снимаются вместе с ним. Подтверждённая доставка CRITICAL фиксируется отдельно от предупреждений в журнале.

## 2026-11-18

- Guide extraction distinguishes an interpreted excursion from a festive walk or celebration programme, without inferring a guided tour from its route or source category.

## 2026-11-17

- Smart Update: retain semantic source updates across venue labels at the same structured address and city; preserve canonical logistics and other identity conflicts.

- VK import: keep missing venues in multi-event carriers separate from the source-wide default; retain the single-event fallback.

- CAPTCHA recovery schedules due calendar documents before festival and weekend pages, retaining frozen comments first, new announcements next and the existing spacing.

- Frozen related comments stop automatic retries when live-post identity is ambiguous; the resolver continues to reject an unsafe target. Other retry classes are unchanged.

- CAPTCHA pause preserves future independent VK retry and comment delays. Exhausted jobs retain the shared pause across restart until recovery, then remain terminal without another write attempt.

- NFC-страницы: `kenigevents.ru/vk/` подписана «Полюбить Калининград Афиша — Самая большая афиша событий региона»; новая `kenigevents.ru/uhty/` по той же схеме открывает сообщество «Ух ты, Калининград!» (дайджесты экскурсий). Workflow выгружает все страницы `site/root-links/*/` и принимает SHA, уже вошедший в main.
- `kenigevents.ru/vk/` на Android больше не запускает приложение ВК без нажатия: Chrome спрашивал подтверждение и сразу уводил на запасной сайт. Сообщество открывается в приложении кнопкой, как из Telegram/Max.
- NFC-метка открывает сообщество ВКонтакте через одну страницу `https://kenigevents.ru/vk/`: на Android сразу в приложении ВК (без настроек телефона, без приложения — сайт), на iPhone — по нажатию кнопки. Загружается отдельным workflow только как `vk/index.html`, корень сайта не меняется.
- Подписи участников и текст дайджеста сверяются с ролями в исходном анонсе. Контакт для записи не получает роль гида. Организатор из общего заголовка программы может появиться у выезда, когда в этом же расписании совпали экскурсия и гид.
- Мониторинг сохраняет портреты подтверждённых гидов и организаций из Telegram и VK. Карточка дайджеста читает последнюю исправную локальную миниатюру.
- Мониторинг сопоставляет выезды с архивом и заранее сохраняет подтверждённые описания. Для неполных анонсов он проверяет каталог ТИЦ и собственные каналы организаторов с ограничениями частоты. В выпуск переходят стабильные сведения о маршруте и условия текущего выезда.
- Лимит хранилища результатов учитывает незавершённые пакеты и проверяется при подтверждении импорта. Новые записи доставки MAX ссылаются на замороженное изображение выпуска.

- Shared source medallions retain original-source identity and use alpha-preserving circular avatars across encoder, Telegram, VK and site data.

## 2026-11-16

- VK relation cards accept shared source-avatar paths from the persistent data mount, preserving first-publication carousels.

# Changelog

- VK source avatars are fetched through the existing reader and reused by tour cards and event source medallions; tour cards use their existing description when space permits. No extra LLM generation step.

## [Unreleased]

- Event media: load originals with the existing source-size limit before creating comparison copies; stop CDN retries for a ledger image whose saved URLs all return 404, preserving source provenance and available gallery images.

- Проверка галереи не скачивает повторно изображения, для которых зеркалирование в CDN уже завершилось ошибкой; готовые фотографии продолжают обработку.

- Импорт событий не передаёт сгенерированное краткое описание как первичную выдержку для повторного извлечения фактов; сайтовый парсер сохраняет исходное описание.

- После CAPTCHA готовые VK-посты и текстовые рекомендации получают очередь восстановления раньше загрузки календарных файлов; общая пауза и интервалы сохраняются.

- NFC: отдельная ссылка kenigevents.ru/vk.html пытается открыть именно vk.ru/klgdevents в приложении VK, сохраняет веб-fallback и публикуется через изолированный проверяемый single-object релиз.

- Неполный ответ проверки похожих событий больше не считается полной оценкой кандидатов; уже завершённые пакеты сохраняются.

- Карточки похожих событий и других дат с одной или двумя строками занимают меньше места: высота подстраивается под содержимое.

### Changed
- Ежедневная задача Events может вызвать автора `gpt-6.1-sol` через приватный сокет на DevCoveer. У рабочего бота и автора отдельные учётные данные.
- В карточке экскурсии бот показывает аватар официального сообщества организатора в VK, в том числе для анонсов из Telegram и перепечаток, когда связь подтверждена профилем организации.
- В последовательных выпусках экскурсия из нескольких анонсов занимает одну строку. Сопоставление учитывает связанные исходные публикации, маршрут, дату и контакты бронирования. Для поездки с отдельным временем выезда и двумя шагами регистрации в тексте сохраняются оба условия. Названия с символом «№» на карточке используют шрифт, в котором есть этот знак.
- Личная ссылка на гида из строки опубликованного расписания VK теперь участвует в тестовых упоминаниях. Проверяются дата, время, название и роль, при конфликте личностей имя остаётся обычным текстом.
- Появился просмотр VK-дайджестов на несколько дней вперёд по текущей базе. При подготовке текста и карточки бот сверяет дату и время с анонсом конкретной экскурсии. Если разные объявления одного выезда указывают разную доплату за обед, в выпуск попадают общая цена и согласованные условия. Для полного рассказа увеличен лимит ответа резервной модели Gemini.
- В VK-дайджесте проверяется связь общего зачина с каждым рассказом; повторяющиеся даты одного маршрута учитываются одним абзацем.
- Ежедневный VK-дайджест сначала запрашивает GPT-6.1 Sol, затем использует прежнюю цепочку Gemini и компактный список. Тестовая публикация сохраняет исходный ответ, карточки и количество упоминаний гидов. Полный мониторинг экскурсий обогащает подтверждённые маршруты описаниями регионального ТИЦ. [Источники и границы пилота](docs/features/guide-excursions-monitoring/web-sources-2026-11-16.md).
- Guide excursions visual digest, owner review 2026-11-16: a card row draws only participants with a picture and one initials badge when nobody has one (was: every participant); the base hashtag is `#экскурсия` (was `#экскурсии`, editorial choice, not measured); a guide name is matched to its VK id in any grammatical case and a test publication rewrites every identified guide to the approved test recipient (was: exact nominative match, one test mention per issue); the writer receives post dates and up to two earlier announcements of the same route by the same guide; the opening names one excursion's detail and then the other excursions' concrete subjects (`lead_occurrence_id`). Review: `docs/features/guide-excursions-monitoring/vk-narrative-fable-verdict-round-2-2026-11-16.md`. Not run on a live model.
- VK excursion digest now passes full linked announcements and source-backed roles to the daily writer, keeps city hashtags in the footer, and carries confirmed logistics across duplicate schedule entries. Live model comparisons and original inputs are linked from `docs/features/guide-excursions-monitoring/vk-narrative-fable-followup-2026-11-16.md`.
- Guide excursions VK digest story: the writer instruction now makes the model list each excursion's own source details before writing (`details`, not published), treats a title and a timetable line as no evidence of route or scenery, sizes a paragraph by the material, allows a bridge only on a shared fact, puts participation limits first and inflects names inside the mark. Review of nine real runs: `docs/features/guide-excursions-monitoring/vk-narrative-fable-verdict-2026-11-16.md`. Not yet run on a live model.
- Guide visual VK digest (owner request 2026-11-16): the post text was a numbered list `title — link`; it is now a connected first-person editorial story written by one LLM request per edition, with exact titles in caps, dates, price, booking contact, brand line and hashtags added from stored rows. The compact list remains the text when the writer is unavailable or its answer is rejected. Personal guide mentions `[id…|name]` exist behind `GUIDE_VISUAL_DIGEST_VK_MENTIONS` (default off, sandbox testing only).

### Fixed
- Long VK excursion digest text separates each excursion heading, story and logistics with one blank line, keeping schedule and booking lines together.
- Related events keep the verified Gemma decisions from partial batches and request the missing candidates before marking an event ready for VK publication.
- The static related verifier may ask Gemini 3.5 Flash-Lite once for IDs still missing from a partially answered Gemma batch after normal retries; recorded low scores are not reopened, and model provenance stays in the existing cache.


- VK recommendations no longer refill unused slots with other dates of an already selected canonical programme.
- Групповое сравнение исходных изображений отличает общую обложку фестиваля от афиши другого входящего в него события.
- Keep media review for an ongoing exhibition eligible for a waiting initial VK announcement through its canonical end date, including date ranges.
- Карточка дайджеста сверяет пункты маршрута с анонсом конкретного выезда и показывает сохранённый тематический хук. Удалены подписи, которые выводились по ключевым словам названия или по типу аудитории.
- Guide import preserves the extractor's negative digest eligibility decision instead of promoting it from filled logistics fields, including offers restricted to an organized group.
- Redact signed VK upload tickets in existing API error and CAPTCHA logs while preserving upload requests and cached recovery parameters.
- Explain rejected rich facts in the existing warning with quote presence/length and full-source lexical support metrics, without logging source quotes or changing fact admission.
- Bound repeated VK CAPTCHA per existing job without counting unrelated transport failures; retain frozen payloads and exhausted terminal outcomes across restart and enqueue so one refused document cannot loop forever ahead of other publications.
- Resolve the exact venue name «ВОРОТА» as Закхаймские ворота through the shared location reference, while preserving street/title and other-gate negatives.
- Guide Kaggle pushes saved JSON/media results directly into the existing HTTP receiver and durable importer, including partial/error outcomes and late delivery after a dead waiter; repeated delivery reuses the accepted run receipt.

- Calendar comment jobs start 5–12 minutes after public release, leaving three minutes inside the requested 5–15 minute window for existing upload pacing and retries; known-publication deferral uses the same schedule.

- VK event galleries keep the existing grid/carousel selection when recommendation cards are present, with source photos before other dates and related events in both formats. Existing posts are not rewritten to change their layout.

### Fixed

- Source registries reject signed duplicates of event walls and resolved aliases of the same excursion VK owner; original guide seed entries retain stable owner IDs. Existing duplicate records require lossless reconciliation before this schema is delivered.
- Guide scans resume and materialize their saved remote result after a process restart even when broad Kaggle recovery is disabled. Failed imports retain their registry entry; accepted imports reuse their receipt and release the exact completed session lease.

- Guide schedule cards use source-anchored travel modes for the tour, including mixed itineraries. Sparse announcements can reuse an explicitly linked route or monthly program.

- Telegraf in Svetlogorsk has one shared circular venue medallion for site, VK and Telegram, prepared from its official channel avatar.

- Shared site and VK medallions recognize the observed declined names of the Hermann Brachert museum; a street bearing the surname does not select the museum medallion.

- Tour cards keep separate medallions for co-guides and organizers, resolve existing public profile identities, and label an unassigned source as source. Existing extraction now describes both roles explicitly.

- A single source poster with recommendation cards retains its navigation cue in VK grids as well as carousels; existing layout selection and multi-photo grids stay unchanged.

- Static builds interrupted while their remote ledger is only `created` return to exact adoption after the existing short window; unavailable handoffs reconcile their original run before replacement.

- Telegram venue inference without an extracted venue, configured default or curated reference reaches the existing semantic location reviewer instead of treating an inferred phrase as venue proof.

- Related-event verification excludes an umbrella announcement of the same specific programme through its existing reject verdict, while keeping independent programmes eligible.

- Occurrence scope review receives already-read assigned poster OCR alongside the caption, using the same bounded text for source quotations and grounding; literal inflected city names survive the existing city rail without admitting regional adjectives.

- A validated related-only result reconciles its successful Kaggle ledger and builder lease before completing the claim; a lost terminal callback no longer leaves the next recommendation calculation waiting for the lease TTL.

- Exact Kaggle adoption of a failed or cancelled run reconciles its existing ledger and releases its builder resource before clearing the handoff, so the next normal calculation can start after a missed terminal callback.

- Unavailable Smart Update merges preserve the previous description instead of appending raw parser text and OCR instructions; source and fact receipts remain intact.

- Outbox selection normalizes detached job timestamps after its read queries, avoiding an unintended bulk autoflush and SQLite lock failures while choosing the next publication.

- VK accepts managed CDN originals up to the existing event-media source ceiling before resizing; upload bytes and unrelated URL limits remain unchanged. Static WebP uses native scaled decoding whenever reduction is needed.

- Wide VK carousel covers retain the full source photo, label and arrow inside the landscape 16:9 frame.

- Fresh Docker builds install libatomic1 before the Playwright Node driver starts Chromium dependency installation.

- Guide source startup seeding preserves runtime flags, including resolved VK IDs, while explicit seed fields retain precedence.
- Rich-fact completeness applies to the selected event, so full carrier OCR does not turn neighbouring events into its programme; target OCR and age evidence remain available.

- Multi-event scope review preserves complete target quotations and the applicable city; rich facts retain explicitly stated plot details and character ages separately from the audience rating.

- Merge identity decisions use primary source/OCR citations rather than generated summaries and discard the whole decision when any cited evidence is unsupported.

- Guide visual digests choose the source-grounded canonical variant; card text fits before portraits, unknown location sentinels stay hidden, and four rows clear the footer.
- Multi-event VK imports retain already-read attachment OCR for identity and child-scope review even when no image is assigned for publication; gallery assignment stays separate.

- Explicit theatre event types survive mentions of cinema in actor credits; the film-keyword fallback applies only when no type was supplied.

- Related audit keeps successful candidate batches in the existing cache when another batch fails, so normal retries continue missing work and retain full-anchor readiness semantics.

- VK related cards use the ready search_digest in neutral secondary text; descriptions use the space below venue medallions and rows share the available card height.

- Related-only: missing historical fingerprints are not source changes. Pending first posts still request their own anchors; failed or capped known changes retain their previous fingerprint until successful verification.

- Related cache drops departed events, peer links and unreachable verifier entries without treating missing retrieval data as verified empty.

- Related-only: expired or changed peers no longer trigger retrieval for every old reverse neighbor; pending own anchors revalidate against current peer facts.

- Location normalization no longer replaces an unknown source venue through one shared word, such as a surname; explicit venue aliases remain supported.

- Telegram: photos without OCR in mixed multi-event albums reach the existing visual media review instead of being discarded by text-poster scoring. Confident text-poster filtering remains unchanged; OCR-only event assignments retain their text poster and gain no-OCR carrier candidates. Explicit photo-only assignments keep their subset.

- VK: automatic outbox publication creates new announcements only; existing managed posts are preserved without API reads or edits. A new occurrence linked to an already published one receives its own initial post and delayed user calendar comment.

- Fix related-only automatic scheduling to use vector completion as the build producer, and consume ready related projections before later vector updates. Keep explicit operator and website paths unchanged.

- Related-only: обычная adoption сохраняет результат исходного расчёта после обновления приложения; проверки исходного run/input и целостности артефакта остаются, новые события не считаются покрытыми старым снимком.

- Related-only: уменьшение актуального каталога больше не теряет сохранённый прогресс semantic audit.

- VK: initial-пост, уже ожидающий related graph, использует существующий порядок due-задач и больше не обгоняет свои просроченные static/vector зависимости. Готовые initial и календарные комментарии сохраняют приоритет.

- Related-only: ограничение новых semantic audit anchors больше не обрезает готовый cache и пустые цепочки; изменённые и новые anchors проверяются раньше старого холодного каталога. Непроверенные anchors остаются unverified.

- VK: обычная очередь отдаёт приоритет ещё не созданным анонсам перед правками опубликованных постов. Восстановление CAPTCHA возвращает известные будущие комментарии к сроку публикации без расхода интервалов готовой очереди.

- VK: повторный источник без новых фактов сохраняет конкретный заголовок и описание; добавление происхождения не запускает редактирование существующего анонса. Исправления фактов, возраста, билетов, расписания и общего заголовка сохраняются.

- Related-only: готовность anchor учитывает завершённые проходы проверки, а RPM/TPM регулирует общий limiter без дополнительной фиксированной паузы.

- VK: карточки похожих и других дат показывают канонический формат события рядом с площадкой; даже без описания понятно, кинопоказ это, спектакль или другой формат.

- Related: preserve detailed event facts alongside short captions; initial VK posts wait for the enabled strict verifier instead of consuming legacy unverified anchors.

- Linked dates: exact nonempty city/address preserves an existing course family when venue labels differ.

- Related: shared semantic verification separates repeated sessions and same-slot duplicates from independent similar events, including incomplete legacy occurrence groups.

- Fix venue-review evidence citations: request one contiguous source quote when venue and address are on separate lines; keep grounding validation unchanged.

- Fix Kaggle account migration to richss777 across runtime defaults and notebook metadata; stop duplicate pushes after invalid dataset-source responses.

## [Unreleased]

### Fixed
- Крупные исходные WebP афиши уменьшаются libwebp при декодировании перед VK и медиаревью, без полного raster в памяти Pillow; JPEG, прозрачность и EXIF-поворот сохраняются.

- Guide digest: compare same-source schedule slots with full source and guide context, preventing narrative title aliases from occupying two cards.

- Fixed guide monitoring source links for VK wall items owned by another community or person: use the returned signed post owner instead of the requested wall.


### Fixed
- Диагностика связанных дат различает пустой выбор модели и отклонение programme identity по конкретной причине; тексты источников и цитаты не журналируются.

### Fixed
- VK: карточка других дат указывает на следующую карточку похожих; разные программы получают приоритет над повторными датами одной программы, с заполнением оставшихся мест при коротком выборе.

### Changed
- Source-programme batch adjudication заменяет fuzzy title/venue linking:
  один дополнительный shared LLM request для children одного импорта, bounded
  child-local evidence, reciprocal cleanup и same-slot guard. READY FOR PARENT TESTS;
  existing-row merge не добавлен, внешние peers имеют bounded recall.
- Programme recall сужается до SQL LIMIT и ранжируется по близости даты;
  compact programme groups с индивидуальными quotes исключают quadratic output.
- TG Monitor results включён в programme batch; все accepted targets обрабатываются
  порциями по 32 с cross-chunk peers. Old linked peers не вытесняются top12;
  address-only, conflicting memberships и same-slot groups не создают links.
- Programme prompt сокращён до bounded title/slot/address/одного child proof,
  без raw carrier и дублирующих facts. Внешние exact same-slot aliases исключены
  из positive recall; canonical title разрешён как evidence, pair relation задан enum.
  READY FOR PARENT REAL-MODEL PROBES; новый HEAD ещё не проверен реальной моделью.


- VK: recommendation changes no longer change the source publication hash or force new card-count repairs; recovery prioritizes announcements and one-time comments at the existing pace.

- VK: CAPTCHA recovery preserves terminal publication failures instead of replaying old post edits.


### Fixed
- Event gallery: the existing grouped LLM comparison explicitly deduplicates format and layout variants of the same poster content while preserving informative programme images.
- Static-site cross-deploy recovery can use exact dataset-bound Kaggle terminal status when callbacks are missing; live, unknown or mismatched runs retain the existing single-flight barrier.
- Keep related-event comments dormant before their known publication time, including early recovery; preserve their existing randomized due time and frozen selection.
- Give already due VK comment jobs precedence over old missing-media retries and related-only static/media work, using the existing outbox priority; leave calendar delay and provider pacing unchanged.
- Keep the complete canonical approved source gallery when applying duplicate-only imports; VK attachment limits apply only at publication, avoiding unnecessary edits of existing ten-photo posts.
- Preserve source-photo detail after VK empty upload responses: try smaller JPEG encodings at prepared resolution before an 800 px fallback, retaining full-resolution PNG card recovery and the existing four-attempt bound.
- Invalidate the current vector receipt before sidecar mutation so partial capped sync cannot reuse a previous success.
- Restore the existing strict semantic verifier after vector retrieval, retaining relevant lower-cosine events without admitting unrelated ones; use the shared key pool and honor minute-bucket retry timing.
- Event similarity embeds only factual title/summary/description and uses cosine without category/facet/title boosts; PNG VK cards first retry as full-resolution JPEG.
- Polish VK related cards with end-date «до» tiles for multi-day events, consistent date/time spacing, shared website/VK circular medallion assets and complete short descriptions only where they fit.
- Compare up to eight source images in one bounded Gemini Lite gallery request; unavailable or uncertain optional vision no longer blocks decoded source photos. Reserve both generated cards inside nine VK attachments, preserving unselected source evidence.
- Prepare bounded 1600 px JPEG working copies before VK uploads and image comparisons; preserve canonical sources and reuse their existing image identities.
- Reuse an existing final identity MATCH for the same event owner instead of running a second semantic merge-identity decision that can contradict it and create a duplicate.
- Resolve delayed VK recommendation comments against the original combined linked-time publication header, preserving their frozen carousel selection.
- Resolve published calendar targets using the same local linked-time publication view as the original post while retaining the individual occurrence in the ICS.
- Preserve existing event narratives and derived snippets when another source contributes only duplicate facts; unchanged announcements no longer upload images or edit VK posts for new wording alone.
- Skip legacy recommendation-comment jobs without their carousel selection instead of recalculating different links from a later graph.
- Remember an existing linked same-day VK publication before editing it, so CAPTCHA recovery does not repeatedly prioritize that update as a new announcement.
- Resume one-time VK comments before the import backlog at the existing cadence, preserving publication-relative deadlines.
- Keep terminal Kaggle runs terminal when callbacks arrive late, and release their own resource leases when accepting the terminal callback.
- Calendar jobs resumed before their known publication deadline defer locally without scanning VK or consuming a failed attempt.
- New scheduled VK announcements again enqueue one calendar comment after public release plus 5–15 minutes. Calendar files are posted by the configured user, with paced upload/save/comment calls and persisted document/comment receipts; existing posts are not swept or edited for calendars.
- Carry the carousel selection in the existing delayed-comment payload so a later graph cannot change its links before the one-time comment is sent.
- Build image-bearing VK announcements after their shared related result is ready, using the existing outbox deferral. Graph completion never enqueues VK publications or reopens old jobs.
- Keep already-sent VK recommendation comments untouched: no comment edits or deletions, including after graph refresh or lost-receipt recovery.
- Exclude unpublished or unavailable VK peers from recommendation cards and comments using the existing public batch read; retain separate canonical other-date schedules.
- Link each recommendation title directly in the VK comment while keeping its date/time as plain text and omitting separate URL lines.
- Give due VK calendar/recommendation comments the existing related-only due-time lane so ongoing media and computation cannot starve the sole sequential comment worker.
- Restore the mobile site SVG wordmark with its wide о in VK relation cards; reuse excursion-digest date tiles and row typography, and avoid marking fully fitted wrapped titles as truncated.
- Omit related content for posts without source images. Queue recommendation comments 3–20 minutes after publication through the existing sequential calendar-comment worker. Reject ambiguous live VK identity before the missing-post republish branch can create another duplicate.
- Reuse the existing exact-title/date VK live-ID recovery on the already-fetched public frame when VK omits postponed_id, keeping recent published posts in related-card backfill.

- Related-only compute, ready VK sync and media blocking initial VK use their existing due times within one foreground lane, so repeated media or calculation cannot starve ready carousels.

- Related comments use the persisted live VK URL after postponed-ID recovery, and graph refresh reconciles the already-fetched public aliases before rendering peer links.

- Skip secret-website authorized-Search qualification for related-only calculation; retain immutable projection, full vector coverage and all website-profile checks.

- Related VK cards omit unsupported decorative emoji and wrap titles by Cygre pixel width, keeping names clear of medallions and marking shortened titles with an ellipsis.

- Limit automatic related-card refresh to existing postponed posts and the ten latest public posts; post links only after VK exposes the matching related list.

- Related-only computation keeps its earliest coalesced run instead of restarting a quiet window on every import, and shares priority with media blocking an initial publication.

- Keep the existing deferred media retry after repeated transient provider failures instead of exhausting image review before a semantic answer; retain counters and uncertain-result cap.
- Reuse the existing media transient-error schedule for pair reviews instead of postponing provider503/timeouts for a full day; preserve daily quotas and uncertain-result policy.
- Prioritize the existing media dependency of a waiting initial VK publication before unrelated reviews, without requiring a failed publication attempt.
- Use the already-configured Gemma media escalation when the primary daily quota rejects a reservation; retain minute limits, existing credentials and actual-send accounting.
- Resume an existing Telegram handoff before accepting an earlier partial slot delivery or delaying a new launch; preserve the existing recovery cadence and duplicate-launch guards.
- Qtickets selects the declared higher-density event hero instead of the small JSON-LD thumbnail, preserving structured facts and the existing fallback without another page request.
- Treat a visually related parent-program cover and its event card as compatible gallery images; retain rejection of incompatible event dates and unrelated programmes without resetting historical review receipts.
- Keep automatic Telegram recovery and scheduled VK per-post progress quiet; send one Telegram recovery summary and log intermediate LLM warnings while retaining terminal alerts.
- Complete source galleries publish without waiting for optional image geometry; dependency replacement clears an empty list and removes stale dependency deferral.
- Suppress repeated Telegram per-post progress for completed carriers during import recovery. Temporarily disconnect automatic calendar document jobs after an isolated `docs.save` CAPTCHA; preserve photo publication and existing receipts.

- Release policy: active imports do not block a normal verified Events update; verify task continuation and product effects on the live import.

### Fixed
- Temporarily disconnect automatic calendar writes after a replacement credential still receives docs.save CAPTCHA; preserve ordinary photo jobs, service live-ID reconciliation, and existing challenge recovery without bypass.
- Calendar replacement GUIDs use the saved document receipt, keeping retries stable while distinguishing a return to an earlier event time from a deleted comment.
- Calendar comments ignore cosmetic template/filename changes; migrate existing receipts without VK calls and replace comments only when calendar content changes, preserving deferred delivery.
- Calendar comments run only through the periodic live scan, with a stable 5–15 minute delay after actual publication and one changed comment per pass; postponed and newly published posts are not commented immediately.
- Reviewed event-gallery changes requeue the existing managed VK sync after pair or semantic review, allowing approved additions and higher-resolution replacements to update the same post automatically.
- Calendar live scans reuse the exact already-fetched VK wall item, avoiding another user-token read for each match while preserving publication-date cutoff and delivery receipts.
- Existing event-media downloads encode international hostnames with IDNA, allowing full-resolution Yantar Hall posters to reach the ordinary CDN and review path instead of failing before HTTP transport.
- Calendar comment scans skip their publishing action while the existing CAPTCHA cache is active, preserving service reads and the original recovery cooldown instead of creating repeated pause cohorts.
- Confirmed event-image duplicates retain the higher-resolution rendition instead of an already-approved thumbnail; the existing duplicate transition replaces the gallery and triggers normal publishing without bypassing semantic relevance.
- Event vector sync uses the configured shared Google key pool through the canonical limiter instead of stopping when its legacy default key exhausts its daily quota.
- Event media pair review uses its configured Gemma escalation when the primary returns a temporary provider failure such as HTTP 503; physical send accounting now includes failed provider calls. Existing quota handling and semantic checks remain active.
- Yantar Hall catalogue parsing prefers the full desktop poster over the earlier mobile thumbnail when both represent the same event, preserving the mobile-only layout.
- Event media pair review uses the existing shared Google project/model limiter without the artificial local 100/25 daily cap; fresh second images can progress after large galleries consume the old allowance. Models and credentials stay unchanged; actual inference calls may increase.
- Event media: отказ локального суточного allowance без provider call не исчерпывает automatic attempts; пары с уже исключёнными изображениями отменяются до новых расходов и не блокируют остальные кадры.

- Fixed: Qtickets installs Chromium and its checked system dependencies even when the Playwright Python package is already present. Missing browser libraries now fail during preparation instead of silently claiming readiness.

- Fixed: the existing Kaggle builder can return current related-event JSON with `STATIC_SITE_BUILD_PROFILE=related-only`, without Astro or site publication. Failed remote builds no longer retain their active claim indefinitely and block vector synchronization.

- Fixed: VK gallery backfill replay only reads the recorded wall posts. Receipts use the photo IDs returned by the wall after the edit, preserving their order when VK assigns community-owned copies. An omitted layout no longer re-uploads a complete managed gallery. Tall carousel covers fit the observed 2:3 wall frame with their footer intact.

- Fixed: ordinary VK event posts edit an incomplete photo set after later approvals. Partial replacements retain their previous publication hash until every approved photo uploads. Multi-photo events migrate the same post to the requested grid or carousel, with a “листай →” footer on the first carousel upload copy.

- Fixed: retain VK source publication time in the existing primary parse and verifier context so delayed imports do not resolve relative dates from the import day.


- Related-only calculation uses the completed vector projection's immutable input instead of chasing ongoing live imports; vector completion wakes the existing shared Kaggle queue.

### Added
- VK event carousels now include branded other-date and semantic-related cards, source-grounded medallions, a related-event text list and one linked comment; the shared graph refreshes existing managed announcements through vk_sync.

- Attach calendar files in friendly, varied comments on managed Afisha event posts; preserve one comment on retries and updates, including all-day events and shared sessions.
- Support long-term guide-digest VK repost campaigns in the existing promo runner: a frozen random delay, per-destination day cadence and restart-safe per-edition delivery receipts.

### Fixed
- Discover CrumpleVideo fonts and static assets under nested Kaggle dataset mounts while retaining the existing missing-font failure.
- Fetch one smaller VK-advertised rendition when a photo exceeds the existing download limit, preserving complete poster evidence without raising the byte budget.
- Route changed parser description bodies and different unowned ticket URLs through existing Smart Update guards instead of skipping them as unchanged ticket refreshes.
- Exclude failed CherryFlash sessions from guide-excursion promotion history; keep active and published sessions protected against repeated selection.
- Resolve CherryFlash guide-scene fonts and icon masks from the existing Kaggle bundle layout while preserving repository paths and exact approved assets.
- Preserve musical-theatre product paragraphs and visitor warnings instead of substituting a truncated metadata preview; keep sparse-page fallbacks and schedule parsing unchanged.
- Ground Telegram event and festival names in message/OCR evidence instead of inferring organizer or participant identity from the publishing channel.
- Request a verbatim venue repair when a normalized source address cannot pass the existing location grounding check; keep missing-place rejection unchanged.
- Prioritize the nearest current/future event hint in the existing fresh VK import lane, so an approaching event cannot wait behind newer publications; preserve historical interleaving.
- Release guide-import SQLite write transactions before source scanning and provider enrichment, keeping unrelated outbox and promo writes available during slow model calls.
- Keep generated parser-slot bindings behind the existing merge identity gate, so a shared catalogue position cannot silently rename an unrelated event.
- Install Pillow in CherryFlash Blender bundled Python and check the actual import before rendering guide scenes.
- Let the existing semantic guide dedup judge evaluate same-post title paraphrases instead of treating low title-token overlap as proof of distinct tours; default that judge to Gemini 3.5 Flash Lite within unchanged budgets.
- Let ready public projections run before unrelated media reviews, preserving each event's dependency, missing-media VK priority and publication spacing.
- Preserve Philharmonia catalogue collection when an official detail page provides programme and performer paragraphs instead of an optional prose-description block.
- Refresh the background outbox selection after each completed job, so newly due media and publication work does not wait behind an older whole-batch snapshot.
- Treat parser catalogue ordinal hashes as fallback keys, so a reordered catalogue recalls the existing event while retaining native occurrence and ticket guards.
- Log child-scope location repair quote failures separately without changing the existing rejection reason or validation retry prompt.
- Preserve deferred media work when source rehydration repeats an unchanged poster; arm geometry follow-up for new or replaced visual inputs.
- Retain the calendar year in Cherryflash scene date labels for events outside the rendering year, avoiding ambiguous future dates that look stale.
- Avoid false impossible-calendar facts from short hyphenated phone/duration fragments; full-year numeric dates and actual invalid-date/OCR checks remain intact.
- Preserve operator import scope through source-parse verification and terminal adjudication; structured ticket cards stay within their own slot instead of expanding the complete programme.
- Give remote guide classification and multi-excursion extraction enough output room for their existing JSON schemas; avoid Lite MAX_TOKENS rejection at the former 160/520-token ceilings.
- Preserve full-resolution excursion schedule cards in VK by uploading PNG; send the matching MIME type instead of allowing rejected JPEG cards to shrink to 320×400.
- Forward the configured Google model reserve into the remote guide notebook; retain its three-send inner ceiling while allowing a failed model to reach Lite.
- Make the daily excursion digest wait for an active heavy import, retaining its normal slot and downstream promo source instead of skipping the day.
- Keep the VK watchdog from dispatching a second batch while the normal scheduler slot is already submitted and waiting on the shared heavy gate.
- Report Smart Update non-acceptance accurately from MCP create; reserve the missing-fields error for actual missing date, title or location receipts.
- Propagate permanent VK edit-window failures to the existing outbox handler instead of recording an unchanged old post as a successfully applied revision.
- Use the existing SQL alias when reading VK source context during direct event intake, avoiding a collision with the source text parameter.
- Preserve the configured Google fallback list in the source parser, so a retryable Gemma failure reaches Lite within the existing two-send ceiling.
- Keep doors/admission and performance start as one occurrence during conditional source verification, while preserving separate attendable sessions and dates.
- Preserve poster hashes, hosted URLs and OCR in VK parse receipts so cached drafts retain the original identity evidence without storing image bytes.
- Clarify the dedup adjudicator distinction between explicit source-backed differences and missing comparison evidence; retain existing fail-closed identity checks.
- Make the normal VK import slot wait on the existing heavy gate instead of skipping when a source-parser event is in flight.
- Preserve separate actual send times for guide-digest promo destinations, including overdue catch-up and lost provider replies.
- Pass existing curated venue evidence to the merge identity LLM so a source address typo can be resolved without dropping the source or creating a duplicate; retain different-slot and different-venue guards.
- Add the officially verified Cinema Park Europe venue and name alias so a source typo at Театральная 30 resolves to Гвардейский проспект 3 before Smart Update identity checks.

- Limit topic classification to one attempt per model, so a retryable 503 reaches the configured Lite reserve within the existing two-send ceiling.

- Restore the configured Google fallback list in topic classification; Gemma failures can reach the configured Lite reserve within the existing two-send budget.

- Put the currently successful Gemini 3.5 Lite first in the existing production fallback list, so Gemma failures can recover within the unchanged two-send budget.

- Switch the existing production OCR fallback to Gemini 3.5 Lite after repeated 3.1 Lite 503 errors; preserve the one-send shared-limiter OCR contract.

- Fixed VK starvation behind whole-catalogue source parsing: release the shared heavy-operation gate between source events and serialize parser producers with the existing parse lock.

- Clarify existing dedup adjudicator reason codes: proven distinct events use a concrete keep code; `no_candidate_match` remains uncertainty. Grounding and duplicate guards are unchanged.

- Fixed Smart Update stage fallback loss, preserved explicit send budgets without the emergency model override, skipped short waits on daily quota denial, and stopped VK watchdog from consuming another batch after a fully terminal failed attempt. No background identity retry worker is restored.

- Fixed source parser emergency routing dropping the configured Gemma/Lite and sibling Lite models; build the existing model chain once, preserving the two-send cap.

- Corrected production routing to RunCoveer in agent instructions, release policy, runtime logs and the documentation index; retired the conflicting Fly-only guidance.

- Guide excursions: preserve private-group post links and resolve invitations for both posts and media.


- Removed weekly Telegram inactivity reminders to partners and their scheduled job.

- Removed the September emergency `gpt-4o` pin from scheduled VK source parsing. Bounded batches now use the Google text route; an explicit production-config regression check prevents the expensive route from returning unnoticed. Incident `INC-2026-10-27-vk-import-4o-spend`.

- Reverted the unsolicited automatic identity retry consumer. Afisha recovery
  remains in VK native postponed posts; remove the three task-added retry settings.

- Enumerate disposable Kaggle inputs by update time so the maintenance pass
  does not lose eligible rows when relevance/hotness ordering changes between pages.

- Added bounded six-hour retention for private disposable static-site and
  CherryFlash Kaggle inputs, preserving current notebook sources and durable
  live/recovery ownership. Added a dry-run cleanup CLI with a reviewed exact-ref
  allowlist, mutation journal and provider readback; failed deletions retry on
  subsequent passes without replaying notebooks or touching backups.

- Pinned the RunCoveer scheduler/storage recovery image for repeat deployment, preserving c4fa01923bd9 as the immediate Events rollback.

- Fixed RunCoveer disk exhaustion and missed daily announcements: recover daily scheduler ticks after storage errors, filter video downloads before fetching intermediate PNG trees, bound successful terminal heartbeat history, and separate Kotopogoda scheduled publishing from cache refresh with a read-only collection deadline. Preserve failed/unknown receipts, source packets, current images and publication guards.

- Added distinct terminal MAX owner acknowledgment with strict original operation/attempt/target evidence checks, preserved historical uncertainty, no replay, and explicit native fan-out status. Provider-verified publication and legacy TG/VK receipts remain separate.

- Added one server-guarded recovery admission for an original MAX publication proven not attempted, retaining the same operation/frozen intent and durable recovery acknowledgement across restart; unknown effects never resend. Preserved safe VibePublish machine error codes in MAX delivery evidence for direct incident diagnosis, without logging raw provider messages or changing retry behavior. Enabled the verified MAX digest binding after scoped RunCoveer bootstrap, with exact nonsecret destination configuration persisted in Compose and native maintenance retained. Recorded the exact-source RunCoveer Events-only MAX digest implementation rollout at `6bb8c8bd`, with verified healthy startup, unchanged Kotopogoda and MAX explicitly disabled pending its verified binding. Added a per-destination MAX footer with exactly one named `Подписаться` link to the current MAX channel, followed by Telegram and VK links; canonical backend body generation and Telegram footers remain unchanged. Pinned the deterministic static browser CI clock to its checked-in July corpus (with a fixture-metadata regression test), preventing wall-clock expiry from removing required related cards while preserving current-time production previews. Added bounded static browser-gate specimen diagnostics (source/target gallery ownership, slide counts and CTA links) to explain CI setup failures without weakening the real gallery journey assertions.

- Added native MAX delivery to the existing guide visual-digest generator and scheduler: backend-authoritative editions, Telegram-style named links and shared cards, verified scoped destination bindings, independent durable delivery receipts, exact-key recovery, and safe partial-failure logging. Existing published editions resume only missing targets without repeating Telegram/VK sends; future MAX channels require their own verified binding and grant.

- Deployed authority-scoped partner event creation on RunCoveer from canonical
  main `4b23f991842abb53c26bb95429444d4e5d741e3a` as
  `runcoveer/events:4b23f991-slim`. Venue/organizer/festival/person/collective/
  series authority gates are live; `programme_operator` remains owner-review
  only. Exact-source provenance, isolated-copy SQLite preflight, production
  health/readiness and `quick_check` passed with zero partner/authority rows
  created; `c344d63d` and `e679853bc` remain rollback images.

- Deployed owner MCP scope-upgrade discovery on RunCoveer from canonical main
  `c344d63d992b64aa0722230bbf7080d05bc8e43c` as
  `runcoveer/events:c344d63d`. Live OAuth acceptance confirmed 44 owner tools,
  read-only mutation denial via `insufficient_scope`, preserved partner
  metadata and healthy scheduler/DB state; `e679853bc` remains the rollback.

- Deployed the Partner EventsBot MCP event/promo core on RunCoveer from
  canonical main `e679853bc328aece113163e30667cfd4bbeab70a` as immutable image
  `runcoveer/events:e679853bc`; staged owner/partner gates are enabled after
  SQLite, health, Telegram webhook and OAuth metadata acceptance. The previous
  Events image remains the rollback and no public provider mutation was used.

- Added persistent 4 GB RunCoveer swap, bounded system journals/logrotate, a periodic disk/inode guard with safe cache cleanup, and backup free-space preflight plus incomplete snapshot cleanup.

- Increased bounded RunCoveer production log retention to seven days, added persistent Kotopogoda JSON logs, and enlarged compressed Docker log rotation.

- Added encrypted private Kaggle backups for RunCoveer production state/configuration with one quota-bounded dataset, preserved versions, upload reconciliation and restore verification.

- Added RunCoveer Object Storage write/read verification and explicit external CDN propagation/RAG limitations.

- Recorded verified RunCoveer production cutover, persistence/reboot checks and closure of the legacy Fly autostart incident.

### Added
- Added server-owned partner event-create authority bindings for venue
  operators, organizers, festival operators, represented people/collectives and
  series. Smart Update now proves partner scope inside the canonical transaction
  before Event/domain writes; no-match routes to owner review, authority changes
  invalidate frozen intents, programme authority stays review-only, and
  independently proven partners may share one canonical event in separate
  portfolios.
- Reproducible RunCoveer Docker Compose runtime deployment for Events Bot and
  the preserved Kotopogoda runtime, with isolated preflight, persistent state,
  consistent SQLite backups and rollback instructions.

### Fixed
- Authenticated owner MCP discovery now advertises enabled owner event, promo
  and partner-admin tools even when an existing OAuth token predates
  their scopes. Tool execution still authorizes against the token's actual
  scopes and returns `insufficient_scope` until OAuth scope upgrade; Codex
  remains read-only and the separate partner resource remains portfolio-scoped.
- Telegram Monitoring applies its configured day cutoff even when a source has
  an old cursor, preventing failed all-source runs from repeatedly parsing the
  entire accumulated gap. It routes fallback-model calls to the configured
  fallback key and temporarily uses a one-day window with 3.1 Flash-Lite as
  primary while the Gemma/3.5 Lite lane is degraded. Both monitoring model
  lanes can now draw from a configured pool of registered keys under the
  shared project limiter.
- The daily Live canary now checks the actual shared WSS transport, successful search tools, cards and model audio rather than legacy HTTP polling.
- Live event search gains the shared ticket-bound WSS transport, binary PCM and
  pushed events with no silent HTTP-audio fallback. Python and browser consumers
  use the same versioned release; existing authentication/search tools remain.
  This is a release candidate; production voice acceptance is recorded separately.
- Prioritize fresh Telegram announcements ahead of ordinary media review jobs
  that can repeatedly time out, while retaining priority for media checks
  that actually block a VK announcement.
- Monitoring quota admission failures no longer consume the cap on actual
  provider sends, so an exhausted reserve model can fall through to the
  existing Lite/Gemma chain without bypassing event quality checks.
- Telegram event publication uses its existing factual card layout without a
  narrative hook when both LLM writers cannot ground one in organizer text.
  Events without organizer evidence remain blocked.
- Telegram event publication fallback no longer sends source quote enums that
  the strict OpenAI structured-output endpoint rejects with HTTP 400. The
  returned quote is still checked against organizer evidence before publishing.
- VK location grounding now recognizes mixed Cyrillic/Latin letters in a venue
  name and routes a venue absent from the post and poster to semantic review.
  This prevents a source-profile address from becoming an unsupported meeting
  point for a bar tour and preserves the explicit club named in the Donera post.
- Route only scheduled VK auto-import parsing through the already verified
  GPT-4o parser while Google models are overloaded, and cap each of the five
  daily batches at 12 posts under the existing token budget.
- Accept an empty, unused `no_event_reason` from structured LLM output when an
  event was found; still require a closed reason before excluding a source.
- Protect scarce emergency monitoring quota from the public-copy backlog;
  keep publication on its normal Lite chain and prefer the still-admitted 3.6
  projects for monitoring after local 2.5 daily caps are reached.
- Include post-create topic classification in emergency monitoring routing and
  coalesce identical LLM operator alerts across clients for ten minutes, keeping
  distinct failures, severity changes, repeat counts and full runtime logs.
- Restore monitoring text processing during simultaneous Lite/Gemma outages with
  opt-in Gemini 2.5/3.6 Flash reserves, verified project-specific key routing,
  bounded attempts and unchanged shared quotas. Apply to event parsing, Smart
  Update and Telegram copy; use model-appropriate minimal thinking settings.


### Added
- KenigEvents Live Search end-to-end application integration: authenticated
  browser text/microphone sessions use shared live-interaction v0.1.4 and the
  pinned ai-resource-control v0.1.4 central authority with the existing
  event-search function-call/cards contract. The authority has migrations
  001–008 and Vault-backed key delivery. KenigEvents excludes local provider
  keys from its Live controller environment and fails closed when the shared
  authority is unavailable. Direct search remains only an unconfigured
  compatibility adapter. A once-daily real Live function-call canary remains
  the production regression path.
- Default-off Telegram-independent partner OAuth/access, secure event poster
  ingress, full Smart Update create/review, exact-ID edit/lifecycle operations,
  revision-bound event/static-site publication readback and partner promo
  create/activity/update/state management over the existing canonical runtime.
  Promo readback now exposes bounded caps/eligibility plus durable sanitized
  activity outcomes without changing campaign CAS state; existing video/VK
  runners and exposure accounting are reused. Added transport-neutral
  application commands and a versioned partner operations skill; source is
  integrated on current main with additive old-binary-compatible SQLite changes,
  while production activation and isolated-live acceptance remain separate.
- A bucket-backed YAML registry of all currently accessible named KenigEvents
  preview builds, including actual HTML links, upload/build dates, source SHA,
  catalog-date evidence and review context. Preview upload now updates its
  registry row; the current secret candidate remains a token-free pointer.
- Register `gemini-3.8-flash` in the shared Google AI quota ledger with the
  owner-requested 20 RPD per-project cap and existing Flash RPM/TPM safety
  ceilings; these are local operating limits, not verified Google quotas.
- Owner MCP queue readback in the existing `operations_snapshot`: bounded
  payload-free JobOutbox pages, event/status filters and stable numeric cursor.
  Existing detail fetch and the Codex seven-tool projection remain unchanged;
  no write capability, provider effect or schema migration is introduced (R0).

### Changed
- VK Afisha event sync now defers a new post when no photo was successfully
  attached. Missing media uses the daily media-check schedule rather than the
  ordinary retry loop; the publisher no longer emits a text-only event post.
- Owner-review R9 corrects the Home/Search regression from the R8 mixed UI
  branch. Home event HeroTalk and page-end HeroTalk are mosaic-led again; one
  in-flow navigation island becomes the fixed desktop island after scrolling,
  document-level horizontal overflow is clipped, and the current brand favicon
  is used. The Live Search page is now a messenger-style conversation with
  visible user/model transcripts, a large microphone entry, canonical
  `OptimizedEventCardGrid` + `EventCard` results (3-up desktop / 1-up mobile),
  verifier-required vector results and bounded canonical card facts so the
  model can present 2–3 concrete relevant choices. Rich verifier-digest context
  remains follow-up work; R9 keeps the already deployed Edge revision. Owner-review publication
  starts at the normal preview root and omits `__preview`/lab service pages.
  A provider-independent conversation fallback is documented as technical debt
  but is not implemented in this release.

- Reconciled the shared Google AI limiter with the owner's AI Studio readback
  across six distinct project scopes: raised Gemma 4 26B/31B base rows to
  30 RPM / 16K TPM / 14.4K RPD, Gemini Embedding 2 to 100 RPM, and Antigravity
  to 60 RPM / 100K TPM / 100 RPD; registered finite caps for Gemini 3.5
  Transcribe and both Gemini 3.8 TTS models. Zero-capacity and Unlimited
  Live API entries remain unrepresented by the positive-integer registry.
- KenigEvents prelaunch date moved from 20 September to 1 November 2026 across
  the root page, SEO metadata, structured data and subscription confirmations;
  release checks were updated to reject the previous date.

### Fixed
- Text-only source parsing, Telegram event hooks and Smart Update now try the
  sibling Gemini 3.1/3.5 Flash-Lite lane in either direction within bounded
  attempts. Model fallback uses a separate ledger request per model and a
  shared log correlation ID, preventing cross-model TPM finalization.
- VK auto import no longer forces its recurring `video.get` evidence refresh
  through the VK publishing user token. It uses the service read credential
  blocks that read when the credential is unavailable; the transport records
  the number of refreshed previews and playable files without logging tokens.
- Added a bounded Fly-hosted owner-review fallback for `preview-review-*`
  artifacts after the legacy Yandex Object Storage preview writer began
  returning `AccessDenied`. The fallback serves only the checked preview tree
  from the persistent data volume, excludes `__preview`/lab/`_review`,
  forbids traversal and dot paths, and is always noindex/no-cache. It does not
  mutate or replace the production static-site root.

- Missing event media no longer drives hourly VK publication and CDN-review
  retries. The publication remains fail-closed; known missing-media jobs check
  at most once on the next UTC day, past events stop retrying, and routine
  absence does not send an operator notification or stack trace.
- VK auto import storage incident (`INC-2026-09-26`): the critical watchdog
  now checks disk headroom before catch-up and persists a 15-minute hold after
  other terminal failures, preventing repeated operator notices every minute.
  `/healthz` warns before VK admission stops. The configured volume cap remains
  3 GiB. VK source packet JSON is stored losslessly compressed with dual-format
  replay and a resumable compaction command for historical packets.
- VK Afisha postponed posts now reconcile their changed public wall IDs every
  five minutes after publication. One service-token wall read selects recent
  exact title/date matches, newest first; a service-token old-ID check updates
  the stored event and source URLs without later edits or publisher-token reads.
- Event media that the semantic reviewer describes as a text card without
  promotion of, or identity evidence for, the event is excluded from the
  approved gallery and rejected during review. This prevents an unrelated
  source news image from reappearing in a future VK announcement. The VK job
  now removes images explicitly rejected by the poster ledger from its cached
  photo list before computing the publication hash and uploading attachments.
- VK Afisha fresh-event delivery (`INC-2026-09-24`): an active future
  `vk_sync` error no longer expires permanently while waiting for its retry.
  If VK's upload server silently returns an empty `photo`, the uploader tries
  bounded smaller 4:4:4 JPEG variants, including a 400-pixel poster when
  larger variants are rejected, instead of resending the same rejected bytes.
  Exact-media fail-closed publication remains in force.
- VK Afisha stability follow-up (`INC-2026-09-24`): media reviews that block
  an active future event's VK publication now run before ordinary review work;
  VK publication runs before ordinary media enrichment, and remaining reviews
  favor upcoming events over past ones. A legacy role prompt no longer bypasses
  a scheduled daily-budget retry. The manual dynamic-cover read uses the VK
  service credential rather than the publishing user credential.
- A semantic rejection of an exact hosted event image now survives a source
  reimport with a new candidate hash. Reincarnated rows stay out of the public
  gallery, and VK clears stale attachments while a linked child has no
  classified eligible image.
- VK edits now explicitly clear old photo attachments when the canonical
  media ledger contains only rejected/duplicate/unavailable images. A stale
  Telegraph page cannot reintroduce that rejected media during fallback.
- For linked child events, approved media now waits for the
  LLM vision identity decision before entering the public gallery. The vision
  result lists dates visibly advertised by the image; an image that advertises
  only another child date is rejected and the gallery/fanout is refreshed.
- VK short-link creation skips non-web ticket links such as `tel:` instead of
  making repeated invalid `utils.getShortLink` calls with the publishing token.
- VK Afisha source posts now show the full trusted event date span. A catch-up
  post for an ongoing debate tournament exposed the previous start-day-only
  header; live-post identity repair still recognizes that older header.
- VK photo upload follow-up (`INC-2026-09-24`): use the VK-proven 95-quality,
  4:4:4 JPEG conversion for WebP/AVIF and reject an upload-server response with
  an empty `photo` before calling `photos.saveWallPhoto`; retry with a fresh URL.
- VK Afisha recurrence (`INC-2026-09-24`): route half-hourly Kaggle metrics
  reads and public popularity lookups to the service credential, stop the
  remote VK lane on provider code 9, and persist a one-hour reader cooldown so
  token rotation does not immediately restore the same publisher-token load.
- Event-media raw-SHA conflict probes suppress SQLAlchemy autoflush until the
  per-event duplicate check completes, preventing one duplicate poster from
  repeatedly blocking the production outbox. Pair-review fingerprint writes
  now use the same conflict-safe assignment path instead of reclaiming a
  third poster's per-event raw SHA.
- Telegram → Smart Update: preserve the validated source verdict and child count;
  scope same-day programme children before generating copy, ground explicit
  shared-month date lists, and report durable identity retries accurately.
  Media-review progress now refreshes publication dependencies even on an early
  worker return, so a ready CDN image is not held behind optional enrichment.
  Final identity review requires verbatim citations and validates supplied OCR
  too, avoiding false retries for explicitly repeated daily occurrences.
- Devserver Telegram E2E instructions use the shared `telegram-e2e-run` loader
  and canonical `/home/dev/.env:TELEGRAM_E2E`, with process-only legacy aliases.
- Telegram Monitoring: preserve Gemma primary and the existing Gemini fallback, bound quota
  waits and eliminate nested provider retries; recognize Kaggle cancellation
  aliases and release the exact cancelled run's session lease during recovery
  (`INC-2026-09-19-tg-monitoring-runtime-starvation`).
- Restored ChatGPT OAuth discovery for Dataset Loop MCP by enabling dual
  OAuth/PCT authentication, publishing protected-resource metadata and bearer
  challenges, and registering the Dataset resource/scopes in KenigEvents
  Identity (`INC-2026-09-13-dataset-loop-chatgpt-oauth-discovery`).
- Stop VK error-9 amplification: the shared transport now performs one provider
  attempt, opens a per-credential one-hour circuit, and staggers JobOutbox
  retries instead of issuing five immediate calls and hourly synchronized
  storms. Guide Excursions public reads and personal-source `users.get` now use
  `VK_SERVICE_TOKEN` by default, isolated from publication credentials
  (INC-2026-09-13). Explicit actor/auth failures also stop after one attempt,
  and photo-upload flood state now reaches JobOutbox instead of being swallowed.
- Decode JSON-shaped queue error text before recursive secret/personal-ID
  redaction, and reject fractional queue IDs instead of truncating them (R0).
- Prevent full SQLite integrity scans from exhausting owner MCP snapshot latency:
  return explicit `not_run:interactive_budget`, preserving bounded queue/count
  readback without pretending that integrity was checked (INC-2026-09-06).
- Repair album release-gate fixture to implement asset reverification without weakening production media checks (INC-2026-09-05 release unblock).
- VK auto import checks volume headroom before claiming a batch, preserving pending carriers instead of mass-terminalizing them when storage admission is blocked (INC-2026-09-05).

- Changed: KenigEvents prelaunch date moved from 5 to 20 September 2026 across the root page, SEO metadata and subscription confirmations; release checks updated.

### Fixed
- Private eventsBot MCP owned social schedules no longer hit the former 10-attempt product ceiling: the retained daily attempt guard is emergency-scale, and local pre-provider reference/digest failures remain uncharged. Provider-read, principal-bound image `ast_*` references can now be safely rematerialized through the existing `social_asset_stage` tool for VK or Telegram after byte/digest/MIME/dimension/expiry reverification; raw URLs, paths, native IDs, expired refs, and foreign-principal refs remain rejected. Explicit edit/delete of an exact principal-bound scheduled/postponed queue item is directly authorized through the authenticated ChatGPT resource, while already-published content still requires external approval.

- Fixed: Yandex Object Storage media failures now log bounded provider HTTP and
  error codes instead of silently collapsing to `None`, and new managed VK
  posts fail closed when an accepted/pending poster exists but storage failed
  to materialize its public URL. Secret-candidate publication now prunes only
  safely superseded `_review/` trees while protecting the durable current token
  hash, two rollback candidates and a 48-hour grace cohort. This prevents the
  50 GiB bucket-capacity outage from silently producing text-only VK posts or
  recurring through unbounded immutable-candidate accumulation. Existing
  text-only posts also remain failed (rather than falsely repaired) when a
  non-empty canonical media set yields zero VK attachments. Regression contract:
  `INC-2026-09-01-yandex-storage-cdn-media-outage`.

- Fixed: durable Telegram provider bindings no longer consume a new encrypted
  SQLite row every time the same target, message, scheduled item or provider
  media is read. Secret-bound stable refs now upsert the latest detached
  provider snapshot for the same native identity, while newly staged upload
  assets remain immutable/random. The high-churn item/asset safety ceiling is
  raised from 20,000 to 100,000 so the already saturated production item table
  can recover immediately; 35-day expiry cleanup remains enforced. This fixes
  false `provider_error` / `outcome_unknown` receipts after Telegram had
  successfully created a scheduled album and makes non-empty scheduled queue
  readback available again. Scheduled-list projections now also persist a
  closed human approval preview containing the source target, schedule time,
  text hash and media shape, so their returned item refs can pass the existing
  externally approved exact-delete flow. Regression contract:
  `INC-2026-08-31-mcp-scheduled-readback-reschedule`.

- Fixed: systemic post-redeploy recovery for the 2026-09-01 production
  incident. Ambiguous Kaggle resource-acquire timeouts now retry idempotently
  with a stable event UID; accepted terminal provider failures close the exact
  run ledger and release its leases; the popular-review watchdog revisits
  startup-grace pre-handoff sessions; notification-less deploy orphans fail
  closed; and pre-handoff rows no longer consume the bounded remote renderer
  retry budget. Restored VK storage admission by fingerprinting and removing an
  obsolete 339.8 MB predeploy incident snapshot. Regression contract:
  `INC-2026-09-01-prod-redeploy-systemic-recovery`.

- Fixed: Telegram Saved Messages scheduled-history and scheduled-delete calls
  now use the canonical MTProto `InputPeerSelf` instead of replaying a detached
  stored `User` entity into raw scheduled-message methods. Provider-boundary
  diagnostics retain only operation, exception class, integer RPC code and the
  mutation-boundary boolean; native exception text remains redacted. This
  prevents a successfully created multi-image Saved Messages canary from being
  misreported as `outcome_unknown` when its immediate scheduled readback fails.
  Regression contract:
  `INC-2026-08-31-mcp-scheduled-readback-reschedule`.

- Fixed: Private `eventsBot` MCP media ingress now follows OpenAI's documented
  ChatGPT/Codex upload-domain family (`*.oaiusercontent.com`) instead of the
  obsolete single-host assumption `files.oaiusercontent.com`. The existing
  HTTPS-only, public-DNS, no-redirect, bounded streaming and byte-type checks
  remain mandatory; Azure ChatGPT uploads retain the stricter read-only SAS
  validation. Regression contract:
  `INC-2026-08-31-mcp-scheduled-readback-reschedule`.

- Fixed: Private `eventsBot` MCP no longer lets unrelated Telegram/VK incident
  attempts exhaust the caller-wide daily bucket while the intended target and
  action remain below their configured limit: global/principal abuse ceilings
  are now ten times the narrow per-target/per-action limit. Prepare explicitly
  returns `commit_required`, the next action, reserved operation and
  `operation_state=not_started`; status distinguishes preparation, operation,
  provider-attempt and mutation-boundary state. Exact two-field commit replay
  is idempotent and never calls the provider twice, while pre-provider failures
  expose bounded codes and durable commit-ingress stages instead of the generic
  `social workspace request rejected`. Added a connector-like four-image
  stage/prepare/status/commit/order/replay regression. Regression contract:
  `INC-2026-08-31-mcp-scheduled-readback-reschedule`.

- Fixed: Telegram MCP publication now budgets the provider session from the
  total verified bytes and item count for the complete supported album of up
  to ten attachments instead of applying the 12-second scalar timeout to all
  uploads. Preparatory `upload_file` calls no longer cross the content-mutation
  boundary; only the final send/schedule request does. A timeout while assets
  are still uploading is therefore terminal `provider_mutation_not_started`
  with `retry_safe=true`, and the Telegram adapter/store now implement the
  bounded CAS rearm consumed by `social_action_retry`. Timeouts after the album
  send remain fail-closed. Regression contract:
  `INC-2026-08-31-mcp-scheduled-readback-reschedule`.

- Fixed: bounded Telegram schedule reconciliation now persists zero exact
  scheduled/live matches as terminal
  `failed / reconciliation_no_match / retry_safe=false` with absence proof;
  duplicate exact matches are terminal ambiguous failures, and legacy
  `outcome_unknown / reconciliation_no_match` receipts converge durably
  without another provider read or send. VK wall-photo multipart failures now
  retain safe input/HTTP/JSON/field/stage structure and return exact missing,
  empty, type, provider-error or JSON-shape codes. A provider HTTP 200 with an
  empty `photo` remains a definite retry-safe pre-wall failure rather than being
  accepted or attributed speculatively to compression. No MCP tool name,
  input schema, output schema or OAuth scope changed. Regression contract:
  `INC-2026-08-31-mcp-scheduled-readback-reschedule`.

- Changed: defined the Private `eventsBot` MCP recovery contract for scheduled
  multi-image actions: provider-owned deadlines and durable cancellation
  finalization, restart-safe raw Telegram scheduled/live reconciliation, a
  logical Telegram/VK scheduled-queue read, exact namespace-aware cancellation,
  bounded single-flight retry of proven pre-mutation failures, and safe VK
  multipart diagnostics. Production deploy, historical Telegram reconciliation
  and refreshed ChatGPT action acceptance remain gated by the open regression
  contract `INC-2026-08-31-mcp-scheduled-readback-reschedule`.

- Fixed: stale `RENDERING` video sessions no longer hold every Telegram video
  lane after their exact Kaggle kernel has terminally failed. Scheduled
  `/v tomorrow` retries now use a persisted busy-lane cooldown, same-slot lane
  alerts are deduplicated, and the watchdog waits one interval before its first
  startup tick so it cannot race startup catch-up. In-flight video pollers are
  recovered independently of the broad optional Kaggle recovery sweep, so a
  deploy cannot orphan a healthy render. Intentionally disabled
  festival, ticket, stats, cache-sanitizer and Kaggle-recovery jobs remain in
  logs without sending a Telegram warning batch. Regression contract:
  `INC-2026-08-30-video-lane-stale-render-alert-storm`.

- Fixed: private `eventsBot` MCP scheduled publishing now keeps Telegram's
  scheduled-message namespace in durable item bindings, performs exact
  peer/time/text/media read-after-write, and returns the committed opaque item
  from `social_content_item` instead of reading a same-numbered ordinary
  channel message. VK schedules are verified through the intended postponed
  queue; reconciliation checks postponed and live owner surfaces, binds a
  known post id when available, and accepts VK's documented community-photo
  re-ownership without weakening text/time/photo-count checks. Regression
  contract: `INC-2026-08-30-mcp-scheduled-readback-routing`.

- Fixed: private `eventsBot` MCP VK image publishing now decompresses VK's
  gzip-encoded multipart receipt and consumes fragmented JSON to EOF under the
  decoded-byte cap, separates the user-token media actor from the
  community wall editor, preserves definite pre-wall errors instead of
  broadening every attempted call to `outcome_unknown`, and can reconcile an
  uncertain wall write through bounded exact provider readback without a blind
  replay. Fixed-stage attempts and encrypted native photo/post results are now
  durable, and VK item/feed readback projects wall photos as principal-bound
  opaque media. Preparation status now resolves to its real durable operation,
  returned non-success receipts are audited as non-success, and VK content
  reads enforce inclusive UTC date bounds with date-bound cursors. Regression
  contract: `INC-2026-08-27-eventsbot-vk-image-publish-outcome-unknown`.

- Fixed: the four high-level Telegram voice surfaces (`social_item_resolve`,
  feed, item and the comment-thread branch) now collect and register
  every unique voice/audio job before one optional whole-batch
  `transcription_wait_seconds=0..30`, independently of provider transport
  timeout. Repeat reads return fresh aggregate durable states and inline ready
  text without N per-ref status/get polling; wait expiry preserves queued or
  running state instead of fabricating terminal `TRANSCRIPTION_TIMEOUT`.
  Owner isolation, stable media deduplication, serialized dispatch, persisted
  Retry-After and the existing three single-job fallback tools remain intact.
  Long inline results expose reproducible continuation offsets, and one
  sanitized batch log contains counts and full high-level response timing only;
  unrelated search/analytics/reaction actions do not advertise the new wait or
  summary contract.
  A post-deploy 25-voice canary then exposed that a single global 12-second
  registration cap could still defer later attachments across repeat reads;
  registration now completes every individually bounded attempt before the
  shared wait, and only the four batch-read tools receive the worst-case
  schema-bounded protocol deadline. Oversized untrusted provider batches fail
  closed before any download or durable job side effect.

- Added: Telegram Social Workspace reactions now expose the closed semantic
  option `reaction_preset=github_added`. It compiles server-side to the exact
  GitHub custom-emoji document selected by the operator, while the native ID
  remains outside MCP arguments and responses. `list_reactions` maps that
  configured custom reaction back to `github_added`; ordinary `reaction`
  continues to accept only provider-supported standard reactions.

- Fixed: `social_item_resolve` now publishes an operation-specific ChatGPT
  input schema that requires one canonical link and its read-access class and
  no longer advertises unrelated target-kind/search/feed fields. Legacy
  connectors with the former generic schema safely infer public/private access
  from an exact link and may supply one non-self target-kind hint, which is
  checked against the resolved source. This removes repeated invalid probes
  before Telegram history pagination and transcription.

- Fixed: successful social-provider reads that are later withheld by a local
  response/media budget no longer increment the provider failure circuit or
  turn subsequent valid reads into a misleading provider-circuit rejection.
  Real provider transport failures and flood waits still open the same bounded
  circuit. Added positive and negative regression coverage for the boundary.

- Fixed: `audio_transcription_status` and `audio_transcription_get` now accept
  durable `atr_*` references created by Telegram Social Workspace reads for the
  same verified OAuth principal. The compatibility lookup preserves existing
  queued jobs and assets, still rejects another subject/client/resource, and
  avoids the invalid workaround of passing a social `ast_*` asset to the
  standalone file-ingress tool. Added a multi-voice read-to-status/get
  regression covering every returned transcript reference.

- Fixed: the ChatGPT MCP upgrade runbook now distinguishes OAuth connection
  refresh from the workspace's frozen action-definition snapshot. Tool schema
  changes require administrator review/publication in action control and a new
  chat; a healthy token refresh or direct server `tools/list` no longer counts
  as real ChatGPT catalogue acceptance.

- Fixed: Kaggle audio reconciliation now persists a bounded HTTP `Retry-After`
  deadline when status reads are rate-limited, and the durable monitor honors
  that wall-clock hold across restarts instead of probing again on every short
  poll interval.

- Fixed: multi-voice transcription ingress now keeps later durable jobs queued
  instead of creating one waiting dispatch task and remote-session status probe
  per attachment. The oldest queued job advances only when no local audio run
  is active, and shared-session contention applies a global retry backoff,
  preventing Kaggle status bursts while preserving every durable job.

- Fixed: Telegram voice/audio repeat reads no longer use the expiring
  `file_reference` download capability as durable provider-media identity.
  Stable provider object/message coordinates now drive the owner-bound
  transcription idempotency key, preventing unchanged media from creating a
  fresh job whenever Telegram rotates its download capability.

- Fixed: Telegram read-triggered audio transcription now negotiates the
  stricter provider-media materialization ceiling with the generic audio-store
  upload ceiling. This prevents production voice reads from rejecting the
  server's own byte bound before download, while retaining the existing
  provider cap, principal binding, cache and per-attachment failure isolation.

- Added: private `eventsBot` MCP Telegram reads now resolve canonical public and
  private message links, classify voice/audio/photo/video/round-video/
  animation/document media into additive safe attachment details, and preserve
  `media[]` as principal-bound opaque asset refs. When the existing audio
  pipeline is enabled, high-level reads default to cache-first owner-bound
  voice/audio transcription with optional `transcribe_audio=false`, ready or
  opaque pending status, repeat-read deduplication and per-attachment failure
  isolation. Native/provider/session/path data remains excluded; VK exact-link,
  audio-first tool order, OAuth/resource identity and automatic reconnect
  contracts remain unchanged.

- Fixed: private `eventsBot` MCP social reads now replace provider-internal
  strings nested in `media[]` with principal-bound outer asset refs, so every
  returned Telegram image can be passed directly to `social_asset_preview`
  instead of failing as unbound. Telegram `grouped_id` albums are projected as
  one logical feed item with all images in order, and exact-item reads expand
  the complete bounded album. Added the regression contract for
  `INC-2026-08-24-mcp-telegram-album-media-ref`; production rollout and live
  acceptance remain pending the ordinary reviewed release path.

- Fixed: VK typed lifecycle replay now treats a supplied title as a mandatory
  identity anchor, recognizes already-rescheduled targets on the new date and
  already-cancelled/postponed targets in their terminal state, and cannot
  mutate an unrelated same-location Event by venue score alone. Telegram promo
  repost selection additionally rejects a stored bot post whose immutable
  source snapshot date conflicts with the mutable canonical Event date, and
  records the source observation time instead of the selector time. Production
  incident `INC-2026-08-24-vk-lifecycle-replay-stale-tg-repost` restored Events
  `8257`/`8258` and their Telegraph/ICS/calendar projections and removed stale
  announcement `@kenigevents/4813`.

- Fixed: the August dedup repair CAS now ignores only scheduler-owned
  `joboutbox.updated_at/next_run_at` drift after a transaction-bound stable
  reread, while still blocking running jobs and any status, attempt, payload,
  dependency, result or error change. Selected `event_publication` ownership is
  part of the same fail-closed precondition; receipts record accepted timestamp
  drift, and verify/rollback/second-apply use the same stable projection.
  Repair manifests can express explicit mixed pair relations inside one
  component, so reviewed merge groups, parent/child edges and related-but-
  distinct or occurrence-distinct pairs no longer become one blanket
  transitive verdict. Reviewed
  clusters may also carry allowlisted before/after CAS updates for
  date/time/range, venue/address and ticket-contact anchors; those corrections now share the same
  transaction, row backup, verify, rollback and exact second-apply receipt as
  the dedup repair instead of requiring an unguarded SQL sidecar. The same
  allowlisted state-repair contract can restore a previously merged genuine
  occurrence's source/fact/poster/candidate ownership, and a reviewed merge may
  retain unrelated source-carrier images as rejected evidence on the obsolete
  shell instead of moving them into reader media. Receipt CAS now covers every
  adjudicated unit and every stable job row, including distinct-only Events and
  completed/error jobs; rollback restores stable job fields without rewinding
  scheduler timestamps. A receipt-level stable scope-graph also pins table
  membership and candidate-attempt history, so post-apply source/job additions
  or attempt mutations cannot be misreported as an exact no-op.
  A reviewed occurrence restoration may also CAS-delete an unreferenced,
  incomplete `event_source` collision only when a same-URL replacement source
  is pinned and moved into that exact Event in the same transaction. The
  exclusion is backed up, verified absent, covered by the receipt graph and
  restored by rollback; fact or decision-log references block it.

- Fixed: Qtickets URLs now remain product/series recall signals rather than
  occurrence IDs. Parser occurrence identity uses the concrete date/time, so
  same-slot replay can converge while another date or separately sold slot
  stays distinct without another normal-path LLM call. A one-day occurrence no
  longer inherits the product's vendor schedule/sales-window end as
  `Event.end_date`; that boundary is retained as structured source evidence,
  while genuine multi-day events keep their range.
  Exact-slot attachment now persists the same date/time occurrence key and
  vendor-window source evidence. Final distinct ledgers correlate the reviewed
  owner to the accepted candidate state so audits do not regress to unresolved.

- Fixed: the exhibition duplicate audit now treats similarity as recall and
  reports a strict partition of candidate, confirmed duplicate,
  evidence-backed keep-distinct and unresolved pairs. Success requires both
  confirmed and unresolved counts to be zero across the complete current
  corpus; rollout-window metrics cannot hide older active candidates. A `KEEP_DISTINCT` result must be
  a pair-correlated final/manual ledger verdict with concrete source evidence
  and conflicts; Event IDs and `linked_event_ids` alone never suppress an
  alarm. Added the two production-shaped August duplicate fixtures and retained
  the complete positive/hard-negative identity corpus. The guarded August
  repair executor now appends pair-correlated `manual_pair_review_v1` ledger
  rows for reviewed `KEEP_DISTINCT` clusters, so retained controls become
  auditable without an Event-ID allowlist. Created verdict rows are included in
  verify/rollback CAS hashes and roll back with the same receipt.
  Run `7033` superseded the earlier closure claim, so the systemic incident is again
  `mitigated / verification` pending Terra content repair.

- Fixed: recorded the earlier production repair attempt for the August Smart Update
  deduplication regression. Three reviewed, hash/CAS-guarded manifest
  generations merged 55 obsolete Event shells while preserving source, fact,
  poster and audit history; every verify passed and every second apply was a
  no-op. Obsolete Telegram/VK/Telegraph/ICS projections were cleaned without
  deleting canonical shared posts, contaminated programme sources were
  removed from canonicals `7915/8083`, Event `8285` was restored as the
  source-grounded distinct 16:00 action, and the corrected Event `3216` VK
  projection was reconciled from postponed id `10005` to live id `10007`.
  Final vector convergence covered 100% of then-eligible `related_v1` and
  `search_v3` documents with zero provider calls on the no-op pass; later
  audit `7033` found 23 recall candidates including two confirmed remaining
  duplicate pairs, so this work is mitigation evidence rather than closure.
  The static immutable-snapshot barrier now hashes the same deterministic, probe-free
  Search projection as the vector owner, so transient remote image-dimension
  results cannot strand an unchanged catalog behind
  `vector_barrier_catalog_revision_pending`. Event-source URLs are also
  ordered explicitly by source id, preserving the same catalog hash when the
  full production DB and its allowlisted compact snapshot use different
  SQLite query plans and indexes.
  The compact StaticSiteBuilder projection now also carries the existing
  `event_source.source_text` evidence field required by collection-product
  validation; operational identity fields remain excluded. This closes the
  production Kaggle failure that previously reached the immutable build only
  to fail with `no such column: source_text`. The blocking browser release
  gate also now accepts the existing disabled-primary keyboard contract for
  sold-out events: `Enter` must announce that the action is unavailable rather
  than activate the disabled control, while the same run must retain a separate
  enabled-CTA specimen for positive activation coverage. The shared keyboard
  router now preserves that same inert/status behavior after a navigation
  shortcut has focused the event action surface; previously only the
  document-body recovery path announced unavailability and focused `Enter`
  returned silently.

- Fixed: the existing Smart Update **merge-path** identity gate now closes
  through the same typed `FINAL_MATCH` / source-grounded `FINAL_DISTINCT` /
  durable `FINAL_RETRY` contract as the widened create-path adjudicator.
  `unsafe_to_merge`, a merge blocker, abstention, or invalid/provider output can
  no longer be reinterpreted as permission to create a second Event. Explicit
  distinct results must carry exact source evidence and concrete conflicts in
  the existing LLM response. Overlapping long-running cards with the same
  title and exact ticket identity fail closed when repost-profile date/location
  defaults drift, covering the rollout `7907/8280` and post-deploy
  `3216/8284` recurrences without another LLM call.

- Fixed: Smart Update no longer falls through to ordinary Event creation after
  vector/identity recall found an owner or `VETO_CREATE`. The existing dedup
  adjudicator now closes that concern as typed `FINAL_MATCH`, source-grounded
  `FINAL_DISTINCT`, or durable `FINAL_RETRY`; bare `no_merge`, abstention and
  provider/schema uncertainty cannot create an Event. Final owner, relation,
  confidence, evidence/conflicts and candidate attempt are recorded in the
  existing identity ledger. Vector recall preserves a bounded top-five list and
  omits drift-prone city/type filters in the same RPC pass without a fallback
  RPC or extra embedding/LLM call. Exact occurrence/fingerprint replay and accepted-only fanout remain
  unchanged. Added an incident-scoped, manifest/hash/CAS-guarded production
  repair tool that preserves Event shells, sources, facts, posters and audit
  history, cancels obsolete pending work and is idempotent on second apply.
  Poster moves now honor both production uniqueness identities—the derived
  `poster_hash` and non-empty raw-byte SHA-256—preserving a colliding obsolete
  media row as duplicate audit evidence and failing closed if those identities
  point to different canonical rows.

- Fixed: the grounded Telegram event public writer now enforces one through
  three `sentences[].text + evidence_quote` items in the provider JSON schema
  and uses 768 ordinary / 1024 promo output-token ceilings for both Gemini Lite
  and the strict 4o fallback. The per-request schema also constrains every
  `evidence_quote` to a provider-compatible bounded enum of at most six exact
  organizer-source fragments (160 characters each), so a completed Lite
  response cannot fail merely because the model paraphrased its evidence field
  and the schema itself stays below Gemini's complexity limit. This prevents the retry wave recorded by
  `INC-2026-08-21-tg-event-public-writer-max-tokens` without weakening exact
  source grounding or increasing the persisted 4o daily request cap.
  Organizer line and paragraph boundaries are now preserved while building
  that bounded enum, and adjacent lines from the same source paragraph are
  packed before sentence splitting. This keeps dotted titles such as
  `Дюна. Империя` together with their immediately preceding format heading,
  without joining separate sources or weakening lexical grounding.
- Changed: the production prelaunch root now consistently announces the
  revised 5 September 2026 launch date in visible copy, semantic markup,
  registration confirmations and SEO/GEO metadata while preserving the
  approved artwork and visual CSS byte-for-byte.

- Added: VK admission recovery can re-evaluate only pending rows that failed
  open on a transient provider/schema error. The mode is explicit and bounded,
  so operators can wait for provider capacity and retry small chunks instead
  of either losing those carriers or silently keeping quota-induced queue noise.

- Fixed: the bounded VK admission requalifier no longer mistakes a stale
  `review_batch` marker on an unlocked `pending` row for an active claim. This
  made the final legacy cohort invisible to recovery even though scheduled
  auto-import could still select it; only actual locked rows remain excluded.

- Fixed: grounded high-confidence VK admission decisions now remain effective
  when an otherwise dispositive source text also has ordinary media. The LLM
  prompt, rather than a blanket attachment veto, preserves recall by requiring
  `UNCERTAIN` whenever an uninspected poster could change the verdict; rollout
  sampling showed that the veto admitted every tested legacy row and therefore
  did not remove queue noise.

- Fixed: VK source collection no longer sends every raw fetched post directly
  into the bounded auto-import queue. The crawler still durably preserves every
  immutable packet, admits clear deterministic future positives, and uses one
  small batched LLM gate only for unresolved posts. Only grounded,
  high-confidence `PAST_ONLY`/`NON_EVENT` stays out of `vk_inbox`; uncertainty
  about uninspected visual evidence or provider/schema failure fails open. Crawl
  and later scheduled auto-import remain separate stages, continuation pages
  use the same admission contract, bare `концерт` is recognized, and a bounded
  operator command can requalify the legacy pending backlog without creating
  Events.
  The standalone recovery CLI explicitly bootstraps the shared runtime module,
  so its dry-run/apply path can use the production timezone and provider
  contract outside the bot process.

- Fixed: a committed Smart Update create/merge can no longer be reported as
  `FAILED_TECHNICAL` merely because the later best-effort topic-classification
  observer loses a concurrent SQLite write race. The accepted Event and
  EventSource remain the authoritative result; observer failure is logged
  without changing the carrier's product outcome.

- Fixed: Smart Update treats an LLM-selected occurrence block with no exact
  start date, including the provider's concise `missing_date` synonym, as the
  typed product terminal `missing_date` instead of `FAILED_TECHNICAL`. This
  closes the remaining museum-excursion child found by the live VK replay.

- Fixed: VK/Smart Update no longer loses a source-grounded event when the
  location reviewer returns `keep` with a non-verbatim citation but the exact
  candidate address is present in the source. Online events may recover one
  unambiguous maintained municipality from their selected source, accepted
  occurrence bindings do not re-litigate unchanged structural anchors, and an
  LLM-confirmed missing start date closes as a typed product exclusion instead
  of `FAILED_TECHNICAL`.
- Changed: production VK auto-import batches now process 25 carriers at each of
  the five daily slots. The existing durable 4:1 fresh/history interleave gives
  capacity above the incident's measured fresh-arrival rate without an
  unbounded single run.

- Fixed: official-source exact ticket URLs already attached to the same Event
  now remain authoritative when the canonical presentation title adds a
  prefix such as `Концерт`. The parser no longer re-enters extraction and
  reports false `no drafts` failures for those occurrences; legacy
  `RETRY_SCHEDULED` result shapes are exposed as terminal
  `FAILED_TECHNICAL`, never as background retry work.

- Fixed: Smart Update теперь закрывает заведомо прошедшие автоматические VK/TG/parser candidates как `REJECTED_PRODUCT_POLICY/past_event` до occurrence/anchor/location LLM-review, вместо ошибочного `FAILED_TECHNICAL` на шумном историческом тексте.

- Fixed: Telegram force rows no longer remain hidden forever when their exact
  source message was deleted. A successful source scan now closes the absent
  message as a visible `source_message_unavailable_after_successful_scan`
  terminal error and removes the force row; failed source scans keep it for a
  later controlled retry.

- Fixed: file-backed `Database.raw_conn()` calls now own separate short SQLite
  connections instead of sharing one transaction across asyncio workers. This
  prevents parser/Smart Update acknowledgements and recovery-ledger writes
  from cascading into `database is locked` / `candidate_state_unavailable`
  after an unrelated concurrent `BEGIN IMMEDIATE`.
- Fixed: Tretyakov catalogue rows explicitly classified by the producer as
  `no_dates` now retain that evidence and finish as a visible
  `confirmed_no_active_schedule` product outcome. They no longer enter an
  endless `missing_date` recovery loop; an unexplained missing date remains a
  fail-closed technical result.

- Fixed: Telegram Smart Update now accepts a maintained configured source venue as LLM-visible grounding when a post omits the full venue but names no conflicting place. A concrete identity-gate owner also reaches the typed same/distinct adjudicator even under an existing source anchor, and filtered replays preserve the producer's original child ordinal instead of aliasing it to child zero; real programme children therefore cannot disappear into an unexplained technical terminal or sibling binding.

- Fixed: historical intake cannot bypass `past_event` through an impossible multi-year range produced by missing-year end-date normalization.

- Fixed: Smart Update снова терминализирует полностью прошедшие автоматические VK/TG/parser candidates как `REJECTED_PRODUCT_POLICY/past_event`, не создавая старые события из исторической очереди и не оставляя retry.
- **Authoritative child repair:** a changed packet that already owns a unique
  `(canonical_source_url, candidate_key)` binding no longer re-enters the
  generic merge-identity gate. Its exact source-grounded title may repair the
  already-bound Event, including restoring `1+1` after an older extraction
  stored the surrounding programme title.
- **Exact short event titles:** source-grounded symbolic/numbered titles such
  as the film `1+1` are no longer treated as generic placeholders and renamed
  to the surrounding programme by title recovery.
- **Telegram child completion:** configured Telegram venues are restored before
  multi-event scope validation, Russian inflected venue names count as exact
  source grounding, and a sibling event title can no longer be promoted to a
  venue. This closes the two real events lost from the 16 August recovery
  import (`zaryakinoteatr/964` and `koihm/6041`) without adding a background
  retry path.
- **Smart Update authoritative child replay:** an edited or richer packet with
  an existing unique source `candidate_key` now updates its already-bound Event
  before fuzzy title matching. Multi-event VK replays therefore no longer
  reject previously accepted children as `source_binding_conflict` merely
  because the refined child title differs from the earlier extraction.
- **VK roundup child scope completion:** when the scope LLM abstains for a
  complete typed positive child whose parser summary is not verbatim, Smart
  Update may recover only one exact source line under the matching date heading
  with the explicit time and related title, plus shared venue evidence.
  Ambiguous or incomplete matches remain technical, preventing one real child
  in a multi-event post from being lost while sibling events succeed.
- **VK complete visual evidence fallback:** after bounded primary poster OCR
  exhausts, one separately rate-limited Google multimodal OCR call now runs
  inside the same carrier claim. VK video carriers prefer the stable `image`
  preview family over expiring `first_frame` tokens. This prevents transient
  OCR failures and stale video-preview 404s from becoming unexplained
  `FAILED_TECHNICAL` outcomes for otherwise decidable source posts.
- **VK digest city-scope grounding:** Smart Update now treats a city as
  explicit cross-occurrence evidence only when it appears as a standalone
  place token. Regional adjectives such as `Калининградская область` no
  longer manufacture a missing-city technical failure for an otherwise exact
  LLM-scoped event child.
- **VK programme-child boundary:** the typed `EVENTS_FOUND`/`MIXED` source
  verdict now crosses the VK persist boundary into Smart Update, so a specific
  extracted child is not rejected merely because its carrier contains several
  events. `кинопоказ` is also treated as a generic format word, preventing
  short distinct film titles in the same slot from becoming false duplicates.
- **VK immutable parse replay across model routing:** unchanged source packets
  now reuse their successful prompt-version receipt even when the requested
  model is routed to, or later configured as, another provider model. This
  prevents a redundant provider call and duplicate successful-parse-key
  failure during exact recovery.
- **Smart Update same-source sibling identity:** a shared source URL, date,
  time and venue no longer deterministically collapse distinct titled children
  from one programme post. Exact title-related occurrences remain protected
  from duplication, while sibling films/shows in the same slot proceed through
  the normal distinct-event decision path.
- **VK complete-evidence quota routing:** an explicit spelling of the normal
  Gemma event-parse model (as supplied by VK receipt accounting) no longer
  disables the existing large-carrier route. Complete long text/OCR carriers
  now go straight to Gemini Flash-Lite instead of repeatedly requesting more
  TPM than the whole Gemma project bucket can admit; an explicitly different
  operator model remains pinned.
- **Linear ingestion live residuals:** VK now keeps retrying explicit provider
  throttles inside the current bounded claim instead of stopping after the
  first retry. Same-event lifecycle/context replays reuse the existing
  `(event_id, source_url)` provenance row even when occurrence metadata changes,
  and a canonical `parser:*` candidate vetoed by the identity gate now reaches
  the typed same/distinct adjudicator instead of an automatic technical result.
- **VK live-qualification follow-up:** a sub-minute provider `Retry-After` is
  now honoured inside the current VK claim under a 60-second bounded
  budget, rather than becoming an immediate technical terminal. Later
  carrier/lifecycle failures no longer erase or hide an immutable successful
  parse receipt, so exact replay reuses it without another provider call or a
  duplicate successful `parse_key`.
- **VK qualification residuals:** poster OCR now retries only transient
  transport/408/409/429/5xx failures inside the same claim with distinct client
  request IDs and preserves successful gallery siblings. A malformed primary
  or conditional verifier gets one schema-strict terminal adjudication instead
  of an ownerless semantic retry, and an unmatched lifecycle action is an
  explicit product no-op that cannot turn a successfully created mixed-carrier
  event into a technical failure.
- **Configured-source ingestion completion:** Telegram now keeps quota/provider
  recovery, terminal adjudication, uncapped scanned media and video/album
  evidence inside one carrier claim, with stable Gemini 3.5 Flash-Lite as the
  explicit Gemma transport fallback. Smart Update corrects invalid reviewer
  citations inline, drops only optional unverified generated prose, restores
  exact grounded region-place hints, and terminal-matches recurring canonical
  parser URLs without collapsing another session. Official parser ops metrics
  now report real creates/updates from authoritative source stats.
- **Telegram venue completeness:** fixed two producer-boundary false
  `missing_location` classes that discarded real event children. A short known
  venue is now grounded by its exact address (`Заря`, `Мира 41-43`), and an
  extracted/configured name pair is treated as the same venue only when both
  resolve to the exact same maintained reference row (`Калининградский
  драматический театр` / `Драматический театр`). Exact Telegram-result ->
  Smart Update -> SQLite replays cover both positive shapes; explicit offsite
  venue controls remain authoritative.
- **Fixed — ChatGPT audio MCP runtime discovery:** the app-settings Refresh
  successfully scanned all 30 private MCP tools, but conversations materialized
  only an older bounded subset because the three audio tools were appended at
  positions 28–30. Audio start/status/get now lead discovery order without
  removing or renaming existing tools or requiring another OAuth scope.
- **Telegram monitor false-skip containment:** minute `rpm`/`tpm` admission
  failures now wait and resume the same carrier inline instead of becoming a
  terminal skip before any provider call. Successful blank OCR counts as
  processed evidence, duplicate/blank album cards retain one evidence unit
  each, and merged albums carry/clear every source message id so child force
  rows cannot replay the same album indefinitely.
- **Linear Smart caller fail-closed completion:** verification/provider
  diagnostics no longer become product no-event decisions by substring;
  only an explicit source-grounded high-confidence LLM `non_event` verdict
  authorizes that typed product terminal, while uncertain output stays technical.
  accepted-write acknowledgement failures are retried inline then close the
  ledger as visible `FAILED_TECHNICAL`. Ticket, festival, manual and legacy VK
  adapters no longer recreate hidden Smart Update retry state.
- **VK auto-import linear batch closure:** removed the remaining durable retry
  transitions from operator-visible `/vk_auto_import` rows. Source fetch,
  missing/incomplete evidence, provider/schema, lifecycle, persist, timeout and
  legacy Smart retry results now close as receipted `FAILED_TECHNICAL` with no
  `next_attempt_at`; each batch reports a processed/terminal balance. Kept only
  the separate pre-import crawl-continuation retry and added a bounded inline
  VK transport retry (two attempts by default, hard maximum three).
- **StaticSiteBuilder Fly-volume containment:** replaced the full production
  SQLite handoff with a bounded, hash/row-count/quick-check bound static-only
  projection that excludes VK raw packets, inbox, outbox, ops and Kaggle
  ledgers. Projection creation closes its short live read transaction before
  remote work; runner dataset staging is content-addressed and avoids a second
  allocation, Kaggle reads the mounted projection in place and forbids SQLite
  outputs, and downloaded validation/publication artifacts now use `/tmp`
  rather than the persistent `/data` volume. Exact dataset/run adoption and
  fail-closed result/publication identity remain unchanged. The projection is
  also column-allowlisted (excluding private account/source-intake fields), its
  ordered column manifest is independently validated, SQLite source scans have
  a hard VM progress-handler deadline, and recursive kernel/host output gates
  reject every SQLite database/WAL/SHM artifact.
- **Smart Update / VK linear incident remediation:** replaced unchanged-evidence
  semantic and background technical retry loops with same-call closed location
  actions and visible `FAILED_TECHNICAL` terminals; the old worker is default
  off and can only drain legacy rows once. Fixed blank-success OCR evidence
  cardinality, exact-parse replay uniqueness, expired max-attempt recovery, and
  low-confidence grounded `llm_keep` fallthrough, including canonical
  `проспект`/`пр-кт` address equivalence. Added idempotent SQLite CHECK
  migration and regression replays for `wall-32547811_11187`.
- **Telegram monitoring / official source parser incident fix:** made carrier
  accounting explicit (`new_raw` / `forced_replay` / `metrics_only` / typed
  candidates), replaced semantic force/Smart retry loops with visible linear
  terminal receipts, and cleared force rows on every terminal path. Moved nightly
  page sync away from the source-parser slot, made both parser schedules wait
  for the heavy gate, prevented recovery-only runs from starving changed
  sources, and made exact same-event/shared catalogue provenance attachment
  collision-safe without another Smart retry.
- **Fixed — audio transcription without connector re-consent:** the three typed
  audio tools now belong to the existing stable `telegram:publish` capability
  family as well as the narrower `audio:transcribe` scope, so an already
  authorized ChatGPT/OpenCode connector discovers and invokes them without
  deletion, renaming, or a new OAuth grant. Read-only tokens remain read-only.
- **Private Events MCP / audio transcription production rollout:** after the
  dedicated-session Telegram/Kaggle canary and green PR CI, enabled the three
  `audio:transcribe`-scoped tools on the existing private ChatGPT/OpenCode MCP.
  Source-relative offsets remain bound to the original recording through all
  conversions; JSON/timeline exports add absolute time only from an explicit or
  metadata-backed recording anchor. Automatic ingestion remains disabled.
- **Private Events MCP / Telegram-native audio transcription (default off):**
  added owner-bound audio `fileParams` ingress, durable idempotent jobs, a
  pause-aware CPU Kaggle ffmpeg worker, dedicated guarded Telethon session,
  native Telegram transcription, truthful relative/absolute timestamps and
  digest-verified TXT/timeline/JSON/SRT/VTT exports. Codex remains exact-seven;
  the dedicated Premium-session live canary completed successfully before the
  controlled production rollout.
- **Fixed — audio transcription Telegram internal-DC retry:** a live canary
  exposed Telethon exhausting its short `TranscribeAudioRequest` retries on
  `InterdcCallErrorError`; the worker now applies bounded backoff to the same
  temporary voice message instead of failing immediately or uploading a
  duplicate message.
- **Fixed — private audio transcription peer resolution:** the Kaggle worker
  can resolve a private numeric supergroup from the dedicated account's dialogs,
  avoiding account-specific Saved Messages transcription failures without
  requiring a public group username.
- **SQLite maintenance safety:** periodic full-database `VACUUM` is now
  default-disabled and requires the explicit `ENABLE_DB_FULL_VACUUM=1` opt-in,
  preventing its DB-sized WAL rewrite from colliding with snapshot/vector work.
  Opted-in runs now share the heavy-job guard, require twice the DB size plus a
  configurable free-space floor, recheck after a preflight WAL checkpoint, and
  emit structured pre/post receipts. Application SQLite connections also use a
  bounded retained-WAL journal size limit.
- **SEV-1 ingestion retry/WAL recurrence:** opened
  `INC-2026-08-15-ingestion-retry-stall-and-wal-growth` after the operator
  reported low configured-source event yield, visible Smart Update grounding
  retries and renewed WAL/static staging concern. The WAL cause was a full
  `VACUUM` colliding with vector sync/checkpoint; PR #506 default-disabled it
  and Fly v1975 deployed exact main. Linear ingestion and compact static
  projection fixes are implemented but still require merge, deploy and
  controlled production recovery before closure.
- **VK complete visual evidence:** when the primary poster-OCR daily budget is
  exhausted, the already bounded Google OCR fallback now runs in the same
  carrier claim instead of silently leaving one gallery item unavailable.
  VK/OK video attachments now refresh through user-token `video.get` and feed
  a bounded low-resolution MP4 to the same-claim Google multimodal evidence
  pass, because signed preview images can all remain HTTP 404. No background
  semantic retry or automatic product rejection is introduced.
- **CherryFlash / Smart Update incident recovery:** recorded
  `INC-2026-08-14-cherryflash-terminal-lock-and-smart-update-visibility`;
  terminal source-render Kaggle ledgers now reconcile stale `RENDERING`
  projections after a bounded delivery grace without claiming delivery or
  blindly rerendering, repeated session-lock notices are suppressed, and
  background Smart Update retries report durable `CREATED`/`MERGED` outcomes
  to the superadmin without coupling notification failure to the accepted row.
- **SEV-1 `/data` / ingestion remediation:** recorded
  `INC-2026-08-12-data-volume-ingestion`; stopped quiet VK sources from
  repeatedly replaying history, added a 512 MiB pre-fetch volume admission
  guard with per-source/page/packet rechecks and starvation-free bounded queue
  interleave, added atomic/exact-reconciled Guide/TG Kaggle launch intents with
  positive exact pre-push revision evidence and fail-closed registry schema
  reads, and anchored Telegram terminal catch-up's
  one-hour hold to completion time. Successful controlled manual Telegram
  catch-ups now satisfy the missed slot and suppress a duplicate watchdog run.
  StaticSiteBuilder now confines and
  hash-validates the exact terminal snapshot, keeps its active cleanup barrier
  until strict snapshot/output receipts succeed, then releases vector sync.
  A replacement build now reserves the current DB size before snapshot copy so
  insufficient post-copy headroom defers without allocating and retrying a
  full-DB snapshot.
  Production now runs the exact runtime-bearing main release: exact-owner
  cleanup reclaimed 947.9 MiB, bounded Telegram/VK/parser catch-ups completed,
  and live ingestion created three events. Closure still requires terminal
  receipts for seven durable parser retries and owner-backed capacity for a
  successful static-site canary.
- **Release control:** disabled the workflow that automatically promoted Draft
  PRs and enabled auto-merge; readiness and merge now require an explicit
  controlled release operation.
- **VK startup recovery:** aligned bootstrap logging with the durable retry-only
  lock recovery result, removing a stale terminal-failure counter access that
  raised during every startup cleanup.
- **Private Events MCP / Telegram documents (default off):** added one-file
  Telegram `send_message` delivery from actual ChatGPT `fileParams` through the
  existing immutable asset stage/prepare/commit boundary. The closed policy
  accepts structurally verified APK/PDF/ZIP/UTF-8/Office files, binds sanitized
  filename/MIME/size/SHA/expiry, performs one forced-document attempt with
  read-back, exposes no URL/path/file/native ID, and leaves VK/mixed/multiple
  media unsupported. Added a 48 MiB default/64 MiB hard cap, independent
  fail-closed switch, sanitized smoke support and exact-main live/rollback gates
  without changing the existing `eventsBot` connector identity.

- **Private Events MCP / VK transport:** fixed intermittent rejection of valid
  VK dialog and other provider reads when aiohttp delivered compressed JSON in
  multiple chunks; the transport now reads through EOF while retaining its
  strict decoded-response byte cap. The full stable-scope ChatGPT/OpenCode tool
  catalog now has a separate bounded metadata allowance, while ordinary tool
  results retain the configured data-response cap.

- **Private Events MCP / VK dialogs:** added a VK-only metadata dialog tool that
  lists all or unread conversations as opaque targets with display name, kind
  and unread count while excluding message bodies and native IDs. Returned
  user, group-chat and community dialog targets support explicitly requested
  typed messages through the dedicated messenger role; existing ChatGPT and
  OpenCode OAuth identities/scopes remain stable and Codex remains exact-seven.

- **Private Events MCP / OpenCode loopback callback:** allow the static public
  OpenCode client to select any available unprivileged `127.0.0.1` port while
  retaining the exact `/mcp/oauth/callback` path, S256 PKCE and authorization-code
  redirect binding. Generated configs now expose `callbackPort`, so a VS Code
  port conflict does not require closing VS Code or changing MCP identity.

- **Private Events MCP / OpenCode OAuth discovery:** challenge every unauthenticated
  MCP JSON-RPC request, including `initialize` and `tools/list`, so OpenCode starts
  RFC 9728 OAuth instead of reporting a false successful anonymous connection.
  Existing authenticated ChatGPT/Codex/OpenCode resources and identities are unchanged.

- **Private Events MCP / OpenCode OAuth:** added a distinct static public
  OpenCode PKCE client on the full ChatGPT resource with an exact Windows
  loopback callback, client/resource/token isolation from ChatGPT and Codex,
  stable social capability scopes, an owner-only configuration artifact and an
  existing-identity-preserving generator mode. Codex remains exactly seven
  read-only tools; OpenCode local-file media still requires the separately
  authenticated streaming bridge rather than accepting Windows paths.
- **P0 / SEV-1 LLM-first ingestion recall remediation (merged PR #494; incident open):** added raw-first immutable VK revisions before semantic selection, cursor-safe continuation, complete source/OCR manifests, one typed source verdict with mixed lifecycle/events, conditional contradiction verification, durable provider/backpressure receipts, fair automatic retry and exact successful parse replay. Removed production VK pre-LLM semantic filters, cancellation bypass, post-LLM child veto and technical terminal failure. The Google gateway now exposes countTokens-backed calibrated admission plus input/output/thought/reserved/finish metadata without reducing semantic output/evidence. Completed Smart Update with closed reasons, accepted/diagnostic ID isolation, occurrence-scoped bindings, stable source-native/vendor/structured keys, incoherent-merge distinct create and durable technical retry across Telegram, parser, ticket/festival and manual callers. Added A–T all-source census/recovery planning, February–July availability-aware sampling, funnel/static gates and clone-only production-snapshot migration rehearsal. Pre-merge audits/rehearsal were read-only; PR #494 later merged as `69ec40342` and its production release is recorded by `INC-2026-08-12-data-volume-ingestion`. Historical/model-derived recovery, provider and backlog-terminal acceptance gates remain open.
  Preserved compatibility for legacy/structural Smart Update candidates without
  an optional explicit-occurrence conflict set, so the duplicate probe treats
  it as empty instead of failing before identity resolution.
- **Fixed — VK continuation consumer:** crawl caps now have a documented durable
  automatic lifecycle from due claim through leased page raw-persist and
  advance/done, with typed retry and stale-lease recovery instead of an orphaned
  continuation row.
- **Fixed — fail-closed legacy source verdict:** untyped/legacy empty extraction
  is compatibility diagnostics only; it cannot confirm no-event, advance a
  carrier as successful, or substitute for `SourceParseDecision`.
- **Fixed — truthful attachment evidence:** the typed evidence manifest records
  total, included, unavailable, omitted, and truncated attachment/OCR evidence,
  so incomplete media cannot produce a confirmed negative verdict.
- **Changed — typed prompts/static gate:** source parsing prompts and repository
  static acceptance are bound to the closed typed disposition/retry contract and
  reject reintroduction of deterministic semantic shortcuts.
- **Open incident gates after deployment:** real provider quota/tier proof, an
  atomic fresh-production-snapshot rehearsal, explicit FK-orphan disposition,
  and model-derived recovery replay through typed Smart Update remain required.
- **Fixed — mutable VK continuation drift:** repeated/full-duplicate/non-deeper
  pages now retain the deepest durable `(date, post_id)` and become typed
  `OFFSET_DRIFT`/`NO_PROGRESS` retry/rebase; only empty, short, horizon, or
  original-cursor pages complete, and legacy false-terminal exact rows reopen.
- **Fixed — one pure contradiction matrix:** shared main/VK/direct/parser and
  exact staged Telegram use the same dependency-light seven-reason fact
  collector, at most one verifier, positive-child preservation, and retry on
  verifier uncertainty.
- **Fixed — mandatory typed no-event reason:** `CONFIRMED_NO_EVENT` now requires
  exactly one closed seven-value `SourceNoEventReason`; missing, unknown, or
  misplaced reasons fail schema, receipts, metrics, and terminal gates closed.
- **Fixed — lossless VK raw envelope and recovery contract:** v1 persists outer
  and copy text trees, all attachments and link/doc/video previews with semantic
  hashes and a recursive secret denylist; deleted complete packets replay while
  legacy-incomplete evidence retries. Audit docs now use mutually exclusive
  `--read-only` correctly and distinguish half-open carrier/occurrence counts.


- **my-data-hub daily statistics producer (default off)**: added a non-sensitive
  `events-bot.daily-statistics.v1` aggregate command with RFC 8785 canonical envelope
  and payload hashes, a restart-safe exact-byte filesystem outbox, bounded retries,
  envelope-bound receipt validation, dedicated service credential configuration and
  explicit canary/scheduling gates. No deployment, schedule, production database write
  or my-data-hub canonical mutation is enabled by this change.

- **Static site pages / first-party action-map research**: added the supplied full and concise research on semantic component-level interaction signals, including the `ALWAYS` / `CAMPAIGN_ONLY` / `DO_NOT_COLLECT` evidence policy; this is research input only, with no runtime telemetry change.

- **Static site pages / first-party action-map TO-BE contract**: preserved the
  supplied canonical action-map design and synchronized analytics, product
  analysis/Product Atlas evidence, personalization/data ownership, release
  phases and routing around a registered temporary diagnostic purpose,
  read-only presentation receipts,
  zero-cost default-OFF proof, bounded YDB TTL and reviewed low-sample evidence.
  No runtime, schema or production capture was enabled.

- Added production health for the auto-built «Необычное» collection on the
  existing StaticSiteBuilder path: bounded hash-bound health/review/diff
  evidence, a read-only durable resolver, operator-only warm/cold semantic cache
  modes, daily/weekly GitHub monitoring, persistent WATCH/INCIDENT issue
  lifecycle, and exact Chromium parity at 390×844 and 1728×900.
- Fixed current Unusual recovery so the shared collection BGE output produces
  explainable family/score/concept decisions, excludes the two incident hard
  negatives, detects concept duplicates, preserves exact precision@20 and
  expected-family metrics, and remains honestly blocked without an independent
  acceptance holdout instead of publishing an unproved or empty healthy feed.
- Fixed StaticSiteBuilder recovery after an exact-main deploy: an incompatible
  old handoff may be retired only after its exact ledger is terminal and its
  exact-owner resources/claim are released; a live or unknown run remains
  single-flight deferred instead of being replaced or wedging all later builds.

- Completed Current UI Behavioral Decoder v1.1 evidence closure on Actions run
  `31327863197`: all 293 breakpoint/container probes now have terminal runtime
  dispositions (236 PASS, 39 MISMATCH, 18 UNREACHABLE_WITH_REASON), all ten
  bounded new rasters were opened manually at full resolution, and the final
  reviewed supplement/receipt were published durably with independent audit
  PASS. The evidence status is now `READY_FOR_PROJECT_NORMALIZATION_SYNTHESIS`;
  production UI, component decisions, experiment winners, tokens, Penpot, and
  normalization remain unchanged/not started.
- Fixed closure materialization so the two superseded rail/probe evidence
  blockers are cleared consistently from both plan and action records; a
  converted reviewed nonblocking plan can no longer retain a stale
  `blocker_id` for machine consumers. The final manifest and receipt now also
  expose authoritative total/blocking unresolved counts instead of relying on
  an inherited pre-closure counter.
- Fixed breakpoint evidence rasters on clean Actions runners so optional
  remote fonts cannot make Playwright's internal `document.fonts.ready` wait
  outlive an already-terminal CSSOM probe. The decoder now records the
  actually rendered fallback font, matching the existing bounded behavioral
  packet policy, without changing site font or UI code.
- Added a fail-closed Behavioral Decoder v1.1 closure pipeline that executes
  all 293 breakpoint/container probes in exact-source Chromium, records only
  `PASS`, `MISMATCH`, or `UNREACHABLE_WITH_REASON`, selects bounded unique
  mismatch rasters, requires file-level full-resolution review for every new
  raster, and binds terminal observations, automation/manual ledgers,
  manifests, receipts, durable artifact provenance, and independent audit.
- Reclassified mobile listing rail Home/End from a circular evidence blocker
  to a non-required, nonblocking observation for the current ordinary
  focusable overflow list. The exact keyboard packet now records sequential
  focus, visible rail/Like focus, Space/Enter Like activation, Arrow boundary
  states, the skipped `display:contents` event link, and the drag-only
  `not_interested` conformance gap without changing production UI.
- Fixed Current UI Behavioral Decoder v1.1 reviewed materialization so exact readiness blockers are emitted once even when the source supplement already contains the same blocker record.

### Fixed

- Completed Search production-health live acceptance. Merged-main runs
  `31337041139` (browser+Android) and `31344632129` (browser+iOS) are
  `HEALTHY/PASS` on one immutable target/backend/content/index identity; every
  cell made exactly one physical vector Search POST, rendered five matching
  cards, opened the exact event route with HTTP 200, emitted zero forbidden
  activity, and passed cleanup/redaction. The twice-daily production-health
  gate is now enabled; the old noisy release-exact canary remains disabled.

- Fixed the iOS physical Search counter exposed by merged-main run
  `31343651286`. The reused OTP/XCUITest session completed Auth, one real
  vector Search, five matching cards and the exact backend/content/index
  receipts, but Safari omitted only the fetch `requestWillBeSent` entry and the
  harness falsely reported zero physical POSTs. The shared in-page probe now
  counts the actual `ResilientSupabaseTransport.rawFetch` boundary, including
  direct/relay attempts, and the iOS adapter combines that closed counter with
  the neutral Safari bucket instead of inventing a second transport. A complete
  200 Search response with no physical receipt is now mobile infrastructure,
  never a Search product incident.

- Fixed the remaining iOS navigation-receipt boundary exposed by merged-main
  run `31342584499`. The shared XCUITest envelope parser now measured the real
  callback Auth traffic, but Mobile Safari still supplied no usable main-
  document record for the already-open Search route, so a healthy page stopped
  before Search as `search_target_http_invalid`. Search keeps the OTP-proven
  native-first Safari session and, only when the sanitized document record is
  absent, proves the exact current Search/event URL with a same-origin
  `redirect: manual` HEAD executed inside that document. Redirects, changed
  URLs and non-2xx/non-200 statuses remain fail-closed; no target URL, callback
  credential or response body crosses the WebDriver boundary.

- Fixed the actual XCUITest Safari network-envelope mismatch isolated by live
  run `31341835441`. Appium's Android performance log is `{method, params}` but
  its official `safariNetwork` serializer is `{method, event}`; the shared
  reducer read only the former, so every real iOS document/POST/terminal-byte
  receipt was empty even after callback-target reuse. Search and the existing
  OTP Appium adapter now share one closed parser for both envelopes, including
  Safari `loadingFinished.metrics.responseBodyBytesReceived`.

- Fixed the redundant iOS target navigation exposed by merged-main Search
  health run `31341154421`. The shared OTP callback had already loaded and
  authorized the exact private Search document, but the journey navigated to
  the identical clean URL again; XCUITest treated that as a no-op, emitted no
  second `safariNetwork` document response, and the HTTP proof timed out before
  Search. The adapter now reuses the callback landing's sanitized exact-target
  2xx receipt, with a real reload fallback only when that receipt is absent.

- Fixed the iOS WebDriver async-script timeout exposed by merged-main live run
  `31340311566`. The shared OTP startup retry correctly recovered a 300-second
  first-session timeout with zero side effects, but the second Safari session
  aborted the Search-only `getUser`/owner-RLS callback after an effective 1 ms.
  The adapter now explicitly sets the documented bounded 15-second session
  script timeout before `executeAsync`; WebDriver timeout/config/command
  failures are typed iOS infrastructure, never Search product breakage.

- Reused the proven iOS OTP transport in Search production health after run
  `31338952963`. The production workflow now performs the same single
  pre-side-effect Appium/WDA restart only when the closed startup receipt proves
  zero broker/Auth/Search/mail activity and a deleted first driver session. The
  same neutral Safari/XCUITest session then completes the Search-only
  `getUser`/owner-RLS proof through WebDriver's asynchronous script callback;
  this avoids Mobile Safari returning an empty synchronous Promise result while
  preserving one-time session issuance, zero product OTP/mail and fail-closed
  cleanup. Terminal aggregation now also keeps an earlier-attempt successful
  platform artifact when GitHub safely reruns only failed jobs and selects the
  latest sanitized receipt for each retried platform.

- Fixed the remaining bounded-dismissal race exposed by merged-SHA live run
  `31338416105`: the shared Safari helper now captures the clean-simulator
  native source once, exactly as the OTP adapter already does, while continuing
  to query live exact elements for every post-click absence sample. The run
  crossed native-sheet recognition and removed the dialog, but repeated
  multi-second full hierarchy reads made three stable absence observations
  impossible inside the five-second verification window.

- Fixed the shared OTP/Search iOS Safari startup transport after production
  health runs `31337291226` and `31337643487` reproduced the same fresh-
  simulator first-run sheet before Auth or Search. The neutral mobile helper
  now reuses its existing source reducer to distinguish one exact native
  search-choice sheet from a WDA alert, revalidates and clicks only the unique
  `Продолжить` button, fails closed on ambiguity, and retains only closed
  counters plus the exact safe infrastructure code. No Search-specific Safari
  workaround or raw native hierarchy was added.

- Scoped Appium `Network.loadingFailed` diagnostics after live run
  `31336453210` to the target document and allowlisted Supabase
  Auth/Edge/REST/RPC requests, matching the browser contract. Android in that
  run completed Auth and one HTTP-200 Search POST with five IDs equal to five
  cards, but two failed decorative/unclassified subresources stopped it before
  scroll despite all critical failure classes and error responses being zero.
  Exact disposable capability probes and unrelated subresources no longer
  become `BROKEN_SEARCH_REQUEST`; real document/product request failures remain
  fail-closed.

- Replaced Android production-health's remaining dependency on incomplete
  ChromeDriver response logs after live run `31335563487`. The exact Appium
  Chromium CDP route now installs one allowlisted pre-document physical
  observer for Auth, Edge, REST/RPC and forbidden Storage/receipt traffic in
  every navigated document. It exports only closed counts and byte totals,
  preserves exact Search POST proof, waits for pending bodies before the hard
  cap, and keeps disposable capability-probe aborts non-product. Browser in the
  same run was fully `HEALTHY/PASS`; Android authorized successfully and made
  zero Search POSTs before the old request-only idle fence stopped it.

- Corrected the Android pre-document observer transport after live run
  `31335122827`: Appium/UiAutomator2 does not expose ChromeDriver's legacy
  `/chromium/send_command_and_get_result` route at the Appium session. The
  adapter now uses Appium base driver's registered Chromium
  `/goog/cdp/execute` route and emits a typed Android infrastructure failure if
  that route or its script receipt is unavailable. The same run independently
  completed browser `HEALTHY/PASS` with one Search POST, five matching cards,
  real scroll, event HTTP 200 and zero network/console errors; Android stopped
  before callback/Search, so it is not acceptance.

- Replaced the unreliable Android Auth callback byte fence exposed by live run
  `31334260547`. ChromeDriver's performance bucket emitted only sanitized Auth
  request starts even though the product completed verification, so the
  adapter now installs a pre-document, allowlisted fetch byte observer through
  the exact Chromium CDP command before product scripts execute. It retains
  only request/closed/pending/failure counts and total bytes, closes the
  performance-log idle fence without retaining a response body, URL, request
  id or token, and is removed after callback completion. The same run also
  showed a successful Search rejected by one failed Edge-class and one
  RPC-class request. Exact disposable Auth/data/functions capability-probe
  aborts are now excluded from product-network failures while real
  document/Auth/Search/REST/RPC failures remain fail-closed; the next live run
  must verify whether those two failures were this expected race path.

- Added a closed Android Auth-terminal diagnostic after run `31333753972`
  reproduced the same pre-Search timeout even with `Network.loadingFailed`
  support. A timeout now distinguishes the allowlisted Auth path class
  (`verify`, `user`, `token`, or mixed) and whether only a request, a response,
  or response data was observed. It still emits no URL, request id, body,
  token, or raw protocol/error data.

- Hardened the Android live-health terminal tracker after run `31333074131`.
  Chrome performance logs terminate a cancelled/failed request with
  `Network.loadingFailed`, not `Network.loadingFinished`; the sanitized Appium
  tracker now closes that request with the sum of its already received
  `Network.dataReceived` bytes. This closes the official cancellation branch
  without retaining request ids, URLs, response bodies or raw network errors;
  run `31333753972` later proved that a different pending branch still needed
  closed diagnosis.

- Fixed live Search health diagnostics exposed by run `31332306409`.
  Standalone WebdriverIO `9.30.0` removes deprecated JSONWP log commands even
  for a forced Classic session, so the Appium adapter now installs only the
  exact `/session/:sessionId/log` command required for Android performance and
  iOS Safari buckets. Browser failures now retain closed document/Auth/Edge/
  REST/RPC counters plus a sanitized internal failure code, without URLs or
  raw errors, so a successful Search response cannot remain an undifferentiated
  network count.

- Fixed the remaining Android production-health preflight ambiguity exposed by
  live run `31331701360`: a fresh emulator may publish Chrome's DevTools/WebView
  context after the WebDriver session is ready, so the side-effect-free
  preflight now bounded-waits for native + web contexts instead of sampling
  once. Session-create failures retain only a closed Appium/Chrome diagnostic
  receipt; private URLs, capabilities, raw errors and server logs remain
  excluded and the run still stops before broker/Auth/Search.

- Fixed two follow-ups exposed by live Search health run `31331011185`.
  `android-emulator-runner` executes every multiline `script` line separately
  through POSIX `sh`, so Android now calls one checked-in strict-Bash wrapper
  instead of embedding Bash syntax in the action input. A completed broker
  claim now keeps its encrypted lost-response replay and persona admission for
  the same two-minute window rather than blocking a different serialized run
  for the original 20-minute crash lease; an in-flight/too-early run still
  fails closed as `persona_busy`.

- Fixed the first merged Search production-health live run: the Android
  emulator action now enters Bash before enabling `pipefail` (the action
  invokes its script through POSIX `sh`), and browser diagnostics count failed
  target documents and Supabase Search/Auth/Data requests rather than
  unrelated decorative image/font subresources. Run `31330520373` had already
  proved one real browser Search POST returned HTTP 200, five matching cards,
  zero LLM/pagination and bounded bytes; these fixes remove the two harness
  false negatives without weakening Search response, rendering, route, scroll,
  storage or cost gates.

- Fixed the production-health workflow definition so Appium's temporary npm
  and driver homes are exported from `RUNNER_TEMP` at step runtime instead of
  using the unavailable `runner` context in job-level `env`; GitHub can now
  validate and schedule the workflow while Android/iOS installations remain
  isolated and ephemeral.

- Separated the Smart Search Edge compatibility contract from its exact
  backend identity: a CI-verified deterministic source-tree digest now ships in
  the function, is exposed by the side-effect-free HEAD probe and Search
  response, is compared exactly to deploy markers before Auth/Search, and is
  recorded from the observed response even for manual or scheduled health runs.
  Only a valid differing response digest is release drift; missing or malformed
  revision metadata on an Edge error remains a Search product failure.

- Implemented bounded Search production health as a separate current-target
  contour: 06:17 UTC runs browser+Android, 18:17 UTC runs browser+iOS, manual
  profiles are explicit, and only a validated `search-runtime-deployed`
  standard/full marker can request deploy validation. Every platform uses a
  fresh OIDC broker session after a zero-side-effect real browser/device
  preflight and an active-backend HEAD contract probe, performs one vector-only
  UI POST with at most five cards, real
  wheel/native scroll and an exact candidate `/sobytiya/<slug>/` event HTTP
  200, and records only
  sanitized target/revision/counter/48–96 KiB evidence. Platform-bound broker
  claims, three-way admission, a distinct cold-browser qualification persona,
  an encrypted two-minute durable idempotency
  lost-response replay, fail-closed retry, typed product/infra/cost/
  evidence dispositions, terminal empty/render classification, whole-journey
  byte accounting and exact-platform issue handling replace the old
  shared-persona and generic-incident behavior. Static/data/index generation
  still cannot trigger Search. A `full` marker requests the existing bounded
  LLM plus deterministic degraded qualification exactly once in one ephemeral
  browser session after standard health passes; qualification remains
  unscheduled/selective. Existing Search harness and broker admission/security
  regressions now also run in default PR CI. Automatic schedules and deploy
  dispatch remain default-off until the two bounded live acceptance workflows
  pass after merge, migration and exact-main deployment; PR #436 remains
  separate.
  Mobile Safari network/console events remain in private driver buckets rather
  than Appium stdout; Appium runs at error level with URL filters, and exact
  target/callback values are runner-masked before navigation. Activation also
  requires the exact workflow/event broker allowlists and equality of runtime,
  target, backend and content/index identities across the two live proofs.
  The byte/side-effect observer spans pre-Auth navigation through the event
  route, counts direct/relay probes and discarded retries exactly once, merges
  mobile Auth/RLS bytes, waits for pending measurements before Search and
  blocks pre-submit Search/Storage/receipt activity. The Edge HEAD contract is
  deployed separately from Fly, and broker replay uses the full
  repository/workflow/run/platform/persona identity with a completion-safe wait
  and minute ciphertext erasure.
  The deterministic suite explicitly enables Node's type stripping so its real
  TypeScript transport boundary runs identically on the pinned CI Node 22.12.0
  and newer Node 22 patch releases.

- Stabilized the Behavioral Decoder home-feed packet on clean GitHub runners
  by promoting its 30 lazy card images to eager loading only inside the
  disposable capture page, waiting for bounded load/error plus decode
  completion, and retaining the resulting image-settle receipt. This prevents
  locator screenshots from progressively activating new lazy images across
  comparison attempts without changing the pinned site source or weakening the
  perceptual stability gate.

- Completed the Behavioral Decoder v1.1 requirements/experiment source pass:
  the bounded provenance corpus now includes page archetypes, schedule,
  multimodal rail, listing V14/V15–V28 supersession, mobile, Search,
  personalization contracts and Personal Feed/loading evidence without
  promoting historical mixed documents by keyword. Corrected the pinned
  `PopularPersonalizedRow` source path and replaced placeholder transport
  experiment fields with hash-checked `ef7aa62` modes, browser-subject bucket
  assignment, eligibility, analytics/qualified-action and SRM evidence. Generic
  history is now deterministic `ef7aa62` ancestry rather than mutable
  `git log --all`; curated CTA, transport, selection, rail/menu and mobile-media
  records retain exact PR/commit/Actions/replacement scope without claiming an
  exhaustive remote-ref crawl. Credential/env/URL-bearing requirement lines are
  represented only by a bounded hash/presence marker. All
  transport treatments remain `experiment-unresolved` / `NOT_MERGED`; no
  winner, production UI or normalization decision was introduced.

- Corrected Current UI behavioral packet semantics: transport disclosures now
  expose real resolver-derived departures; action phases require visible
  targets and observable deltas; sticky, focus, resize, Weather, Exhibitions
  and media states have bounded runtime evidence; all 13 dynamic regions and
  293 breakpoint/container probes carry explicit coverage refs. Native rail
  keyboard scrolling and unreconciled per-probe breakpoint runtime evidence
  now block readiness instead of producing duplicate or zero-geometry claims,
  and font/route/screenshot waits plus per-plan progress are bounded.

- Made Behavioral Decoder v1.1 review materialization preserve readiness
  blockers instead of erasing them after a complete raster ledger. Final
  breakpoint/container and dynamic-region rows now bind their executable
  packet observations or exact blocker IDs one by one; plan/action/page records
  retain reachability and coverage refs. Manifest and receipt counts are
  evidence-derived, while the corrected 67/57/10/124 Actions contract and
  value-oriented secret scan remain fail-closed. The short-viewport Reference4
  packet now scrolls the actual menu panel rather than the fixed, clipped list
  plane, so its top/bottom phases carry a real 56px scroll transition. Runtime
  transition signatures now include bounded standard descendant ARIA/open/
  hidden state, preventing equal-length sibling radio changes from being
  misclassified as no-ops. `scroll-to-selector` actions are now contractually
  page-scoped, matching their actual executor and the mobile V23 group targets.
  Screenshot capture uses Playwright's documented no-second-font-wait switch
  only after the decoder's own bounded `document.fonts.ready` probe; a timeout
  remains explicit in each packet while the rendered fallback stays capturable.
  Dynamic-region materialization canonicalizes the `dynamic-region.` namespace
  before joining plan IDs, closing all 13 per-row runtime/blocker references.
- Removed the redundant second browser confirmation for newly prepared social
  outbound actions that ChatGPT invokes from the user's explicit request.
  Send/publish/forward/reaction/comment/schedule/story preparations now return
  `approved` and can proceed through the existing one-use commit, binding,
  budget, idempotency and read-back checks; edit/delete still require external
  approval, and older `awaiting_human_approval` preparations are never upgraded
  or executed automatically.
- Separated Search product health from immutable release qualification and
  manual harness debugging. The legacy cached/cold/LLM/mobile schedules,
  static-build post-deploy trigger and generic issue reporter no longer create
  automatic production Search traffic or classify runner/broker/revision drift
  as product incidents. The deterministic current-target adapter now consumes
  the canonical resolver's full immutable tuple, including `input_fingerprint`,
  requires the exact trusted production origin, and verifies the opaque review
  token against its accepted receipt hash. Stage-2 health policy now fixes the
  two daily profiles to browser+Android and browser+iOS with one independent
  no-mail session and one Search POST per platform; the full LLM/mobile matrix
  remains manual release qualification.

- Bound every StaticSiteBuilder Kaggle source archive to the clean Fly image
  revision with a deterministic source manifest and tree digest. Runtime,
  Kaggle result, accepted candidate and recovery now fail closed on source/SHA
  mismatch; a mutable Fly environment fallback and cross-deploy handoff reuse
  can no longer make a repeated metadata SHA stand in for the actual bytes.

- Made Private Events MCP ChatGPT image staging diagnostically safe: rejected
  `fileParams` now return bounded structured reason codes for unresolved refs,
  host/fetch policy, principal binding, workspace configuration, MIME, size,
  expiry and integrity failures while signed URLs, file IDs/names and provider
  identifiers remain absent from responses and audit logs. Foreign-principal
  assets and raw path/`file_*` strings still fail before provider I/O.
  Dynamic denied hosts now fingerprint both the full hostname and stable DNS
  suffixes, allowing an exact policy repair without storing a signed URL or
  disclosing the temporary provider hostname.
  Rotating ChatGPT Azure Blob storage accounts are now accepted through an
  explicit suffix policy only when the URL contains a current blob-scoped
  read-only SAS; unsigned, write-enabled, expired and duplicate-field URLs are
  still rejected before DNS/fetch.

- Fixed the behavioral decoder Actions harness to exclude the exact-source
  `node_modules` directory from its disposable reflink/copy before attaching
  the single pinned dependency symlink, avoiding an `EEXIST` capture failure
  without changing the source tree or dependency versions.

- Made the Behavioral Decoder v1.1 final manifest, artifact index and artifact
  receipt bind immutable Decoder v1 through one portable sibling path instead
  of retaining a runner-local absolute checkout path.

- Accepted VK's production video-story CDN under the same strict HTTPS,
  public-DNS, no-redirect media boundary, so a valid story returned from
  `stories.get` is no longer rejected before its opaque media ref is minted.

- Aligned every Private Events MCP media byte/store/TTL/download/dimension
  budget with its documented `PRIVATE_EVENTS_MCP_MEDIA_*` environment name
  and made invalid media-budget values fail closed instead of being silently
  clamped, so production activation applies the operator's exact limits.

- Preserved the original Private Events MCP ChatGPT endpoint/client identity
  across routine bootstrap-token rotation and made the four original Telegram/
  VK read/publish scopes stable same-provider compatibility families for later
  typed tools, so ordinary MCP updates no longer require a renamed connector.
  The credential generator now rejects secret-bearing/noncanonical origins and
  deploy-env line injection, fresh social profiles include VK notification
  intake, runtime prepare/commit honors the stable scope families end-to-end,
  and oversized provider cursor state fails closed before persistence.

- Serialized the mutable event-vector projection against an active immutable
  static-site build and added a 15-minute post-publication exact-test window.
  Pending vector work is deferred, never dropped, so Search release acceptance
  can compare one stable catalog/corpus revision before the next projection.

- Raised the mobile Search native-touch ceiling from 24 to 40 bounded gestures
  after two Android Chrome receipts showed valid W3C swipes and 5.5–6.1k px of
  positive DOM movement could exhaust the old bound without observing the
  final card. Final-card visibility, positive DOM delta, native coordinates and
  sanitized gesture evidence remain mandatory. A post-change terminal PASS
  needed only 4/6/9 gestures, so the shared skill records the wider bound as a
  robustness fix rather than unsupported sole-cause proof.

- Fixed Current UI Decoder reviewed capsule materialization so capsule IDs are
  matched across prefixed and compact serialized forms, and strengthened the
  `GO` validator to reject empty, dangling or incomplete capsule-local
  specimen/page evidence indexes. Added real-component `EventHero` and
  `EventMediaRail` controlled specimens so the Event Presentation and Media
  Heavy capsules have isolated evidence in addition to exact-page evidence.
- Fixed reviewed capsule indexing to retain full-page evidence explicitly
  selected by the human review ledger when its capture-time record has no
  capsule classification, and made screenshot-path-only page evidence require
  an explicit page review before handoff.

- Fixed StaticSiteBuilder terminal-owner recovery so a newer Smart Update
  fingerprint cannot supersede a completed Kaggle claim during the brief
  callback-ledger/Kaggle-REST status lag; the exact owner must now be adopted or
  failed and clear its claim before another full build can launch.

- Fixed the Private Events MCP protected-resource transport so an
  unauthenticated `tools/call` now returns HTTP 401 with the exact ChatGPT or
  Codex resource-metadata challenge instead of wrapping the authentication
  denial in an HTTP 200 JSON-RPC result; public initialize/catalogue discovery
  and authenticated tool behavior are unchanged.

### Added

- Added production-free Search health architecture contracts for current-target
  pinning, typed product versus infrastructure outcomes, one-POST/zero-LLM/
  zero-pagination planning, 48/96 KiB client-observed Supabase cost guards and
  target supersession. Manual-only dry health and release-qualification
  workflows plus default PR CI exercise these deterministic contracts; live
  validation and schedules remain explicitly deferred to stage 2.

- Added an append-only, requirements-aware Current UI Behavioral Decoder & Experiment Archaeology v1.1 source pass and two-stage exact-source capture workflow. It binds every behavioral record to the reviewed Decoder v1 manifest and emits separate provenance, complete media-policy, dynamic loading/skeleton, geometry, interaction, positioning, rail, overlay and experiment artifacts. The canonical run produced 67 packet plans, 57 captured/reviewed packets, 10 explicit blockers and 124/124 manually reviewed full-resolution rasters, with durable Actions/Release evidence and independent audit. The compact sibling import is merged into `lovekgd-design-system`, but the final status remains `EVIDENCE_COLLECTION_INCOMPLETE` because native rail `End`/`Home` and full 293-row per-probe runtime coverage remain blockers. It does not change the immutable v1 snapshot, site runtime, tokens, normalization or Penpot.

- Added the production-gated, image-only Private Events MCP media/story
  contract for ChatGPT: one-file `fileParams` ingress into immutable
  owner/SHA/MIME/size/dimension/TTL-bound storage, exact browser-approved
  Telegram/VK story publication, bounded story reads and aggregate statistics
  with viewer identities excluded. The existing endpoint, ChatGPT OAuth
  client/resource/signing identity and connector name remain unchanged; Codex
  still exposes exactly seven evidence tools and no social/file capability.
  Fresh explicitly social-enabled credential profiles include granular
  Telegram/VK story read/write scopes; existing provider-level grants remain
  compatible and require only metadata refresh, not a new connector.
  Media/story stays default-off behind explicit storage/host/size/TTL limits and
  dedicated provider roles. Video is explicitly denied by the image-only
  contract; any future support requires a separate proven gate. Image story
  media can be inspected through a principal-bound, provider-URL-free MCP JPEG
  thumbnail capped at 768×768 and 64 KiB; viewer identities remain excluded. CI now
  compiles every top-level MCP adapter/provider module, runs
  the full private-MCP test glob and checks the diff; an optional live smoke is
  nonmutating by default and never prints secrets or private URLs.

- Added a bounded VK incident-intake chain to Private Events MCP: recent
  comment/mention notification hints, exact canonical wall-post resolution,
  exact post-URL-to-all-events matching, and role-labelled event provenance for
  sources, managed publications, VK inbox/import and identity decisions.

- Completed the corrective immutable Current UI Decoder v1 r2 handoff: all 157
  indexed page and component rasters plus 135 raster-backed page records were
  manually reviewed, the hash-bound review ledger
  advanced the narrow evidence verdict to
  `GO_FOR_FAMILY_SCOPED_DEFRAGMENTATION`, permanent heavy evidence was
  published as a GitHub Release asset, and the 107-component compact catalog
  was merged into `lovekgd-design-system` with its own fail-closed validator.
  All candidate contracts remain non-normative `NOT_MERGED`; no UI, CSS,
  token, normalization or Penpot mutation is included.

- Added a granular, provider-neutral ChatGPT social workspace to Private Events
  MCP while keeping the Codex resource fixed at exactly seven evidence tools.
  The workspace supports opaque target resolution (including Telegram Saved and
  exact users/dialogs), bounded search/feed/thread/story/analytics reads,
  purpose-bound editorial samples of at most 100 posts, typed rich-content
  actions and durable status reconciliation. Every mutation freezes an exact
  digest and requires a separate server-side browser approval before a single
  provider attempt. Telegram uses only the dedicated MCP Telethon role with
  cross-process fencing and live-right checks; VK uses explicit per-role actor
  tokens with no fallback. All new provider/action classes are disabled by
  strict runtime kill switches until exact-main canary acceptance. Release-gate
  hardening now persists encrypted provider refs/cursors/receipts across
  restarts, requires human-readable target/destination/source/item approval
  previews,
  binds a closed editorial authorization basis to every server sample, charges
  publication attempts against durable UTC-day limits for the actual
  destination/source target, rechecks the current action kill switch at commit,
  and makes the tool catalog omit disabled action classes. Media/story
  activation is rejected until a real authenticated byte-bound upload/storage
  path exists; generated client profiles do not request story scopes.

- Added the real-component Current UI Decoder specimen and review pipeline:
  21 bounded disposable Astro wrappers (22 interaction captures), exact
  `PreviewEvent` transport/medallion fixtures, 26 real-route bindings across
  48 rendered contexts,
  element PNG/DOM/ARIA/computed/cascade/font evidence, and a fail-closed human
  review materializer that requires every raster, all six capsules, Actions
  provenance and permanent-storage hashes before the narrow
  `GO_FOR_FAMILY_SCOPED_DEFRAGMENTATION` verdict. No runtime Astro/CSS,
  normalization, token or Penpot output is changed.

- Added the fail-closed Current UI Decoder v1 evidence layer while preserving
  every v0 graph output: the pinned 107 logical component paths now receive
  closed AS-IS disposition/reachability classifications with per-plane source
  bindings, Babel-backed prop/default/union/branch/state extraction, inline
  Astro-script import edges, bounded component-scoped browser evidence, and a
  compact immutable `catalog/component-decoder/<snapshot-id>/` handoff tree.
  The independent v1 receipt remains `NO_GO` until specimens, candidate AS-IS
  contracts, six reconciliation capsules and source-to-real-page traces are
  complete, and it explicitly forbids normalization, tokenization, Penpot and
  Astro/CSS mutation.

- Added lazy legacy generic-text Telegram and VK transports for the private
  Events MCP compatibility mode:
  a dedicated role-scoped Telethon human session handles serialized channel
  reads and plain-text sends, while a fixed `main.vk_api` wrapper permits only
  bounded `wall.get` and idempotency-guided `wall.post` calls. Provider
  credentials stay unparsed while MCP is disabled and provider failures are
  returned only through a redacted generic adapter error.

- Added the original alias-only provider-neutral private MCP social core for
  compatibility mode with explicitly allowlisted
  Telegram/VK aliases: scope- and resource-filtered discovery, redacted
  untrusted text reads, one-use text-publication tickets, durable idempotency,
  append-only redacted action audit, and a persistent per-target daily attempt
  budget. ChatGPT and Codex now have distinct MCP resources; Codex remains
  limited to the seven existing read tools and can never discover social tools.

- Added a deterministic, read-only Current UI Resource Graph v0 decoder for the
  exact immutable Astro candidate: parser-backed source inventory, streaming
  all-route structural observations, conservative observed-family and
  fragmentation hypotheses, independent desktop/mobile evidence, explicit
  surface coverage, redacted/budgeted JSONL snapshots, failure receipts and an
  always-uploading GitHub Actions artifact. The decoder keeps candidate and
  public-root identities separate and never merges or normalizes UI resources.
  Acceptance hardening now pins the complete candidate manifest contract and
  public-root HTML hash, inventories both exact source trees/runtime planes,
  maps safe relative routes through deterministic transitive imports, preserves
  distinct page families and marker-only Hero-talk evidence, includes
  standalone/computed style cohorts and multi-channel fragmentation evidence,
  selects family representatives fairly before outliers, bounds retries, and
  rejects shell-interpolated dispatch data or falsely complete validation
  receipts. Browser capture now applies and asserts the exact independent
  mobile/desktop viewport instead of silently accepting Playwright's default.
  Plane-aware family aggregation no longer treats the same source path in two
  releases as fragmentation; non-Astro endpoints no longer become UI page
  families, and desktop/mobile evidence is emitted for every observed UI family
  with an explicit mapped-host-page boundary. Browser evidence now freezes the
  snapshot clock/pseudorandom fixture and waits for network, media and a stable
  layout fingerprint before measuring, then requires two consecutive identical
  screenshot buffers before accepting pixels. Canonical graph receipts now use
  a size-checked fixed raster reservation and stable perceptual dHash, while raw
  Chromium pixels remain explicitly noncanonical visual evidence checked by an
  equal cross-run perceptual fingerprint. The manual-dispatch schema now gives
  every required input an explicit `type: string`, preventing GitHub from
  rejecting the workflow before job creation; job-level worktree/marker paths
  use the context-valid workspace root instead of step-only `runner.temp`, and
  all string defaults are quoted so YAML cannot normalize exact timestamp
  identities before validation. The parser-install working directory now uses
  that same resolved candidate-worktree environment value instead of a stale
  temp-root literal. Focused tests pin all of these contracts.

- Added explicit Current UI event-presentation resource records for the
  editorial landscape, split portrait/poster and no-image desktop formats;
  their distinct side/stacked versus inline CTA placements; and the large
  primary/poster media versus small remaining-photo rails/previews. The bounded
  browser set now guarantees both desktop families, no-image, and poster-plus-
  preview specimens while every record remains `NOT_MERGED / unresolved`.

- Added the disabled-by-default private Events MCP: path-scoped OAuth with
  PKCE, bounded read-only event and incident evidence tools, production smoke
  tooling, and an explicit no-provider-call acceptance gate. Its HTTP transport
  rejects JSON-RPC batches and unsupported protocol versions, while decoded
  runtime evidence is recursively redacted and external source text is marked
  as untrusted data rather than instructions. Follow-up hardening keeps disabled
  startup a strict no-op, covers incident documents and generic/provider tokens
  in recursive redaction, binds rate limits across OAuth refresh rotation, and
  applies request/concurrency and SQLite VM budgets to token and schema work.
  OAuth now also supports a distinct static public Codex client without dynamic
  registration or a client secret, restricted to exact IPv4 loopback callback,
  PKCE, resource, client and redirect bindings while preserving the existing
  confidential ChatGPT flow.

### Fixed

- Fixed browser evidence stability to follow the declared Playwright visual
  contract: capture now retries a bounded sequence until two consecutive
  frames match the pinned Playwright `pixelmatch` YIQ threshold instead of
  requiring equality of a coarse dHash. Raw SHA-256 values, diagnostic dHashes,
  attempt counts and exact-equality status remain retained. Controlled and
  exact-route element PNGs now use the same bounded Playwright comparator after
  a stable-geometry gate, instead of treating raw PNG equality as acceptance.
  Generic evidence also stops treating the
  full `[data-desktop-clean-event]` page surface as a component root. This
  avoids rejecting stable CTA lab pages without weakening human review or the
  perceptual fail-closed gate.

- Fixed exact real-route absence-only evidence so the verified zero-medallion
  event records selector count zero without subsequently demanding a fabricated
  visible component or raster. Its specimen registry no longer mixes that
  absent component root with an unrelated mobile page-wrapper fallback.

- Fixed exact real-route transport and medallion evidence boundaries: transport
  captures no longer include the complete mobile event page, while desktop
  medallions capture their rendered `top`/`inline` slot sections instead of the
  box-less `display: contents` layout root. Visible locators are now re-resolved
  through Playwright's visibility filter for every action, and failed capture
  receipts retain the exact route/context label.

- Fixed Amber artifact real-route verification to respect the pinned secret
  candidate's non-production `tail` configuration: the active catalog and
  mobile rail are captured as candidate-only evidence, while the hidden desktop
  rail is not misreported as a rendered component and the production hard block
  remains a separate source/config fact.

- Fixed Current UI Decoder evidence redaction for root-relative candidate
  bearer paths embedded by compiled CSS variables or ARIA snapshots. Values
  containing `/_review/` are now reduced to bounded hash/length facts, rejected
  by the recursive packet validator, and still covered by the independent
  whole-artifact secret scan.

- Fixed the production candidate's legacy preview gate after the dated real
  `Море внутри` rail canary expired. The gate still checks its rendered row
  while that date route exists, then falls back to immutable OCR-containment
  and structured festival-medallion contracts instead of requiring a past
  `date-2026-08-08` page in every future release.

- Fixed Mobile Safari Search retaining its software keyboard after a valid
  native Search/Enter submit. The product now releases the first-page input
  after validation and before its single cost-bearing POST, so result scrolling
  starts on the browser document; invalid input and pagination keep their
  existing focus behavior.

- Added fail-closed iOS Search keyboard-target diagnostics after live Safari
  exposed no eligible exact heading. A rejected fallback now records only
  total/visible counts for four closed XCTest element types; it never captures
  the native hierarchy, labels, page text or credentials, and it still cannot
  tap anything unless exactly one visible `StaticText` matches.

- Fixed the remaining Mobile Safari Search IME dismissal after live fail-closed
  evidence proved a generic downward application swipe left the keyboard open.
  Search now declares only its exact non-actionable native heading as the
  outside-field tap target; the shared helper requires one match, taps its
  resolved rect, and still requires the IME absent before scrolling. Generic
  coordinates and submit/result controls are never eligible.

- Fixed the shared iOS Search/OTP keyboard-dismiss boundary after live Search
  proved that tolerating XCUITest's exact unsupported `hideKeyboard` response
  could leave every subsequent Safari swipe inside the IME. The helper now
  performs one documented user-equivalent native swipe down and must observe
  the keyboard absent within three seconds; otherwise it fails closed before
  Search scrolling or OTP evidence capture.

- Fixed iOS Search real-scroll acceptance after both table-oriented XCUITest
  `mobile: scroll` and Safari W3C pointer actions acknowledged repeated gestures
  without moving WebKit DOM. Shared `performNativeDocumentSwipe` now preserves
  Android's live-proven absolute W3C touch but routes iOS through XCUITest's
  application-level native `mobile: swipe`; both restore WebView and still
  require positive `scrollY` plus final-card visibility. The reusable mobile
  E2E skill records the platform boundary and the two rejected no-op routes.

- Raised the explicit Current UI graph evidence budget from the old 75 MiB
  default to a workflow-gated 90 MiB after the new portrait, no-image and
  poster-companion specimens correctly made the fail-closed decoder exceed the
  previous cap. The workflow now verifies both the declared budget and actual
  pre-manifest usage.

- Fixed iOS Search failing after successful auth and vector results when Mobile
  Safari/XCUITest rejected `hideKeyboard` with its exact unsupported-command
  response. The shared mobile helper now matches OTP's best-effort iOS boundary
  for only that response; all other driver errors remain fatal and real scroll
  delta/final-card assertions are still mandatory. Search mobile evidence now
  records precise input/submit/terminal/keyboard-dismiss/scroll lifecycle stages.

- Reused the accepted OTP pre-side-effect restart boundary for iOS Search:
  a timed-out Appium session creation may get exactly one fresh WebDriver
  attempt only when sanitized evidence proves the auth callback and Search
  traffic never started. The shared mobile layer now reduces the local Appium
  log to closed simulator/WDA phase booleans, elapsed time and attempt number;
  a truncated log fails the retry gate, and raw logs, capabilities, URLs and
  device identifiers are never uploaded.

- Unified the remaining Search/OTP mobile input primitives: iOS Search now
  focuses its web field through one exact native Safari accessibility match and
  proves the software keyboard in `NATIVE_APP`; Android Chrome scroll now uses
  a real absolute-coordinate W3C finger swipe with restored WebView `scrollY`
  instead of a UiAutomator2 native-scrollable shortcut that could no-op. The
  swipe now derives viewport geometry inside `NATIVE_APP` rather than reusing
  WebView/CSS dimensions, and failure evidence retains only safe numeric gesture
  geometry and DOM delta.

- Fixed Private Events MCP browser authorization being accepted server-side
  but appearing inert in Chrome: the authorization CSP now permits form
  navigation only to `'self'` and the exact origin of the already validated
  ChatGPT or Codex callback, with regression coverage for both clients.

- Mobile Search now converts the broker's Supabase admin confirmation URL into
  the static site's supported `token_hash/type` callback before opening it in
  Chrome/Safari. Verification therefore runs inside the device browser and
  persists in that browser's storage instead of losing the default implicit
  session fragment while `detectSessionInUrl` is intentionally disabled.

- Replaced Search-local Android/iOS Appium capabilities with the accepted
  neutral mobile-web profile already used by OTP acceptance. Search now starts
  iOS Safari natively, clears only the exact allowlisted first-run dialog, and
  uses the shared 60-second/120-probe WebView attachment contract instead of
  XCUITest's five-second default. Added the `mobile-web-e2e` project skill so
  future mobile web scenarios must discover and reuse this transport.

- Mobile Search auth callback now waits for the returned `/poisk/` UI to become
  authorized before the persistence reload, preventing the adapter from
  stripping the one-shot callback while Supabase was still storing the session.

- Mobile Search L2 now performs bounded repeated native touch gestures until
  the final rendered card is actually visible, rather than issuing one gesture
  and failing every production-length eight-card result set.

- Increased the one-shot Appium session-start request budget from WebdriverIO's
  120-second default to five minutes, with ambiguous automatic session retries
  disabled, so a cold iOS simulator/WDA launch can complete without creating a
  second device session.

- Fixed iOS Search L2 target resolution on the macOS runner by replacing the
  Bash-4-only `mapfile` builtin with Bash-3.2-compatible bounded line reads;
  secret target masking and exact SHA validation remain unchanged.
  Android/iOS Appium sessions now also force WebDriver Classic so WebdriverIO
  does not invoke unsupported partial-BiDi preload commands through Appium.

- Split iterative Search debugging from the multi-hour full-site release gate.
  Manual canaries may use a live-consistent revision policy that still proves
  exact page SHA, one stable catalog/corpus pair and owner-scoped receipts,
  while schedules and post-deploy promotion remain strict `release_exact`.
  Failed revision checks now retain sanitized journey counters and cases for
  diagnosis instead of discarding otherwise successful Search evidence.
  Manual `live_consistent + cached_vector` now tolerates one bounded cache
  bootstrap after corpus invalidation only when the same journey subsequently
  proves a served cache hit with zero embedding/vector/LLM attempts; strict
  scheduled and post-deploy release canaries still reject the initial miss.
- Hardened private MCP social actions: strict runtime argument schemas, scoped
  provider discovery, denied-action audit, atomic prepare-time daily quotas,
  bounded 90-day idempotency retention, Telegram bot-token redaction, and an
  explicit non-retryable `outcome_unknown` result for publication timeouts.
  Generated ChatGPT profiles now remain read-only unless social scopes are
  explicitly enabled by the operator.

- Kept the private MCP overlay installer and CI gate aligned with the enabled-
  only Telegram/VK adapter injection, including compilation of the provider
  boundary and the canonical application module.

- Fully redacted private MCP VK failure logs, including draft message, owner,
  GUID, provider error/captcha values and all credential fragments, while
  preserving existing non-MCP VK diagnostics.

- Bounded private MCP social audit retention to 90 days while keeping retained
  rows immutable, and centralized denial auditing for schema, malformed input,
  scope, policy, ticket and budget failures before any provider call.

- Hardened private Events MCP OAuth credential handling: generator and smoke
  receipts no longer print the private endpoint path, generated bundles start
  in a fresh `0700` directory with atomic `0600` files, Codex callback dot
  segments are rejected, omitted scopes no longer imply `offline_access`, and
  refresh tokens are issued only while that scope remains granted.

- Fixed the production-root prelaunch registration contract without changing its visual, background or SEO/GEO surface: first and repeat RPC receipts are now distinct, the final normalized-email insert is race-safe, and the browser keeps permanent success/reload state while retaining input on errors and locking duplicate submits. Added exact-main release, metadata-preserving rollback and incident regression gates.

- Redacted private Events MCP path and authorization credentials from aiohttp
  access-log records before any stdout or runtime-mirror handler emits them.

- Fixed the serialized browser Search runtime probe to retain the server
  `receipt_id` needed by the owner-scoped receipt RPC gate. A successful live
  UI journey no longer fails afterward because the sanitized probe dropped its
  non-secret receipt identity.

- Fixed sanitized Search evidence uploads to include the hidden
  `.redaction-ok` marker. Browser, Android and iOS artifacts can now prove the
  same redaction gate that authorized their upload instead of silently dropping
  the marker at the artifact boundary.

- Fixed the unattended Search OIDC broker's raw Supabase Auth contract: the
  GoTrue Admin endpoint now receives `redirect_to` and its flat
  `email_otp`/`action_link` response is accepted. The broker no longer rejects
  a successful no-mail credential issuance as `503` or loses the exact
  candidate redirect by sending the supabase-js wrapper shape to raw REST.

- Fixed the root-level GitHub Search wrapper to resolve Playwright from the
  `site` package where CI installs it. Node ESM no longer searches for a
  nonexistent repository-root `node_modules` tree before fixture acceptance.

- Fixed the GitHub Search target resolver to invoke the production image's
  shipped `python3` runtime instead of a nonexistent `.venv/bin/python`, so the
  canary reaches exact-target auth and Search rather than failing in Fly SSH.

- Bound the Search corpus receipt to the exact immutable SQLite snapshot before
  a static Kaggle launch. Full-catalog revision drift now defers locally with a
  retryable vector-barrier result instead of wasting an 18-minute remote build
  that can only fail at the final Astro production gate.

- Closed the Search session-fixture broker replay path: a repeated GitHub
  run-attempt/persona claim is now denied before credential generation. Added a
  fail-closed, body-bounded Fly aiohttp transport with strict GitHub OIDC policy
  and broker-only selection of the legacy Supabase service-role compatibility key, keeping
  OTP/action links and identity material out of logs and artifacts; Fly port 80
  now redirects to HTTPS before any broker credential exchange.

- Fixed full secret-candidate jobs being cancelled during host-side publication
  after Kaggle had passed and all 3,300+ objects were uploaded. The static job
  now has a four-hour end-to-end budget while retaining the independent
  90-minute remote-kernel timeout and ten-minute pre-handoff stale recovery.

- Fixed exact secret Search candidate generation to carry the dedicated vector
  owner's complete v2 catalog/corpus revision receipt through the immutable
  private Kaggle input. The candidate remains read-only for pgvector writes and
  now fails before publication on missing coverage or revision drift instead of
  reaching a late build with absent Search evidence.

- Fixed browser Search acceptance to perform real wheel scrolling from the
  document top until the final rendered card intersects the viewport; the
  former fixed five-wheel limit failed against the real eight-card result set.

- Fixed the unattended Search fixture's owner-scoped RLS probe to send the
  issued session bearer and publishable key through its fail-closed request
  validator, matching the live Supabase Data API contract.

- Restored Search as a release-tested feature on the current immutable secret
  candidate: added server-authoritative cached/cold/degraded variants, exact
  catalog/corpus revisions, owner-scoped receipts and bounded LLM canary
  accounting; added a no-mail GitHub OIDC session broker and one platform-neutral
  browser/Android/iOS Search journey with strict one-POST, card-ID, pagination,
  real-scroll, cache and redaction assertions. Scheduled cached/cold/mobile
  canaries and an immediate blocking post-deploy gate are independent from the
  real-mail Focus OTP workflow.

- Made the bounded Postbox DLQ inventory reconcile YMQ's documented approximate counters against ten empty long polls and the exact unique in-flight receipt set, including the provider's persistent stale-visible behavior.
- Made Postbox DLQ replay fail before receiving a queue message unless the complete deployed consumer validation/HMAC environment is present and enabled.

- Fixed the Postbox feedback/DLQ correlation implementation in PR #333 without
  creating a competing delivery path: transactional outbox, direct focus Auth
  and audited legacy receipts share a collision-safe registry; direct Auth now
  performs exact versioned recipient-HMAC admission immediately before provider
  I/O, supports atomic secure/insecure email change, persists admission proof,
  and uses batch completion without cross-provider retries. Aligned receipt and
  event limits, monitor regression coverage, SQL rollback contracts, CI and the
  canonical recovery/incident routes. Production migration, replay and canary
  evidence remain required before closing
  `INC-2026-08-04-postbox-feedback-dlq-correlation`.
  The production continuation also fixes direct Auth Postbox authentication by
  extracting `access_token` from the Yandex Python Function context instead of
  stringifying the complete token object, with an exact request-header
  regression test.

- Fixed the Smart Update identity/source recurrence from 2026-08-04: production
  merge gating is fail-closed before domain side effects, direct and contextual
  source roles use canonical URL ownership, and identical Telegram/VK packets
  stop as a pre-provider `noop_exact_source_replay`. Added the narrowly
  whitelisted, transactional and idempotent production repair for Events 3864,
  7024, 7244 and 7435 while preserving Event 7151 as a no-change control.
  The repair now quarantines affected cards until their split Telegraph
  bindings are confirmed and includes exact hash-sealed compare-and-swap
  rollback for only the whitelisted graph.

- Added a protected, one-shot read-only Smart Update production health audit
  workflow contract, sanitized evidence bundle and operator runbook.
- Fixed the audit product sampler so touched events without an observed source
  type are retained in the sanitized `unknown` stratum instead of blocking the
  evidence bundle.
- Fixed the audit redaction gate to distinguish unquoted capacity byte counts
  from phone-shaped text while retaining `+7` and formatted domestic-phone
  detection.

- Fixed StaticSiteBuilder exact-output recovery starvation: when a timed-out
  host wrapper still owns a verified remote handoff, incoming Smart Update
  effects merge into that pending row without extending its adoption/readback
  by another 15-minute debounce window. Ordinary new-build trailing debounce
  remains unchanged.

- Fixed the initial deterministic defects from the 2026-08-03
  StaticSiteBuilder failure storm: preview validation now derives Popular
  repeated-occurrence expectations from generated family data, requires the
  deterministic multi-image specimen, and distinguishes loaded-image geometry
  from a bounded missing-image fallback. Together with the follow-up
  festival-count correction below, the exact-main canary reached terminal
  success, produced a verified immutable candidate without mutating the public
  root/ICS, and closed `INC-2026-08-03-static-site-builder-failure-storm`.

- Added the anonymous-first static-site auth and reliability test plane: isolated
  no-mail Supabase session fixtures, a closed auth-mode registry, and executable
  normal/direct-down/relay-down/both-down/shared-upstream/ambiguous-body/recovery
  matrices for Auth, Search, personalization and focus feedback. Ordinary tests
  now prove selected-once and idempotent behavior with OTP/mail counters fixed at
  zero; focus release, Yandex degradation and standard-onboarding contracts are
  synchronized without enabling gated product promises.
  Session-fixture acceptance now additionally requires exactly one successful
  same-origin protected REST read with the created Bearer JWT and publishable
  key, so an omitted, bypassed or failed RLS probe cannot produce a PASS receipt.
- Added the behavior-preserving P13N-00 boundary and unified page runtime:
  quarantined legacy scoring, typed fail-closed surface policies, one inert
  personalization marker on every eligible HTML route, generated auth/transport/
  personalization inventory, and production-off browser characterization with
  zero network, storage, reorder or handler changes. Standard cards now arbitrate
  a 280 ms single navigation against desktop double-click/mobile double-tap to
  set the existing like state exactly once, including dynamically inserted cards.
- Added the event question CTA contract and fail-closed VK resolver. Published
  partner posts take precedence only with exact VK-intake owner/post/timestamp
  provenance; partner-looking raw, scheduled or stored URLs fall back to a
  published managed Afisha post and otherwise remain hidden. Event pages render the
  SVGRepo-sourced “Остались вопросы?” block before recommendations, and a live
  managed VK publication schedules one coalesced Smart Update refresh.
- Added the inert typed standard-onboarding route-context and `page_end` slot
  marker plus generated inventory enforcement. It adds no runtime behavior and
  keeps artifact, club and raffle programmes explicitly disabled; focus-group
  routes remain outside the standard-onboarding boundary.
- Added the checked `/podborki/` catalog and collection registry, including
  public/repair/blocked/deferred navigation policy and the exact-ID
  `gastronomy_v1` lifecycle. Blocked collections stay out of navigation and the
  sitemap, while gastronomy warm builds use no provider calls or prose
  reclassification.
- Added the default-off weather-calendar consumer, strict immutable snapshot and
  atomic-pointer schemas, same-origin SHA verification, date/weekend placements,
  stale/partial guards and a coherent CC0 SVGRepo outline set. Browser weather
  requests remain first-party only; rollout stays disabled pending owner/provider
  approval, remote publication smoke and seven-day canary gates.
- Changed Region Talk YDB startup and orchestration to use a generation-scoped,
  bounded typed work queue, point joins and one materialized counter row instead
  of normal-path population scans. Exact database/cost guards remain mandatory;
  legacy broad fallback needs two explicit flags, and scheduler/catch-up/RU
  enablement remain blocked pending the approved server-RU canary.
  Due work now uses deterministic keyset pages, a generation/queue cursor,
  serializable owner/token leases and CAS ACK. Partial consumer runs ACK the
  existing ready generation without replacing its current pointer; only a
  complete producer input may publish and swap a new generation.

- Fixed the follow-up exact-main StaticSiteBuilder canary failure by binding the
  Chromium festival-calendar inventory to the hash-bound release manifest's
  rendered active subset instead of the original 21-row source-ledger size;
  source identity, source/rendered count ordering, card count and image count
  remain fail-closed (`INC-2026-08-03-static-site-builder-failure-storm`).

- Restored the production Supabase/focus API Gateways, isolated email triggers
  and bounded Postbox feedback YDB after `yc.iam.reaper` suspended them during
  the account-transfer window. Recovery verified outbound mail gates before
  resume, preserved the pre-existing focus OTP DLQ and left Region Talk and the
  obsolete KGD80 database untouched. The inbound reconciler now reports
  non-`ACTIVE` Functions/Triggers as fail-closed drift instead of accepting their
  existence as ready (`INC-2026-08-03-yandex-cloud-reaper-service-suspension`).

- Fixed the Region Talk YDB billing runaway and wrong-account placement: disabled autonomous scheduling, migrated all five tables to the 1 GiB serverless database in `cloud-art-koder/default`, verified exact row counts and ordered-export hashes, switched Fly/GitHub database configuration, deleted the verified source database and three obsolete service accounts from the wrong account, removed the old GitHub WIF identity reference, kept the target at 0 RU/s, and added an exact expected-database preflight guard before any future scheduled run.

- Fixed the CherryFlash `popular_review` retry storm: both startup catch-up and
  the ten-minute watchdog stop after two persisted failed sessions for the same
  local target date, keeping CDN/render outages bounded across restarts. Poster
  prefetch also falls back from the strict-TLS CDN URL to the identical canonical
  Yandex Object Storage object path without disabling certificate verification.

- Added the clean main-based audience-collections shadow contour: source-grounded
  facts v3, review receipts and warm cache, immutable Telegram/VK/parser replay,
  full-catalog product snapshot/monitor and StaticSiteBuilder artifacts. The
  current rolling/Pacific project-scoped Google limiter remains authoritative;
  PR B, owner gold/calibration, Astro routes, navigation, sitemap and publication
  remain blocked. The replay report now distinguishes an explicitly bounded
  Telegram/VK prose-only warm drift from collection-plane changes, while still
  requiring identical collection receipts/evidence and product output. The
  committed Telegram and guide Kaggle notebooks were regenerated from that
  exact central gateway so they cannot carry the pre-integration client snapshot.
- Fixed StaticSiteBuilder Kaggle source packaging to carry the repo-level
  transport-fault profile consumed by preview builds; staging now fails closed
  instead of starting a remote build with that contract missing. Preview
  provenance now uses the full runner-bound repo SHA rather than requiring a
  `.git` directory inside the Kaggle archive. Preview validation also accepts a
  listing without mobile rows only when its rendered no-events marker is
  explicitly visible, so a genuinely empty production date does not fail the
  Kaggle build while missing rail markup still fails closed.

- Fixed the Google AI registry after operator confirmation that all six API
  keys belong to different Google Cloud projects: each key now has an
  independent redacted `quota_scope`, while historical attempts and any 429
  cooldown are rebound to the actual source key's project scope.

- Fixed shared Google AI quota integrity across Fly, Kaggle and Edge: rolling
  60-second RPM/TPM admission, Pacific-day RPD, quota-scope/model cooldown after
  provider 429, fail-closed metadata and dedicated-ledger resolution, and
  scope-aware key rotation. Smart Update facts stages now use the bounded
  Gemini 3.1 Flash Lite → Gemini 3.5 Flash Lite → Gemma 4 chain; committed
  Telegram/Guide notebooks and remote launchers require the same ledger, and
  the static provider-path audit rejects stale embedded gateway snapshots.
  Python and Edge consumers also reject successful reservations unless the RPC
  proves the `rolling_60s_pacific_day_v2` bucket strategy, preventing an old
  fixed-minute/UTC-day implementation from satisfying only the older atomic
  contract marker.

- Added deterministic, build-bound static-site transport fault profiles at the
  `ResilientSupabaseTransport` fetch boundary. Fault previews isolate route
  cache by profile/digest and emit sanitized fault/route evidence; the focus OTP
  harness can now require direct-Supabase outage with exactly one relay
  issue/verify/registration. Production and secret-candidate builds reject the
  fault flags and scan artifacts to keep the injector physically absent. The
  resilient-client CI command now enables Node type stripping for both test
  groups so its TypeScript imports also work on the pinned Node 22 runner.
- Fixed Yandex Mail Trigger OTP extraction for multipart/raw bodies by using
  the exact allowlisted OTP Subject as canonical and visible body as fallback. Duplicate
  asset cancellations and unavailable best-effort client-outcome telemetry are
  now classified without hiding failures of the product OTP operations.
- Fixed direct-transport outage onboarding where failed best-effort telemetry
  quarantined both data routes after OTP verify and left participant
  registration at `no_route`. Disposable telemetry no longer mutates shared
  capability route health; product registration retains the probed relay.
- Fixed the mobile OTP runtime classifier so transport/CORS failures of the
  exact disposable verification and client-outcome RPCs remain structured
  warnings without also incrementing blocking network/HTTP counters. The
  sanitized evidence from Android fault run `30771235222` now replays with zero
  blocking diagnostics while arbitrary product failures remain blocking.
- Fixed the Android OTP keyboard observation race exposed by zero-side-effect
  run `30771673908`: after a web-field click, UiAutomator2 now gets a bounded
  native-context keyboard poll instead of one immediate sample, without
  repeating the gesture or introducing an OTP resend path.
- Recorded terminal Android run `30772062840` and iOS run `30772233868` for the
  `client_supabase_direct_unreachable` OTP cell. Both exact-SHA artifacts prove
  one mail and `1/1/1` issue/verify/registration over relay, active direct-host
  faults, registration `200`, returning membership and redaction PASS; the iOS
  receipt also closes Safari first-run and native keyboard acceptance.
- Added the reciprocal relay-outage OTP route gate: under
  `client_yandex_relay_unreachable`, issue, verify and registration must each
  have exactly one direct outcome and no relay outcome. The assertion is shared
  and unit-tested symmetrically with the existing direct-outage gate.
- Recorded terminal relay-outage Android run `30772957771` and iOS run
  `30773125445`. Both exact-SHA artifacts prove one mail and `1/1/1`, direct
  routes for all mandatory operations, active relay faults, registration `200`,
  returning membership and redaction PASS, closing both single-route-down
  directions across both mobile platforms.

- Changed iOS Safari OTP preflight to create a native-first Safari session,
  enable XCUITest `respectSystemAlerts`, close the bounded first-run sheet, and
  only then attach WebKit. Slow CI webview discovery now has a 60-second bound;
  a clean pre-navigation hierarchy is retained as a short-lived diagnostic XML
  artifact and reduced to allowlisted owner/type counts; no post-input source
  is captured.
- Added privacy-safe iOS Safari alert contract probes to preflight evidence:
  predicate-result counts with and without `visible`, current-alert text
  length/line/exact-title counters, and exact known-button counters. The probe
  remains fail-closed and records no alert text or native hierarchy.
- Added the project `mobile-ui-sentry` skill for Android/iOS system-layer
  blockers: immediate safe startup observation, explicit UI-layer
  classification, exact same-dialog actions, post-action transition checks,
  a two-unchanged-action/20-second no-progress watchdog, privacy-safe evidence
  and mandatory official-contract research before a third similar tool fix.
  The static-site autotest skill now routes native overlays and keyboard
  ambiguity through this sentry instead of retrying DOM/coordinate gestures.
- Fixed the iOS Safari first-run inspector after protected preflight
  `30763157336` and correction run `30764460049`: the native boundary no longer
  uses WebdriverIO enhanced `$$` collections or XPath hierarchy snapshots.
  XCTest's exact title predicate is paired with WDA's current-alert text/button
  API, and the exact-label accept action is allowed only when exactly one alert
  line is the exact search-engine-choice title and `Продолжить` occurs exactly
  once in that same alert. This fixes both the iterable mismatch and the XPath
  false absence visible in the second run's screenshot, without assuming WDA
  descendant text is title-first. Safe last-inspection counts now make future
  blockers diagnosable without retaining alert text. All failed runs preserved
  side-effect counts `0/0/0` and were not promoted to acceptance.
- Fixed Region Talk contract-only review rebinding: Telegram's
  `MessageNotModified` response is now accepted only after exact live caption
  and ordered-link verification, so an already-current pending message no
  longer stalls autonomous delivery reconciliation.
- Fixed Region Talk review-media identity drift after YDB compaction: operator
  fingerprints and pending-revision comparisons now bind to the exact ordered
  presentation while ignoring prunable acquisition/cache evidence, allowing a
  reactionless unchanged carousel caption to be edited in place without a
  duplicate.
- Fixed Region Talk preproduction revision delivery: a new grounded draft for
  an existing, still-pending message is now reaction-checked and edited in
  place when its media manifest is unchanged; conflicts fail closed instead of
  creating another operator-chat message.
- Fixed the Region Talk source-profile handoff for archived accepted social
  rows: the finalizer now projects missing-profile capture requests after
  compact image/memory working rows are pruned, without reopening the provider
  verdict or repeating an unchanged processed insufficient capture.
- Recorded the live Static Site QA control-plane acceptance: canonical issue
  `#253` launched protected browser run `30755922643`, received bot-authored
  acceptance/terminal receipts and produced a redaction-safe PASS artifact with
  exact SHA, one real message and one issue/verify/registration. The first OTP
  gateway deliberately remains blocking-only until registry policy introduces
  an advisory contract.
- Fixed the published Static Site QA issue gateway after its first live control
  run: the reusable protected OTP workflow now receives the caller's allowed
  secrets before the called jobs apply the `external-e2e` Environment, and the
  checkout-free terminal job passes the repository explicitly when publishing
  its issue receipt. Added a source contract test for both boundaries.
- Fixed the protected focus OTP/iOS evidence contract after screenshot review: run
  `30754894934` is correctly classified as `BLOCKED_SAFARI_FIRST_RUN_UI` with
  `0/0/0` and no keyboard verdict. Safari first-run handling is now an exact,
  bounded title/action state machine with verified disappearance. Appium owns
  the exact shutdown simulator; global defaults, external boot/open, menu and
  `Cmd-K` rescue actions were removed. Added side-effect-free iOS email/numeric
  control preflight, empty-keyboard/visualViewport evidence, immediate recipient
  and OTP masking, sanitized network diagnostics, and full Appium/WDA/SHA
  provenance. The QA control issue now reads terminal `qa-summary.json` rather
  than reporting reusable-workflow success, and accepts the iOS-only preflight
  scenario before the single real-mail run. Missing platform summaries fail
  closed; an incomplete harness output is replaced by a static BLOCKED receipt
  with unknown counts and never by rerunning the OTP journey.
- Added reusable project skill guidance for constructing protected static-site
  browser/Android/iOS acceptance journeys and for sending/receiving controlled
  OTP mail through the existing Yandex Mail Trigger boundary without exposing
  mailbox credentials, raw messages or OTP evidence.
- Fixed the static-site QA command gateway's cost guard: identical commands
  posted while the prior accepted run is active are now recognized after the
  per-issue queue drains, linked to that prior run and stopped before reusable
  workflow dispatch; an intentional rerun after the terminal receipt remains
  allowed.
- Added the first real mobile focus OTP vertical slice: one platform-neutral
  journey now drives existing Chromium, Chrome Android/Appium UiAutomator2 and
  Mobile Safari/Appium XCUITest sequentially, checks native keyboard/viewport
  acceptance, exact preview SHA and one issue/verify/registration, and emits the
  same fail-closed PII-free ChatGPT artifact. Protected delivery now uses a
  dedicated no-persistence Yandex Mail Trigger → API Gateway WebSocket instead
  of requiring a human mailbox, and a strict canonical-issue `/qa run` gateway
  routes ChatGPT requests to the same reusable workflow. Preview metadata now
  records the full repository SHA required by this release gate.
- Changed the Region Talk draft-recovery product budget to a configurable
  production ceiling of 100 durable physical sends per daily ledger. Completed
  request fingerprints remain replayable and the shared Google AI RPM/TPM/RPD
  limiter remains authoritative; routing still prefers Gemini 3.5 Flash Lite
  before Gemini 3.1 Flash Lite.
- Fixed Region Talk social draft recovery after a strong candidate reread:
  the backfill now rebuilds the current authoritative source fingerprint from
  exact live source rows before Writer and verifies it again inside the final
  serializable draft mutation. A changed/missing overlay remains fail closed;
  an unchanged confirmed candidate no longer becomes a false
  `skipped_after_strong_reread` without calling the provider.
- Fixed Region Talk article visual-grounding prompt/audit alignment: each
  second-paragraph sentence must carry concrete content evidence even when it
  also discusses reviewed media, and a pre-Critic Writer failure now clears a
  stale Critic pass from the current audit projection.
- Fixed Region Talk article Writer evidence projection: imported publisher
  string/list dimensions now use the same normalized, evidence-linked form in
  both readiness and prompt construction, so all three reader-brief dimensions
  are mandatory in the Writer grounding map instead of silently disappearing.
- Added opt-in local documentation auto-push watcher for `docs/`, publishing saved text-document updates to `origin/main` while excluding media and the requested visitors reference.
- Fixed Region Talk draft CAS for durable `_live_*` candidate projections:
  strong reread now excludes only explicit local runtime fields instead of all
  leading-underscore keys. Genuine concurrent candidate changes still fail
  closed, while an unchanged live-overlay row can accept its grounded draft.
- Changed Region Talk article drafts to Writer v12: the first paragraph's
  publisher sentence must summarize the outlet identity, intended reader and
  distinctive editorial value from all three evidence-linked profile
  dimensions. A separate LLM Critic records explicit reader-brief checks, while
  deterministic code only enforces their typed/provenance contract and fails
  closed. Existing unpublished review copy is version-invalidated and requires
  a fresh operator decision.
- Fixed a Region Talk scheduled-orchestrator deadlock on oversized single-line
  cycle JSON: the wrapper now drains stdout in bounded chunks, uses a bounded
  larger asyncio transport buffer and preserves complete JSONL parsing, so the
  child loop can continue polling Kaggle/YDB instead of blocking in
  `pipe_write`.
- Fixed Region Talk publisher-sidecar reuse in article backfill: the imported
  string/list dimension schema is now deterministically projected to the
  Writer's evidence-linked `{text, evidence_ids}` contract. Ready Archi.ru and
  journal profiles therefore no longer shadow themselves as
  `needs_source_profile`; incomplete evidence still fails closed.

- Fixed Region Talk source-profile request lifecycle: a processed bounded
  capture now clears only the explicit acquisition request while a non-ready
  profile remains fail closed. CandidateReport treats that explicit flag as
  authoritative, preventing unchanged `needs_review` archives from consuming
  the same history slots on every recovery cycle. Capture completion is now
  persisted immediately by CandidateReport and reconciled idempotently by the
  finalizer even if an independent candidate fingerprint fence defers the row.
- Fixed Region Talk social-profile recovery routing: explicit
  `source_profile_capture` requests now own the bounded source-history slots
  ahead of ordinary discovery and rescans, so a small capture-only run reaches
  the requested source even when it was scanned recently. A stale priority-lane
  label without current request booleans cannot reopen the capture. This changes
  neither candidate review state nor publication permission.
- Added an explicit Region Talk capture-only recovery mode that stops after
  bounded role-scoped source capture and its YDB receipt, with zero semantic
  scoring, embeddings, image-queue work or publication effect. Scheduled
  CandidateReport runs retain the normal full-report default.
- Added fail-closed Region Talk source-profile recovery before Writer: bounded
  Telegram/VK description+pinned+30–80-post capture with stable fingerprints,
  reusable social profiles and separate profile/writer budgets; exact-byte
  guarded publisher-profile import with monotonic future evidence merge;
  serializable candidate-correction review that never mutates the candidate;
  and Writer v11 with a content hook first, grounded source value second,
  concrete details, source-aware CTA and full rendered-copy revalidation. Old
  unpublished drafts/reactions are version-invalidated, while published rows,
  accepted verdicts and all manual/publication permission gates remain
  monotonic. Correction review now requires a present matching live identity,
  and an unchanged non-ready profile attempt cannot spend another LLM call
  merely because the daily budget identity changed. A correction joined by its
  canonical candidate URL clears the old re-adjudication action only after an
  explicit resolved/retained review grants both regeneration and candidate
  mutation; every other state remains fail closed.
- Added a reusable KenigEvents email roundtrip skill and read-only Yandex Mail
  Trigger helper. Automated OTP/canary receipt now reuses the already-live
  generated trigger address and private inbound envelope path instead of
  treating a newly provisioned human mailbox as mandatory; the workflow fails
  closed on duplicate codes and forbids CI access to the shared inbound bucket.
- Fixed Region Talk article/social review footers: final captions now contain
  one link to the exact source post/material, a blank line and one
  `О Калининграде говорят` link to `@kalinigrad_visit`, with no
  outlet-homepage plus original-link duplication. Added a reaction-synchronized,
  idempotent in-place repair for only current undecided preproduction messages.
- Fixed Region Talk terminal-candidate refresh after legacy intake provenance
  attestation: the zero-LLM finalizer now persists changed external-intake
  fingerprint/status/permission fields even when source and eligibility
  evidence are otherwise unchanged, including after compact image/memory
  working rows have been pruned or only a non-actionable media-review remnant
  remains, so current clean articles are not silently
  omitted from anti-vector planning.
- Hardened Region Talk for asynchronous external-publication intake: imports now start unreviewed with no publication permission, preserve exact-byte provenance, deduplicate canonical URL/DOI/exact normalized title+authors and replay idempotently with immutable observations/same-owner aliases, expose new intake IDs/counts, and fail closed on conflicts. Candidate selection, orchestration, finalization and anti-vector planning now refresh complete current YDB snapshots at their decision boundaries, keep manual-review rows out of automatic promotion, protect prepared publication slots from silent late-intake replacement, durably audit changed evidence on immutable published rows, and retain the LLM-first semantic funnel. Added an explicit idempotent legacy-row provenance attestation migration without inventing unavailable historical input SHAs.
- Added deterministic focus Auth email routing and evidence: new first sends use
  Postbox, while returning/repeated and fixed E2E/operator identities use paid
  NotiSend subscriber capacity. One opaque attempt now correlates provider
  receipt, direct/relay issue/verify outcome and actual email/Yandex login
  method without storing OTP or browser identifiers; an ambiguous browser
  response resolves through a bounded receipt RPC and never sends a duplicate.
  NotiSend admission now counts unique users across Auth and recommendation
  traffic under the real 200-recipient ceiling for the current provider billing
  period. The operator-reconciled provider counter plus atomic admissions since
  that snapshot is now the source of truth; repeated fixed identities reuse one
  period slot, while missing/expired accounting and recipients above capacity
  are assigned to Postbox before dispatch. The hosted ledger migration and an
  inactive least-privilege Yandex Function/API Gateway boundary are staged;
  Auth hook enablement remains blocked on provider-count reconciliation and a
  real external-mailbox E2E. Unreconciled provider usage is now reported as
  unknown rather than the misleading `0 used / 200 available`.
- Added a protected, manual Chromium + real-IMAPS external E2E for focus-group
  email OTP, with fixed test identities by default, exact deployment SHA checks,
  six-digit auto-submit coverage and sanitized ChatGPT-readable evidence.

- Fixed focus-group email code entry on phones: the sixth digit visibly starts
  verification, Android autofill/change commits are handled, failures return
  control to the six-cell input, successful verification explicitly completes
  membership, and an ambiguous email issuance keeps code entry available
  without immediately sending a duplicate message. Added a fixed-identity,
  fresh-OTP deployed integration check while retaining real mailbox delivery
  as a separate external E2E gate.
- Added immutable Region Talk external-publication research inputs, semantic-validation status, and an OIDC-only guarded YDB staging runbook with audit evidence and no-publication boundary.
- Completed the Region Talk writer-v10 compensating backfill: all 22 current confirmed candidates now have cliché-free grounded copy, exact ready/fallback media, current operator-chat delivery, reaction synchronization, and rebuilt anti-vector queue/daily-plan snapshots.
- Fixed Region Talk reviewed article-image delivery on content-negotiating publisher CDNs: the notifier now reproduces ImageDiagnostic's image `Accept` and user-agent request contract before verifying the fail-closed content digest.
- Fixed Region Talk Telegram source-media resolution: generic `hero:1` presentation ordinals are no longer misread as Telegram message id 1, `#media` sentinels no longer replace exact source-video refs, explicit zero-LLM media repair reclassifies the exact anchor as video when Telethon proves it, and a video/hero inside a mixed grouped post is bounded to one source item instead of failing the single-media contract with the whole group.
- Fixed Region Talk operator delivery head-of-line blocking: a pre-send media materialization/hash failure is now persisted as `materialization_failed`, remains unsent for evidence repair, and no longer prevents later review revisions in the same bounded batch from reaching the chat.
- Fixed Region Talk legacy album materialization during the v10 backfill: a one-image preview scalar no longer hides a reviewed 3–6-item Telegram selection, VK selections are projected onto exact `wall.getById` attachment refs with reviewed hashes, and `--materialize-only` repairs pending manifests without another editorial LLM call or copy change.
- Fixed Region Talk's Russian-language guard for Latin-script outlet/channel names: exact source-owned labels and `@handles` are excluded from the letter-ratio calculation, while unrelated English prose remains a hard failure.
- Fixed the daily Telegram Monitoring Kaggle launcher to embed the complete deterministic `google_ai` Python package instead of a stale four-file allowlist, added an isolated generated-notebook import-closure regression test, and preserved launcher failures in `ops_run` diagnostics for reliable watchdog and incident evidence.
- Fixed Region Talk backfill completion after valid paragraph pairs produced a sub-550-character rendered caption: exact caption length now enters the single Writer retry before Critic, Writer receives the measured deficit and a hard 620-character safe target, failed retries retain their stage evidence, durable prompt execution is revisioned, and physical editorial calls are paced below the shared project RPM ceiling.
- Added an evidence-grounded Region Talk publisher reader brief: external-article onboarding now uses reusable LLM profiles for outlet identity, intended audience and distinctive editorial value, requires all three dimensions in paragraph one, keeps the article summary separate, invalidates older draft fingerprints, and makes the compensating candidate backfill regenerate exact operator revisions.
- Added conservative shared-limiter rows for both stable Flash-Lite generations and moved Region Talk to `gemini-3.5-flash-lite` first with model-scoped quota overflow to `gemini-3.1-flash-lite`; the pipeline records the actually used model and keeps provider-error retries inside its one-send product budget.
- Deployed the static-selection data-prep MVP to production main: Fly SQLite now preserves hash-versioned club evaluation history, bounded admission/audience/people backfills store source-bound decisions, the six-month known-club catch-up runs through the durable outbox, and the first real collection-semantic StaticSiteBuilder cold canary plus one post-backfill successor are active. Astro routes/navigation, cinema sources, festival extraction/pages and public root promotion remain unchanged.
- Tightened the children/family fact policy after production backfill review: family-themed copy, “with loved ones”, family atmosphere, social-support subject matter and artist popularity among children no longer prove that children can attend. Fact input hashes now include the semantic policy version, and the exporter ignores stale v1 audience/guest decisions until grounded v2 re-adjudication.
- Fixed Region Talk final-copy style regression: staged writer v9 and its critic now forbid the `не …, а …` adversative AI-cliché family, deterministic validation triggers at most one LLM-first rewrite and then fails closed, and notifier/planner/caption readiness blocks stale or manually injected copies containing the pattern. Added exact-URL forced regeneration that bypasses stale retry cooldown, unpublished-only backfill selection, versioned cache/review invalidation, and production-candidate backfill support.
- Recorded the Region Talk Telegram target **«Калининград с первого взгляда»** (`@kalinigrad_visit`) while keeping **«О Калининграде говорят»** as the product/editorial working name.
- Added a narrow audience-evidence role guard: a mention of young authors no longer proves that an exhibition targets children, vague family atmosphere cannot prove joint attendance, while explicit child/adult, parent/child and named family-format evidence remains valid.

- Fixed three production event-quality regressions: historical interviews now enter the LLM eventness gate instead of becoming future events; explicit attendee-facing location markers outrank programme/club labels through semantic review; and VK schedule-card posts receive both a bounded complete attachment set and the matching complete OCR evidence set, so the LLM can split independent dates/venues rather than collapse a cover range into one aggregate event. The parser now budgets poster OCR against the raw source caption rather than its own appended policy text, and a semantic rejection of one independent card no longer discards valid siblings from the same bounded roundup.

- Enabled the production Region Talk reaction gate: future article/social plan slots now require an exact-current ❤️/👍 approval with clean copy; pending, rejected, conflicting, rewrite-requested and stale revisions remain outside the public-content queue.

- Fixed Region Talk reaction synchronization for valid review messages with no reactions: it now treats an absent Telegram `Message.reactions` field as a complete empty observation, safely rechecks the last-reaction removal race, and no longer lets Telegram's `MSG_ID_INVALID` response block all later approvals.

- Fixed static-site Smart Update recovery after a Fly deploy: an exact remote
  owner whose Kaggle ledger is already terminal is re-armed immediately instead
  of blocking later coalesced builds for the full live-run timeout; abandoned
  runner staging is now reclaimed under the shared lock before the host
  capacity probe can deadlock recovery. Fly deploy contexts now also exclude
  reproducible Astro dependencies and generated site trees.

### Added
- Added operator-issued, temporary external-agent focus testing through one
  dedicated Supabase identity: the server-only tool returns a fresh six-digit
  OTP and one-time link without email delivery or any public Auth bypass.
- Added executable, bounded static-collection catch-up tooling: a source-bound admission/audience/people backfill and a six-month exact club-relation enqueue plan. Both default to planning, require explicit apply, and reuse production decision/outbox contracts.
- Added the static-selection data-prep MVP: source-bound admission/audience/people decisions, exact theatre/venue registry, durable club relation evaluation, six-month club projection, evidence-only shared BGE cache, ID-only collection/venue manifests and production-control fixtures. New semantic labels remain blocked until owner gold and a real Kaggle cold/warm canary.
- Added the canonical static-collection extraction/product plan: it distinguishes
  ready exact-data pages from Smart Update and shared-BGE work, designs a small
  indexable medallion venue pilot, records zero-added-Supabase-egress gates, and
  opens `INC-2026-08-01-unusual-feed-disabled-by-config` for the expired Unusual
  review surface and silent compute/publication coupling.
- Added a bounded Region Talk Playwright article materializer: it leases at
  most three JS-only pages per invocation, records rendered DOM/JSON-LD source
  image evidence, retries after 6h/24h with a finite terminal state, and feeds
  the existing ImageDiagnostic VLM selection path. The regular orchestrator
  now launches due rows automatically and reports due/retry/lease/materialized/
  terminal counters without treating browser-wait rows as ordinary image work.
  Public HTTP/DNS/redirect/subresource guards and Chromium runtime installation
  are included.
- Added the staged Region Talk editorial writer v8 and autonomous regeneration
  contour: bounded real history, separate Strategy/Writer/Critic requests
  through the controlled Google limiter and durable budget, strict two-Russian-
  paragraph grounding/length/voice validators, lossless stage audit evidence,
  retained article-intake input, exact social refetch, and one-time legacy
  principle-approved/rewrite-requested migration without leaking approval onto
  the newly fingerprinted revision. Operator delivery is now media-first for an
  associated article hero, social hero/3–6 image album or source video, with an
  explicit diagnosed link-preview fallback and atomic 550–900-character
  source-attributed caption.
- Region Talk autonomous canary now has five non-overlapping 90-minute local
  slots, a 20% due history-revisit reserve, numeric Telegram message-id delta
  cursors with overlap, and truthful primary/delta attempted/completed metrics.
- The scheduled Region Talk runner now attempts fail-closed DISCOVERY2 operator
  reaction synchronization after orchestration and before publication planning;
  an active ImageDiagnostic lane is recorded for retry instead of failing the
  discovery slot.
- Region Talk ImageDiagnostic now extracts bounded article-image candidates
  HTTP-first from JSON-LD, article/main DOM, lightboxes and preview metadata,
  records association evidence, rejects obvious logos/ads/avatars/related
  assets, and requires the VLM to bind its chosen article image to the article
  context. VLM best/ranked ordinals now drive selected media IDs. The resulting
  media-first contract recommends one associated article image or a bounded
  source hero/carousel with prominent attribution, with native link preview as
  the missing/unconfirmed-media fallback; it makes no independent rights claim
  and leaves Bento transformation for separately cleared assets. Selected
  media now carries durable platform/page refetch locators, reviewed hashes and
  an ordered materialization fingerprint; JS-only pages enter a bounded
  `needs_browser_materialization` handoff instead of a static-fetch hot loop or
  an unrelated preview.
- Added fail-closed Region Talk operator reaction synchronization through the
  role-scoped `DISCOVERY2` Telethon identity: exact allowlisted reactor
  pagination, reversible idempotent reaction revisions, two-axis
  approve/reject/rewrite semantics, and draft-plus-ordered-media fingerprints.
  Candidate messages now include the reaction legend; the daily planner can
  require exact-current `approved + clean` review behind a default-off rollout
  gate.
- Registered operator-provided `GOOGLE_API_KEY6` as a separately accounted
  shared-limiter lane and added it to the gateway-owned normal rotation pool
  used by Smart Update, Antigravity festival research and other ordinary Google
  AI consumers; fail-fast reserve rotation adds no quota-window sleep.

### Fixed
- Fixed the onboarding-only Transport v3 rollout gap by applying its Data nonce
  RPC, deploying the Function nonce probe and updating the stateless relay
  allowlist before browser delivery. Email OTP now uses six centred code cells,
  numeric/autofill semantics, safe clipboard assistance and sixth-digit
  autosubmit; a confirmed account with pending participant persistence is shown
  as a retryable save state instead of a failed login. Android installation
  copy now allows up to one minute for launcher settling rather than claiming
  immediate completion.
- Replaced the focus-group browser transport's header-only route switch with
  the fail-closed Transport v3 boundary: one central operation catalogue now
  owns retry semantics, last-known-good routes are capability-specific and
  compact, small Auth/REST/Function responses are bounded and decoded before a
  write is acknowledged, and selected-once OTP/Search requests never replay
  after an ambiguous dispatch/body failure. Added stateless nonce probes for
  Data and Functions plus real socket-stall/partial-body/stream regression
  coverage; long NDJSON Search streams retain caller cancellation without
  inheriting the short JSON response deadline.
- Fixed Fly SQLite rollout for club evaluation history: `Database.init()` now upgrades the legacy pair-unique table to hash-versioned history with row-count preservation, rather than relying on an Alembic revision that production does not invoke.
- Fixed static-selection scheduling and truth boundaries: Smart Update now uses a strict trailing 15-minute static-build debounce, club provider failures preserve accepted relations with durable retry, and the exporter no longer infers free admission from prose ticket status. Production-candidate semantic computation is independent from legacy Unusual publication flags.
- Region Talk now hands every eligible external editorial/academic article to
  page-image acquisition even when imported research contains no prefilled
  `candidate_urls`. The queue records the canonical page as an acquisition
  target without falsely asserting that media already exists, while untouched
  articles remain ineligible for publication until ImageDiagnostic or the
  bounded browser fallback produces terminal evidence.
- Region Talk social draft backfill now carries the exact reviewed ordered
  ImageDiagnostic selection into the publication manifest. Telegram source
  albums without expanded selections are deterministically bounded to the
  first six original-order frames, and media is materialized before the
  notifier records an ambiguous external-send state.
- Focus-group Android onboarding now registers a base-aware, network-only PWA
  worker and captures Chromium's one-shot install event before hydration. It no
  longer presents a plain `Добавить на главный экран` shortcut as equivalent
  to installing the `Анонсы` application. The CTA now stays visible while the
  installation completes and becomes `Открыть Анонсы`; repeat visits remember
  the exact installed candidate/root identity.
- Region Talk orchestrator metrics now merge external publication source
  attestations, making imported article candidates autonomously actionable for
  v8 backfill. Exact native Telegram album anchors are recognized as durable
  materialization locators; delivery still resolves the group and fails closed
  unless 3–6 ordered source media items are actually obtained.
- Region Talk v8 article backfill now joins missing presentation evidence from
  the latest durable ImageDiagnostic row, allowing an already extracted and
  reviewed publisher hero to reach operator delivery without re-scraping or
  overwriting publication decisions.
- Region Talk retained-article backfill no longer falls through into the
  social-fetch unpack path; the real article `execute()` route is covered so a
  valid retained intake cannot fail with a `NoneType` unpack error.
- External Region Talk articles no longer bypass source-image extraction merely
  because research provenance says `rights_policy=link_only`. An associated
  publisher hero is attempted and visually verified first; native link preview
  is now a terminal missing/unextractable-media fallback only.
- Region Talk v8 delivery now preserves per-item reviewed SHA/refetch evidence,
  verifies materialized Telethon bytes, rejects stale approval fingerprints
  from writer history, forces a fresh opening after repeated transitions, and
  carries terminal article link-preview fallback through the media plan.
- Region Talk v8 pre-send validation now measures the same linked-label caption
  visible to the operator, so long article URLs hidden in HTML anchors cannot
  abort an otherwise valid 550–900-character draft.
- Region Talk autonomous v8 draft backfill now reads article intake and
  publication history through the notifier YDB namespace; the deployed worker
  no longer aborts both Telegram and VK lanes with `NameError` before selection.
- Guide Excursions generated Kaggle notebooks now embed the complete
  deterministic `google_ai` Python source tree instead of a stale four-module
  allowlist. Shared-limiter and future nested imports therefore survive the
  isolated Kaggle bootstrap, with an executable import-closure regression test.
- CandidateReport now preserves concurrent browser-materialization leases,
  retries and evidence, while ImageDiagnostic consumes the rendered direct
  refs and rejects private/reserved article and image destinations.
- Region Talk source admission/cursor traversal now uses immutable `queue_seq`,
  can rewind a timestamped canonical cursor to repair a historical low-sequence
  gap, and no longer falls back to generic `TELEGRAM_SESSION`/`TG_SESSION` for
  CandidateReport or scheduled children.
- StaticSiteBuilder adoption now removes its stale local duplicate before the
  durable capacity probe and checks free space again before re-downloading the
  exact completed Kaggle output. Recovery can therefore free a volume that the
  retained duplicate itself had pushed below the new-build threshold.
- StaticSiteBuilder now reconciles an exact completed remote handoff before
  applying the free-space gate for a new build. A checked downloaded artifact
  can therefore publish and clean itself even when that same artifact is what
  temporarily leaves the Fly volume below the next-snapshot threshold.
- Focus-group clean retest now removes the persisted Supabase session, chunked
  Auth fragments, PKCE verifier and Auth intent even when logout transport is
  blocked, and fails visibly instead of silently reusing the previous email.
  Smart Update now forwards the configured stateless relay into Kaggle builds,
  required authorized candidates fail closed when that relay is absent, and
  idempotent participant registration switches routes on the short recovery
  budget instead of waiting on the non-replayable Auth-write timeout.
- Region Talk daily planning now shares the notifier's strict ready-draft
  predicate, so empty or malformed grounded fact-point JSON cannot occupy a
  publication slot that the operator chat correctly refuses to deliver. Frozen
  elapsed/locked/published slots now also remove their candidate identity from
  the future pool instead of repeating the same article on the next day.
- Static-site candidate and atomic-root publication now expand checked archives
  on ephemeral process scratch instead of duplicating the generated tree on
  Fly's small persistent volume. Long create-only uploads no longer push
  `/data` below the production health threshold, and the workspace is removed
  after both successful and failed publication attempts.
- The two unlinked focus-group connectivity diagnostics now use the same
  release-aware robots and canonical contract as every other private focus
  route. Production root builds no longer fail after rendering all pages,
  while secret review candidates retain the stricter `nosnippet` policy.
- The generated mobile-rail crop release gate no longer blocks every build
  after its historical Pianissimo date leaves the active catalog. While the
  real row is current the gate still checks its generated DOM; afterwards it
  requires both a current live visual-only `140×112` cover specimen and the
  immutable two-photo Pianissimo resolver fixture with its accepted focal
  point, so the no-letterbox contract remains executable without retaining
  expired events.
- The club-detail no-JavaScript release assertion now inspects the actual
  `main` landmark instead of unrelated intentionally hidden focus-group and PWA
  controls rendered by the shared layout.
- Smart Update's trailing static-site debounce now has a production 30-minute
  maximum from the first coalesced change, so a continuous repair/import stream
  cannot postpone publication forever. Immediate operator, calendar-rollover
  and startup requests also retain priority when later Smart Updates merge.
- Source-parsing replay now treats an exact official URL, date and explicit
  time as an idempotent occurrence even when Smart Update previously expanded
  the presentation title; shared URLs without an exact slot still reach the
  LLM identity gate. An unchanged ticket status/link now also skips Telegraph
  rebuild and deferred page scheduling, so deploy-interrupted catch-ups no
  longer repay either the semantic merge or page-render LLM work for already
  restored rows. The same exact-slot guard now covers the specialized
  Philharmonia and Qtickets processors instead of only the generic theatre
  handler.
- StaticSiteBuilder now reclaims only unreferenced immutable snapshots and
  lock-protected `static-site-kaggle-*` scratch trees before its capacity
  probe. A killed Fly process can no longer leave one staged database copy that
  permanently prevents every later Smart Update rebuild from starting.
- StaticSiteBuilder now refreshes queued Smart Update event revisions from the
  current canonical database immediately before its vector barrier. A later
  deterministic media/publication update can therefore advance both the vector
  projection and static snapshot without leaving the build waiting forever for
  an obsolete intermediate revision.
- Fly releases now bake exact clean `origin/main` into the application image
  through the canonical deploy wrapper, and StaticSiteBuilder uses that
  immutable identity instead of a drift-prone secret; malformed or missing
  image identity fails closed so Smart Update cannot publish an artifact whose
  recorded revision differs from its actual site source.
- Production StaticSiteBuilder no longer repeats the full vector write pass
  after the dedicated Fly owner and receipt barrier have completed it; Kaggle
  now performs only bounded compact related-candidate reads, fixing the missing
  SDK failure and removing duplicate Supabase egress from each rebuild.
- Region Talk operator-chat recovery now acknowledges delivery against the
  exact ready-draft fingerprint, so legacy `sent_to_chat` flags cannot hide the
  first complete Telegram/VK copy produced by draft backfill; retries of the
  same draft remain idempotent while materially revised copy gets a new key.
- Region Talk now restores missing grounded Telegram and VK copy for legacy
  confirmed social candidates in bounded autonomous batches: Telegram uses an
  idle role-scoped `DISCOVERY1/2` Telethon identity with both remote-kernel and
  local-agent single-flight guards, VK uses exact read-only `wall.getById`, and
  both reuse the current LLM writer through the shared Supabase limiter plus a
  durable request budget. Operator notifications and ranked snapshots now fail
  closed unless the complete Telegram/VK draft and support points exist; local
  E2E/generic sessions remain excluded and future MTProto premium-emoji support
  stays available behind the same role/session gate. The unchanged v7 writer
  contract is also compacted below its bounded prompt-size guard.
- Smart Update event-vector catch-up now honors bounded shared-ledger RPM/TPM
  retry windows inside one projection instead of restarting the whole job every
  ten minutes; day-level exhaustion remains fail-closed.
- Region Talk daily planning now excludes confirmed candidates that still lack
  complete grounded Telegram/VK copy, and safely backfills legacy accepted
  external articles only by verbatim projection of their evidence-supported
  research copy; social posts keep a fail-closed LLM-first draft requirement.
- Smart Update now scopes multi-occurrence VK/TG roundups before reviewing
  date/range/time roles, and treats only the visible label of VK
  `[target|label]` markup as verbatim evidence; roundup headings can no longer
  turn each child event into a false multi-day range while invented quotes
  remain fail-closed.
- Explicit `ungrounded` bundle reviews now remove generated public fields and
  fall back to the already grounded candidate title/excerpt; when the reviewer
  omits its field diagnosis, every populated generated public field is removed.
  Verbatim evidence remains mandatory and `uncertain` still fails closed.
- VK multi-event imports now preserve and link children committed before a
  later child failure, then defer the row for a bounded idempotent retry instead
  of marking the whole post rejected or falsely complete.
- Google GenAI native age-decision schemas now encode nullable fields with
  `nullable=true` and keep enum members string-only, preventing pre-provider
  SDK `ValidationError` retries and needless limiter reservations.
- Region Talk now has a durable five-minute scheduler watchdog that resumes the
  latest due 90-minute session after a Fly deploy/process interruption, while
  running/success ledger guards, the existing file lock, a three-hour lookback
  and a bounded retry cap prevent duplicate or runaway catch-ups.
- Region Talk operator delivery can now use the role-scoped `DISCOVERY2`
  Telethon identity instead of depending on bot membership in the review chat;
  planner and notifier both fail closed while ImageDiagnostic owns that auth
  bundle, stable MTProto `random_id` preserves retry idempotency, and local
  E2E/generic human sessions remain excluded.
- Made the stable focus-group install URL a mandatory production-root gate,
  preserved its exact PWA identity across releases, and expanded the operator
  clean-start link to reset optional contact consent as well as local focus and
  Auth state without deleting personalization.
- Prevented interrupted pre-handoff static builds from blocking Smart Update
  for the full remote-build timeout, and deferred CAS losers instead of
  hot-spinning against SQLite and logs every two seconds; durable remote owners
  retain the full build budget. Re-enabled the production vector-sync owner so
  the mandatory static vector barrier can actually converge after Smart Update.
- Smart Update eventness review now includes bounded poster OCR as first-class
  source evidence, so concrete events described on an attached poster are not
  rejected merely because the social caption is generic.
- The shared Google AI client now defaults hosted Gemma 4 to
  `thinking_level=minimal`, preventing bounded extraction/rewrite stages from
  returning `MAX_TOKENS` responses containing only private thought tokens;
  event parsing also uses the documented Gemma 4 sampling defaults.
- Turned the already installed focus PWA into the ordinary `Анонсы`
  product without changing its published manifest id (standard icons, no `Lab`
  app branding and no reinstall); unfinished invitations still resume
  onboarding, while an active participant opens the ordinary home page.
- Region Talk external-publication scoring now honors the strict imported
  noncommercial policy attestation before applying generic social ad regexes,
  preventing editorial caveats such as a hotel-selection mention from
  tombstoning a verified external article; a changed eligibility-only tombstone
  can now reach its first controlled Gemini review, while provider/operator
  decisions, social rows and sales/sponsored rows remain fail-closed.
- Region Talk external editorial/academic articles with verified nonlocal
  publishers, strict dual-vector acceptance and `link_only` rights now enter a
  dedicated no-media-reuse finalizer lane instead of being stranded as
  `good_text_weak_media`; Telegram/VK social posts still require the existing
  actual-image or explicit video-review contract, and an existing actual-image
  article attestation remains authoritative instead of being downgraded to the
  link-only lane.
- Gemma 4 event extraction now fits its output allowance to a conservative
  14.5K reservation target before the shared 15K TPM gate. When the full
  semantic prompt cannot fit, it omits only the global venue catalogue and
  keeps post-decode venue canonicalisation; a still-oversized compact prompt
  fails before provider traffic instead of retrying at minute boundaries. The
  output ceiling is now 6000 to avoid thought-only truncation, and one queue
  execution performs exactly one physical provider attempt with no implicit
  model fallback. Its provider timeout is now 210 seconds inside the existing
  240-second stage wall clock instead of inheriting the too-short 120-second
  shared-client timeout.
- Google AI attempts cancelled by an outer stage timeout now finalize their
  sent shared-ledger row as cancelled instead of leaving an ambiguous `sent`
  attempt for the stale sweeper. Retry attempts now retain their own minute/day
  bucket and terminal state, so attempt 1 cannot block or mis-reconcile later
  physical sends.
- Restored the focus-group email login contract with one-time link and six-digit numeric code, sequential mobile onboarding, honest ambiguous-send handling, and bounded 24-hour per-page-family feedback state; feedback writes now have idempotency keys and a compact offline queue instead of disappearing after navigation.
- Restored the repository migrations for focus feedback and participant contact that had already been applied in production, and moved the focus-group documentation from backlog into its canonical implemented-feature location while keeping a redirect stub.
- Reconciled the remaining production Supabase migration history for durable
  saved events and participant likes, so a clean checkout and the live project
  now report the same applied schema sequence.
- Added a fixed-cutoff presentation participant backfill and an advisory-lock-protected 200-member admission cap without inferring communication consent; participant registration and page feedback use the idempotent resilient route and remain on the relay exact allowlist.
- Replaced the per-key/partly local Google AI limiter with a dedicated
  project-scoped atomic Supabase contract, corrected Gemma 4 to conservative
  `15 RPM / 15000 TPM / 14000 RPD`, made all runtime construction prefer the
  dedicated ledger, gated Edge search and legacy Kaggle consumers, retired the
  raw Gemma key probe, and reduced the static bypass inventory to zero approved
  debt and zero unapproved paths.
- Google AI calls now fail closed by default when the shared Supabase limiter is
  unavailable; production explicitly disables process-local/direct fallbacks,
  and event-vector embeddings use the shared reserve/finalize gateway instead
  of a direct six-retry REST loop; its Fly schedule remains disabled until the
  atomic migration is verified. Formalized the remaining parallel-consumer,
  Edge Function, atomic-migration and project-quota-scope gaps as
  `INC-2026-07-31-google-ai-parallel-limiter-bypass`.
- Antigravity non-retryable polling failures now finalize their shared limiter
  reservation and persist provider failure instead of leaving an in-progress
  TPM lease/state stranded.
- Google AI shared reservations now serialize check-and-increment per key/model,
  preventing concurrent workers from oversubscribing the configured RPM/TPM/RPD
  cap.
- Google AI clients configured with reserve/local fallbacks disabled now fail
  closed when Supabase, `google_ai_reserve`, or the scoped API-key registration
  is unavailable. Region Talk Gemini Lite stages can no longer fall through to
  an unreserved direct environment key.
- Replaced full-catalog static related retrieval with a service-role-only
  two-field Supabase RPC, bounded response bodies and aggregate rebuild
  ceilings; related/build receipts now expose request, row and byte counters,
  while valid cache hits make zero candidate-retrieval calls.
- Hardened the resilient Supabase path without adding a thick backend: the
  Yandex relay now allowlists exact Auth/read/RPC/search and private
  `focus-feedback` upload/delete routes, strips spoofable forwarding headers,
  replaces untrusted browser `Origin` before the fixed upstream so CORS cannot
  reflect an unrelated site,
  and fails closed for Auth admin, unknown RPC/functions, Realtime and other
  Storage buckets. The exact allowlist also retains participant registration and idempotent focus-feedback submission required by the focus-group UI. Saved-event direct DML is replaced by a capped owner-bound
  desired-state RPC; event search authenticates the user before service-only
  vector/quota/audit RPCs, adds idempotent quota operation IDs, caps request
  bodies and makes search feedback idempotent, rate- and retention-bounded.
- Unified static-site browser database access behind a configuration-keyed resilient client: safe reads can use one bounded alternate route, cost-bearing Search/OTP writes are never duplicated after ambiguous timeouts, idempotent telemetry uses a channel-safe bounded outbox, and application storage has per-key plus aggregate 64 KiB caps without touching Supabase Auth sessions.
- Fixed a production Smart Update crash introduced by KGD80 provenance
  grounding: poster evidence now reads the real managed/source URL fields
  instead of nonexistent `PosterCandidate.url`; poster-bearing VK and exact
  `@meowafisha` Telegram replays guard real Smart Update plus accepted-video
  M:N persistence, and the incident contract requires current-day source/VK
  catch-up.
- Region Talk functional operator notification is now Bot API-only in every
  environment; its notifier has no Telethon/human-session transport, and the
  scheduled wrapper strips `TELEGRAM_AUTH_BUNDLE_E2E` and generic
  `TELEGRAM_SESSION` from every child process.
- Region Talk production documentation now states the actual session boundary:
  scheduled discovery uses only the two role-scoped discovery bundles and Bot
  API delivery, never a local E2E or generic human session.
- Region Talk scheduled operator delivery now uses the production Telegram bot
  instead of opening the local human E2E session on Fly; read-only notifier
  dry-runs make no Telegram connection, and Bot API delivery fails closed when
  the bot is not a member of the pinned operator chat or a prior send is
  ambiguous.
- Changed connectivity diagnosis to race both routes, render results as they
  arrive, reuse the selected route for two minutes and cache a successful
  recovery. Safe reads now have separate four-second route budgets, so a caller
  deadline cannot abort the alternate before it starts.
- Region Talk orchestration now recognizes ImageDiagnostic's current v2 visual
  attestations, so completed Gemini image reviews leave the actionable backlog
  instead of causing repeated zero-yield Kaggle launches.
- Bound the resilient static-site transport to browser-native `fetch`,
  preventing Chromium `NET/0` failures before any direct or relay request left
  the device.
- Region Talk Kaggle workers now install the pinned core YDB SDK rather than
  the unnecessary `yc` extra and exchange their authorized-key JWT through the
  official IAM REST endpoint, preventing runtime replacement of Kaggle's
  preloaded cryptography/protobuf stack during service-account authentication.
- Region Talk Kaggle script kernels now opt out of the shared sibling-file
  status wrapper: Kaggle uploads only the configured `code_file` body, while
  these self-contained workers already emit their own durable YDB heartbeats.
- Region Talk orchestration no longer forwards a nonexistent default `.env` to
  child launchers in deployed environments that receive secrets directly.
- Region Talk's production wrapper now exposes one canonical CLI for supervised
  diagnostics and a redacted `--preflight-only` mode instead of requiring an
  ad-hoc Python invocation on Fly; absolute-path execution also bootstraps the
  repository import root before loading `ops_run`.
- Region Talk no-wait launchers now proactively delete expired private input
  datasets before each Candidate/BGE/Image launch, rather than waiting for a
  future Kaggle quota error to trigger emergency cleanup.
- Prevented Telegram Monitoring and Smart Update from turning generic
  Kaliningrad-region 80th-anniversary wording into the specific «80 историй о
  главном» campaign; added literal-anchor guards, incident replay coverage and
  a production association-audit contract.
- Focus-group private routes now add `nosnippet` in immutable secret-candidate builds, satisfying the candidate-wide robots contract without changing production root indexing.

### Added

- Added a default-off, fail-closed static-site canonical-root publisher for two
  complete page-only Yandex Object Storage buckets behind ALB: inactive-only
  reconciliation, manifest/hash/size/MIME and route/PWA gates, old/new-complete
  weight convergence, durable current/previous operation receipt, idempotent
  retry, stable-hash smoke and automatic rollback. Live buckets, ALB/SWS and
  DNS remain unprovisioned; plan mode is non-mutating.

- Implemented the approval-gated Antigravity festival web-research runtime:
  strict five-key Interactions accounting, A+B with optional conflict-only C,
  seven-topology/evidence/Event-gate validation, immutable artifacts,
  operational collect/review persistence, a manual runner and a fail-closed
  opt-in URL-queue seam. The 2026-07-31 five-key live debug accounted exactly
  one request per key; every create succeeded but polling returned the same
  `403 permission_denied`. That transport/account/resource issue is unresolved
  and was not Antigravity quota exhaustion, so public apply remains absent and
  the feature stays disabled.
- Wired the Antigravity contour into manual and scheduled festival queue runs
  behind its disabled-by-default flag; URL rows now pass explicit-date/DNS
  preflight and complete-edition grouping before quota is spent, while
  checkpoints, inventory and fact/Event evidence references fail closed.
- Added a no-new-request resume CLI for persisted A/B interaction handles and
  strengthened semantic binding: agent decisions cannot claim host/operator
  authority, final facts must equal accepted normalized claims, Event evidence
  must be accepted title/date/time/place data bound to the same programme-item
  subject, conflicting labelled queue dates fail closed, and unresolved A/B
  programme inventory blocks approval.

- Corrected the festival web-research target: Antigravity is the sole planned
  primary collector from the first implementation, initially collect-only and
  approval-gated. The built Kaggle+Gemma RDR parser has never been
  production-run, is not a current standby and is deferred to a separate
  future fallback project. Added the fresh 31-row/22-group non-social queue
  cohort plus «Балтийская Ухана» acceptance case.
- Audited the exact festival-engagement R7 tree at `940fea2e`: its 21 calendar
  rows contain 16 free topic labels, three statuses and seven derived
  date/status shapes rather than a declared seven-class taxonomy. Integrated
  the actual static-site discovery taxonomy — `series_season`, `lineup`,
  `grid_showcase`, `territory`, `market`, `route_promenade`, `network_pass` —
  into Festival Data Model v2, separately from programme structure, topics and
  item dispositions.
- Designed the approval-gated Antigravity-primary Festival Web Research project
  for grouped `festival_queue` URL/document sources: immutable evidence,
  independent A/B roles and optional no-network C, a normative topology-aware
  programme-subject→Event gate, operator review, Smart Update-only Event apply,
  quotas, observability and staged rollout without implementing runtime code.
- Added an evidence-first Antigravity festival-research prompt pack that splits
  discovery, per-source edition/claim review, reconciliation and adversarial
  verification, with deterministic stale-edition, unsupported-title and
  ticket-scope fail-closed gates. Its quota-aware default uses two independent
  Antigravity contexts and a third adjudicator only for disagreements.
  The live probe's manual/local review caught all three known grounding errors
  but showed that
  repeating the full pipeline in every call is token-heavy (`150,950` tokens,
  `0/3` completed), so the control call is now a bounded counter-evidence
  collector and the optional adjudicator receives only a compact claim diff;
  deterministic gates use no provider requests.
- Registered the Antigravity managed-agent quota in the shared Google AI
  limiter (`54 RPM / 96000 TPM / 90 RPD` safe caps over the verified
  `60 / 100000 / 100` provider quota) and documented the first bounded
  Interactions API festival-research probe, including incomplete-budget and
  provenance-review guardrails.
- Telegram Monitoring now evaluates only confirmed-event portrait videos under
  10 MiB through a strict, quota-capped multi-key Gemini Flash-Lite gateway,
  caps physical provider sends at six per run with app/SDK retries and 429
  rotation disabled (legacy SDK fails closed), requires an explicit source
  republication allowlist, permanently caches accepted and rejected SHA
  decisions as encrypted sidecars, uploads accepted bytes directly from Kaggle
  to content-addressed Yandex CDN paths, persists updating ranked many-to-many
  event links, safely deletes last-reference binaries after a minimum 24-hour
  production grace period, and exports ranked `video_assets` for a future
  static-site player.
- Telegram Monitoring now evaluates only confirmed-event portrait videos under
  10 MiB through a strict, quota-capped multi-key Gemini Flash-Lite gateway,
  caps physical provider sends at six per run with app/SDK retries and 429
  rotation disabled (legacy SDK fails closed),
  requires an explicit source republication allowlist, permanently caches
  accepted and rejected SHA decisions as encrypted sidecars, uploads accepted
  bytes directly from Kaggle to content-addressed Yandex CDN paths, persists
  updating ranked many-to-many event links, safely deletes last-reference
  binaries after a minimum 24-hour production grace period, and exports ranked `video_assets` for a future
  static-site player.
- Added the durable Region Talk daily publication planner: every autonomous
  session recalculates unlocked 14-day slots with exactly one external article
  and one Telegram/VK social post per day, ranks each lane against actual
  published-history BGE anti-vectors, enforces same-day pair diversity and
  preserves locked/published slots while exposing honest vacancies.

- Added a fail-closed autonomous Region Talk web-publication research adapter:
  it applies the saved broad external-source prompt with Search + URL Context,
  strict JSON validation, the live YDB duplicate guard, the existing importer,
  a durable cooldown and retained evidence before the normal CandidateReport
  loop. The scheduler integration is provider-gated and remains disabled until
  a live search-enabled API key succeeds, so grounding quota failures cannot
  degrade Telegram/VK discovery.
- Registered the exact `gemini-3-flash-preview` provider id in the shared
  Google AI limiter while retaining the former alias row for historical usage.
- Region Talk final verifier v7 now creates an accept-only, fact-grounded
  Telegram/VK draft with explicit source attribution, canonical original link
  and durable claim-to-support evidence; the draft survives downstream queue
  refreshes and is shown in new operator candidate notifications, while public
  auto-publishing remains disabled.
- Added the permanent no-logging Yandex API Gateway transport relay and a
  provider-neutral `KE3` phone diagnostic that compares direct Auth/Data reads
  with the actual resilient framework path in one run.
- Added the Region Talk autonomous production runner and three configurable
  daily APScheduler slots. The runner chains discovery, E5/BGE fusion, image
  diagnostics, Gemini finalization and operator-chat delivery with
  non-interactive credential preflight, single-flight locking, retained JSONL
  logs, scheduler health, resource-specific session/kernel guards and `ops_run`
  evidence; unrelated global heavy jobs cannot starve all discovery slots, and
  public TG/VK publishing stays disabled.
- Integrated the noindex 30-day focus-group product shell into the R15 candidate: fragment onboarding, separate participation state, optional identity intent, installable focus PWA, closed hub, feedback specimens, local interest prototype and the 12-item research Easter-egg collection remain isolated from the ordinary public home.
- Added a focus-group PWA start controller that returns an active participant to the closed hub while keeping participation independent from personalization reset; the previous 72-hour preview marker is migration input only, never the access period.
- Added a deterministic self-contained SVG QR and exact visible fragment link
  for focus-group invitations, including local download and decode regression
  coverage without a third-party QR service.
- Made the focus programme page immediately render a usable invitation URL and
  its exact downloadable QR (also retained in the closed hub), instead of
  hiding enrolment behind a demo link or an extra create step.
- Separated account logout from leaving the focus programme: logout ends only
  the auth session, while the explicit programme exit clears only the
  30-day participation marker; the shared mobile menu and focus/personal pages
  expose the correct action for their current state.
- Connected focus identity choices to the shared Supabase Auth controller:
  email uses a real one-time link, Yandex uses the existing custom provider,
  and an already signed-in user links Yandex to the same account; the local
  focus marker still remains explicitly separate from production membership.
- Fixed focus email OTP requests to send Supabase an absolute same-origin clean
  callback URL after the invitation fragment has been removed.
- Fixed mobile continuation likes so reranking only the unfrozen tail preserves
  viewport position after `Показать ещё`, and made Favorites hydrate future
  browser-local items before the optional Supabase merge.
- Fixed authorized Search on mobile to use JSON by default with one bounded
  transport-only retry, while keeping NDJSON opt-in for diagnostics; honest
  fallback cards now render immediately for zero-exact queries instead of
  leaving a blank result surface.
- Fixed stale `Сегодня` tabs by comparing their embedded build date with the
  Kaliningrad clock and redirecting/relabeling honestly, and made the shared
  event-date inventory own both enabled calendar cells and non-empty generated
  date routes without manufacturing pages for multi-day spans.
- Fixed the materialized Free collection so its compact identity is a
  transparent pinned medallion rather than an opaque shelf, and separated
  ongoing exhibitions into a labelled final group after timed events.
- Fixed production and immutable-candidate builds so an omitted Clubs UI flag
  cannot silently replace the checked three-club projection with an empty
  catalogue; explicit `0` remains the rollback.
- Kept canonical public event detail links addressable for 30 days after an
  event ends through a separate noindex archive projection, while excluding
  those rows from every current listing, Search, Popular, recommendation,
  personalization and active-catalog surface.
- Fixed Popular temporal eligibility so elapsed ordinary ranges cannot survive
  on a stale `end_date`, while semantically projected exhibitions remain
  eligible through their final day; linked/repeated families are collapsed
  before the finite limit and are never repeated as filler.
- Added source-bound unusual-event hard-negative regressions for the ordinary
  civic action `5376` and archival exhibition `4327`, using the shared semantic
  document and existing prototype anchors without a title-keyword classifier;
  the controlled probe remains explicitly non-production evidence pending a
  fresh pinned-BGE canary.
- Fixed the static browser release gate so visual arrow navigation may focus a
  calendar-ineligible range card without inventing a `K` hint; eligible focused
  cards still own exactly one visible hint and the scoped action.

- Added the R15 unusual-events implementation contract: `/neobychnoe/`,
  15-family taxonomy, one hash-bound shared BGE vector boundary, concept-level
  dedup/unread state, zero-provider static build, atomic cache/last-good
  rollback and a checked-fact golden evaluation fixture; exact SHA `123bcee4`
  passed the final Kaggle candidate gates and an immutable noindex candidate
  was published without changing production root.
- Recorded final R15 release evidence: 326-event snapshot
  `prod-20260727`, approved zero-provider BGE result with `1.0` editorial
  precision / `0.0` hard-negative FPR / `0.8` recall, 36 green public
  desktop/mobile route checks, product Playwright pass and packaged lab `404`.
- Hardened the R15 candidate after independent acceptance review: incremental
  BGE reuse now encodes only changed documents, score/concept cache schemas are
  consistent, manifests expose reader aliases and durable concept state,
  explicit canonical eligibility and ordinary-corpus distance/receipts are
  fail-closed, notification eligibility survives ordinary rebuilds while
  migration output stays silent, last-good is content/freshness-bound, and
  deferred rows cannot bypass feed diversity caps. Candidate product
  Playwright and the local noindex ten-state red-dot lab now use independent
  modes and base URLs; lab pages are not shipped in the candidate.
- Kept ordinary-corpus distance precision-first: it is a hash-bound proximity
  demotion guardrail and cannot positively promote an abstaining hard negative;
  compact builder logs retain exact gate metrics/hashes without per-event
  prediction or corpus-member payloads.
- Calibrated the deterministic R15 unusual-event head on the pinned real BGE-M3
  artifact and corrected its publication-quality accounting: ineligible rows
  abstain, recall uses the publishable frozen population, precision/diversity
  use the concept-deduplicated feed, and identical-rebuild flip rate compares
  repeated inference rather than editorial tier labels. Classifier-only updates
  now reuse every compatible dense vector while rebinding a fresh classifier
  and artifact hash.
- Restored one no-band mobile rail geometry for every crop-safe
  `visual_only` event photo: portrait and landscape assets, including
  multi-image galleries and Pianissimo event `5297`, use horizontal `140×112`
  (`5:4`) cover; OCR/document/unknown/error or contradictory media remain
  fail-closed to authored `contain`.
- Fixed the current-month mobile calendar grid to align weekday columns from
  the first rendered date rather than the omitted first day of the month.
- Fixed the Kaggle shared-BGE preflight to upgrade to the pinned,
  Transformers-5-compatible `FlagEmbedding==1.4.0`; the former 1.3.5 bootstrap
  failed on the current CPU image before BGE-M3 could load.
- Fixed the Kaggle daily service-share handoff to import its renderer from the
  extracted site payload and guaranteed one local-day request through the sole
  `00:00 Europe/Kaliningrad` calendar rollover, startup catch-up and atomic
  coalesced outbox marker.
- Added the production-candidate legacy preview pre-gate:
  `build:preview`/`check:preview` must pass as non-archived, non-published
  ephemeral evidence before production-root and secret-candidate
  build/check/browser gates.
- Fixed that pre-gate for immutable Astro CDN configuration: local CSS
  verification now resolves the bounded `/_astro/…` runtime suffix instead of
  incorrectly requiring the ephemeral preview id to equal the production
  artifact id.
- Added R15 static-site product contracts for horizontal `5:4` no-band mobile
  rail crops, persistent Free collection identity, daily service-share
  freshness, noindex calendar-first favorites, event-aware far-future calendar
  navigation, bounded home composition and the `Подборки` menu.
- Added the deployed owner-only Supabase `user_saved_event` schema, RLS
  policies, security-invoker saved-events view and authenticated idempotent RPC
  used by the noindex Favorites shell.
- Added a separate verified-participant block under event medallions on mobile
  and desktop detail pages, with role/headliner labels, provenance-gated
  portraits, initials fallback and device-local person likes isolated from
  event reactions.
- Added a backward-compatible, fail-closed static participant projection from
  the artist registry/appearance overlay plus KGD80 portrait canaries for
  Татьяна Удовенко and Андрей Левченков.
- Added compact PWA lifecycle analytics in the personalization Supabase
  project: confirmed installs, standalone sessions, daily active installations
  and exact D1/D7 cohort returns use one mutable installation-state row plus
  one daily aggregate row, with no raw open-event history, a 180-day
  self-pruning window and a hard daily new-id cap.
- Added direct official future-catalog parsers for Kaliningrad Theatre of
  Variety (former Dom Iskusstv) and Yantar Hall, including month/AJAX
  pagination, targeted `/parse estrada|yantarhall` runs and source-level
  fail-closed status reporting.
- Added boundary-safe production artifact leakage gates: the ordinary root now
  rejects only the real bare `data-amber-artifact` and
  `data-artifact-collection` markers, without mistaking the inert
  `data-amber-artifact-research="off"` configuration or
  `data-artifact-collection-unavailable` fallback for enabled research UI; the
  fallback assertion is semantic and no longer coupled to mutable Russian copy,
  and the dormant collection route retains its intentional `noindex` policy.
- Added an explicitly gated immutable-noindex artifact research flow: one
  deterministic real weekend-event placement, a five-slot device-local
  `/artefakty/` collection, accessible detail dialog and disabled
  `Поделиться артефактом · скоро`; ordinary production/root remains
  fail-closed.
- Added the complete DB-export-backed
  `/podborki/besplatnye-sobytiya/` collection with ongoing-event and explicit
  occurrence-family handling.
- Added bounded structured `organizer_names` persistence and Smart Update
  extraction plus exact source bindings for Профи-тур and Хранители руин.

- Added a dedicated, year-scoped `festival_calendar_item` SQLite model,
  runtime DDL/Alembic migration and dry-run-first idempotent 2026 backfill for
  the accepted 21 future festival records without duplicating legacy
  `festival.name` editions.

- Added a fail-closed DB festival projection to the production exporter and
  release manifest, direct desktop/mobile Festivals navigation, sitemap and
  production/secret/Chromium gates covering all 21 cards at desktop and mobile
  widths.
- Added a noindex festival calendar prototype at `/festivali/`: 21
  source-backed July–December 2026 festivals, real organiser/venue media,
  explicit pending-date states and chronological one-to-four-card row packing
  inside the unified static-site header, footer and mobile shell.
- Added a hash-bound 21-cover festival media ledger and behavior gate with
  exact festival/organiser/venue provenance, semantic class, confidence and
  stale-asset detection.
- Added device-local, edition-scoped festival hearts with explicit no-subscription
  copy, 21 stable `festival-edition:2026:*` keys and reload persistence isolated
  from event likes and public counters.
- Expanded the SVGRepo festival category set with CC0 saxophone, theatre masks,
  anchor, microphone and people glyphs; cards may show a meaningful two-icon
  combination while month rails expose the complete represented-category inventory.

- Added a base-aware installable web app manifest and an Android-only mobile
  footer install action that appears only for a real one-shot
  `beforeinstallprompt`, clears on `appinstalled`, and stays absent on
  desktop/iOS/already-installed/non-installable states.
- Added the accepted dedicated `0 ₽` free-admission medallion to eligible
  mobile and desktop event details, with event `6667` as the real-data
  regression; it is always inline and never occupies the desktop TopSlot.
- Added deterministic desktop event-medallion layout roles: one structured
  festival/organizer/venue-fallback Main may occupy the centered TopSlot, while
  Secondary identities use InlineSlot; empty zones do not render and the
  fail-closed resolver/Unicode boundaries remain unchanged.
- Added a production-backed 38-entry medallion usage audit with exact
  event/field/alias/surface evidence, deterministic Telegram PNG fallbacks,
  event-detail festival resolution and Playwright inventory gates for 27
  organizer plus 10 festival and one venue-brand tokens.
- Added transport-scoped Smart Update duration forecasting: eligible
  single-day rail/bus/KAUP events persist a separate nullable forecast only
  when source timing is absent; static generation only exports it and never
  calls a duration provider; desktop/mobile schedules and their linked ICS
  files consume one shared projection without stale fallback trips.
- Added a reference-adapted clubs catalog with one provenance-backed Game Vibes
  cover, deterministic fallback art and geometry-scoped focus/arrow/Home/End/
  Enter keyboard navigation.

- Added a deterministic, source-faithful RZD Lastochka transport medallion to the static-site medallions lab with accessible semantics and documented provenance; it remains lab-only pending grounded route eligibility.
- Restored the complete static medallion inventory: 27 organizer/venue entries, 10 festival identities plus the Kaup venue brand, and the deterministic free-admission sign, including Museum of Resort Fashion and Greza Khutor.
- Added the 2026-07-23 noindex unified-correction candidate contract: selective
  semantic breadcrumbs on deep pages, a fresh current-club projection, ICAE
  Kaliningrad on the six-logo partner board, and a persisted Smart Update
  duration forecast that produces a practical same-day rail shortlist for
  event `6529` without exposing model/service metadata in public copy.

- Added one immutable, noindex unified static-site review prototype on fresh
  production-snapshot data: a responsive page-type hub links Calendar,
  desktop/mobile Popular, Exhibitions, Search/materialized collections,
  Personal cold start, clubs, Partners, partnership, event detail and bounded
  QA labs. A generated-output gate verifies prefix-contained links, mutual
  shell navigation, explicit occurrence selectors, compact no-band crop
  invariants and real bus/rail specimens without promoting the production root.

- Added two isolated mobile rail prototypes for the `Янтарный космонавт`
  easter egg: a physical-tail placement after the final like and an
  after-medallion challenger. Both keep the accepted `112px` rail geometry,
  use transparent retina WebP assets, persistent low-amplitude glow/float/glint
  motion until collection,
  accessible found feedback and a complete reduced-motion fallback.

- Added the mobile Search completion boundary: after all exact pages, users can
  answer `Да, нашёл` / `Нет, не нашёл`, then continue into the separately named
  `Ещё можно посмотреть` discovery block; an empty exact set is stated plainly.

- Added a compact transparent 3x WebP leather backing for the mobile brand
  tag, cropped from the supplied `mobile-head-skinny.png` without anisotropic
  distortion. `Полюбить Калининград` remains live text and the wide-o
  `Анонсы` remains the canonical SVG, so both stay retina-sharp over the skin.

- Added a reference-4 glass-depth correction for the mobile menu: the accepted
  closed brand tag itself remains visible as the open-state anchor, the weaker
  glass samples a darker backdrop, account and Share use distinct surfaces,
  and `О сервисе` opens an in-place factual drill-down without moving Share.
  The menu Share now uses the production `data-native-share` image-first
  contract, including an image File plus text/URL when the platform supports it.

- Added a full-viewport reference-4 mobile-menu successor: the canonical
  `Полюбить Калининград / Анонсы` lockup, a tighter source-faithful leather
  close crop, genuinely translucent single-layer glass, a coherent Phosphor
  Thin icon set, unambiguous `0 ₽` Free sign and growth-led Popular icon. The
  entire menu, including Share, fits `320×700` without scrolling and hides the
  competing lower dock while open; the standard closed tag remains unchanged.

- Added an exact expanded-state adaptation of the supplied mobile-menu
  reference: a live warm glass sheet, canonical wide-o `Анонсы` home mark,
  SVGRepo icon-led navigation, date chips and account/favorite/share utility.
  The leather close control is a direct retina crop from the reference and is
  confined to the open state; the accepted standard closed brand tag remains
  unchanged.

- Added a reference-4-derived mobile navigation challenger with a right-side
  leather tab, the canonical wide-o `Анонсы` wordmark, exact
  `Сегодня / Завтра / Выходные` shortcuts and factual release navigation. It
  preserves the accepted whole-object drawer motion and bottom dock, rejects
  fake reference destinations, and uses a real lightweight scrim close target
  instead of a full-screen glass/body-lock takeover.

- Added a J/K/L mobile header-contrast lab in response to Telegram review.
  It replaces the repeated bordered-cell menu with typographic, asymmetric and
  heavy terracotta compositions, keeps one factual IA and the accepted moving
  brand-tag behavior, and holds the lower dock/footer light so header weight can
  be evaluated independently.

- Added a factual G/H/I mobile navigation lab based on the real static-site
  routes and the release-plan branch. It preserves the accepted moving brand-tag
  plane and v23 Calendar/Popular rails, keeps `Главная` explicit, compares the
  current drawer with the first-release account/favorites target, and presents
  Festivals only as a non-clickable post-release slot.

- Added a separate D/E/F mobile global-navigation research lab. It keeps the
  accepted whole-object brand-tag motion and v23 Calendar/Popular rails, while
  comparing two fully invariant global planes with one explicitly bounded
  hybrid. Search progress remains inside its submit CTA; footer policy is part
  of each separately linked prototype rather than an accidental per-page drift.

- Rebuilt the noindex mobile shell A/B/C lab around the canonical whole-object
  drawer motion: the cream top plane and 120×84 brand tag now slide together,
  while accepted Calendar/Popular v23 rails and the 64px dock remain untouched.
  Three flat typographic plane/footer policies share a Search CTA whose visible,
  monotonic progress fill is contained inside the button. The rejected fixed-tag
  plus detached-sheet v1 is not a production donor.

- Added `послушать хор` to the editorial fill-only Search query examples.
- Defined one mobile discovery shell for Search and materialized collections:
  shared header/drawer ownership, route-driven bottom navigation, safe-area
  tokens and a single header-attached transient toast region with a five-second
  reverse countdown, pause/dedupe and persistent action/error states.
- Added the cross-surface admission/audience discovery contract. Explicit free
  intent is a hard eligibility rule; child/family suitability requires
  evidence-backed LLM output, so no decorative child medallion is shipped from
  noisy topic or age-rating inference.
- Added the post-release static-site Easter-eggs product-discovery package: a
  critical promo-aligned product analysis, deterministic dramaturgy/analytics
  and guardrails, collection feedback plus partner email/intake and admin
  requirements, a Stage 13 release gate, and a GitHub/prototype-linked external
  deep-research prompt. No production behavior or scheduler was changed.

### Changed

- Unified static-site Supabase/Yandex PKCE ownership across Search, Personal
  and the mobile menu; the menu can initiate login and every surface reflects
  the same origin-scoped session.
- Mobile listing rails may render up to four real event images while applying
  per-asset OCR/document crop protection, and Clubs now exposes the same
  visible sticky section identity as other mobile discovery surfaces.
- Native sharing of `visual_only` event photos now composes a branded
  1080×1350 event image before Web Share; OCR/unknown assets remain unmodified.

- Moved `/festivali/` from its hardcoded TypeScript review catalog to generated
  `sqlite-festival-calendar-v1` data while preserving the accepted R9 timeline,
  media ledger, truthful broad-date labels and row-packing behavior.
- Extended production generated-output coverage to the unified date, weekend,
  exhibitions, festivals, Popular, Search, personal, clubs, partners and
  materialized-collection page families; intentionally personal/query-derived
  pages remain generated but excluded from the sitemap with explicit noindex.
- Compressed the festival calendar's desktop hero, month switcher and usage
  strip so the first festival starts at `517px` and remains identifiable at an
  FHD/125%-equivalent `1536×700` viewport; replaced the vague campaign headline
  and guide copy with a direct Kaliningrad-region calendar explanation.
- Aligned the festival page's title, description, H1, Open Graph metadata,
  image alternatives and JSON-LD around the 2026 Kaliningrad-region festival
  calendar, including a reviewed `CollectionPage` and 21 ordered `Festival`
  entities while keeping the immutable review preview `noindex`.

- Increased festival-card title, place, date/status and category typography by
  approximately 20%, allowing a third title line in dense desktop formations
  while preserving zero measured overlay collisions at 887 and 1440 pixels.
- Made month-rail category icons deterministic by displayed category, enlarged
  them to `21px` inside `28px` cells, exposed every month category, unified
  their colour and removed the unexplained green decorative month glyphs.
- Replaced the ambiguous dense jazz saxophone with SVG Repo CC0
  `480248-saxophone-2.svg`, selected from a ten-candidate `18/24/32px` contact
  sheet; both jazz festivals now use the explicit `Джаз` category.
- Moved every independent festival heart to the bottom-right card edge and
  reserved its footprint in the category chip so the controls never overlap.

- Enlarged festival date/status/place/category typography using formation-aware
  compact labels, two-line place recovery and collision-tested 887/1440 desktop
  geometry without changing the R6 timeline density or single-canvas card mechanic.
- Routed every festival card to its declared official festival/organiser/venue
  source instead of mixing four internal event-detail destinations into the
  temporary no-detail-page calendar.
- Audited official Telegram/VK video sources for all 21 festival cards: four
  strong, thirteen conditional and four without a usable clip; playback remains
  poster-first and deferred until edition/crop/embed checks are satisfied.

- Rebuilt the festival-card lower hierarchy as a bounded translucent glass
  caption with a desktop-density safeguard, clearer title/place contrast and
  one coherent nine-icon CC0 Lucide Line category set curated through the
  shared SVGRepo library; improvised Unicode category symbols are removed.
- Corrected the festival calendar desktop presentation after owner review:
  shared Inter typography now covers the hero, month rail and cards; every
  four-up card keeps its full status; each month has a real sticky left shelf;
  page-local prototype/service copy is removed; and card hover no longer moves
  either the tile or its image.
- Reworked the festival calendar after reference/rules review: full-cover
  overlay cards now use global one-to-four-card packing, compact final
  remainders, a two-column `390px` layout and pixel-bounded desktop/mobile
  density. The split-body `r1` candidate is withdrawn.
- Replaced all nine regional-anniversary-overlay covers and four
  contextually incorrect festival images with reviewed first-party festival,
  organiser or venue media.
- Unified mobile interest-club cards with the accepted desktop full-cover dark
  overlay family and preserved the luminous top-right upcoming-meetings badge.
- Kept the full mobile menu genuinely translucent on both light and dark hero
  contexts without adding a second local glass/scrim card behind the canonical
  lockup.

- Cleaned the desktop leather tag asset so the offset lower/right backing and
  pale extraction remnant no longer show outside the stitched face; strengthened
  the clubs `Ближайших встреч` accent into a visibly lower-directed glow and
  started the central presentation UI-debt register.
- Replaced the desktop tag texture with the clean supplied stitched-leather
  variant under the live SVG/DOM wordmark, preserving the complete edging and
  immediate terracotta fallback; compacted desktop event breadcrumbs without
  shrinking their effective pointer target.
- Moved the clubs future-meeting count to the upper-right desktop media corner
  with a restrained lower-only glow; the mobile placement is unchanged.
- Refined the desktop leather tag to retain side stitches, bottom seam and
  outer edging over an immediate terracotta fallback; source-keyed visual-only
  recommendation corrections now fill compact `5:4` frames without fields.
- Added controlled Search auth acceptance: the deterministic test lane mocks
  only PKCE/session boundaries, while the real Edge mode uses a temporary
  Supabase user and leaves the production Yandex/Supabase path unchanged.

- Corrected the unified noindex prototype for review: anonymous Search intent
  is editable and resumes through real Yandex/Supabase authorization; named
  immutable previews mount the accepted desktop hotkey navigator; related rows
  reuse exact source-keyed media reviews and preserve full compact `5:4` rows;
  desktop event breadcrumbs sit quietly over the hero above a rounded content
  sheet; and the unchanged desktop brand tag gains a deterministic leather
  WebP over its immediate terracotta fallback.

- Promoted the accepted Exhibitions personal presentation to the integrated
  review `/vystavki/` with dynamic current-event projection, and made the
  review-only `/dlya-menya/` share the canonical optimized Event-detail card
  rows on desktop and the large one-card flow on mobile.

- Unified the current desktop and mobile discovery donors without flattening
  their accepted responsive compositions. Public navigation now uses the short
  label `Партнёры`; the preview-only `Для меня` route states its cold-start
  fallback honestly, and the review hub explicitly marks real authorized
  Search functionality as unaccepted rather than implying that its visual
  integration proves the backend journey.

- Refined the static-site Easter-eggs discovery plan with a sticky per-user
  semantic placement-bundle invariant, persistent post-find marker, separate
  dislike/report/hide semantics, restrained state-driven motion, ecological
  placement/type analytics, ITT difficulty measurement and provisional target
  bands that keep standard/hard eggs uncommon without using invisible or
  inaccessible targets. Added a focused Gemini 3.1 Pro adversarial review and
  explicit owner disposition rather than accepting its recommendations wholesale.

### Fixed

- Added the missing self-canonical metadata to every dedicated focus-group
  page, preserving the ordinary production URL in root-form proof and the
  immutable `/_review/<token>` URL inside a secret candidate.
- Fixed the root-form production proof for the dedicated focus-group routes:
  their intentional page-local `no-referrer` policy is now accepted only for
  `/fokus-gruppa/**` and `/zakrytaya-afisha/`, while the same marker on any
  ordinary production page remains a fail-closed release error.
- Fixed the production root-form release gate for the deliberately private
  focus-group route family: `/fokus-gruppa/**` and `/zakrytaya-afisha/` now
  retain `noindex,nofollow,noarchive` while ordinary production pages remain
  strictly `index,follow`, so an immutable candidate is not blocked by its own
  privacy contract.
- Fixed production/candidate Free-collection validation to scope event ids to
  the actual `data-free-collection-surface`; shared hidden runtime-card
  templates remain available for client hydration but can no longer create a
  false “non-free event” release failure.
- Fixed date-list exhibition routing so a concrete non-exhibition primary
  `event_type` wins over a secondary `EXHIBITIONS` facet. Mixed programmes such
  as festival «Море внутри» remain on their start-date rail with the structured
  festival medallion, while explicit or otherwise-untyped exhibitions keep the
  separate exhibition lifecycle.
- **Static site / late-day Today export**: kept otherwise-public same-day
  one-off events in the full static catalog after their start time so
  `/segodnya/` can render the accepted muted elapsed state and mobile rail
  instead of collapsing late in the evening; Popular retains its separate
  start-instant exclusion, and the catalog ledger proves the same
  calendar-day-inclusive predicate.
- **Static site / generated crop canary**: moved the executable Pianissimo
  no-band rail assertion from expired one-off event `5296` to upcoming
  same-series event `5297`; the gate still verifies the real `visual_only`
  safe-crop/focal-point contract without requiring production export to retain
  an obsolete date.
- **Static site / transport canary lifecycle**: stopped requiring expired
  Romanovo event `6710` in every full production catalog; current Romanovo
  events still receive the exact preferred Северный-вокзал boarding assertion,
  while route-119 source/provenance and focused transport tests remain
  unconditional.
- **Static site / unusual semantic boundary**: raised the calibrated adjacent
  probability threshold from `0.65` to `0.725` after the exact pinned-BGE
  canary exposed a second conventional-stage hard negative; the smallest
  separating threshold restores hard-negative FPR `0.05` while retaining the
  required confirmed-positive recall `0.80`, without event-id or keyword
  exceptions.

- Removed the misleading Search parent and active Search dock state from the
  first-class Free collection; its responsive hierarchy now returns directly
  to `Афиша`.
- Static event keyboard navigation now attaches the reserved calendar `K` hint
  synchronously before focus moves to an asynchronously rendered continuation
  card, preserving the single visible shortcut-owner invariant across rail
  boundaries.
- Fixed production and secret-candidate packaging so the dedicated home
  (`hero-talk`, quick navigation, bounded cold-start feed) is preserved at `/`
  instead of being overwritten by the `Сегодня` listing; release checks now
  assert the home marker and the `noindex` policy for Favorites and Unusual.
- Removed the expired fixed-date Teremok generated-output dependency from the
  preview gate while retaining current rail geometry/OCR fail-closed contracts
  and the source-backed Pianissimo crop regression.
- **Static site / PWA launcher safe area**: replaced the launcher artwork with
  the revised `PKA-PWA2` reference and added an 82% warm-white maskable safe
  area, keeping the leather edge and stitched outline visible under Android
  circle and squircle masks; versioned icon paths and the manifest link prevent
  the prior edge-cropped immutable asset from being reused.
- **Static site / PWA launcher identity**: shortened both installed-app labels
  to the readable `Анонсы`, replaced the generic launcher mark with the
  operator-approved full `Полюбить Калининград / Анонсы` leather artwork,
  added deterministic `any` and maskable `192×192`/`512×512` icon variants,
  and versioned the manifest link so presentation installs do not reuse the
  previous cached icon.
- Recorded the checked R14 immutable secret-candidate evidence in the canonical
  presentation/release plan and made the generated artifact test validate the
  required robots directives as a set, preserving stricter candidate-wide
  `nosnippet` without a false regression.

- Retried parser Smart Update persistence on bounded transient SQLite writer
  locks, preventing an otherwise valid official occurrence from being lost
  when a background production task briefly owns the database writer.
- Made event-media pair-review creation conflict-safe so concurrent review
  scheduling cannot abort an otherwise valid parser Smart Update on the unique
  pair idempotency key.
- Reactivated stale cancelled/postponed cards when a current official parser
  occurrence explicitly reports tickets as available.
- Fixed the shared theatre Kaggle notebook so transient Playwright navigation
  during `page.content()` is retried after `domcontentloaded` instead of aborting
  Muzteatr and preventing Sobor/Tretyakov outputs.
- Fixed initial official-catalog catch-up throughput: an existing event with
  exact location/date/time/title anchors now receives parser provenance and
  deterministic ticket/age/media reconciliation without a redundant LLM merge;
  non-exact titles remain LLM-first through Smart Update.

- **Static site / presentation QR PWA install flow**: the production root now
  mounts the shared PWA install controller and treats
  `?install=presentation` as an explicit Android installation entry point.
  The page immediately explains Chrome/in-app-browser fallbacks, promotes the
  real one-shot `beforeinstallprompt` to a fixed mobile install card, preserves
  the existing preview and clubs links, and publishes the base-aware manifest
  plus `192×192`/`512×512` icons at the production root. Regression coverage
  includes the waiting, native-prompt, accepted and already-installed states.
- Fixed canonical theatre parser occurrence matching so two explicit sessions
  from the same parser on one date are not collapsed into one event; this
  restores recurring Dramteatr, Muzteatr and Tretyakov occurrences. The cheap
  parser refresh now also requires exact date/time/title rather than accepting
  any same-source URL/host, while an official site may still repair a
  social-only card's weak time through Smart Update. Post-filter
  city-noise/copy-post rescue can no longer reintroduce an occurrence rejected
  for a same-parser explicit-time conflict.
- Reconciled the Chromium release gate with the fail-closed compact-card
  contract: classified OCR documents may cover only within the measured 20%
  budget, while unknown/classifier-error documents must remain whole and now
  carry an explicit generated crop-reason receipt.
- Fixed the Fly → Kaggle production-candidate handoff so the explicitly gated
  artifact research and mandatory public Search/Auth configuration survive the
  immutable build fingerprint/config boundary; production/root still proves
  that artifact UI is absent.
- Fixed Search submission from the mobile search/Enter key with IME guards and
  added one bounded JSON rescue when the initial NDJSON request stalls before
  response headers.
- Fixed mobile OCR event heroes being cover-cropped, missing multi-image rail
  media, and global auth state disappearing outside Search.
- Fixed the mobile `Бесплатно` navigation entry so it opens the materialized
  collection instead of a prefilled Search query, while keeping a truthful
  Jazz-weekend empty state.
- Fixed structured organizer/venue medallion reachability for Янтарь-холл, Дом
  искусств, Профи-тур and Хранители руин without widening fail-closed aliases.
- Fixed the future-event source coverage incident: parallel Theatres,
  Philharmonia and Qtickets Kaggle run-configs now use isolated SQLite
  transactions; the Philharmonia kernel parses the current `/afisha/` listing
  and detail DOM as a self-contained Kaggle script; primary parser execution no
  longer depends on a per-run Kaggle status-dataset/upload token; the daytime
  freshness guard watches that current catalog; and a lost parser source
  finishes `ops_run` as `partial` or `error` instead of false-green `success`.
  The script is published under the new immutable-editor-compatible Kaggle slug
  `zigomaro/parse-philharmonia-script`. Its production output boundary now
  preserves validated `normalized_date` values as ISO strings instead of
  leaking `datetime.date` objects into Smart Update and failing every new
  Philharmonia event before persistence. Parse runs now also start fail-closed,
  so cancellation during a rolling deploy cannot finalize an incomplete run as
  `success`. Structured parser occurrences associated with a festival also no
  longer inherit the social whole-program `festival_post` skip; the guard
  remains outside the slotted `EventCandidate` declaration so later structured
  fields such as `organizer_names` stay part of the runtime schema. Completed
  parse runs clear the fail-closed cancellation sentinel before writing
  `details_json.fatal_error`; manual and scheduled operator reports are chunked
  below Telegram's message limit instead of turning a successful import into a
  terminal `Bad Request: message is too long`.

- Prevented source-grounded studio addresses from being rebound to unrelated
  canonical venues by house-number prefix (`Советский 1` vs `Советский 12`);
  linked Telegram sources now route an address-supported but unmentioned venue
  name through fail-closed LLM grounding review, duplicate recall uses the same
  complete-house-number boundary, and post-review reference normalization can
  no longer undo a source-grounded LLM venue repair.

- Made the immutable secret-candidate handoff recoverable after a concurrent
  SQLite writer outlives one ORM busy timeout: receipt payload writes now retry
  in fresh bounded transactions, and an exact retry adopts only already-created
  S3 objects whose bytes and MIME still match the signed manifest. It never
  overwrites an object or weakens token/root isolation.
- Enabled the approved interest-club DB projection in the production
  Smart Update → Kaggle handoff, fingerprinted both release gates and retained
  generated club-detail routes; production builds no longer silently replace
  the real catalog with the disabled empty state.
- Bridged the decrypted `PUBLIC_INTEREST_CLUBS_ENABLED` value into Astro's
  explicit Kaggle build environment after export. This closes the release-only
  gap where `interest-clubs.json` contained approved DB clubs but the rendered
  index and `getStaticPaths()` still saw the fail-closed disabled flag.
- Promoted `/partnerstvo/` from a preview fixture to a production-ready service
  page by removing the stale test timetable, retaining the route in
  production/secret-candidate artifacts and enforcing its sitemap/output
  presence so footer and mobile-menu links cannot resolve to 404.
- Added a source-hash-bound no-OCR review for event `6821`'s portrait photo,
  so a stale semantic-classifier error can no longer force visible `contain`
  fields in production recommendation rows.
- Fixed the Kaggle StaticSiteBuilder terminal lifecycle to release
  `static_site:builder` before its final report and to terminally record
  resource-acquisition failures, preventing failed kernels from blocking every
  production retry for the full lease TTL.
- Restored strict chronological order in the mobile Today rail by keeping one
  physical time stream; per-row `past`/`started-earlier`/`current` truth remains
  intact while the desktop completed-events disclosure stays separate.
- Restored production/candidate root alias construction after the accepted
  listing surface added a class to `<main>`; marker injection now preserves all
  existing attributes instead of requiring an obsolete exact tag.
- Restored authenticated search in production and secret-candidate builds by
  forwarding only normalized browser-safe Supabase URL/publishable-key aliases;
  optional fail-closed release flags now reject missing public search config.
- Fixed the production indexing gate so explanatory body copy containing the
  word `noindex` is not confused with an actual robots-meta directive.
- Enforced the secret-candidate `nosnippet` robots policy even on pages that
  are also intrinsically private/noindex, and scoped footer acceptance checks
  to the footer instead of counting matching mobile-menu labels.
- Closed every temporary `Database` in the Kaggle-status regression suite so
  its aiosqlite workers terminate and the mandatory pre-deploy test exits.
- Fixed mobile `Сегодня` temporal truth across midnight and immutable previews:
  no-end events from an elapsed listing day keep the accepted muted main image,
  while an explicit end remains authoritative and desktop cards stay isolated.
  Preview gates now read the generated build clock and keep historical crop
  canaries without requiring an expired date route.
- Restored the existing `Хранители руин` medallion for event `7018` through an
  explicit curated event-id listing binding without prose inference, and
  promoted the existing RZD Lastochka specimen to event-detail runtime only
  when the grounded rail-schedule projection exists. Lastochka is always a
  Secondary InlineSlot token; MUMOD remains Main on control event `6529`.
- Fixed the R11 unified noindex prototype: the first mobile negative swipe now
  explains and records one-time consent before later direct, undoable marks;
  Today restores runtime past-event media desaturation; compact rail ranges no
  longer hide their end date; and desktop date shelves retain the current date
  after the hero leaves the viewport.
- Fixed Popular lifecycle and occurrence copy across representations: ended
  one-offs are excluded, active ranges remain through `end_date`, and repeated
  month names collapse to labels such as `24, 25 июл, 27 сен`.
- Fixed lower listing continuations to use the shared full-row,
  minimum-document-height crop optimizer instead of independent card geometry,
  preserving no-field photos and fail-closed OCR constraints.
- Fixed authenticated mobile Search liveness with bounded header, stream-idle,
  total-request and JSON-rescue phases; recovery always restores controls.
  Account UI now exposes a meaningful name/email identity with a deterministic
  initial instead of an ambiguous provider glyph.

- Restored the accepted v23/v28 mobile rail interactions and proof states:
  shared hollow/filled heart icons, red start-edge negative pull with explicit
  confirmation, terminal left-overpull Like, pointer/touch cancellation and
  Undo now use the canonical feedback controls instead of inert decoration.
  Post-drag link clicks are capture-suppressed and feedback completion follows
  the actual `aria-pressed` mutation instead of a race-prone fixed timeout.
- Removed rail image fields for the real Pianissimo event `5296` with the
  donor's face-safe `140×112` cover, and source-reviewed the no-text alternate
  Teremok image for a bounded `90×112` vertical `4:5` cover while keeping all
  OCR/unknown/unreviewed media fail-closed behind explicit per-asset no-OCR
  provenance.
- Enabled the existing `Море внутри` festival medallion on the mobile rail for
  event `4211` through its structured festival binding; it stays external to
  the OCR image and does not grant crop permission.

- Completed the R9 mobile acceptance pass: full event detail reuses the shared
  leather tag with an immediate terracotta fallback; circular organizer/free
  medallions share one diameter and baseline; exhibition seals use a readable
  `44px` size; and Search preserves the accepted in-button progress lifecycle
  across duplicate submit, success, error, abort and logout.
- Restored the complete date-page mobile behavior around the physical v23/v28
  rails: decode-aware media skeletons, `140×112` single-visual `5:4` crop,
  fail-closed OCR/unknown geometry, a fully linked 42-day date
  accessory/calendar sheet with generated `/date-YYYY-MM-DD/` pages,
  physically sticky compact title and shelf headings, and a straight SVG
  continuation arrow.
- Closed the Search pre-request session race so logout or page exit also
  invalidates a pending `getSession()` continuation before it can restart the
  accepted progress CTA.
- Integrated the accepted A-tail amber artifact only into explicitly enabled
  noindex previews, after the rail like action with localStorage-only found
  state and reduced-motion fallback; production output remains unchanged.
- Restored physical `C`/`P` event-copy shortcuts from natural BODY focus in
  every keyboard layout while preserving footer, editable and dialog
  arbitration.
- Restored the exact accepted v23 physical mobile rails from the v28 donor on
  Today, Tomorrow, Weekend and Popular: full-viewport `112px` rows, `5px`
  track start, `296px` summary, image/digest/medallion continuation and a
  separate like action, without shrinking desktop layouts. Popular collapses
  reciprocal explicit occurrence families only.
- Reverted the unaccepted rounded light scrim behind the open mobile-menu
  wordmark; the dark live lockup again sits directly on the single translucent
  reference-4 glass plane.
- Made free event-detail ranges calendar-primary with the exact
  `Добавить в календарь` CTA and valid all-day range ICS; on split/OCR desktop
  pages all identity/free medallions stay inline so none is clipped.
- Reworked the festival-calendar cards from the rejected nested glass-caption
  treatment into the reference-faithful single-photo canvas: seamless lower
  gradient, solid date and quiet status badges, complete lowercase SVGRepo
  category chips, lighter supporting type and denser donor-like proportions.

- Removed the event-detail mobile breadcrumb/back row, kept wide adaptive Share
  actions labelled, and prevented the sticky ticket action from reappearing at
  the footer after the related-event boundary.
- Replaced the desktop leather tag's opaque dark border and raster-side
  hairline with a transparent border plus a three-pixel warm translucent edge
  glaze, preserving the stitched volume and immediate terracotta fallback.

- Restored current Museum of Resort Fashion (`mumod`) and structured festival
  medallions on event detail, plus Pillow-readable fallbacks for eight
  SVG-primary identities; Unicode boundaries and ambiguous/conflicting
  evidence continue to fail closed.
- Fixed the `Гоблинское сражение` recommendation on event `6529` with a
  source-keyed reviewed derivative so no contain/letterbox branch can expose
  fields, and preserved the focused-card-only calendar `K` hint.

- Fixed Search showing a skeleton before any request and unified its standalone
  field/button styling; made unknown/error event media fail closed to
  document-safe framing so text-heavy poster `6686` is not destructively
  cropped.

- Kept the disabled Search backend honest while rendering its accepted visual
  prototype (three-line prompt and loading-card skeletons), and made the
  public partnership vocabulary unambiguous: `Партнёры` is the directory,
  while the separate collaboration CTA is `Стать партнёром`.

- Fixed keyboard traversal after compact recommendation reordering: card entry,
  Home/End and all four arrows now follow the rendered visual row/column matrix,
  including wrapped rows, a ragged final row and related/continuation bridges,
  instead of mixing geometry with DOM adjacency. Eligible calendars retain
  `aria-keyshortcuts="K"`, but the decorative keycap is hidden at rest/hover and
  appears only inside the focused card without shifting action layout. The
  generated Chromium gate now proves visual focus order, the zero/one hint
  invariant and focused-card `KeyK` ownership on event `6408`.

- Reopened the static event-detail review after owner inspection found middle
  row holes, globally reserved empty card bodies and uncollapsed Romeo dates on
  event `6408`. The row DP now permits only exact full rows plus one optional
  final remainder, scores row-local bounded copy height, and both static and
  hydrated cards use intrinsic chrome instead of fixed `184px + 58px + 56px`
  tracks. Added `1..10` fullness, compact-body browser and explicit reciprocal
  `6318 ↔ 6586` generated-review gates; title/type/venue inference remains
  forbidden and the canonical data repair is held for owner-approved rollout.
  OCR-incompatible ranked prefixes use a bounded three-candidate alternate
  window instead of reintroducing middle singleton/pair rows.
- Made the standalone mobile Search button's real backend progress visibly
  legible with the existing opaque terracotta fill and kept its indeterminate
  segment partially inside the button instead of letting the whole band leave
  the viewport. Also fixed the amber A/B prototypes to inherit the accepted
  reference-4 v13 menu from the assembled Calendar donor rather than silently
  re-rendering the legacy tonal menu.

- Restored the accepted large standalone mobile Search field on the real
  `/poisk/` runtime: visible `Что хочется сделать?` label, three-row textarea,
  flat page composition and the existing full-width in-button backend progress.
  Yandex/Supabase auth, skeletons and canonical large result cards are unchanged;
  compact embedded Search keeps its one-line input.

- Fixed the mobile Search shell regression: the accepted reference-4 v13
  leather/glass navigation is now a reusable Astro component owned by
  `EventLayout`, rather than a disconnected Python-only lab. The real Search
  runtime keeps its large canonical cards, skeleton and in-button progress;
  the legacy desktop footer is suppressed on mobile navigation surfaces, and
  the unified review assembly reuses the accepted v23 Calendar/Popular donor
  instead of routing phone navigation back to old Astro listings.

- Restored canonical large `split-actions` cards in mobile Search and an
  immediate matching card skeleton while data is fetched. Provisional vector
  candidates no longer replace the skeleton or reshuffle the page, generic
  fallback no longer appears before exact pagination is exhausted, and the
  monotonic visible progress is again contained inside the Search button.

- Mobile menu reference-4 v13 raises the closed shell stacking context above
  sticky shelf/city headers (while keeping it below the bottom navigation), so
  the leather tag is no longer clipped or made unclickable during real-device
  scrolling.

- Restored the accepted global service-share contract in the reference-4
  mobile menu: Share now delegates to the existing footer controller and sends
  the versioned KenigEvents service card, service copy and canonical homepage,
  never the first event/page image. Raised the closed leather tag above sticky
  group headers and clips its offscreen open-state position only after motion
  settles, preventing the one-frame Android bottom leak during the first swipe.

- Stabilized the full-screen reference-4 mobile drawer against Android Chrome
  viewport-bar changes: the closed leather tag now uses matched percentage
  geometry rather than animated `dvh`, and the open plane is never taller than
  the viewport. Internal touch scrolling cannot chain to the document or reveal
  a blank lower strip. The donor chevron was removed, both brand lockups were
  aligned to the accepted three-line rhythm, and the `0 ₽` glyph now matches
  the optical weight and spacing of the surrounding thin icon family.

- Fixed the reference-4 mobile-menu motion regression: the primary summary tag
  no longer counter-transforms and floats over the expanded glass plane. It now
  rides down with the drawer and is fully outside the viewport when open; the
  expanded top-left mark is a separate flat home lockup rather than a second
  leather tag.

- Superseded the rejected reference-4 v6 prototype, which had incorrectly
  replaced the standard closed tag and reduced the supplied glass/icon menu to
  an opaque compact panel. The v7 lab preserves every requested reference item
  except `Скоро` and `Мои билеты`, keeps the bottom dock visible, and makes the
  leather close control sticky on small-screen menu scroll.

- Fixed mobile Search media framing after real result-card regressions:
  `visual_only` images such as «Царевна Лягушка» now fill the shared horizontal
  5:4 frame, while OCR/document images keep their decoded intrinsic ratio so
  missing snapshot dimensions cannot create artificial black top/bottom fields.
  Search and static query collections share this resolver; the desktop
  recommendation-row optimizer and focus-6408 contract remain unchanged.
- Restored the accepted mobile calendar v23 journey from Search v24. The bottom
  dock and mobile drawer now share one route resolver, so `Афиша`, `Даты` and
  `Для меня` no longer open legacy same-prefix Astro pages while `Поиск` returns
  to the current v24 build.

- Fixed mobile authorized-search cards to consume the accepted static compact
  crop contract, including intrinsic media dimensions, semantic role and focal
  position, while keeping linear result order free of related-grid placement.
  Unknown document geometry remains fail-closed instead of being cropped.
- Removed the competing synthetic Search progress timers: the submit now uses
  one request-epoch-owned, monotonic backend NDJSON state machine with a
  separate accessible progressbar, stale-response protection and reduced-motion
  behavior.
- Kept the shared mobile-toast producer valid inside EventLayout's inline
  browser runtime; the generated Search page now initializes the canonical card
  renderer instead of falling back to “cards temporarily unavailable”. The
  authorized UI smoke now checks a real visual-image `cover` treatment and the
  intentionally separate fallback-result section.
- Fixed zero-provider-call vector-sync verification so it audits every event
  and document kind instead of stopping after the first item when the call cap
  is already reached.
- Kept the mobile toast below the header's protruding brand handle by including
  its overhang in the shared top-chrome geometry instead of covering the logo.

- Hardened authorized event search occurrence collapse: reciprocal family DTOs
  are paginated only after collapse, deduplicated again after LLM reranking and
  share the same seen-set with fallback results; malformed one-way metadata
  remains separate and the highest-ranked member stays representative.

- Unified linked-event occurrence projection across static detail, date lists,
  Popular, search, recommendations and personal continuation: only reciprocal
  explicit `other_date_ids` create a family; date lists remain per-date while
  ranked/entity surfaces collapse per-family. Event detail now uses the
  always-visible selector, cards share the exact compact/rail formatter and
  accessible labels, and the rejected full-card/dropdown occurrence variants
  are absent. The pgvector card-snapshot producer and authorized-search Edge
  Function now carry/collapse the same reciprocal family projection.
- Replaced compact recommendation letterboxing with a global row optimizer:
  it enumerates feasible card groupings, may reorder cards, minimizes total
  normalized page height, keeps media and card heights equal within each row,
  and uses `cover` with zero bands. Ordinary OCR documents remain uncropped by
  defining the row ratio; only very tall documents may crop up to 20%. Non-OCR
  event hero/gallery media now also fills its frame even when semantic-role
  metadata is uncertain. Generated-browser checks enforce actual crop, no
  unused frame, equal row geometry and the `6408` regression.

- Guide critical-watchdog теперь видит after-midnight remote-session-busy
  catch-up attempts и соблюдает cooldown вместо повторных запусков и спама в
  админский чат, пока Telegram Monitoring владеет S22.

- Fixed failed Kaggle monitor cleanup so a host-observed terminal
  Guide/Telegram kernel records `host_failure_observed`, closes its ledger and
  releases only its exact-owned resource leases; a failed guide run can no
  longer retain `telegram_session:s22` until TTL and block the later critical
  Telegram Monitoring slot (`INC-2026-07-20-tg-monitor-stale-s22-lease`).

- Restored the then-accepted compact crop contract for static event-detail
  recommendations after `DJc9…` still letterboxed ordinary photos: one shared
  `relatedCardLayout`/`EventCard` policy now renders every `visual_only` card as
  focal-aware `cover`, kept OCR/unknown documents contained at that stage, and prevented a
  portrait singleton from expanding the row. Added captured `6408` production
  fixtures plus an independent browser unused-frame budget, decoded screenshots
  and a document negative control so `contain` cannot self-certify the same
  owner-visible 22%/32% photo-band regression again.
- Reopened `INC-2026-07-20-static-event-keyboard-visual-regressions` after the
  `RHOg…` candidate disproved its earlier green receipt: loaded `contain`
  recommendation images now hide the semantic date/type/city failure layer,
  fresh/reloaded BODY Left/Right can enter a multi-image hero without
  autofocus, and a real inert current-event click arms physical
  Russian-layout `L/K/S/Enter` while headers/editors/dialogs still revoke
  ownership. The mandatory generated-tree Playwright gate now waits for image
  decode, checks paint/fallback visibility, cold and mixed-input positive and
  negative routes, retains section plus FHD/125%-equivalent viewport evidence,
  supports explicit Chromium/Firefox/WebKit engines, and makes Kaggle return a
  third hash-checked `browser_evidence` artifact with the root and secret trees.
- Fixed immutable static-event recommendation and keyboard release regressions:
  both `Смотрите дальше` and finite `Ещё события` now consume the same final
  protected-crop decision from the canonical `EventCard`; gallery Enter stores
  a bounded same-origin handoff so destination hero arrows work from natural
  `BODY` focus; and a visible footer owns service `P`/`S` from `BODY` or an
  off-screen managed event owner while preserving visible-control ambiguity.
  Added a mandatory pinned-Chromium gate over real generated pages and made
  immutable root-proof/secret-candidate builds fail closed unless computed
  crop geometry, canonical card navigation, the cross-document gallery journey
  and footer clipboard/toast journeys all pass.
- Bound static related generation to an atomic event-vector corpus receipt:
  Smart Update and Kaggle now carry deterministic `search_v3_hash` and
  `related_v1_hash`, invalidate mismatched related caches, repair reciprocal
  high-confidence/exact-normalized-title recall, and reject unhealthy catalog
  topology. The former per-anchor Gemma verifier stays outside the synchronous
  publication path because it costs hundreds of calls per full catalog;
  targeted offline LLM audits remain the quality-review path.
- Fixed Smart Update static-site single-flight recovery so a fresh local claim
  whose Kaggle ledger is already terminal cannot block the next coalesced build
  for the two-hour claim TTL; the supersession is recorded as failed history.
- Bounded the mandatory production Chromium gate by selecting gallery journeys
  from generated HTML before opening a browser, while still executing the full
  real-document crop, card, gallery and footer assertions in Chromium.
- Bounded every mandatory Chromium action/navigation and both Kaggle gate
  subprocesses, replaced the discouraged unbounded `networkidle` wait with
  concrete DOM readiness, and force-close residual fixture sockets; a visual
  regression now fails closed within five minutes instead of holding the
  static-site single-flight build indefinitely.
- Fixed the mandatory browser gate's continuation trigger: it now crosses the
  same end-of-related `IntersectionObserver` boundary as wheel/touchpad users
  before asserting canonical `Ещё события` cards, instead of jumping past the
  observer directly to `scrollHeight`.
- Fixed prepublication browser acceptance to execute the generated immutable
  Astro runtime locally while its create-only CDN prefix does not exist yet;
  event media still uses the real CDN, but candidate JS/CSS can no longer be
  silent 404s during the gate.
- Fixed document-card crop acceptance to use each card's applied treatment and
  crop, not a mixed row's worst potential crop from a neighbouring visual;
  fail-closed `document-contain` cards remain uncropped and no longer fail on
  unrelated row diagnostics.
- Fixed the keyboard compatibility migration so it does not rewrite canonical
  root continuation anchors from relative to absolute URLs; static similar and
  hydrated broad cards now retain one identical `data-card-href`/anchor URL
  representation as well as one shared component behaviour.
- Fixed the Kaggle production-candidate Playwright bootstrap to install the
  pinned Chromium headless shell together with its Linux system dependencies;
  browser-launch failures now close the local fixture immediately instead of
  being masked by the outer five-minute release-gate timeout.
- Fixed the static-site outbox CAS-loss path so a deploy during an active
  Kaggle build logs the cached job id instead of triggering SQLAlchemy
  `MissingGreenlet` repeatedly and making `/healthz` unavailable.
- Fixed event-media deferred-pair convergence: an early/no-op media worker now
  re-arms exactly one durable job for the earliest future pair retry, without
  spending provider budget early or losing the quarantined review wake-up.
- Fixed the remaining mutable-source convergence edge: when one stable source
  poster hash yields a different immutable exact-v2 rendition, Smart Update now
  assigns a deterministic source+exact row identity instead of overwriting
  pixel-bound evidence or violating the per-event poster-hash constraint.
- Fixed repeated Smart Update source reconciliation so exact-v2/raw identity
  outranks mutable source hashes and weak URLs are used only for legacy rows;
  classified geometry no longer resets into a paid semantic-role loop. The
  static production desktop gate now accepts reasoned fail-closed `contain`
  when a responsive crop aspect is unknown and requires protected-region proof
  for every `cover`.
- Fixed Smart Update image geometry so managed posters use immutable exact-byte
  object paths, pixel changes invalidate stale face/value and crop evidence,
  final pair approval schedules enrichment, and transient semantic-role calls
  rotate through the normal key pool with bounded retries. Static export now
  exposes only exact-current geometry, and exact-ratio card crops preserve its
  protected regions or fail closed to `contain`. TelegramMonitor uses the same
  exact encoded identity, provider results are discarded on mid-call pixel
  drift, and per-event raw-SHA ownership is conflict-safe during retry/merge.
- Added the exact reviewed keyboard-navigation V7 router to every desktop event
  route in immutable noindex secret candidates: frozen prototype pages and the
  primary template share one lifecycle-managed implementation, while no lab
  route ships in production artifacts. Teardown restores pre-existing ARIA/title
  attributes, slow consent remains transition-owned, and there is no autofocus,
  mobile/root activation or remote shortcut collector.
- Fixed related/broad desktop discovery parity so both zones clone the same
  canonical `EventCard` markup and run inside the same discovery controller,
  keeping feedback attribution, share, rerank and keyboard focus semantics.
  Desktop-only broad hydration now retries after an in-flight mobile resize.
- Fixed recurring Fly root-overlay exhaustion around static builds: builder
  artifacts and working scratch now live under bounded persistent storage,
  recognized successful outputs are removed after durable receipts, and
  readiness/preflight independently prove `/data` capacity and real `/tmp`
  tempfile writability; capacity defers without consuming the finite build
  attempt budget, and runner output paths reject traversal and symlinks. Fully
  published video-render trees are removed only after assertion-validated
  terminal persistence, with startup reconciliation; publish-only and log
  download trees are also bounded and cleaned.
- Improved desktop-only Popular without changing its parallel mobile trees:
  already unavailable one-off events fail closed, repeating occurrences share
  one card with compact date context, the five evidence shelves deduplicate
  families page-wide, and a sixth `Вам может быть интересно` shelf appears only
  as an honest warm-profile 4+1 affinity/anti-bubble set.
- Fixed the shared static listing shell after a divergent integration dropped
  its design-system import and sticky header contract: Today, Tomorrow,
  Weekend and Popular now ship the same styled desktop surface, keep the real
  site header above discovery rails while scrolling, and fail preview checks
  if any listing route loses its compiled listing CSS again.
- Added mobile-only sticky context for Popular groups: the existing strong
  category heading compacts into a right-aligned, non-interactive label after
  it reaches the viewport, remains section-bounded, and refreshes across both
  density modes without changing desktop Popular geometry.
- Improved only mobile Popular context and scan hierarchy: density buttons and
  pinch now preserve the same viewed event, the existing mobile drawer replaces
  duplicate phone navigation, routes/cities collapse into light single rows,
  category boundaries become explicit, and measured 28/44px evidence spines
  improve compact packing without the vertical cost of universal under-photo
  metadata. Desktop Popular geometry remains unchanged.
- Improved only the mobile Popular density layer: reclaimed unused shell width
  so a majority of ranked events can pack two-up without smaller media, changed
  the compact pictogram to two tiles, and added a route-scoped pinch-in/out
  shortcut that mirrors the still-visible accessible density dock.
- Fixed mobile Popular density prototyping without regressing desktop: the
  large mode now renders the exact shared `EventCard split-actions` component,
  the compact mode uses an ordered intrinsic-width one/two-card wrap, and a
  full-viewport-width bottom dock switches only the active accessible tree;
  the prior equal two-column specimen remains a separate comparison URL.
- Changed the personal-exhibitions prototype to reuse one fail-closed curated
  venue/organizer medallion as a compact non-interactive seal over the photo
  deck, without adding logos to photo counts, paging or galleries and without
  manufacturing initials for uncovered venues. Ongoing and future opening
  dates now explicitly use `с`, while closing boundaries retain `до`.
- Removed the flickering visual toast from exhibition photo keyboard paging;
  page changes now debounce into a visually hidden live region, while the
  remaining action/undo toast uses a cinematic slide/fade and message
  crossfade instead of clearing and flashing.
- Fixed the personal-exhibitions long-running deck so fully dealt and near-stack
  cards always render their real exported media instead of becoming empty
  bordered planes after the third image; cumulative four-row disclosure,
  bounded reusable shells and viewport media unbinding still cap browser work.
- Changed the bulk new-exhibition reset from the misleading
  `Отметить просмотренными` to the secondary `Снять «новое» у всех`: it now
  clears only new indicators and the header badge, keeps cards and interests in
  place, gives explicit feedback and offers exact-state undo.
- Fixed static event detail parity so a one-photo Editorial page keeps the same
  CTA side-motion/docking state machine as a multi-photo page; the optional
  thumbnail rail no longer controls the page-family behavior.
- Fixed desktop broad discovery cards to reuse the canonical `EventCard`
  DOM/interaction contract instead of a handwritten runtime clone, while
  retaining the visibly separate, finite six-card anti-bubble section after
  explicitly similar events and leaving the established mobile surface intact.
- Fixed StaticSiteBuilder host reconciliation so a host-validated published run
  releases only its own active Kaggle leases, retries transient SQLite writer
  locks, and is replayed before the next Smart Update remote push; this prevents
  a missed terminal callback from causing TTL stalls and blocked duplicate
  kernels. Per-run status-ledger creation now applies the same bounded
  lock-only retry instead of failing a build after one `BEGIN IMMEDIATE` timeout.
  Rearming the exact active error job now preserves its recoverable remote
  handoff and immutable snapshot while merging new Smart Update effects. Kaggle
  callbacks now authenticate and write through fresh, bounded SQLite
  transactions so a stale shared connection cannot reject a valid new token.
  An exact active recovery row also runs before a newer pending coalesced
  follow-up instead of being incorrectly marked superseded.
- Fixed v13 event-page review regressions: crop-safe wide unknown visuals now
  use the horizontal detail family; Split CTA collapses both utilities before
  stacking and promotes calendar for free one-day events; gallery pointer CTA,
  hover arrows, focus and reduced-motion are hardened; both desktop continuation
  blocks share OCR-safe geometry and current-event-aware fatigue/diversity.
- Fixed secret-candidate pruning so every v13 CTA geometry fixture used by the
  public Playwright gate is retained and checked in the immutable candidate.
- Fixed desktop free-event CTA parity with mobile: an official source URL no
  longer displaces the primary `В календарь` action (event 6959 regression).
- Added a redacted static build diagnostics CLI and documented the one-build/
  two-artifact secret+stable architecture plus past-event/redirect/410 and
  manifest-bound test-prefix lifecycle policy.

- Fixed the static-site Kaggle kernel status-helper discovery for mounted
  private datasets, reconciled host-validated terminal results without faking a
  heartbeat, and restored the compact footer prompt's explicit `Поделитесь`.

### Changed
- **Personal exhibitions keyboard/tail V10**: keep the selected title focused
  across stable likes and real personalized reranks, skip no-op row re-appends
  and document-wide like transitions so an immediate physical-layout `→`
  reliably pages that row's deck; replace automatic full-tail expansion with
  an explicit native disclosure boundary and cumulative four-row batches, with
  viewport media unbinding and at most three real image planes per active tail
  deck; move desktop-only, footer-scoped physical `P/S` copy shortcuts and
  visible keycaps into the shared `ServiceShareAction` owner while leaving
  mobile free of keyboard affordances.
- **Personal exhibitions visual prototype**: replace its handwritten header
  with the shared base-aware static-site header and responsive new-exhibitions
  badge, including fluid tablet navigation and an `aria-current` shared mobile
  drawer; apply evidence-gated smart crop with wider named `W/L` previews for
  verified safe photos and edge-to-edge natural cards for protected documents;
  replace the fake reserved stack with real right-overlapping image cards whose
  `+N` means actual overflow, remove media letterboxing/padding, and make hover
  and keyboard focus purely halo/edge-light states without row, image, metadata
  or action movement; normalize desktop media into one adaptive column so every
  title starts on the same vertical, strengthen real right-edge deck depth with
  directional shadows/rims, and select the nearest named crop token so `4:3`
  photos remain exact `W` instead of being unnecessarily cut to `3:2`; let the
  fixed-width media deck grow with unusually tall desktop title rows, move the
  discussion marker into the reserved right aside, separate the date rail from
  the bordered card surface, add cache/error-safe image skeletons, and replace
  flat overflow with progressively smaller depth planes plus a gray image-free
  sixth layer while preserving zero hover geometry movement.
  Shorten and realign timeline connectors so they cannot cross date labels;
  make Up/Down establish a visible row selection from page, media or actions
  with native Enter detail navigation; confine rejected undo content to the
  bordered exhibition surface; remove keyboard chrome and photo-preview detours
  on mobile; and unify engagement into one canonical heart+aggregate action.
  Remove the parasitic desktop gallery-icon overlay while retaining gallery-on-media for
  plain desktop activation and native detail navigation on mobile; delete the
  invented numeric discussion/mention fixtures, show only exported share counts
  and a qualitative source-grounded `Обсуждают` reason, and compensate mobile
  row padding so lifecycle bullets sit exactly on the vertical spine. Make
  `L/X/G/F/A` physical-key commands work across Latin and Russian keyboard
  layouts; replace the discontinuous deck reserve with contact-connected,
  full-photo-readable right stacks; and add an experimental bounded desktop
  `←/→` group pager with seven reusable media shells, reversible history,
  compositor-only cinematic deal motion, resize cancellation and an instant
  reduced-motion path while retaining direct event navigation on mobile. Stop
  treating the first positive like as an exclusion filter: after three likes
  matching themes now only reorder their current bucket, while unrelated and
  unseen exhibitions stay visible; rebuild liked tags after unlike/reject.
  Backfill the terminal photo page with retained cards from the preceding batch,
  auto-expand the unique long-running tail on `ArrowDown`, and restore the
  production shared footer with footer-local keyboard behavior.

### Added
- **Desktop keyboard event-surfing prototype:** add one noindex event-detail lab
  for «Собака на сене» with a scoped current-event/related-card navigator,
  spatial arrow movement, native `Space` scrolling, contextual `L`/`K`/`S`
  actions, CTA-integrated shortcut badges, top-level photo arrows and an
  in-flow pre-footer quick-start section; remove the obstructive fixed help
  overlay and title-panel focus ring; add `ArrowDown` recovery after focus loss,
  `Escape`/`Enter` consent handling, native shortcut hover titles, adaptive CTA
  badges and inline `P`/`S` service-copy hints; in V4 add green saved-calendar
  and red consent-replayed like states, deterministic desktop event-link copy
  with an auto-dismissing toast, `ArrowUp` fullscreen gallery entry,
  `Enter`/`Space` activation of its final related-event slide, and Russian-layout
  physical footer copy shortcuts; in V5 extend the shared component to the
  Split 6408 and one-image Editorial 6593 fixtures, preserve ordinary single-Down
  scrolling with released double-Down acceleration, return first-row Up to the
  true event top without held-repeat gallery chaining, add roomy related-card K
  hints, compact description/poster copy controls, situational teaching, and a
  35-day daily-deduped local shortcut-fact ledger with per-action mastery plus a
  consent-gated minimal collector event; add an exact two-object builder and a
  parameterized dual-fixture Playwright gate; in V6 restore the logical keyboard
  owner after gallery/consent Escape/accept (including a lazy-created focused
  consent dialog), latch each physical arrow until keyup and use one controlled
  single-Down step to eliminate dropped/cascading motion, bridge the related grid into the hydrated
  six-card `Ещё события` continuation with the same Enter/L/K/S/Escape and K
  hints, add scoped event-poster `P`, canonicalize dynamic continuation links,
  and rewrite the teaching block with explicit action names; in V7 close the
  active gallery with an isolated `ArrowDown` gesture and recover `L` from lost
  document focus only with managed surface/card provenance and logical ownership;
  production event
  routes, remote telemetry and mobile behavior remain unchanged.
- **Keyboard interface navigation skill:** add the reusable project
  `.codex/skills/keyboard-interface-navigation` workflow for scoped command
  routing, physical key codes, modal focus restoration, dynamic card graphs,
  repeat latches, accessible shortcut discovery, privacy-minimal daily facts
  and cross-input/browser acceptance.
- **Personal exhibitions product prototype**: add a separate dark timeline
  `/lab/exhibitions-personal/` route with a hard-pinned new-exhibition inbox,
  `Для меня` before `Все`, local like/not-interested/undo interest shaping,
  source-interest/discussion and ending-soon reasons, a collapsed old long-run
  tail, accessible photo dialog, notification-state demo, responsive layouts
  and keyboard-first list navigation; production `/vystavki/` remains unchanged.
- **Canonical static preproduction review routing**: persist the latest fully
  checked immutable noindex candidate as a hash-bound internal SQLite receipt,
  expose one fail-closed resolver to bot/operator link-producing paths, preserve
  the previous review target across failed, unchanged/no-op and artifact-only
  runs, and reject Kaggle results unless the accepted template matrix plus all
  candidate noindex/no-referrer/prefix/root-isolation checks are complete;
  production root/current/stable ICS remain untouched.
- **Accepted static service footer**: roll the owner-approved compact graphite
  footer out through the shared static layout, with a cohesive branded
  service-share surface, one partnership link, reserved non-broken legal slots,
  accessible social/contact controls and the official coloured MAX mark; keep
  the secret lab route only as a regression specimen.
- **Bounded desktop event continuation**: after `Смотрите дальше`, render exactly
  six deduplicated/diverse cards, using local personalization only for a mature
  profile and an honestly labelled popular/recency fallback otherwise; omit
  load-more/infinite-scroll and end with `Все анонсы` while preserving the
  established mobile discovery continuation.
- **Static build idempotency and crash adoption**: add a Kaliningrad-date public
  projection fingerprint, durable SQLite single-flight/history, one coalesced
  follow-up, unchanged-input no-op, audited operator force and exact Kaggle
  dataset/output adoption after a Fly waiter crash before any replacement push.
- **Typed event image fallbacks**: add supplied presentation-only symphonic and
  lecture artwork plus a read-only no-image reason/type inventory without
  polluting canonical media, gallery, Open Graph, JSON-LD or share payloads.
- **Static event-page secret release pipeline**: add effect-only 15-minute Smart
  Update coalescing, exactly-one running-build follow-up, durable manual requests,
  immutable SQLite backup manifests, checked full-catalog production and noindex
  secret-candidate Kaggle artifacts, and a create-only prefix publisher that can
  never address root/current/stable-ICS keys.
- **Transport timetable A/B/C**: add three source-parity KAUP timetable
  treatments, stable browser-subject SHA-256 allocation, QA/focus/live controls,
  consent-gated exposure/action RPC contracts and fail-closed Supabase migration;
  production root defaults to the unchanged baseline.
- **Static event-page release plan and acceptance routing**: added one current main-based production readiness ledger, a dependency-ordered top-five non-UI backlog, explicit production-profile/manifest/rollback gates, a 10-day event-detail Telegraph coexistence state machine, and a routed scenario inventory with recent-change and cutover regression IDs.

### Fixed
- **Expiry-proof live CTA acceptance:** retain the frozen Split phone-CTA
  specimen alongside the Editorial footer/CTA specimen in every immutable
  secret candidate, and point the FHD/125%-equivalent Playwright gate at those
  routes instead of elapsed event URLs that can legitimately return 404.
- **Static snapshot volume retention**: delete immutable SQLite snapshot pairs
  after every terminal Smart Update/Kaggle handoff, clean them after recovered
  runs, and prune crash leftovers before a new build while preserving the exact
  durable active handoff plus one newest terminal diagnostic pair. This prevents
  failed candidate retries from crossing the Fly `/data` critical health floor;
  pass candidate tokens with argparse's equals form so a valid base64url token
  beginning with `-` cannot trigger four deterministic retry snapshots.
- **Static footer candidate fixture**: make the retained footer regression
  specimen use frozen desktop event `5658` instead of active-catalog-only event
  `6589`, so normal event expiry cannot abort a Smart Update/Kaggle production
  candidate before the global footer contract is checked.
- **Static production media gate after canonical repair**: keep event `5756`
  in the accepted Editorial family when Smart Update changes its primary from
  a non-identity document to a resolution-constrained horizontal event photo;
  a stronger classified horizontal photo from the same event is promoted,
  while portrait/square routing remains unchanged.
- **Static candidate acceptance gates**: align the retained footer specimen
  checker with the globally accepted `service-v1` marker, update the desktop
  `5756` contract to its incident-required source-consistent Editorial route,
  and rank immature desktop continuation by a real upcoming-date proximity
  signal instead of the catalog's intentionally neutral static score.
- **Desktop portrait event CTA regression**: route action geometry from the
  resolved Split/Editorial media family instead of a viewport guess, restoring
  the compact one-row admission/primary/calendar-share-like panel across real
  portrait specimens while retaining the wide-photo Editorial three-row card
  with its utility controls on the bottom row; add executable Playwright
  geometry checks at the `1536×864` FHD/125%-equivalent viewport.
- **Static event desktop media polish**: expose venue-medallion rings and
  shadows beyond the title token-row bounds without changing the single-venue
  fail-closed identity gate, and reserve server-rendered `Смотрите дальше`
  skeleton geometry until every related image loads or fails while preserving
  alt text, media crop/quality rules and the mobile renderer.
- **Static footer prototype polish**: replace the oversized share split-card
  with an `84px` desktop / compact stacked mobile inline bar while preserving
  two desktop intents, one mobile system-share intent and `44px+` controls; use
  the official colored MAX mark on the graphite footer.
- **Static-site Kaggle runner shutdown**: close the short-lived status-ledger
  `Database` after creating the callback dataset so its non-daemon `aiosqlite`
  worker cannot hold a completed runner at interpreter shutdown and strand the
  durable Smart Update build claim before secret-candidate publication.
- **Static event v12 fidelity**: reproduce the accepted Telegram transport
  A/B/C hierarchy and arm-specific copy with shared icons and `на Кауп`
  grammar; retain one secret-only noindex transport specimen with desktop and
  mobile forced-arm review, freeze accepted examples so expired events cannot
  break a later full-catalog build, restore the
  invariant desktop calendar/share/like CTA row, use the branded footer prompt
  `Понравились Анонсы? Поделитесь`, and cap venue-brand medallions at one with
  fail-closed structured-evidence conflicts.
- **Rachmaninoff duplicate recurrence (`6774→2884`)**: restore the established
  official-ticket survivor, merge official/teaser sources into it, tombstone the
  later duplicate, remove duplicate Telegram/VK publications and redirect its
  Telegraph page; keep the survivor's verified 28 August, 20:00, Cathedral/Kant
  location and festival identity.
- **Static event v11 review regressions (INC-2026-07-16/18)**: apply one
  quality-admitted photo set to desktop and mobile while preserving weak-only
  fallbacks, route a lone low-resolution portrait to a source-size bounded
  contain hero/viewer on both responsive surfaces,
  preserve stored OCR classification and prefer event-local classified media,
  project exact structured occurrence content when a merged aggregate is
  contradictory, and make editorial leads sentence-safe; restore the accepted
  KAUP A/B/C treatments with departure-board fallback instead of the rejected
  compact list and describe the official transfer as a bus or minibus.
- **Dramatic Theatre occurrence identity (INC-2026-07-18)**: add an exact
  `14:30` tour versus `18:00` performance replay and a narrow structural veto
  requiring unrelated title/type plus two conflicting explicit times without a
  strong shared identity anchor; preserve same-event, shared-ticket, missing-time
  and legitimate multi-session positive controls. Production remains in shadow
  pending the documented human precision audit before enforce.
- **Popular metrics postponed-VK import outage (INC-2026-07-18)**: reject
  future-dated postponed rows returned by `wall.getById` as not-yet-public and
  continue bounded wall resolution, preventing one scheduled post from
  rejecting an otherwise complete Telegram/VK metrics batch.
- **CherryFlash multi-day Stories outage (INC-2026-07-18)**: ship the approved
  guide True3D renderer in every per-session Kaggle bundle and require the exact
  `cherryflash_full_final.mp4` product artifact, preventing failed notebooks
  with only an intro approval video from being marked `PUBLISHED_TEST`.
- **VK captcha publication cadence (INC-2026-07-18)**: replace indefinite
  unscoped JobOutbox pauses with persisted captcha cohorts, block new VK work
  from hammering a cached challenge, harmlessly probe and pace cohort recovery,
  preserve historical/manual paused rows, and stop retrying expired/deleted
  `wall.edit` targets indefinitely.
- **Static Smart Update template parity (INC-2026-07-16)**: integrate the
  accepted v11 event-detail implementation into the automatic Kaggle source,
  pin `static-event-detail-v11` plus its accepted source SHA in every generated
  page and release manifest, and fail preview/production/secret checks unless
  the complete horizontal, OCR-companion, document, portrait-series and
  quality-fallback matrix is rendered by the accepted family router; identify
  real-event acceptance specimens by stable event id instead of mutable slug,
  and keep the fullscreen gallery brand link on the active site profile instead
  of leaking production users into `__preview`; action panels now switch to the
  stacked layout from their measured component geometry instead of a viewport
  guess, preventing the split portrait family from overflowing at 1366px; the
  Kaggle production-profile template gate now ignores an ambient legacy
  `PREVIEW_BUILD_ID` and checks the root-form artifact.
- **Secret candidate Astro assets**: keep candidate CSS/JS under the immutable
  bearer prefix and resolve `{buildId}` for production asset templates; release
  checks now reject unresolved or external candidate `_astro` references.
- **Static event occurrence graph**: filter exported `other_date_ids` to mutual
  links inside the eligible immutable catalog, so past/ineligible occurrences
  cannot create dangling production-manifest edges.
- **VK auto-import provider-quota false reject (INC-2026-07-17)**: allocate
  Smart Update requests across the registered KEY1–KEY5 normal pool from the
  first reserve and rotate to another pool member on provider-side `429`
  without waiting or changing models, while keeping unpooled and explicit key
  scopes fail-fast.
- **Telegram source medallions (INC-2026-07-17)**: exclude `MEOW Афиша`
  and every other source/aggregator-channel identity from `@kldevents`
  graphical-medallion strips while retaining source-grounded organizer, venue,
  festival, program and Pushkin-card marks; the MEOW badge remains available on
  static event-detail pages only.
- **KAUP boarding origin**: calculate route 119 guidance from
  `Калининград-Северный` when the trip calls there, while retaining the terminal
  departure as source provenance instead of sending the visitor to the terminal.
- **Smart Update image geometry queue starvation**: let the independent Gemma
  geometry stage proceed when the earlier semantic-role stage remains pending
  because its separate daily budget is exhausted.

### Changed
- **Mobile calendar/Search v23 research:** restored the proven v58 Astro Search
  with a separate progress submit and canonical large `EventCard` results,
  replaced the fake v22 Search with honest static query-learning links, added a
  factual `Уже началось` treatment and future-timed autoscroll for Today,
  restored Orpheus's end-of-rail future-date recap, and replaced the broken
  sticky date/count/city wrapping with one scoped two-row hierarchy. The final
  mobile shell now removes the clipped horizontal header nav, shares the
  four-item calendar/Search bottom dock, and re-materializes relative static
  collections against an explicit visible reference date so `ближайшие
  выходные` cannot hand off a past-weekend card.
- **Mobile calendar/search v22 research contract:** make the slower
  resize-stable, directionally monotonic right-corner parallax the primary
  mobile calendar variant; restore a verified `visual_only` horizontal `5:4`
  crop for event `6764` without weakening unknown/OCR fail-closed behavior;
  allow the date-list time block to show the next explicit occurrence; and
  define `/poisk/` point-of-intent auth plus a visibly simulated, centrally
  curated query cloud. Yandex remains the only active production auth provider;
  the email flow in this prototype is explicitly research-only.
- **Static-site documentation and E2E index**: linked the event-page release/test contracts from canonical feature/docs routing, distinguished preview component checks, mocked Playwright demo tests and draft Gherkin from missing production E2E, and replaced the open-ended one-month Telegraph wording with a D0-to-D10 cutover contract that preserves legacy URLs and keeps aggregate Telegraph surfaces separate.
- **Smart Update image geometry crowd bound**: cap geometry responses at the 25
  largest/clearest faces so crowd images keep crop-relevant boxes without
  truncating the structured JSON at the bounded 768-token output ceiling.
- **Smart Update image geometry deadline**: raise the single-attempt hosted
  vision deadline from 45 to 90 seconds while keeping retries durable and paced
  outside the item call, avoiding false failures without introducing bursts.
- **Interest clubs / production rollout**: enabled the independently reversible relation pipeline, static projection and public club routes for the owner-approved 2026-07-17 rollout; the release runbook records the main-reachable SHA, additive database bootstrap, checked static build/publication and rollback evidence.

### Added
- **Smart Update image geometry**: add an asynchronous, content-addressed
  `gemma-4-31b-it` stage that stores normalized face bboxes and a viewer-value
  region for event images, plus a resumable externally paced backfill,
  fingerprint-guarded import and visual contact-sheet QA.
- **Static listing visual lab skill**: add a production-media-first workflow and reusable audit/contact-sheet/browser utilities for real-image Home, For You, Popular and compact-list card prototypes, including OCR/crop/overlay gates and independent agy formation plus validation.

### Changed
- **Google AI key allocation**: add a fail-closed normal rotating key pool,
  distinct from emergency overflow, and isolate image geometry on KEY4+KEY5 from
  its first reservation with feature caps that do not assume per-key project quota.
- **Interest clubs / gated implementation RC**: added additive versioned SQLite identity/relation/evaluation tables, an explicit shadow-only reviewed-fixture importer, bounded split-lane `gemma-4-31b-it` verification through the existing limiter with exact-quote validation and no Lite positive fallback, a default-off nonblocking Smart Update handoff, and a fail-closed `interest-clubs-static-v1` projection with gated `/kluby-po-interesam/` index/detail pages, recurrence/freshness filters, navigation, sitemap, SEO and a11y contracts. Production migrations, flags, Smart Update runtime and public promotion remain unchanged.
- **Static listing visual lab acceptance**: add production p95/p99/max title stress tests, a visible `browse_title`/canonical-title contract, rounded edge-to-edge desktop media, finite crop-safe photo aspect tokens, fail-closed OCR/unknown/low-res handling, curated-only Bento, and separate mobile linear-feed evaluation.
- **Static listing visual lab workflow**: define the 20–30-card personalization target as a cumulative cross-surface journey budget with success by touch 30, and require every visual proposal to carry a visible stable ID/name through screenshots, filenames, captions and acceptance tables.
- **Popular feed / all owned channels and compact VK resolution**: connected the
  exact single-event repost ledger for the second managed VK community
  `231828790`, moved postponed-to-live VK resolution into the existing Kaggle
  batch with Fly-side evidence revalidation, added atomic per-slot dispatch and
  exact result coverage, cleaned temporary datasets on failed launches, and
  collapsed all four managed TG/VK surfaces into one max-based owned family so
  internal reposts improve but never double-count ranking; storage remains four
  age buckets per post under the rolling metrics retention.
- **Interest clubs / known-club LLM stand**: expanded the controlled real-post matcher fixture to 48 event/candidate pairs, split canonical source and name-only organizer checks into 162/172-character Gemma prompts, fail-closed 17 no-identity candidates without provider calls, and recorded 22/24 accepted positives, zero unsafe false positives, 46/48 safe decisions, 12/12 stable hard-case repeats and 55/55 Supabase reserve/mark/finalize paths; the Lite shadow retained false positives and its final rerun was correctly blocked at the default lane's 450 RPD, so Lite remains deferred/review-only.
- **Interest clubs / R0 catalog audit**: delivered a production read-only past/future audit with 52 reviewed candidate clusters (20 confirmed, 14 probable, 8 needs-evidence, 10 rejected), 203 unique accepted/probable canonical events, an independently frozen discovery-only time-split proxy, scope/leakage assertions, live Gemini sidecar coverage check, BGE-M3 feasibility gate, and a minimal public-source review fixture; completeness, production/UI/architecture remain blocked on owner review and a paired BGE/Gemini benchmark.
- **Interest clubs / research handoff**: added the research-first contract, clean feature branch, reproducible past/future catalog-audit prompt, evidence/count/time-split requirements, BGE-on-Kaggle-CPU comparison gate, ecological storage constraints, and an explicit stop before production implementation.
- **Popular feed / thin-bot collection boundary**: moved scheduled Telegram and
  VK metric API reads into one private Kaggle CPU batch with exact-ID manifests,
  split encrypted secrets, human-like sequential Telegram pacing, status/resource
  leases and a strictly validated Fly-side import; the bot no longer performs
  scheduled provider reads locally.
- **Telegram event graphical medallions (INC-2026-07-15)**: moved curated organizer/venue/festival/source/program/Pushkin identities from delayed custom-emoji mosaics into a deterministic `1300×330` bottom strip in Bot API RichMessage, versioned publication hashes with asset digests, preserved every approved poster and calendar button, edit existing RichMessages in place, skip stale emoji-editor jobs after migration, and keep legacy albums intact unless their complete message-id ledger is available for an audited replacement.
- **Event age-rating acceptance and source repair**: distinguish terminal-state completeness from the owner's literal 100% numeric fill-rate gate; the full 291-event sweep plus source-by-source repair ended with 64 declared, 11 assessed-only and 216 terminal nonnumeric outcomes, including correction of two live BGE/source disagreements, so the approved high-confidence cascade is not described as completion of no-missing calibration.
- **Kaggle run status isolation**: preserve a hash of the complete run id in every status-dataset slug, preventing concurrent/retried runs with the same long prefix from versioning one shared callback config and corrupting each other's ledger heartbeats.

- **Static event desktop phone CTA restoration (INC-2026-07-16)**: restored the established branded primary action for phone-only booking: it initially says `Показать телефон` with a copy icon, then reveals and copies the normalized number in one click with non-shifting toast/live feedback, while preserving the icon-only calendar and action-row geometry.
- **Static event carousel contract (INC-2026-07-16)**: restored bounded `cover` scaling/crop for wide `visual_only` event-detail photos even while media-role enrichment is pending, retained `contain` for OCR/documents, and added a named real-event height-fit multi-photo carousel example for vertical series with quality-filter disclosure.
- **Static event v10 product/system correction (INC-2026-07-16)**: flattened the KAUP journey into concise transfer/bus/walk/warning/car rows with icon-only map actions while retaining North-derived departure and arrival math; replaced the desktop phone glyph/helper text with a standard-size number and shared fixed copy→check action, coordinated with the parallel design-system catalog.
- **Static event bus preferred boarding (INC-2026-07-16)**: restored the reviewed rule that Romanovo buses serving `Северный вокзал` are planned from that stop, preserving official terminal timetable values as provenance while deriving estimated North departures at `terminal + 15 minutes` and keeping downstream Romanovo/venue arrival estimates invariant.
- **Static mobile event routing (INC-2026-07-16)**: scope personal-feed caches to the current production/preview base and rebase same-site event, absolute/share and local-calendar paths from cached discovery/search manifests before rendering, so mobile exploration cannot fall back to an older preview UI while genuine external ticket links remain unchanged.
- **Static KAUP mobile handoff (INC-2026-07-16)**: carried the accepted factual KAUP journey into the phone event page as a flat compact block after `Коротко`, keeping origin → departures → Romanovo walk → return warning → car visible while folding only official-transfer boarding fine print into a native disclosure.
- **Static desktop KAUP/telephone acceptance correction (INC-2026-07-16)**: flattened the KAUP travel block into an explicit origin → bus timetable → Romanovo-to-venue walk → return warning → car flow with standard mode/location icons and no raw-coordinate pseudo-map, and made desktop phone actions a strict one-row geometry whose calendar is icon-only and whose copy confirmation cannot shift layout.
- **Static desktop event product polish (INC-2026-07-16)**: separated the KAUP stop-to-venue walking route from the Kaliningrad car route, added venue-access time to exact-duration return-train selection, quality-filtered the efficient multi-portrait viewer with an honest fallback/disclosure, and made phone action panels component-responsive so adaptive calendar copy cannot force overflow; mobile rendering remains unchanged.
- **Static event discovery/personalization v5 vector catalog (INC-2026-07-16)**: replaced the temporary sparse continuation catalog with a complete `303`-event Supabase pgvector/HNSW export (`40` candidates per event, no underfilled chains), rebuilt and publicly verified the immutable noindex preview without promoting the production root.
- **Static event discovery/personalization v4 (INC-2026-07-16)**: restored the accepted Dramatic Theatre medallion, made only the desktop secondary calendar label adapt to bounded recent local use, added a lazy separate `Для вас` continuation after contextual `Смотрите дальше` with strict dedup/diversity and a 20–30-card product budget, reserved dynamic-card media geometry with shimmer/error fallback, added desktop gallery parity for the terminal related-event slide, and aligned the Supabase `event_search_documents` projection with canonical age-rating fields so full-catalog vector sync no longer fails on PostgREST schema drift.
- **Static event pages / production v3 secondary-surface recovery (INC-2026-07-15)**: integrated the exact accepted mobile V8 implementation from `fd8766b1` into all `282` future/ongoing event routes, normalized every desktop `Смотрите дальше` row without fields (non-OCR always cover; OCR/document cover only within a measured `20%` crop budget), restored the Lastochka illustration at real desktop/mobile transport widths, added corpus-wide generated-page regression gates and publicly verified the replacement noindex preview `preview-20260715t-production-mobile-v8-related-transport-v3` without promoting the production root.
- **Static event pages / replacement production-integration preview**: rejected the legacy-DOM v1 desktop candidate, mounted the exact accepted Continuous Editorial/Split component on all `282` generated desktop event routes through a geometry/semantic-state router, preserved mobile v4 as a separate unchanged breakpoint surface, kept rail/bus transport additive inside the accepted long reading flow, and publicly verified the replacement with a `12/12` viewport matrix plus exact interaction checks without promoting the production root.
- **Static-site Smart Update debounce**: preserve one coalesced 15-minute follow-up build when new event updates arrive during an immutable running build, use the task-specific long runtime for stale-owner recovery instead of the obsolete ten-minute constant, and stage the Fly full-catalog pgvector/Kaggle builder enablement for activation with this branch's deploy.
- **Static preview retention**: removed only 19 unreferenced pre-July preview prefixes (`1783` objects, `174481334` bytes), retaining documentation-linked milestones, every July review build, the current integration prefix, stable `/p/` media and stable `/ics/` calendars.
- **Static event pages / desktop v14 delivery and release boundary**: delayed Continuous Editorial CTA release until its visual bottom reaches the continuation section with the accepted safe gap, corrected responsive rail `sizes`, activated only the visible thumbnail subset, and retained independent immutable CDN WebP thumbnails after measured sprite comparison and Gemini Pro review; mobile event composition and motion remain unchanged.
- **Static footer / service share integration**: integrated the approved footer-only KenigEvents share action from the PR #44 line without changing the accepted header: one native mobile share action and separate desktop image-only / text+canonical-link clipboard intents, backed by the versioned validated service card manifest; preview publication is now prefix-only, dry-runnable, MIME-correct and no longer mirrors stable `/ics/*` objects.
- **Static event pages / desktop v13 final media polish**: made Continuous Editorial autorotation start/resume after ten idle seconds with staged decoded-only preloading, an eight-second dwell and a calm 1.5-second cross-dissolve, centered the responsive Split preview subset, fixed exact poster gallery opening, restored the Кауп venue-brand medallion, and added event date/time to the efficient desktop viewer without changing mobile layout or motion.
- **Static event mobile UI review v4**: preserved the accepted weekday/date/time hierarchy, restored a clipped no-zoom OCR poster parallax without transform-created layout air, simplified selected-like feedback to terracotta fill plus a white solid heart, and added explicit spacing between the hero/context and context/prose information surfaces.
- **Task-channel execution + static event mobile UI review v3**: task/acceptance topics now require a complete feedback→implementation→QA→preview→single-handoff iteration instead of acknowledgement-only terminal turns; the new isolated mobile candidate adds an unmistakable selected-like state, larger secondary icons, container-aware single-label actions, weekday-first date/time hierarchy and removes the no-zoom OCR poster-parallax gap.
- **Static event mobile UI review v2**: added an accepted-candidate pass that corrects the 12px full-bleed hero offset, strengthens mobile date/time hierarchy, renders the misclassified text poster without photo-cover zoom, and uses a server-deterministic compact action label below 380px.
- **Static event pages / desktop v12 header and media motion**: unified noindex desktop sticky/parallax coordinates on the measured `57px` approved header, removed the legacy grey gap/text leak, aligned the `240×88` brand tag to a bounded viewport gutter, switched the OCR companion background to Continuous Editorial motion, added decoded-only hero autorotation after ten seconds, and moved Garage/Split/companion rails to independent CDN `256/512` WebP derivatives without changing mobile behavior.
- **Static event pages / desktop v11 acceptance restoration**: restored the three agreed desktop-only laboratory compositions (continuous editorial photo, low-resolution multi-photo split and arriving OCR companion) on the approved shared header/favicon base, corrected grouped backward gallery navigation, enforced field-free cover for related photos and a measured `<=20%` crop budget only for excessively portrait OCR posters, and left production event/mobile templates unchanged.
- **KОНБ CherryFlash VK fanout**: keep the direct `konb39` VK community story but stop publishing the KОНБ video announcement as a VK wall post; the Telegram channel story remains unchanged and both story targets stay best-effort.
- **Event age-rating semantics and LLM budget**: piggyback a strict evidence-grounded age decision on existing Smart Update facts/create/merge calls with zero additional requests per event, keep automatic assessments internal by default, and fail unresolved source conflicts closed instead of choosing a numeric maximum.
- **Event age-rating CPU batches**: coalesce missing/stale events for 25 minutes into one Kaggle CPU BGE run, put approved poster OCR title/body ahead of prose, persist terminal assessment/OCR states, reject stale or ungated imports, and replace manual classifier approval with hash-bound automatic official-holdout quality gates.
- **Fly volume availability (INC-2026-07-15)**: provisioned production `/data` from 1 GiB to 2 GiB after the free-space readiness floor made `/healthz` critical, and added bounded `80%` automatic growth in 1 GiB increments up to 3 GiB while retaining the existing log, snapshot and disk-hygiene contracts.
- **Static event pages / production desktop integration**: promoted the continuous Editorial desktop event composition with a full reading-shell boundary, delayed/sticky CTA and media rail, strict full-ratio poster companion, grouped multi-portrait viewer navigation, graphite continuation cards, and width-fit/vertical-only document normalization while leaving the established mobile event composition unchanged.
- **Static preview staging**: replace the cross-filesystem temporary preview copy with same-filesystem atomic renames, preventing long builds from duplicating the complete output tree under `/tmp` and exhausting the builder disk.
- **Static site identity / shared announcement lockup**: adopted the agreed `240×88` desktop and `128×96` mobile `AnnouncementsLockup`, right-aligned desktop menu, exact-listing-only active state and the transparent terracotta wide-«о» favicon; event details no longer select a listing item.
- **Site identity / VK 152-FZ storage correction**: moved the post-release VK challenge, verified identity, purpose consent and eligible friend-edge source of truth from Supabase to an isolated Managed Service for YDB personal-data contour in `ru-central1`; Supabase/YDB analytics receive no stable VK/friend subject, and the docs now distinguish Russian data-localization infrastructure from complete legal/organizational compliance.
- **Guide media volume retention (INC-2026-07-13)**: add DB-aware pre/post-import pruning for old unprotected guide media and generated carousel caches, preserve current/future/recent/current-digest assets, heal only proven stale aligned JSON references, and enforce bounded production targets without following symlinks or deleting outside the store.
- **Guide monitoring recovery-store budget (INC-2026-07-13)**: tighten the existing persistent Kaggle-results guard in production to two runs, 128 MiB and a 350 MiB volume free-space target, while always excluding the bundle currently being persisted.
- **Production observability / bounded runtime logs (INC-2026-07-13)**: re-enable the persistent Fly runtime mirror with 8 MiB size rotation, a 64 MiB hard log budget, up to 48-hour rotated retention and a 256 MiB volume free-space floor, so daily incident/E2E evidence remains available without allowing logs to exhaust SQLite storage. `/healthz` now exposes volume usage and fails at the same 256 MiB critical floor.
- **Production event quality repair (INC-2026-07-12)**: repaired the Autoretro 18 July Янтарный event across canonical DB, Telegram, VK, Telegraph and both vector documents; source-adjudicated and repaired/tombstoned the additional duplicate, period, location, roundup-bleed and non-event rows found by the complete `326/326` current/future audit; vector catch-up `ops_run=3655` completed with no call-cap remainder.
- **Email / live Postbox worker release**: deployed Fly worker/monitor release `1627` from `origin/main@ca2b24f9`, provisioned isolated sender and DLQ-reader credentials in deletion-protected Lockbox/Fly secrets, proved one real worker request through authenticated `Send`/`Delivery`, exercised alerting plus five-item DLQ replay/cleanup and an automatic YDS trigger probe, and retained all database send switches off pending event producers and cross-provider placement warm-up.
- **Email / Yandex authorized key compatibility**: accept the current `yc iam key create` key-ID warning preamble only when it matches the JSON key id, strip it before PS256 signing, and reject mismatched preambles.
- **Email / transactional Postbox worker**: added a transactional-only Supabase claim/recovery/preflight/health RPC boundary, a Fly scheduler worker with short-lived service-account IAM tokens and ambiguity quarantine, plus PII-free outbox/DLQ monitoring with cooldown-bound Telegram superadmin alerts; recommendation/NotiSend rows remain unreachable from this worker.
- **Email / live Postbox feedback release**: applied the correlated V2 RPC after backup, provisioned isolated zero-provisioned serverless YDB/YDS/Function/Lockbox/YMQ-DLQ resources, enabled the complete nine-type Postbox destination, and proved real Send/Delivery, duplicate idempotency, scoped suppression fixtures, six-attempt failure-to-DLQ, controlled replay, empty-DLQ cleanup and destination rollback while leaving all application send switches off.
- **Email / Postbox event observability**: emit bounded single-line structured stdout records so event hashes, outcomes and stable error codes reach the isolated Cloud Logging group without recipient or message content, following the Yandex Python runtime contract rather than ineffective `basicConfig()` root-logger changes.
- **Email / Postbox feedback boundary**: added an IAM-authenticated YDS consumer and message-correlated Supabase V2 RPC for at-least-once delivery events, idempotent status transitions and bounce/complaint/unsubscribe suppression; added the isolated serverless YDB/YDS/Function/DLQ desired state while keeping application sending disabled until the live complete-event-type gate and canaries pass.
- **Email / operator acceptance**: recorded owner confirmation that the single `info@kenigevents.ru` SpaceWeb canary arrived at `info@kgd80.ru`, and accepted the temporary NotiSend key-exposure risk without rotation while keeping recommendation sending disabled.
- **Email infrastructure / release follow-up**: confirmed NotiSend API activation on the unchanged free 200-contact plan while keeping recommendations disabled pending support-led key reissue after diagnostic exposure; proved Postbox SPF, both DKIM signatures and DMARC pass despite an unexplained single SpaceWeb Spam placement; and submitted exactly one `info@kenigevents.ru` SpaceWeb webmail canary with a retained Sent copy and no sender-side bounce, leaving recipient-side kgd80 header/placement inspection as the final manual acceptance.
- **Email infrastructure / live foundation**: provisioned the retained SpaceWeb `info@`/`dmarc@` mailboxes and aligned MX/SPF/DKIM/DMARC without moving Yandex DNS, verified the `kenigevents.ru` Postbox identity, added isolated KMS/Lockbox/Object Storage/YMQ/Function infrastructure, and replaced the unsafe mutually-exclusive SpaceWeb forwarding assumption with a read-only UID-cursor IMAP collector while retaining direct Mail Trigger canaries.
- **Personalization Supabase / migration history**: assigned unique CLI-compatible versions to legacy duplicate migration filenames, qualified the Smart Update vector signature with `extensions.vector`, reconciled the live migration ledger only after backup/semantic DDL hash audit and clean PostgreSQL 17+pgvector replay, then applied the disabled-by-default email control plane and metadata-only inbound receipt RPC.
- **Email infrastructure / release architecture**: assigned SpaceWeb to the retained human/inbound mailbox, Yandex serverless Functions/YMQ to the automated copy (read-only IMAP in production, direct Mail Trigger for canaries), Postbox to transactional mail only and NotiSend to personal recommendations only; kept Supabase as the consent/suppression/outbox authority and YDB analytics-only, preserved the exactly-three-events plus published-personal-page contract, and capped launch admission at 200 actively consented recommendation users with no Postbox overflow fallback.
- **Static personal announcements / release documentation**: established canonical F1–F17 feature homes and routing, fixed Smart Update quality ownership, and accepted Supabase/Postgres as the single user/profile and email control-plane owner while limiting YDB to analytics/history and the independent comment-feedback sidecar.
- **Social links / Max public channel**: updated the shared «Полюбить Калининград Анонсы» Max URL to the public channel `https://max.ru/channel_kenigevents` across Telegraph footers, the static-site footer/checks and related publishing docs/tests; legacy join-footers remain recognized for idempotent cleanup.
- CherryFlash guide-excursion promo now uses the agreed `true3d-v4-approved-2026-07-11` Blender renderer from `scripts/render_cherryflash_guide_true3d_v4.py` inside production `render_cherryflash_full.py`, preserving month-text dates such as `10 июля 16:00` and the approved SVG icon/avatar/CTA composition instead of a reimplemented approximation.

### Added
- **Static event mobile UI review lab**: added a noindex 2×2 prototype matrix for current/open editorial prose and current/grouped secondary actions across photo, free-like and OCR-poster events, while explicitly preserving the fixed brand tag, media policy, discovery polarity and sticky CTA.

- **Popular feed / dedicated human-like Telegram reader**: the batch collector
  now accepts only `TELEGRAM_AUTH_BUNDLE_CHECK_POPULAR`, reads exact event
  announcements from `@kldevents` and ledger-backed event forwards from
  `@kenigevents` in sequential jittered batches, and persists an auditable
  publication kind while structurally excluding digests, polls, replies and
  arbitrary channel messages.

- **Static popular feed / batch social metrics**: added one feature-gated
  platform-batched collector for own and already-known VK/Telegram publications,
  four compact `1h/6h/24h/72h` snapshots, postponed-to-live VK resolution,
  dedicated-session-only Telegram transport, and explainable popular-feed reason
  badges without per-publication scheduler jobs.

- **Event age-rating data path**: added declared/assessed canonical fields and migration, parser/Universal Festival preservation, declared-only static/vector projections, a hash-guarded resumable backfill, golden evaluator, and a CPU-only Kaggle BGE dual-head shadow worker using the existing status/heartbeat framework.
- **Event age-rating automatic calibration**: added leakage-masked source-declared corpus building, Kaggle event-vector export, deterministic dual-head fitting and an automatic fail-closed evaluation manifest; AI-consensus silver is training-only and no human approval is required.

- **Event media / semantic roles and responsive derivatives**: added LLM-first fail-closed classification for real event posters versus photos, attendee information, schedules, wayfinding and brand documents; added content-addressed 256/512 WebP derivatives, focal/crop evidence fields, an idempotent enrichment backfill and `srcset` media rails.

- **Telegram Monitoring / КЛДскоп**: добавлен официальный `@kldscope_news` с `high` trust, source default и канонической площадкой `КЛДскоп, Земельная 12, 1 этаж, кабинет 3, Калининград`; официальные формулировки и склонения имени канонизируются через reference/alias layer.
- **Site identity / post-release VK message linking**: specified a six-digit, short-lived VK direct-message challenge that links the authenticated site subject to the verified sender VK ID in the isolated YDB personal-data contour, transiently intersects public friends only against double-opted-in linked users, persists no full friend list/message body, and requires an honest personal-data policy, separate VK-link consent and user agreement before canary activation.

- **Email infrastructure / inbound core**: added isolated Yandex Mail Trigger intake and YMQ delivery Cloud Function contracts with keyed idempotency, private normalized-envelope pointers, HMAC-authenticated minimized backend receipts, PII-safe logging, retry/DLQ fixtures, and a conservative plan-by-default desired-state reconciler that never touches Fly or mutates secretful/live traffic resources implicitly.
- **Email infrastructure / retained mailbox adapter**: added a public-invoker but HMAC-authenticated Yandex receipt adapter, service-only idempotent Supabase receipt RPC, and read-only SpaceWeb IMAP collector that bootstraps from the current UID, uses `BODY.PEEK[]`, advances its private cursor only after storage/queue success, and leaves the mailbox item present and unread.
- **Email control plane / production-disabled foundation**: added a CLI-generated additive Supabase migration for verified identity, purpose consent, an atomic 200-user recommendation cap, suppression, exactly-three/published-page enqueue gates, fixed-provider outbox/send guards and deduplicated provider evidence; added Postbox API and NotiSend individual-message adapters that require real provider IDs, never cross-fallback and remain disabled/dry-run by default, with deterministic contract tests and an explicit live migration-history apply blocker.

- **Future-event quality audit**: added a reproducible read-only vector-first full-catalog runner that reuses current sidecar embeddings, fills missing vectors ephemerally, and emits recall pairs for source-grounded LLM/human adjudication without mutating either database.

- **CherryFlash / guide excursions**: added a base-profile-only guide-excursion promo scene that selects one future occurrence with a personal avatar and explicit free-place count, inserts it in a random slot 2–6 with a random palette, and renders the approved avatar-led CherryFlash composition while excluding partner/Eco tracks.

### Fixed

- **Static popular feed / independent multi-source calibration**: require two
  distinct external publisher families for the `multi_source` reason; owned
  Telegram/VK distribution still contributes real growth, share and discussion
  counters but no longer turns one external announcement into broad automatic
  popularity evidence.

- **Popular feed / terminal target rescan load**: reuse `post_ts` from compact
  social snapshots when old TG/VK posts have no legacy age-day row, and do not
  bootstrap an unknown timestamp again after any terminal bucket exists; this
  removes hundreds of no-op provider reads from every 30-minute Kaggle batch.

- **Popular feed / Telegram due work and owned-source attribution**: reuse the
  stored event-post timestamp after the first read instead of polling every
  30 minutes, map promo/poll event-forward URLs back into static export, and
  collapse the two managed Telegram channels into one publisher family so an
  internal forward cannot become a false `multi_source` signal.

- **Static popular feed / Telegram metric export**: query Telegram `forwards`
  separately from VK `reposts` instead of selecting the nonexistent Telegram
  `reposts` column, so Telegram engagement no longer disappears from the static
  build.

- **Telegram medallion completeness and footer semantics (INC-2026-07-15)**: resolve event `6811` as KОНБ + KGD80 + Znanie without duplicate partner marks, preserve the intentional 12-space `Подробнее` → `Max` gap as non-collapsing RichMessage HTML, and prevent RichMessage posts from enqueueing/receiving legacy emoji medallions.
- **Event age-rating fallback leakage/runtime**: mask any unresolved literal age marks before production BGE/TF-IDF inference exactly as in calibration, and cap the default CPU encoder length at 768 tokens with OCR-first ordering instead of allowing 4096-token batches to stall.
- **Event age-rating production scope**: restrict startup backlog and every CPU assessment selector to current/future events, so historical rows that still carry `lifecycle_status=active` cannot consume an unbounded sequence of Kaggle batches.
- **Event age-rating calibration closure**: make the manual Kaggle launcher expose partial reports, complete all 718 masked CPU vectors, continue iterative calibration over 531 scope-clean official labels, and pass the untouched grouped OOF gate with a raw-matrix TF-IDF safety cascade (51.4% coverage, 96.0% exact, 99.3% within-one, 0 severe-under); hash/logit self-test mismatch still fails closed.
- **Event age-rating Kaggle CPU runtime**: probe the concrete BGE-M3 model symbol and upgrade an incompatible preinstalled FlagEmbedding 1.3.x to the pinned Transformers-5-compatible 1.4.0 before loading the encoder.
- **Parser age preservation**: carry Qtickets/Pyramida/Dom Iskusstv/Philharmonia structured restrictions through `EventCandidate`, reconcile them on the repeated-source fast path, preserve Universal Festival program ratings, and stop the Dom Iskusstv kernel from treating the first arbitrary `N+` in page HTML as the event rating.

- **Static desktop event media/transport follow-up (INC-2026-07-16)**: route a classified non-identity first document away from the hero when a safe horizontal event photo exists, contain OCR/documents in fullscreen with click-to-close and the shared accepted lockup, restore grouped multi-portrait viewing, add exact KAUP transfer/bus/map guidance, suppress irrelevant next-morning rail advice after an explicit duration while generating the deduplicated desktop/mobile transport-ICS union, expose copyable desktop phone numbers, and omit the insufficient-feedback placeholder; the accepted mobile composition is unchanged apart from the shared gallery lockup.
- **Static event media/action regressions (INC-2026-07-16)**: backed up and reconciled Epidemia legacy approved poster row `8622` as a crop/overlay duplicate of canonical row `7824`, removed event-id-random mobile CTA labels, and added generated-page guards for medallion inventory, dynamic image layout stability and desktop/mobile discovery parity.
- **Static event pages / desktop template regression (INC-2026-07-15)**: added an all-page production contract gate and full-catalog browser matrix so a CSS imitation of the lab component, portrait/low-resolution full-width heroes, unclassified OCR poster companions, hidden mobile revision changes, missing accepted thumbnail derivatives or short-height H1/CTA clipping cannot pass preview acceptance.
- **Static media enrichment scope**: restrict the operational derivative/LLM backfill to active, non-silent current-or-ongoing events, preventing cancelled, postponed and incident-tombstoned rows from consuming media budgets or re-entering public fanout; align the documented poster confidence environment name with runtime.
- **Static event cards / poster framing and ticket copy**: removed horizontal document crop and side fields from desktop related cards, preserved source width while bounding height through vertical overflow only, and replaced invented `По билетам`/`Открыть условия` copy with `Билеты`/`Источник события` while making calendar the primary action for free no-registration events.
- **Telegram Monitoring TBD child time / source cursor (INC-2026-07-14)**: keep an explicitly unknown programme-item start distinct from the enclosing festival window through the Gemma producer, Smart Update LLM review and a narrow fail-closed server rail; let the confirmed review clear an already-persisted wrong merge time; advance successfully scanned legitimate zero-event tails without re-running their media/LLM work; re-arm an existing managed VK projection after a real canonical merge while retaining no-change duplicate prevention; invalidate stale ICS storage/shortlinks/calendar-channel documents before rebuilding public projections when a confirmed repair removes the only valid time; track/edit Telegram calendar documents with an independent content hash so a storage update cannot leave an older attached ICS behind; and include ICS URL state in managed VK identity so stale calendar lines are removed.
- **Telegram source aliases / `@ecodvor39`**: added the official Ecoyard channel to permanent monitoring and made `telegram.me` an accepted input alias across source setup, linked-post extraction, Smart Update/source identity, media/festival/operator parsers and guide/social consumers; accepted aliases are persisted as canonical `https://t.me/...` URLs to prevent duplicate source identities.
- **SQLite source grounding**: `Database.init()` now excludes and purges managed VK publication URLs from legacy `event_source` backfill, so a restart cannot turn public AI copy back into source evidence.
- **Event vector admission grounding**: unknown/status-only admission is no longer mislabeled as `ticketed`; explicit tickets, registration and phone booking retain the tag.
- **Thin-source public-copy grounding (INC-2026-07-14)**: require exact source quotations for Smart Update extracted/merged facts and every Gemini Lite/limited `gpt-4o` Telegram public sentence, allow honest sparse descriptions, exclude managed VK output from source evidence, replace rather than append historical managed VK bodies, and stop sole donation/support URLs from becoming ticket registration in both Telegram Monitor and server import.
- **Static event media / strict CDN (INC-2026-07-13)**: made the production exporter exclude silent rows, retain ongoing events by `end_date`, canonicalize only the current raw Object Storage bucket, and fail closed instead of rendering source-CDN, Supabase or legacy-bucket event images.
- **Event media CDN retry idempotency (INC-2026-07-13)**: preserve raw-SHA identity on the existing survivor when CDN retry materializes equal bytes, avoiding a partial unique-index abort while pair-review retains the exact-duplicate evidence.
- **Telegram event media / strict CDN (INC-2026-07-13)**: require Smart Update to materialize every approved event image through `static.kenigevents.ru`, reconcile images on existing parser updates, stop Tretyakov OCR-disable from dropping photos, fix Dram Theatre cover extraction, emit CDN URLs from TelegramMonitor, and fail Telegram publication closed instead of creating or downgrading to a text-only post.
- **Event media source recovery (INC-2026-07-13)**: reopen an `unavailable` poster when the same source URL becomes downloadable and is successfully materialized to CDN, instead of leaving the repaired object permanently hidden by its historical audit status.
- **Autoretro prose-location recurrence (INC-2026-07-12)**: route a candidate venue that overlaps its structured festival/occasion label into the existing bounded LLM grounding review, fail closed when the source names only the occasion/settlement, render city-level public locations without repeating the city hashtag, omit synthetic city-equals-venue values from static/vector projections, require future-source support for every Gemini Lite attendee promise/program detail, make managed VK body versioning exact-text idempotent, and repair event `6853` from `День города в Янтарном` to the honest city-level `Янтарный` across managed public projections.
- **Event image duplicates / unified Smart Update gate (INC-2026-06-09, INC-2026-05-11, INC-2026-05-05, INC-2026-06-07)**: made `EventPoster` the status/fingerprint ledger and `Event.photo_urls` its approved projection; quarantined every second/new image behind exact raw/pixel SHA or bounded one-pair VLM review with automatic retry/budgets; routed source/promo/video/backfill ingestion through the gate; made Telegraph/TG/VK/static read-only approved consumers; and added backup-first soft cleanup plus automatic staging for rows newer than the complete 2026-07-13 production audit. Cleanup rearms only already-existing public posts whose approved projection changed, so it cannot create a first-time Telegram/VK/Telegraph publication.
- **Event media review backfill idempotency**: recurring legacy staging now preserves rows already adjudicated by the dated audit or automatic pair reviewer, preventing a successful VLM decision from being quarantined again.
- **Event media cleanup outbox scheduling**: write cleanup/backfill `next_run_at` values in SQLAlchemy-compatible SQLite datetime form, preventing ISO `T` timestamps from sorting after the worker's same-day `now` bind and starving dependency/public rebuild jobs.
- **Event media VLM structured output**: pass the pair-review contract via google-genai `response_json_schema` instead of the narrower `response_schema` protobuf, which rejected standard `additionalProperties` with HTTP 400 before inference.
- **Event media Telegram repair starvation**: prioritize only audit-confirmed duplicate repairs of already-published Telegram albums ahead of ordinary outbox lanes while retaining the global Telegram spacing guard, so Smart Update/backfill traffic cannot postpone a finite public cleanup indefinitely.
- **Event media interrupted VLM recovery**: automatically return stale `running` pair reviews to the bounded retry queue after a deploy/restart, preventing a quarantined image from being stranded behind an orphaned review row.
- **Event media exact-URL pair recovery**: collapse repeated resolved display URLs and cancel their deferred pair rows before download/fingerprinting, avoiding redundant VLM calls and raw-SHA uniqueness failures during interrupted-review recovery.
- **Smart Update quota + event media projections (INC-2026-07-13)**: disabled production-wide forced Gemini Lite routing after a live replay proved 10 Lite calls per event, retained Lite only for bounded facts/writer/grounding contracts, added one-call Gemma adjudication for shared/specific multi-event VK posters, materialized late VK media rehydration into managed storage, rearmed Telegram/VK projections, and made VK idempotency reject text-only posts when canonical media exists.
- **VK partial late-media repair (INC-2026-07-13)**: when one raw image in a rehydrated set has expired, attach the successfully uploaded subset to a text-only managed post while still preserving an already illustrated post on partial re-upload; evaluate completeness after the full upload loop so a complete new post does not lose all attachments.
- **Telegram public-writer routing (INC-2026-07-13)**: kept `tg_event_publish` public intro generation on one Gemini Lite attempt, separated it from internal event-processing routing, removed deterministic narrative fallback, and added only a strict `gpt-4o` emergency writer behind an atomic persisted cap of 100 requests per UTC day; no Gemma/mini fallback is allowed and publication fails closed if both approved writers are unavailable.
- **VK postponed-to-live id recovery (INC-2026-07-13)**: recover and persist a changed public wall id on both the event and managed source ledger only when one recent managed item exactly matches the generated event title and date header, failing closed on zero/multiple matches so a stale postponed id cannot create another public post.
- **Exhibition opening/range semantics (INC-2026-07-13)**: taught draft extraction and anchor review to preserve a distinct future opening/vernissage occurrence alongside the full exhibition range, omit already-past openings, and never turn the opening time into daily hours or collapse the exhibition to its closing date.
- **VK live E2E acceptance (INC-2026-07-13)**: make the Telegram-UI runner reject a zero-row `0/0` import as insufficient Smart Update evidence unless explicitly invoked as an authorization-only `--allow-empty` smoke.
- **VK postponed publication idempotency (INC-2026-07-13)**: resolve existing managed postponed posts from VK's authenticated `filter=postponed` collection before the unreliable `all` fallback, preventing Smart Update replay from scheduling a second managed VK post.
- **Smart Update recurring semantic regressions (INC-2026-07-13)**: route bounded semantic stages to staged Gemini contracts instead of hosted Gemma 4 thought-only/truncation behavior, enable split-create in production, validate occurrence date+city evidence, LLM-review doors/opening/range roles, reject ungrounded generated bundles, sanitize fallback schema names, and disable unsafe 4o create-bundle fallback.
- **Source parsing disk hygiene (INC-2026-07-13)**: bound `/data/parse_debug/source_parsing_*.log` to seven days and 16 MiB with basename-scoped age/size pruning before and after each run, preserving the source guard and unknown operator files.
- **Incident / Autoretro recap and roundup scope regression (INC-2026-07-12)**: replaced phrase-shaped recap handling with an early LLM-first occurrence-role gate, suppressed the exhibition 30-day fallback across mixed past/future sections, made one-day exhibition pages render an atomic date rather than open-ended `с …`, added an LLM-selected verbatim event-local scope for multi-event roundups before facts/writer/publication, and stopped compact car models such as `ГАЗ-24-10` from becoming VK queue date hints.
- **VK live E2E diagnostics**: make the bounded Telegram-UI auto-import runner persist and fail immediately on `Not authorized` or an operator error instead of waiting until its long-import timeout.
- **PR incident regression CI**: replaced a real-time/no-op-sleep VK rate-limit test busy loop with a deterministic advancing clock, explicitly disposed test database engines/aiosqlite workers, aligned the vector migration assertion with the deployed `extensions.vector` signature, and added a 20-minute verbose CI job bound so future hangs fail visibly instead of consuming the six-hour runner limit.
- **CherryFlash Eco retry storm (INC-2026-07-11)**: preserved Eco recall scenes with renderable posters but missing persisted OCR by using the canonical metadata overlay, capped partner-track recovery at one retry per persisted daily slot, recovered missing/empty intro selection from canonical `payload.json`, duplicated the derived manifest at the session root, and prohibited live renders from silently falling back to the obsolete `3292.jpg` fixture.
- **Event vectors / stalled production sidecar incident**: added a dedicated full-actionable-catalog `event_vector_sync` outbox + three-hour reconciliation lane with hash-idempotent `search_v3`/`related_v1` projection, stale-row pruning, incomplete-call-cap failure, structured `ops_run` evidence and production enablement; restored the merge-dropped optional StaticSiteBuilder handoff and activated incident regression tests in PR CI.
- **Smart Update / VK live-import diagnostics**: fixed the undefined date-signal matcher and unbound deterministic-match confidence crashes seen in production, made VK auto-import runs `partial`/`failed` when rows fail, and persisted/logged run/batch/inbox/source/event correlation for live Telegram-UI debugging.
- **Vector identity quality**: aligned incoming identity embeddings with clean canonical `related_v1` semantics by excluding raw source/OCR, URLs, ticket logistics and perceptual hashes from vector input while retaining them as structured LLM adjudication evidence.
- **Future-event vector audit integrity**: reject stale Supabase embeddings unless their `text_hash` matches the current identity document and retry transient provider timeouts with a bounded backoff, so a post-repair scan cannot report false vector coverage.
- **Incident / repeated future-event location and duplicate regressions (INC-2026-07-10)**: generic island/lake tokens no longer fuzzy-bind unrelated venues, and suspicious social-source venue results now pass an LLM-first source/OCR grounding review that repairs only evidence-backed fields and otherwise fails closed before merge/create/publication.
- **Incident / Zoo ticket-validity + future semantic audit (INC-2026-07-10)**: added an LLM-first schedule screen with date-role/evidence output, removed whole-message schedule rescue without genuine date headers, and routed venue-hours/ticket-validity ambiguity through fail-closed Smart Update eventness review so `билет действителен до 31 декабря` and cash-desk hours cannot become a public event date/range; the vector-first `305/305` future-catalog audit also source-confirmed deadline/historical non-events and wrong-date/time duplicates for all-surface cleanup.
- **Incident / recurring occurrence date drift (INC-2026-07-09)**: Smart Update LLM match/merge prompts and identity guardrails now keep exact single-date occurrences (for example `10 июля 20:00`) from mutating broader recurring/season rows (`1 мая — 30 сентября`), preventing stale public dates with fresh media.
- **Incident / VK event quality degradation (INC-2026-07-07)**: added LLM-first VK intake prompt constraints and fail-closed guards for ungrounded venues, schedule-fragment titles, structured-footer date conflicts, VK contact links, and mixed multi-event raw-gallery media fallback after the vector identity gate allowed bad creates.

- **Incident / retrospective future teaser guard (INC-2026-07-02 / E6691)**: Smart Update now fail-closes recap posts that mostly describe a finished event but only thinly tease a next exhibition/market while the extracted venue/address is not present in the source text; the shape is also routed through the LLM-first eventness review.
- **LLM gateway / reserve overflow alert noise**: stopped sending operator-facing `reserve_overflow_used` incidents when the scoped Google lane is out of RPD but a configured spare key is successfully borrowed; successful borrows remain in structured logs.
- **Guide visual digest links**: demote stale source-internal VK wall links from preliminary multi-event schedules so repeated-route titles fall back to the current source post instead of sending Telegram/VK digest readers to an old occurrence.
- **CherryFlash / guide excursions**: improved the guide promo scene after Kaggle video review: higher supersampling for sharper object edges, first-frame trimming to avoid an abrupt static start, continuous P2/P3 bubble drift for the 3D depth effect, title-then-CTA halo guidance, and screenshotable booking contacts (`@username`, phone, or compact VK label).
- **CherryFlash / guide excursions**: restored the approved SVG Repo icon assets in the promo scene, returned guide promo dates to the approved compact card format (`10.07 11:00`), and matched the v7 fast P3 exit timing.
- **Telegram event Premium emojis**: made delayed event-post Premium/custom-emoji enrichment durable through the outbox and throttled catch-up edit jobs, so deploys/restarts no longer lose the scheduled medallion/icon edit.
- **CherryFlash / guide excursions**: corrected the integrated guide-excursion renderer to follow the approved v7 geometry/timing exactly, including the P0 reveal/motion start instead of a static first card.
- **Telegram event medallions**: removed the extra blank line between an inserted custom-emoji medallion block and the `Подробнее` footer; posts without medallions keep the normal blank separator before the footer.
- **Telegram event medallions**: restricted ordinary venue-medallion alias matching to event location fields and repaired Afisha posts where description/festival text had added `kant-island` or `simfoniya-vetra` incorrectly.

- **Telegram event medallions**: require standalone token/phrase matches for medallion aliases so short acronyms such as `ММО` no longer trigger the Музей Мирового океана medallion inside ordinary words like `программой`, `Эммой` or `фильмом`.
- **Telegram Afisha publishing**: restored the hard 10-minute execution gate for every `tg_event_publish` that may send a public message, while keeping no-post announcements ordered ahead of existing-message edit/reconciliation jobs; Premium/custom-emoji medallion enrichment stays delayed to avoid Telegram FloodWait bursts.
- **Guide visual digest / Telegram phones**: reverted the overbuilt call-button/redirect workaround and render phone-only Telegram visual digest rows as only a linked excursion title, without duplicating the phone next to it; VK keeps phone text human-formatted/plain.
- **Telegram event publishing**: decoupled `tg_event_publish` from `vk_sync` so VK media/API failures no longer block valid Telegram event announcements; Telegram still keeps its daytime publish window and spacing rules.
- **Static site / info partners bento copy**: updated `/partners/` heading and captions, switched КППК to the official-site RZD/KPPK mark with `АО «КППК»`, removed captions for `Знание`/`Акт Опус`, and replaced the two-column logo board with a fixed-row, logo-normalized 4-column mobile / 8-column desktop greedy bento placement grid.
- **Static site / info partners logo board**: replaced `/partners/` card-like category tiles with a flat logo+caption board, corrected КППК naming/display, and changed visible captions to partner-specific context labels including Кантата as `партнёр по образовательной программе`.
- **Static site / info partners density**: tightened the existing `/partners/` information-partner page on the smart-search branch into a denser logo-first board, preserving the real partner manifest while reducing card height, keeping short role labels, and retaining aspect-aware wide/tall spans plus the current `/poisk/` navigation.


### Added

- **Telegram event medallions**: added runtime custom-emoji medallion enrichment for `tg_event_publish` posts with a configurable one-pack mapping, Pushkin-card support, disabled-slug guardrails and a maximum of two medallions per Telegram event.
- **Personalization / authorized search feedback tags**: restored the authenticated search-result feedback prompt, local fallback queue, Supabase RPC migration for `event_search_feedback` / `event_search_tag_candidates`, and `/poisk/` seed tag UX so good user queries can become moderated static search-tag pages.
- **Static site / information partners**: restored the `/partners/` information-partners page, footer navigation link, preview sitemap/check coverage and canonical feature docs for partner logo/status handling with nofollow external links.
- **Static site pages / announcement-site brand mark**: restored the corrected graphite/terracotta monogram SVG/favicon and root announcement landing guard from the logo-fix branch, keeping the static preview on the accepted no-raster brand mark contract.
- **Static site pages / expanded medallions**: added the next event-detail medallion assets and QA lab for Дом китобоя, Третьяковка, КОНБ, MEOW Афиша and the Pushkin-card composite, while preserving existing ticket/family/charity/festival fact pills on event pages.
- **Personalization / authorized search key rotation**: added direct multi-key Google provider rotation/failover to the `event-search` Edge Function for `gemini-embedding-2` query embeddings, Gemini Lite verification and Gemma overflow calls, with non-secret key-lane telemetry in audit metadata.
- **Personalization / two-document pgvector retrieval**: implemented `search_v3` and `related_v1` embedding document kinds in Supabase (`embedding_doc_kind`, related digest/hash, partial HNSW indexes and doc-kind-aware RPCs), updated the vector sync to maintain both representations incrementally, and wired static related generation to use the cleaner `related_v1` recall layer before Gemma verification.
- **Static site pages / event-detail medallions**: rendered the first event-detail medallion row on `/sobytiya/<slug>/`, using the curated organizer-avatar manifest plus safe event facts (`Пушкинская карта`, free/price, family/charity/festival hints); documented speaker/celebrity avatar medallions as a source-grounded P1 extension with cached avatars only.
- **Static site pages / event medallion assets**: added the first local organizer avatar medallions for Музей Мирового океана, Историко-художественный музей, Калининградская филармония and Остров Канта, with optimized WebP/PNG runtime assets, source originals/provenance and a `organizerMedallions.json` manifest; the филармония medallion uses the yellow harp background seen in its Telegram profile avatar.

### Changed

- **Telegram event medallions**: replaced the separate KGD80 + `Знание` Telegram pair with one 7×4 overlapped `kgd80-znanie` custom-emoji unit, kept standalone `Знание` for other events, and allow a venue/location medallion to return as the second Telegram slot for KGD80 posts.
- **Telegram event medallions**: capped Telegram post medallions at two and prioritize festival/program plus organizer/partner over venue/location when more matches exist, avoiding three-wide mobile wrap attempts entirely.
- **Telegram event medallions**: moved channel medallion mosaics above the `Подробнее` footer, tightened the media-group `Подробнее` → `Max` footer gap, and changed channel publishing to send clean bot posts first while the delayed Premium Telethon editor inserts real custom-emoji medallions without visible placeholder grids.
- **Personalization / smart-search quota and cache**: replaced the user-facing monthly smart-search quota with a one-hour cooling window (`60` searches/hour on the registered plan, still bounded by daily provider budget), added a private salted-hash short-lived result cache whose hits do not spend quota, and made the cache physically clear on event/vector corpus updates.
- **Static site pages / merged vector-medallion MVP preview**: merged the Smart Update vector-identity gate and medallion SVG upgrade branches, rebuilt `preview-20260702t1536-merged-vector-medallions` from the 2026-07-02 production snapshot with `399` active/future events through id `6613`, refreshed Supabase pgvector `search_v3`/`related_v1` documents and `399` stable CDN ICS files, and verified public `/poisk/`, `/vystavki/`, `/partners/`, `/lab/medallions/`, sample fresh event pages `6601`/`6605`/`6613`, Yandex auth readiness, mocked UI search, real Edge search and the `/vystavki/` duplicate audit since `2026-07-02`.
- **Personalization / poster OCR vector boundary**: documented that raw poster OCR is not embedded directly into `/poisk/` `search_v3` or static related `related_v1`; OCR can affect vectors only after Smart Update promotes a source-grounded poster fact into canonical public event fields, preventing commercial venue/partner labels on posters from swamping semantic recall.
- **Static site / information partners grid**: merged the medallion SVG upgrade branch so `/partners/` renders real SVG/WebP partner logos in an aspect-aware dense grid; kept SVG-first/WebP-if-raster rules documented for partner and medallion assets.
- **Static site pages / organizer medallion SVG pass**: switched the starter organizer medallions for Музей Мирового океана, Историко-художественный музей, Калининградская филармония, Остров Канта and Третьяковка to SVG runtime assets, while keeping documented WebP raster exceptions where no reliable SVG source exists.
- **Static site pages / fresh recovery preview**: rebuilt `preview-20260702t0755-fresh-ui-fixes` from the 2026-07-02 production snapshot with `376` active/future events through id `6585`, refreshed Supabase pgvector `search_v3`/`related_v1` documents and stable CDN ICS files, and kept the KEY5 smart-search quota/auth env contract enabled in the static build.
- **Static site pages / recovery preview refresh**: rebuilt and redeployed the recovered static-site + smart-search preview from the fresh 2026-07-01 production snapshot, increasing exported public events to `380`, including late events `6563`–`6565`, while keeping prompt-leak event `6518` out of static pages and search fixtures.
- **Static site pages / full-preview export recovery**: restored the latest static export safety guards for source URL arrays/counts, truncated-description fallback, hero image dimension probing/quality rescue and JSON-LD paid-price extraction without rolling back the two-document pgvector/Gemma related-chain contract.
- **Personalization / smart-search key defaults**: aligned the `event-search` Edge Function and readiness probe defaults with the live KEY5 quota plan: embedding rotates across `GOOGLE_API_KEY5`, `GOOGLE_API_KEY4`, `GOOGLE_API_KEY3`, `GOOGLE_API_KEY2`, `GOOGLE_API_KEY`; Lite verification rotates across the four non-guide lanes and keeps `GOOGLE_API_KEY2` as LLM reserve/failover.
- **Personalization / smart-search live rollout**: applied the KEY5 quota migration to the personalization Supabase project, set all five Google key-lane secrets, configured query embeddings to rotate across all five keys, configured Gemini Lite verification to rotate across the shared non-guide pool (`GOOGLE_API_KEY5`, `GOOGLE_API_KEY4`, `GOOGLE_API_KEY3`, `GOOGLE_API_KEY`) with `GOOGLE_API_KEY2` as guide reserve/failover, deployed `event-search` from `feature/smart-search-quota-key5-site`, and verified live Lite-first search for `интересно детям` (`20` candidates, `11` exact items, embedding on `GOOGLE_API_KEY5`, first Lite attempt on active shared key `GOOGLE_API_KEY3` `ok` in `1202ms`, quota `999/999` remaining after the smoke).
- **Personalization / smart-search KEY5 quota**: recalculated registered-user smart-search capacity after adding `GOOGLE_API_KEY5`; the Supabase quota migration now uses all five keys for query embedding, the non-guide shared pool for fast Gemini Lite verification, counts effective site registrations from `custom:yandex` identities instead of all historical Auth rows, and raises the canary plan to `1000/day` search + `1000/day` verifier calls per registered Yandex user (`10000/month` each) while keeping cross-service reserves.
- **Personalization / authorized search model order**: corrected the online verifier policy from Gemma-first to `lite_first_gemma_overflow`, with a default 20-candidate Lite batch, active shared-key hash rotation, KEY2 reserve/failover and Gemma only after active Lite provider attempts are exhausted.
- **Static site pages / v62 full related stress run**: generated and uploaded the full future-catalog preview `preview-20260630-event-pages-v62-two-vector-gemma-full` with 343 future events, cached `related_v1` vectors and strict Gemma 4 26B validation; the recovered cache rebuild used 343 Gemma cache hits and 0 new provider calls, built golden discovery JSON shows only LLM-approved strict related cards, and search UI smokes passed against mocked and real Edge paths. Public GET is currently gated by the `kenigevents.ru` bucket public-read policy and the `static.kenigevents.ru` CDN certificate/domain binding.
- **Static site pages / Gemma related verifier contract**: compacted the offline Gemma 4 26B related-events verifier to an XML-like prompt, 10-candidate batches and two default passes over up to 20 pgvector candidates, while preserving model-provided `similarity_class` and `confidence` in compact structured JSON so full-catalog static related builds keep quality signals with less truncation risk.
- **Personalization / search digest v3 + vector representation decision**: enriched the search digest with compact weekday/month/season/daypart, admission, availability, audience, Pushkin-card and charity facets, then implemented the planned document-kind split so `/poisk/` uses `search_v3` while static related pages use cleaner `related_v1`; persisted `event_similarity_edges` remains a P1 storage optimization beyond the current related-cache implementation.
- **Personalization / authorized search progressive target**: documented the next UX architecture for progressive verified search windows, where the first Gemma-verified results can render while later candidate windows are still classified and provisional vector-only cards remain under a separate discovery heading.
- **Static site pages / OCR hero parallax**: strengthened poster/OCR hero parallax so text-preserving hero images move like non-OCR photo heroes without cropping the poster text.
- **Static site pages / v59 strict related canary**: generated and published `preview-20260629-event-pages-v59-related-gemma50` from a production snapshot with 50 tomorrow/near-future events, using Supabase pgvector retrieval plus strict Gemma 4 26B verifier/reranker so public related cards contain only `llm_semantic_score >= 0.72` candidates; added focus-date/current-datetime export controls, strict related cache validation, non-control preview checks and Playwright/public smoke evidence for the 6447→6310 urban-planning golden case.
- **Static site pages / event medallions design**: documented the event-detail medallion surface for organizer avatars, Pushkin-card, charity, kids/family and video/recording facts; clarified that medallions belong to concrete event pages, while listing cards only gain weekday labels and plain event types without `#`.

### Fixed
- **Telegram event medallions**: restricted ordinary venue-medallion alias matching to event location fields and repaired Afisha posts where description/festival text had added `kant-island` or `simfoniya-vetra` incorrectly.
- Visual guide digest Telegram captions now end with a blank-line social footer linking to the current Telegram target, Max and VK (`uhtykaliningrad`), matching the Afisha footer pattern.
- **Incident / event 6045 static defect (INC-2026-07-03)**:
  Telegram Monitoring no longer treats vinyl/record metadata such as
  `LP 33 1/3 RPM` as an OCR event date, and Smart Update now routes
  Telegram/VK candidates with source-ungrounded dates through LLM-first
  eventness review before creating public event rows.
- **Incident / Boyko exhibition Smart Update glue (INC-2026-07-02)**:
  added a separate LLM-first merge identity gate behind
  `SMART_UPDATE_MERGE_IDENTITY_GATE=off|shadow|enforce` so related-but-distinct
  exhibition/festival sibling sources can be skipped before mutating matched
  event fields, sources, posters, facts, or jobs.
- **Static smart search mobile stall recovery**: added a mobile-safe NDJSON first-frame flush and browser JSON rescue fallback so `/poisk/` no longer stays at the synthetic 92% progress state when a phone/proxy delays streamed chunks.
- Fixed blank Edge Function integer env fallback so smart-search result cache uses the intended 3-hour default TTL instead of the 60-second minimum when no TTL override is set.
- **Static smart search vector-stage UX**: changed streamed vector candidates from normal final event cards into graphite shimmering preview cards without like/calendar/share actions, so candidates that LLM later rejects no longer look like disappearing final results.
- **Static smart search slow-result UX**: changed `/poisk/` search timeout handling from a hard 6.5s failure into a soft slow-notice state; vector cards remain visible and the browser waits for the terminal result instead of replacing an available result with “search took too long”.
- **Incident / kldevents/1778 VK OCR location-time regression (INC-2026-07-02)**:
  VK parsing now keeps compact poster OCR logistics under long-caption token
  budgets, and Smart Update location reference matching no longer fuzzy-binds
  generic `Городской парк, Пионерский` to the Зеленоградск culture center.
- Smart Update now has explicit date provenance helpers and a conservative date-update policy, plus poster merge dedup by poster hash, Supabase path, phash, and exact URL fallback to avoid duplicate stored posters.
- Added an exporter-side static-site public projection gate so preview/control
  event ids cannot publish non-canonical, merged, review/quarantine/rejected,
  invalid-date, or prompt/code/prose-leaked event rows.
- Promoted the visual guide digest to its final scheduled production flow: a
  separate morning one-card Telegram+VK digest, Telegram title-links without
  vk.cc, VK wall postponed by 10 minutes, dynamic city/location hashtags, and a
  follow-up VK Story due after the wall post is live.
- Visual guide digest production selection now starts from tomorrow in the
  guide timezone, so same-day excursions no longer enter the daily card; the
  issue badge was rebalanced with centered number-only typography and cleaner
  padding.
- Tuned the visual guide digest header: the issue badge is now smaller and
  number-only (without `№`), while the main `Дайджест экскурсий` heading is
  slightly larger for faster VK preview scanning.
- Restored the visual guide digest brand lockup from the accepted v18 SVG as a
  committed PNG asset, so `Ух ты, Калининград!` no longer drifts in italic
  direction, stroke weight or letter proportions between renders.
- Refined the production visual guide digest after VK mobile review: restored a
  safer slanted/glowing `Ух ты, Калининград!` lockup with carousel-counter
  clearance, enlarged guide avatars, raised date numerals inside calendar tiles,
  and resolved `@progulki_s_katey` rows to `Катя Костюгова` with a channel
  avatar.
- Visual guide digest repeat selection now stores a per-card fact snapshot and
  republishes already-covered excursions only for serious viewer-facing changes
  (date/time/status/title/place/meeting/booking/price, last call, or low seats),
  not for ordinary `updated_at` churn.
- VK user-token actor resolution now honors the existing `VK_ACCESS_TOKEN4`
  fallback for helper API calls such as `utils.getShortLink`, so visual guide
  digest links can be shortened without requiring a duplicate `VK_USER_TOKEN` env.
- Fixed visual guide digest card regressions found during review: restored the
  right-aligned brand lockup, kept weekday/time labels inside date tiles,
  removed technical `1–5 из 15` carousel ranges, eliminated month-bar corner
  artifacts, and increased excursion title readability.
- **Incident / kraftmarket317 poster-only zero-events (INC-2026-06-30)**:
  TelegramMonitor now routes empty-caption poster-only posts through OCR-backed
  LLM extraction instead of returning `events=[]`; Telegram import now preserves
  OCR-only source text, converts phone-only booking contacts to `tel:+...`, and
  `Музей «Восток на Западе»` is now a standard venue with aliases.
- Routed campaign/discount/action candidates through LLM eventness review, rejected short prose/program/reminder fragments as event locations, and added durable daily-announcement scheduler claims to prevent same-day duplicate daily posts after releases/restarts.
- **Static smart search latency SLA**: kept Gemini Lite verification enabled on public `/poisk/`, but bounded the synchronous path to `limit=8` / `candidate_window=10`, compact facts, no-recursion `10→5→3` shrink retries, a 4.3s Lite budget and no Gemma overflow in the browser request; vector cards still render first if the verifier tail is slow.
- **Static smart search query embedding cache**: added a service-role Supabase cache keyed by salted query hash + embedding model/dim so repeated authorized `/poisk/` queries can skip the Google embedding call and expose `embedding_cache_status` in profiling metadata.
- **Static smart search vector-first rendering**: switched authorized search back to NDJSON streaming and now renders real pgvector cards as soon as the vector stage completes, while the LLM verifier continues and later replaces them with the final checked list.
- **Static smart search UX**: made search placeholders graphite/dark, changed feedback buttons to respond optimistically with a visible “saving/saved/local” state, and kept “Показать ещё” visible as a disabled “Загружаю ещё…” button while the next batch is loading.
- **Personalization / smart-search batch latency**: reduced the authorized search first-page verifier batch to `limit=8` / `candidate_window=10`, restored offset-based “Показать ещё”, and wired real shimmer card placeholders so mobile users see result-shaped loading instead of only a 92% button progress state.
- **Static site / information partners mobile grid**: replaced the oversized prose-card `/partners/` layout with compact full-tile partner links, a two-column mobile logo grid, desktop/tablet aspect-aware spans, and preview checks that block separate `Сайт партнёра` CTA regressions.
- **Static site pages / KGD80 and organizer medallions**: corrected the Society «Знание» medallion to the official blue full-circle treatment with a white internal sign, replaced the Акт Опус octopus medallion with the stacked official wordmark, and added the «80 историй о главном» festival medallion with curated paired Znanie display for KGD80 festival events.
- **Static site pages / medallion visual calibration**: optically tuned the Society «Знание», Акт Опус and «80 историй о главном» SVG medallions so the Znanie sign is larger, browser-rendered through a root-clipped group and optically centered while cropped by the lower circle edge, the `АКТ` wordmark stays inside the circle, and the KGD80 hero lockup fills the medallion with safe margins after a small downward optical nudge.
- **Static site pages / mobile UI recovery**: fixed broken related-card images with a graceful fallback surface, restored the newer `/poisk/` avatar/progress/mobile-submit polish, raised the mobile terracotta drawer rail so it no longer overlaps the top navigation, converted `/partners/` to a minimalist logo wall, and made footer partner navigation a plain link.
- **Static site pages / prompt-leak event guard**: added a narrow export-time safety filter for obvious prompt/debug titles so rows like event `6518` cannot be published into static previews or search vector fixtures before the production source row is repaired.
- **Static site pages / event-detail discovery feed**: restored the accepted single neutral `Смотрите дальше` continuation feed on event pages and removed the visible extra exploration block from the recovered branch so preview checks match the event-detail product contract.
- **Static site pages / popular listing contract**: restored `/populyarnoe/` to the same compact `listing-stack` item renderer as the other static listing pages so the preview gate covers it as a real listing surface, not a discovery-card grid.
- **Static site pages / today continuing section**: restored the `Идут сейчас` continuation section with real compact listing items for same-day long-running events instead of a link-only placeholder.
- **Static site pages / same-day listing filter**: tightened the continuing-day filter so false long-range lecture rows do not appear in `/segodnya/`; only exhibition-like or continuing listing formats move into `Идут сейчас`.
- **Static site pages / OCR hero parallax recovery**: restored the stronger constant-scale poster-stage vertical parallax so OCR-safe heroes move as one full-width visual without gray internal gaps.
- **Personalization / pgvector search documentation**: documented that pgvector stores/searches vectors but does not generate semantic embeddings, recorded the 2026-07-01 FTS-vs-vector probe, and kept Postgres `to_tsvector`/`pg_trgm` as hybrid/fallback candidates rather than no-quality-loss replacements for `gemini-embedding-2`.
- **Static site pages / Kaggle builder failure cleanup**: added failure-path cleanup for transient `node22` and extracted site directories in the StaticSiteBuilder kernel, preserving recoverable `event_related_chain_cache.json`/SQLite outputs while preventing large failed Kaggle artifacts.
- **Static site pages / related-cache safety and deploy checks**: the exporter now refuses to overwrite a larger expensive related cache with a smaller canary run unless explicitly allowed, and the Yandex preview deploy script now verifies public preview URLs after upload and reports missing bucket/CDN public-read access instead of silently printing an unusable link.
- **Personalization / authorized search over-approval guard**: disabled the default deterministic over-approval demotion in the LLM verifier so broad valid queries such as “интересно детям” can return multiple LLM-approved exact cards instead of being forced into the fallback section; the guard remains opt-in via env for future incidents.
- **Personalization / related ranking authority**: made Gemma verifier scores dominate static related ordering after validation, keeping vector similarity only as a small tie-breaker so lexical/calendar/facet noise cannot outrank LLM-approved semantic matches.
- **Static site pages / Gemma related JSON parsing**: added syntax-only rescue for truncated Gemma `ranked` arrays, preserving only complete verdict objects without inventing ids/scores; added tests for duplicated structured parts, truncated output rescue and compact prompt escaping, plus Gemini Pro prompt/schema review and live smoke evidence.
- **Static site pages / future export lifecycle filter**: excluded `archived` future rows from static-site exports so full-catalog builds do not generate pages or related anchors for events that are no longer meant to be public/actionable.
- **Personalization / embedding backfill throttling**: slowed static-site pgvector embedding sync to a TPM-safe default, added 429-aware retry/backoff and partial chunk upserts so a long full-catalog run keeps already-created vectors instead of losing all progress on a transient quota error.
- **Personalization / vector sync robustness**: made search-digest v3 tolerate missing ticket labels/notes in full-catalog exports instead of crashing before pgvector sync on events with sparse ticket data.
- **Static site pages / Kaggle builder packaging**: restored the `StaticSiteBuilder` Kaggle kernel metadata and ignore file in the feature worktree so the existing KaggleClient can push the script kernel instead of failing before execution.
- **Static site pages / full-preview stable ICS upload**: made preview deployment infer event ids from generated slugs when the local fixture manifest does not match a Kaggle full-site archive, so `https://static.kenigevents.ru/ics/<event_id>.ics` is populated for full-catalog stress builds too.
- **Personalization / authorized search Gemma telemetry**: added per-attempt Gemma verifier telemetry (`timeout_ms`, prompt size, fact chars, candidate count), capped verifier output, set minimal thinking/fact-size controls, increased Gemma timeout policy, and verified live Edge searches now complete on `gemma-4-26b-a4b-it` in about 3.4s without spending Lite fallback.
- **Personalization / authorized search verifier quota policy**: changed `event-search` to use Gemma 4 26B as the primary high-match verifier with bounded retries/backoff, kept `gemini-3.1-flash-lite` as a protected fallback only for onboarding/late rescue paths, exposed verifier model/policy/attempts in responses and audit metadata, and documented that static related generation must retry Gemma instead of burning Lite quota.
- **Personalization / authorized search high-match mode**: changed `event-search` to fail closed when LLM verification is unavailable, moving unverified pgvector candidates to the possible/discovery section instead of exact results; kept the verifier high-match fallback path bounded, added an over-approval demotion guard, set the canary verification window to 12, recorded Gemini Pro quota blockers plus Opus critique, and verified live Edge/Playwright searches for “Концерт классической музыки”, “Чтобы было интересно детям” and “джаз на выходных”.
- Hardened authorized event search relevance for audience-sensitive queries: pgvector still retrieves candidates, but the LLM verifier now receives compact event facts, treats `ordered_event_ids` as the final exact-result set, verifies even single late candidates, and no longer lets omitted urban/professional false positives re-enter results such as “интересно детям”.
- **Personalization / authorized search LLM verifier hardening**: re-enabled bounded LLM verification for the JSON `/poisk/` path, switched the verifier to Gemini `responseJsonSchema`, set live `EVENT_SEARCH_LLM_TIMEOUT_MS=3500`, and fixed pagination to use `retrieved_count`/`next_offset` so filtered pages can still continue into more exact results before the fallback feed.
- **Personalization / v57 authorized search reliability**: disabled inline LLM verification for the user-facing `/poisk/` request so visible mobile search returns pgvector cards without waiting on Gemma, added provider deadlines (`EVENT_SEARCH_EMBEDDING_TIMEOUT_MS`, `EVENT_SEARCH_LLM_TIMEOUT_MS`) in `event-search`, and updated the Playwright smoke to assert the public search path does not send `use_llm_verifier=true`.
- **Personalization / v56 authorized search result delivery and dynamic quotas**: published `preview-20260629-event-pages-v56-search-json`, switched the mobile search frontend from streamed final-result delivery to one JSON response after live audit rows proved backend success while Chrome/WebView still timed out, added `refresh_registered_search_quota_v1(...)` to calculate registered-user limits from current Auth user count plus documented Gemini Embedding/Gemma 4 RPD reserves, and applied the current plan (`50/day`, `500/month`, `40/day` LLM reranks, `400/month` LLM reranks). Verified mocked UI smoke, real deployed Edge Function smoke and public Playwright scroll-through of rendered cards.
- **Personalization / authorized search LLM quota fallback**: fixed the real mobile search failure where ordinary quota still showed available searches but exhausted optional LLM-rerank quota returned `quota_exceeded`; added `reserve_event_search_quota_v2`, deployed `event-search` fallback to pgvector-only results when `llm_reserved=false`, and strengthened Playwright smokes to scroll through rendered result cards on both local and public previews.
- **Personalization / v55 authorized search smoke and account UX**: published `preview-20260629-event-pages-v55-auth-search-smoke`, replaced the visible logout button near the query field with an avatar/account menu, made NDJSON search rendering stop as soon as the streamed `result` arrives, and extended `scripts/smoke_authorized_search_ui.py` with an opt-in `--real-edge` Playwright gate that uses a real Supabase Auth session and the deployed `event-search` while only mocking the static PKCE callback. Verified mocked UI smoke, real-Edge smoke, readiness probes and live audit rows showing successful `event_search_requests`.
- **Personalization / v54 Yandex auth restore hardening**: fixed static-page Yandex auth recovery so same-origin preview links restore saved Supabase sessions instead of showing login again, added a local `ke_yandex_auth_intent_v1` UX marker after login intent, bounded PKCE callback exchange with timeout/URL cleanup, removed awaited Supabase calls from `onAuthStateChange`, and extended the mocked browser smoke to verify signed-in state survives navigation to a fresh preview URL.
- **Tooling / Yandex static-site auth skill**: added `.codex/skills/yandex-static-site-auth` documenting the working Supabase `custom:yandex` OAuth setup, static PKCE callback contract, Yandex userinfo adapter, authenticated Edge Function calls, readiness probes and debugging playbook for `kenigevents.ru` static pages.
- **Personalization / v53 authorized search progress and validation**: published `preview-20260629-event-pages-v53-search-progress` and redeployed `event-search` with NDJSON progress streaming (`auth`, `validate`, `quota`, `embedding`, `vector_search`, `llm_verify`, `fallback`, `finalize`). The static search page now reads backend stages with `fetch`, maps streamed/backend errors to product copy, re-enables controls on timeout/error, validates query length/unsafe technical input on both client and Edge Function, and shows the signed-in Yandex user before the logout button.
- **Personalization / v52 static PKCE hardening**: published `preview-20260629-event-pages-v52-auth-static-pkce`; hardened the static-page Yandex/Supabase callback by mirroring the short-lived PKCE code verifier into a SameSite=Lax Secure cookie, explicitly re-applying returned sessions with `setSession`, preserving callback errors from initial auth-state overwrites, and adding a browser smoke for missing-verifier callbacks. Also tightened preview calendar-link checks so related-card ICS links do not falsely fail multi-day event pages.
- **Personalization / Yandex userinfo adapter**: deployed public Edge Function `yandex-userinfo` for Supabase Auth custom OAuth, transforming Yandex `id/default_email` JSON into OIDC-like `sub/email/name` claims, reconfigured `custom:yandex.userinfo_url` to the adapter with `email_optional=true`, and extended readiness checks with a live provider-config + adapter 401 smoke so the previous `Error getting user email from external provider` callback failure is covered.
- **Personalization / v51 Yandex PKCE callback fix**: published `preview-20260629-event-pages-v51-auth-pkce`; changed the authorized search frontend from implicit callback assumptions to explicit Supabase PKCE `exchangeCodeForSession(code)`, preserving same-page return URLs, cleaning callback params after session exchange, surfacing callback errors, and verifying `check:preview`, mocked PKCE browser UI smoke, readiness probes and a public mocked PKCE callback/search smoke.
- **Personalization / Yandex Auth redirect fix**: fixed the personalization Supabase Auth URL Configuration that still pointed to `http://localhost:3000`, setting `site_url=https://kenigevents.ru` and allowing `https://kenigevents.ru/**`; extended `scripts/check_authorized_search_readiness.py` with an Auth config probe and a no-localhost Yandex authorize redirect guard.
- **Personalization / v50 authorized search UX hardening**: published `preview-20260629-event-pages-v50-search-ux`, fixed the unauthenticated `/poisk/` leak caused by component CSS overriding `[hidden]`, removed prefilled/static cards from the dedicated search page, redesigned the Yandex login/search controls as full-width mobile-first UI, made the mobile terracotta drawer wrap instead of horizontal-scroll, and verified `check:preview`, mocked/browser public Playwright smokes, readiness probes, live pgvector RPC search and live Edge Function search with temporary authenticated Supabase users.
- **Personalization / v49 authorized search navigation**: published `preview-20260629-event-pages-v49-auth-pgvector` with browser-safe Supabase Auth envs enabled, added a dedicated `/poisk/` page, linked it from the mobile terracotta tag drawer / desktop nav / footer, and verified public search UI markers, `npm run check:preview`, mocked browser search-card rendering and live Edge Function search with a temporary authenticated Supabase user.
- **Personalization / Edge Function LLM verifier JSON hardening**: changed `event-search` Gemma 4 verifier to use `responseMimeType=application/json` with `responseSchema`, added robust JSON-object extraction, removed the incompatible `responseFormat` field after provider `400`, deduped LLM-ordered IDs and verified live `pgvector_gemini_embedding_2_llm_verify_v1` output for `урбанистика будущее города`.
- **Personalization / authorized search Supabase deployment**: configured `custom:yandex` in the personalization Supabase project, deployed Edge Function `event-search` with runtime secrets and `--no-verify-jwt` so CORS preflight works while POST remains JWT-checked in function code, and verified OPTIONS 200, unauthenticated POST 401 and provider redirect 302.
- **Personalization / Supabase deploy env names**: updated the authorized-search readiness gate to accept `PERSONALIZATION_SUPABASE_ACCESS_TOKEN` as the preferred control-plane token for the separate personalization Supabase project, with legacy `SUPABASE_ACCESS_TOKEN` only as fallback.
- **Personalization / authorized search UI smoke**: added `scripts/smoke_authorized_search_ui.py`, a mocked browser regression gate for the Yandex/Supabase authorized search UI that simulates a Supabase Auth callback, calls a mocked `event-search`, verifies shared split-action cards with like/share/not-interested/calendar actions and served-list metadata, and fixed the card renderer escaping helper so numeric zero values such as `data-rank="0"` are not erased.
- **Personalization / authorized search query facets**: added the Supabase migration and Edge Function wiring for compact weekday/time/admission query facets (`пятница`, `вечером`, `бесплатно`, `по регистрации`), applying them as bounded boosts over pgvector nearest candidates while keeping raw search text out of audit/logs and keeping cards sourced only from trusted snapshots.
- **Personalization / authorized search feed cards**: wired authorized pgvector search results to the same shared event-card renderer as `Смотрите дальше`, preserving detail navigation, like/unlike, share, “не интересно” and calendar actions; search result containers now carry `request_id`, `served_list_id`, `served_list_hash`, algorithm and surface metadata so strong actions from the one-line authorized search can be investigated against the exact served list.
- **Static site pages / Authorized search build env**: extended Smart Update → Kaggle handoff to pass browser-safe Supabase Auth/search public envs into Astro (`PUBLIC_PERSONALIZATION_SUPABASE_URL`, publishable key and `custom:yandex`) while keeping Supabase secret/service keys backend-only, so focus-group pgvector builds can render the Yandex-login one-line search UI once the provider and Edge Function are configured; added `scripts/check_authorized_search_readiness.py` for redacted env/live-probe gates before claiming browser Yandex auth.
- **Static site pages / Smart Update pgvector handoff**: wired the production `static_site_build` outbox handler to pass pgvector/Gemma/CDN configuration into the Kaggle runner (`--related-mode pgvector`, `--sync-pgvector-vectors`, `--pgvector-*`, `--gemma-related-*`, asset/ICS base URLs and status callback), added `JobTask.static_site_build` to the committed enum, documented the env contract, and added a unit test for the generated runner command.
- **Personalization / authorized search observability smoke**: added structured Edge Function response/log fields (`request_id`, `served_list_id`, `served_list_hash`, `timings_ms`, `llm_verifier`) without logging raw queries, and added `scripts/smoke_authorized_event_search_rpc.py` to create a temporary Supabase Auth user, reserve quota, embed a query with Gemini Embedding 2, call authenticated `search_events_by_embedding_v1`, record compact audit evidence, and clean up the smoke user/rows; live smoke for `урбанистика будущее города` returns event `6310` in top-3.
- **Static site pages / v48 Supabase pgvector semantic related canary**: published `preview-20260628-event-pages-v48-pgvector-gemma-kaggle` from Kaggle CPU with 70 real production-snapshot events; synced compact event search documents and `gemini-embedding-2/vector(768)` embeddings into the separate personalization Supabase project, added weekday/admission/searchability facets and model-scoped RPC filtering, built related chains through `event_related_candidates_by_event_id_v1` as `event_pgvector_related_chain_v1` / `supabase_pgvector_hnsw_cosine_v1` (`semantic_embeddings=true`), fixed the 6447 urban-planning golden anchor so `Архитектурно-урбанистическая студия` is first (`vector_similarity≈0.8592`, Gemma 4 verifier `llm_semantic_score=0.92`), hardened Gemma JSON parsing for duplicated structured parts, documented the remaining production gates for Yandex OAuth, Edge Function deploy and Smart Update → CDN promotion, and made the existing `/segodnya/` preview check true by separating continuing multi-day events into `Идут сейчас` when they would overcrowd the fast today list.
- **Personalization / Supabase pgvector authorized search**: applied `supabase/migrations/20260628_event_search_pgvector.sql` to the separate personalization Supabase project, enabling `vector(768)` event embeddings, closed search-document/card-snapshot tables, authenticated pgvector RPCs, quota/audit RPCs with raw-query hashing only, and a fallback-card RPC; backfilled 70 current static-site events with `gemini-embedding-2` vectors via `scripts/sync_event_search_vectors_to_supabase.py`; added the Supabase Edge Function source `supabase/functions/event-search`, the Astro `AuthorizedEventSearch` Yandex-login/search UI, public env docs, and the canonical design doc `docs/features/unsigned-personalization/authorized-event-search.md`. Direct anonymous table/RPC access is denied; deployment of the Edge Function and enabling `custom:yandex` remain external configuration gates.
- **Static site pages / v47 sparse related-chain and CDN verification**: published `preview-20260628-event-pages-v47-sparse-fixes` with 70 real production-snapshot events; renamed the current TF-IDF/cosine related layer to `event_sparse_related_chain_v1` / `local_tfidf_sparse_v1` (`semantic_embeddings=false`, mandatory `slot_type`, `lexical_similarity` evidence), removed popularity boosts from `pure_related`, fixed the 6447 anchor ordering so `Архитектурно-урбанистическая студия` ranks before `Музыка нашего города`, eliminated the forbidden user-facing `Платный вход` label in favor of `По билетам`, restored the 5077 registration link override, added event-type hashtags to related cards, moved source-count/update metadata to the end of the event details, fixed the Pianissimo image regression and verified v47 with `npm run check:preview` plus public Playwright. CDN media/ICS preview deploy is verified, while automatic Smart Update artifact promotion to CDN remains a separate gate.
- **Personalization / semantic vector retrieval architecture**: consulted the allowed external reviewers (`gemini` = Gemini 3.1 Pro High and `a-opus` = Opus 4.6 Thinking) on the event vector-search failure; updated `docs/features/unsigned-personalization/semantic-vector-retrieval.md` to make Supabase pgvector + `gemini-embedding-2/vector(768)` the accepted P0 retrieval sidecar for static related canaries and authorized search, with TF-IDF/cosine retained only as lexical/sparse rollback and with BGE-M3 demoted to a future comparison lane.
- **Static site pages / v46d vector related-chain and UI regressions**: published `preview-20260628-event-pages-v46d-vector-gemma-kaggle` with 50 real tomorrow/future events, event related-chain v2 built by offline vector retrieval plus Gemma 4 26B audit through the Supabase limiter (45 provider calls, partial with 5 transparent fallbacks), encrypted split Kaggle secret datasets for API-started Gemma verification, cache-hit rebuild evidence with `provider_calls=0`, and UI fixes for reset timestamp, sold-out CTA, hero photo CTA overlap, source-bold paragraphs, drawer auto-close, Kaliningrad update time and OCR hero parallax; public Playwright regression passed.
- **Static site pages / CDN media + stable ICS handoff**: moved the static-page media path from legacy bucket `kenigevents` toward CDN bucket `kenigevents.ru`: new Yandex media uploads default to `YC_STORAGE_BUCKET=kenigevents.ru` and emit `https://static.kenigevents.ru/p/...` URLs after the code rollout, the Astro build rewrites legacy `storage.yandexcloud.net/kenigevents/p/...` media to `PUBLIC_ASSET_BASE_URL`, deploy now also publishes stable `https://static.kenigevents.ru/ics/<event_id>.ics`, cleanup can delete both legacy and CDN Yandex buckets, `scripts/migrate_static_media_to_cdn_bucket.py` copies currently referenced active media into the CDN bucket before Kaggle/static-site previews, and Fly non-secret runtime env now points new legacy-code uploads at bucket `kenigevents.ru` while keeping `YC_STORAGE_PUBLIC_BASE_URL` unset until the code rollout.
- **Static site pages / v43 diverse preview and gallery polish**: published `preview-20260628-event-pages-v43` with 80 real production-snapshot events including 49 same-day events across 14 event types, fixed the event-page mobile brand tag to match the fullscreen gallery tag wrapping/geometry, preloads and decodes adjacent fullscreen gallery slides before auto-advance to remove black flicker, allows real paid price/range chips to be nofollow ticket links, and added build-size evidence: 80-event preview = 95 pages / 261 files / 28 MiB / 6.57s local build; full active snapshot estimate = 386 events / 403 pages / 1185 files / 128 MiB / 20.16s local build.
- **Static site pages / v42 static CDN enablement for code assets**: verified `static.kenigevents.ru` as a Yandex CDN front for the static-site bucket, split Astro code-asset CDN (`PUBLIC_ASTRO_ASSET_BASE_URL`) from event-media CDN (`PUBLIC_ASSET_BASE_URL`), published `preview-20260628-event-pages-v42` with `_astro/*` loaded from `https://static.kenigevents.ru/<build_id>/_astro/`, kept event images off that CDN until `/p/...` media is available, and added preview cache-control metadata (`_astro` immutable, HTML/JSON/ICS short-cache).
- **Static site pages / v41 mobile tag, gallery timing and today listing fixes**: aligned the mobile discovery tag shape with the fullscreen carousel service tag, kept the slower fullscreen visual-photo pan while shortening auto-advance to avoid a dead wait, removed paid/generic admission copy from the hero eyebrow, skipped unreliable non-mirrored Catbox URLs from fullscreen gallery slides, and split `/segodnya/` so long-running continuing exhibitions move to `Идут сейчас` while suspicious non-exhibition long ranges do not pollute the fast today dayparts.
- **Static site pages / v40 share, carousel and personalization architecture corrections**: closed the temporary share experiments and kept the single production `Поделиться` path as Web Share image file + text + URL with generated 1080×1350 fallback; slowed fullscreen visual-photo gallery pan by ~40% while preserving leftward auto-play motion; removed bare `Билеты`/`Платный вход` admission copy for paid events without price, using `По билетам` and real price/range when available; added JSON-LD paid-price extraction; documented Kaggle as a controlled batch executor/publisher protocol and formalized multi-horizon golden interest facets plus personal feed architecture.
- **Static site pages / Kaggle CPU builder and status integration**: added a reusable `StaticSiteBuilder` Kaggle script kernel plus `scripts/run_static_site_builder_kaggle.py`, reusing the existing KaggleClient/dataset-source flow and the Kaggle status-ledger contract; fixed Kaggle-specific failures around source packaging, read-only `/kaggle/src`, Node 20 vs Astro Node >=22.12, and oversized output downloads; verified a 50-event production-snapshot build on Kaggle CPU as `preview-20260628-event-pages-prod50-kaggle-v44` with `static_site_build_result.json` and a tar.gz artifact; added the coalesced `static_site_build` outbox task for delayed post-Smart-Update rebuilds when `ENABLE_STATIC_SITE_KAGGLE_BUILDER=1`.
- **Static site pages / gallery chrome, SEO controls and phone CTA v32**: published `preview-20260627-event-pages-v32`; made the fullscreen gallery service tag a top-flush navigable link, corrected visual-photo auto-pan to `42%→58%` right-to-left motion with reverse pan only for manual backward navigation, changed fullscreen captions to inline/subline stripes instead of a full-width slab, marked service-only feedback controls `data-nosnippet`, reordered event-card text to title before time/status, added a selected handset/ringing phone SVG icon to phone CTAs, and expanded preview/Playwright checks for these contracts.
- **Static site pages / mobile hero drawer and gallery v30**: published `preview-20260627-event-pages-v30`; changed the mobile discovery drawer into one monolithic sliding object with the closed handle staying visible after scroll, kept the on-hero photo CTA inside the visible viewport, made fullscreen visual-only photos use cover + soft pan instead of black side fields, added pointer/touch swipe hardening for the hero gallery, compacted the source/mentions gate as the bottom strip of the info block, simplified the icon fact block, and added an explicit `Отменить` action on the `Не интересно` grey plate.
- **Static site pages / gated sources and hero gallery v29**: published `preview-20260627-event-pages-v29`; gated public source links/source views behind a registered-user notice, replaced `Коротко` with icon facts (venue+address, entry/status, optional Pushkin/festival), added footer contact `info@kenigevents.ru`, made calendar eligible to become the primary CTA for short free/no-purchase events, added an on-hero `Фото N` gallery CTA with lazy `data-gallery-src` slide hydration and JSON-LD `image[]` gallery assets for SEO/GEO, animated the mobile drawer panel with the handle, and corrected the 5370 preview fixture from false-free registration to paid/ticketed while recording the production false-free source merge as a separate event-quality issue.
- **Static site pages / hero fullscreen gallery v28**: published `preview-20260627-event-pages-v28`; made the mobile drawer dropdown a flat no-radius rail with plain text links, added tap/click fullscreen hero image gallery with manual next/prev/swipe controls and a final similar-event CTA slide, moved the modal to `document.body` at open time to avoid hero-card clipping, expanded `check:preview` gates, refreshed preview source-like/view counters from the production Supabase aggregate, and recorded Playwright smoke evidence. The smoke confirms static-preview likes are same-browser/local only: the 5370 hero like increments `170 -> 171` and reflects on related cards after navigation, but makes no server write request.
- **Static site pages / product cleanup v27**: published `preview-20260627-event-pages-v27`; stabilized visual-only hero sizing with `svh` to avoid mobile browser chrome scale jumps, added current-event like/unlike controls with honest aggregate counts and hidden-zero share counts, added compact source-count/source-view facts while removing the user-facing Telegraph link, clustered under-card `Поделиться` near the right-thumb like action, demoted `Не интересно` styling, hid the closed hero drawer handle after the hero so it does not cover the feed, and started a laconic footer navigation block with icon-led social links.
- **Static site pages / mobile drawer, hero gallery policy and split cards v26**: published `preview-20260627-event-pages-v26`; changed the mobile navigation into a true drawer whose terracotta handle moves down with the rail, removed chevron icons and the large after-hero logo-button header, clamped the drawer handle so it is not clipped above the viewport, kept parallax constant-scale/translate-only to avoid end-of-motion snap, made `split-actions` the normal feed-card baseline with visible under-card `Поделиться`, removed event-page A/B/debug copy, fixed JSON-LD `validFrom` to ISO 8601 with timezone, and documented multi-image hero/gallery plus Smart Update face/OCR/focal metadata requirements.
- **Static site pages / mobile discovery sliding navigation v24**: published `preview-20260627-event-pages-v24`; replaced the rejected popup-like mobile discovery menu with a full-width top navigation row that slides down from the hero tag, keeps only real generated links (`Сегодня`, `Выходные`, `Все анонсы`), preserves the terracotta tag as the handle, and adds acceptance checks that the menu is a fixed 100vw transform-based tray rather than a floating card.
- **Static site pages / mobile discovery top sheet v23**: published `preview-20260627-event-pages-v23`; turned the hero brand tag into a no-JS `<details>` top-sheet menu with real generated links (`Сегодня`, `Выходные`, `Все анонсы`), removed the decorative under-tag stripe and mobile hero grid/top-line artifact, enabled stronger parallax for visual-only cinematic/parallax hero pages, and removed dynamic zoom changes so hero motion no longer has a sharp scale jump.
- **Static site pages / mobile hero edge-to-edge v22**: published `preview-20260627-event-pages-v22`; hardened the event hero so the OCR/poster image itself is verified at full mobile viewport width (`x=0,width=viewport`), switched the TASS-inspired service tag from borrowed blue to the site brown palette, kept the full header reveal after `is-past-hero`, strengthened parallax lab zoom/offset checks, and made the hero review route compare variants on the same event.

- **Static site pages / event hero composition v20**: published `preview-20260627-event-pages-v20` with a real mobile hero composition pass: full-bleed 100vw hero visuals, explicit `data-hero-composition` variants (`poster-billboard`, `poster-attached-card`, `photo-cinematic-sheet`, `photo-parallax-sheet`, `compact-ticketing`), immersive mobile header, breadcrumbs moved below/hidden from the first mobile screen, dominant primary CTA with secondary calendar/share, sticky CTA suppressed over the hero, `/lab/hero/` composition lab and `/lab/hero/review/` live viewport review route while preserving OCR no-crop/no-blur policy and no runtime OCR/ML.

- **Static site pages / event hero v19**: published `preview-20260627-event-pages-v19` with a deterministic strong event hero (`poster-stage` for OCR/unknown posters, `photo-cover` for visual-only images, `fallback-art` for no image), a `/lab/hero/` QA route, Gemini Pro + Opus review traceability, CTA-before-facts mobile decision order, and icon-style under-card share/like controls for the split-actions A/B variant.

- **Static site pages / event-card UI A/B v18**: added preview `preview-20260627-event-pages-v18` with page-level feed-card variants: A keeps one overlay action row, B tests a two-row card with calendar/negative utility actions inside and right-aligned share + thumb-reachable like under the card; preview checks now cover both variants, feed calendar gating and parseable JSON-LD.

- **Static site / Telegraph social footer v17**: added the shared editorial social footer to the Astro site with Telegram/VK/Max SVG icons and crawlable links (`@kenigevents`, `@kldevents`, `kenigeventsofficial`, `klgdevents`, VK channel, Max); added the Max link to the plain Telegraph footer and footer idempotency tests; preview target is `preview-20260627-event-pages-v17`.
- **Telegraph footer / target attrs**: made social-footer replacement tolerate Telegraph-added `target="_blank"` anchor attributes so Max rollout/backfill does not duplicate existing footer blocks.
- **Static site pages / personalization contract v16**: published `preview-20260627-event-pages-v16`; changed discovery JSON from display-only `events[]` to the documented `event_detail_related` manifest with `related_static[]`, moved client state to DB-compatible `ke_personalization_profile` UUID ids, added consent-gated local `rankEventDetailRelated` filtering/rerank/top-up, attached `served_list_id` / `served_list_hash` to local strong-action logs, and removed fake share-count fallback.
- **Static site pages / discovery hydration and 4:5 media v15**: published `preview-20260627-event-pages-v15`; changed `visual_only` / no-meaningful-OCR media from vertical 3:4 to vertical 4:5 cover frames, reclassified event `4913` («Пионеры советской археологической науки…») as `visual_only`, omitted the current year in visible same-year dates, and added a static-seed discovery contract: up to 10 preloaded feed cards in HTML, local negative-interest filtering after JS activation, one automatic same-origin `/data/discovery/<event_id>.json` top-up, then explicit `Показать ещё`.

- **Static site pages / production source-like counters**: added `reaction_counter_sync.py` plus `scripts/sync_reaction_counters_to_supabase.py` to aggregate raw Telegram/VK source likes/views from Fly SQLite into the separate personalization Supabase counter table without coefficients; backfilled Supabase from the 2026-06-27 production snapshot (`2863` events, `31823` raw source likes, `1544342` views) and wired TG/VK metric upserts to queue best-effort source-counter refreshes when personalization Supabase secrets are configured.

- **Static site pages / visual-only media and feed-card fit v14**: published `preview-20260627-event-pages-v14`; corrected selected no-meaningful-OCR preview images (`4512`, `3730`, `6322`) to `visual_only` so they crop/fill strict vertical 3:4 frames, kept real OCR posters in natural-ratio preserve mode, and removed the calendar icon from feed cards while keeping `.ics` calendar actions on event detail pages.
- **Static site pages / OCR-safe media and navigation fix v13**: published `preview-20260627-event-pages-v13`; removed duplicate/backdrop poster underlays and `object-fit: contain` fixed frames for OCR/unknown media, rendering them in natural aspect ratio across hero/cards/listings; kept strict vertical 3:4 cover only for `visual_only`; hid zero like/share counters; disabled double-tap like because it raced with full-card navigation while preserving explicit like-button animation and SEO/GEO crawlable links.
- **Static site pages / repost icon and counter freshness plan v12**: published `preview-20260627-event-pages-v12` with a VK-like `Icon24ShareOutline`-style repost/share icon, added the reaction-counter freshness architecture, documented that scanners are not yet syncing source metrics to Supabase, and selected manifest-first counter updates instead of full page rebuilds for like ticks.
- **Static site pages / event counters and calendar gating v11**: published `preview-20260627-event-pages-v11` with Supabase-backed aggregate reaction counters seeded from production TG/VK/source metrics for the preview events, UI-only total like counts without exposing source/service split, Data API column grants for public totals only, calendar actions limited to one-day events, and Playwright proof for 3:4 media, native share, double-tap like, no source-breakdown leak and full-card navigation.
- **Static site pages / explicit feedback controls**: published `preview-20260627-event-pages-v6` with right-thumb like buttons and visible aggregate counts, unlike/not-interested local feedback, compact local raw feedback report, icon calendar links served as inline `.ics`, clearer source-only CTA copy, favicon, duplicate share UI removal, fast same-origin prefetch markers, and sticky CTA hiding when the discovery feed is reached.
- **Static site pages / neutral discovery feed**: published `preview-20260627-event-pages-v5` so anti-bubble/diversity is treated as an internal ranking/composition constraint inside `Смотрите дальше`, not as a visible `Попробовать другое`/`Открыть новое` user-facing block.
- **Static site pages / event page UX rollback-forward**: published `preview-20260627-event-pages-v4` to correct the v3 event-detail regressions: the full description is visible again instead of hidden in `<details>`, split horizontal related/explore rails were replaced by one mobile-first vertical `Смотрите дальше` discovery feed with desktop grid behavior, and the `Поделиться` button is always visible with native Web Share API first plus copy-link fallback when the browser/webview does not expose system share.
- **Static site pages / preview hardening pass**: published `preview-20260627-event-pages-v3` after consultant review with real static `/segodnya/` and `/vyhodnye/` listing pages, header links to those pages, no-nested-anchor poster recommendation cards with mandatory visual slot plus `.ics`/open/share actions, same-occurrence duplicate exclusion for `6437`/`6438`, source-only paid copy changed to `Платный вход`, weak-address map CTA gating, copy-link fallback, venue/category cleanup and expanded `check:preview` gates for all event pages, ICS files, sitemap entries and raw HTML artifacts.
- **Static site pages / event page visual review pass**: published `preview-20260627-event-pages-v2` after mobile visual feedback, making the page more image-led and less verbose, adding Web Share API system share behind the `Поделиться` button, turning related items into image feed cards, preserving poster visibility with `object-fit: contain`, and renaming the anti-bubble block to `Попробовать другое`.
- **Static site pages / Astro SSG preview**: added the first real `site/` Astro SSG vertical slice for `kenigevents.ru` event pages, using 10 real production event fixtures, `/sobytiya/<stable-slug>/`, no-JS `event.ics`, preview `sitemap.xml`/`robots.txt`, noindex preview canonical URLs, static related/anti-bubble blocks and Yandex Object Storage preview deploy scripts; published `preview-20260627-event-pages-v1` and verified the required public URLs.
- **Static site pages / consultant review traceability**: added an application matrix for the full event-page MVP consultant review, mapping each major point to accepted, tightened, deferred or rejected decisions and linking it to the canonical merged Astro SSG skeleton.
- **Static site pages / Astro implementation boundary**: clarified that the event-page work is not yet an Astro build in `events-bot-new`; the next implementation target is an Astro SSG vertical slice, not one-off test HTML. Archived the latest external MVP review and tightened the merged skeleton: no hidden LLM fragments in P0, promo omitted by default/limited to one labeled native card, and first release gates now require a real Astro generator for `/sobytiya/<stable-slug>/index.html`.
- **Static site pages / Gemini UI-UX comparison**: archived the user-provided Gemini comparison of Variant A vs Opus Variant B and extracted the merged implementation skeleton for the first event-page build: static-first MVP constraints, `H1` in the main column, desktop 8/4 grid with transactional sidebar, mobile sticky CTA, separate “Другие жанры рядом” anti-bubble block, labeled promo slot and concrete SEO/GEO gates.
- **Static site pages / independent Opus UI-UX variant**: added a separate `a-opus`-designed event page skeleton for production event `5878` («Песни СССР») with mobile/desktop wireframes, CTA/share/calendar contract, SEO/GEO/schema/fact blocks, data/analytics contract and P0 gates; added a Variant A vs Variant B comparison brief plus a copy-paste consultant prompt. Gemini Pro comparison was attempted only on allowed Pro models and recorded as quota-blocked (`429 RESOURCE_EXHAUSTED`), with no Flash/Lite substitution.
- **Static site / personalization deploy target**: fixed the canonical Yandex Object Storage target for the personalized `kenigevents.ru` static site to bucket `kenigevents.ru`, with `KENIGEVENTS_SITE_*` local/Fly secret names and explicit separation from the existing media/poster bucket default `kenigevents`.
- **Personalization / gated Supabase RPC ingest**: refined the thin-runtime write-path policy so production still defaults to `same_origin_endpoint_v1`, but `supabase_rpc_ingest_v1` is now an allowed lightweight mode when implemented as a dedicated append-only RPC with closed table grants, explicit function execute grants, fixed `search_path` for `SECURITY DEFINER`, compact typed payloads, dedupe/quota/storage guards and no raw JSON persistence; direct browser table insert/update/select remains forbidden.
- **Static site pages / event page product design**: added the concrete product/UI spec for «Полюбить Калининград Анонсы» event detail pages, mapping the current Telegraph infoblock to owned static pages, defining mobile/desktop layouts, CTA hierarchy (ticket/register/calendar/share/copy/save), related-events personalization placement, promo disclosure/frequency rules, analytics constraints, SEO/GEO requirements and the first 5–10 real-event vertical slice for the `kenigevents.ru` bucket/domain.
- **External consultant policy**: codified that architecture/deep-review consultations must use Gemini Pro class (`gemini-3-pro-preview` or `gemini-3.1-pro-preview`) or Opus (`a-opus`/Antigravity or Claude `Opus` alias when available); Flash/Lite/Gemma outputs are supplementary probes only. Reclassified the 2026-06-27 Flash-Lite personalization review as non-authoritative and recorded Pro retry blockers.
- **Personalization / write-path critical review**: added a self-review plus transparent Gemini review artifact for commit `634a896c`, keeping the status at engineering-spike only and recording the next P0 gates: first canary through `same_origin_endpoint_v1`, `supabase_rpc_ingest_v1` as a gated spike, SQL grants/RLS tests, storage/quota/kill-switch guards, surface cap `24` for `event_detail_related`, bot fail-closed behavior and write-path equivalence fixtures.
- **Incident / outbox ICS publication backlog (INC-2026-06-25)**: formalized the Supabase Storage ICS upload regression, repaired 36 last-24h production ICS/calendar rows via the documented Storage API path with DB backups, requeued eligible Telegram event publications, and recorded remaining LLM-first/manual-review blockers.
- **Personalization / analytics conformance audit**: expanded the neural-flow mapping against `alanytics.md` so each proposed component is marked accepted, modified, deferred, or out of MVP. Corrected the terminology: `session`/`short`/`mid`/`long` are the time horizons from the source analytics, while negative interests are a separate axis, not a fifth period; the draft DB horizon enum now reflects that.
- **Personalization / neural-flow clarification**: made the design explicit that event enrichment/vectorization is a post-import/static-build side job, not part of the critical canonical event import transaction; refreshed the README data model so Supabase uses compact session summaries by default, raw telemetry is sampled/debug-only, and profile snapshots carry session/short/mid/long horizons with a separate negative-interest axis. The MVP scoring formula now names the actual vector features (`dot_session_event`, `dot_short_event`, `dot_mid_event`, `dot_long_event`) that later feed CatBoost/LightGBM.
- **Personalization / compact profiles and learned-ranker flow**: corrected the neural-flow/database design so Supabase stores compact session summaries and profile snapshots instead of an unbounded raw telemetry firehose; made session/short/mid/long interest horizons explicit while keeping negative interests as a separate axis; documented where event/profile vectors are used in scoring and how CatBoost/LightGBM becomes the first learned ranker once compact labels exist.
- **Personalization / vector-flow correction**: corrected the neural-flow and model-selection docs so external `gemini-embedding-001` is not shown as a mandatory MVP vector step. MVP now builds local deterministic feature vectors from normalized enrichment fields; Google semantic embeddings remain an optional offline eval/upgrade path with known AI Studio limits. The diagram was updated accordingly.
- **Personalization / neural flow diagram**: added the actual SVG diagram requested for the personalization neural-flow goal at `docs/features/unsigned-personalization/assets/neural-flow.svg` and embedded it into `neural-flow.md`, so the flow is available as a clickable/viewable image rather than only Mermaid text.
- **Personalization / neural flow result document**: added `docs/features/unsigned-personalization/neural-flow.md` as the readable end-to-end flow showing where each neural model is used, which data it receives/produces, where outputs are stored, how anonymous profiles are updated, which limits apply, and how the original analytics roadmap maps to MVP/scale/mature stages.
- **Personalization / analytics roadmap clarification**: clarified that the original personalization analytics recommendations are not rejected; they are staged. The model-selection doc now maps each recommendation to MVP, scale, mature, research, or non-hot-path usage, including how to install/enable pgvector, FAISS/Qdrant-style ANN, CatBoost/LightGBM, TensorFlow/two-tower, EmbeddingGemma/local Gemma, and why these should wait for telemetry/catalog scale instead of being day-one dependencies.
- **Personalization / Google model quota research**: expanded the LLM model-selection doc with targeted web research plus the user-provided Google AI Studio project limit snapshot for lower-cost Google models. The decisive project quotas are now documented: `gemini-3.1-flash-lite` = `15 RPM / 250k TPM / 500 RPD` (repo limiter `13 / 240k / 450`), `gemma-4-31b-it` = `15 RPM / unlimited TPM / 1500 RPD`, `gemini-embedding-001` = `100 RPM / 30k TPM / 1000 RPD`, while `gemini-2.5-flash-lite`, `gemini-2.5-flash`, `gemini-3-flash-preview`, and `gemini-3.5-flash` are all only `20 RPD` and therefore excluded from routine enrichment. The processing chain explicitly shows which data each planned model handles; MVP remains no online LLM, `gemini-3.1-flash-lite` primary, `gemma-4-31b-it` fallback/review, and local feature vectors first, with `gemini-embedding-001` only as an optional semantic embedding candidate requiring a Supabase limiter row before bulk runs.
- **LLM / live model availability evidence**: ran real provider smoke checks for
  the personalization/static-site model candidates instead of relying on docs
  only. `models/gemma-4-31b-it` answered through `GOOGLE_API_KEY`,
  `GOOGLE_API_KEY2`, and `GOOGLE_API_KEY3`; `gemini-3.1-flash-lite` answered
  through `GOOGLE_API_KEY2`; Supabase limiter RPCs (`google_ai_reserve`,
  `google_ai_mark_sent`, `google_ai_finalize`) and full
  `reserve -> provider -> finalize` calls passed for Gemma 4 and Gemini Lite.
  OpenAI `gpt-4o-mini`/`gpt-4o`, Responses models
  `gpt-5.4-mini`/`gpt-5.4-nano`/`gpt-5.5`, OpenAI
  `text-embedding-3-small`, and Google `gemini-embedding-001` /
  `gemini-embedding-2` were also live-smoked. Documented the important Gemma 4
  runtime finding: use `thinking_config.include_thoughts=false` with
  `thinking_level=MINIMAL`; `thinking_budget=0` is rejected by the provider.
- **Personalization / model-selection decision**: added
  `docs/features/unsigned-personalization/model-selection.md` to explicitly walk
  the original personalization analytics (`alanytics.md`) proposal-by-proposal:
  accepted deterministic online ranking, accepted offline enrichment + embeddings
  after eval, deferred CatBoost/LightGBM/two-tower/vector DB until telemetry
  exists, and documented unavailable current access paths for local
  EmbeddingGemma/Gemma E2B/E4B/12B (missing HF token/local ML stack; Google AI
  API currently exposes many Gemini models plus Gemma 4 26B A4B/31B for these
  keys). The MVP model set is now: no online LLM; `gemini-3.1-flash-lite` as
  primary offline enrichment candidate; `gemma-4-31b-it` as quality
  fallback/review with mandatory thinking config; local feature vectors first and
  Google `gemini-embedding-001` / `gemini-embedding-2` only as optional semantic
  embedding eval paths; OpenAI embeddings or GPT-5.x eval only after explicit
  complimentary-token eligibility/budget guard is confirmed.
- **Docs / Static event pages + anonymous personalization design**: added the canonical event-only `kenigevents.ru` static-site plan with Astro/Yandex static-first architecture, Fly SQLite vs Supabase personalization DB boundary, future-event scope, Telegraph one-month dual-run, consent-banner MVP, SEO/GEO/JSON-LD contract, search-engine-aware deletion/retention policy, and explicit responsive discovery rules where “feed” means mobile feed while desktop gets a native grid/list/modules UX; grounded the plan in the neighboring local `/home/dev/projects/kdg80` Astro implementation (event leaf pages, preview-prefix deploy, manifest-first dynamic state, asset gates); added the anonymous personalization MVP doc for localStorage + Supabase telemetry/profile without auth, viewport-aware telemetry, model/embedding candidate evaluation, DB/RLS/retention draft, Smart Update boundary contract, real-data LLM stress scenario with an offline prompt-pack builder/validator (`unittest OK`, real-data pack validation OK), Gherkin scenarios, reusable browser reference module/demo for local-first personalization, and a Playwright contract test against that module (`4 passed`).
- **Promo campaigns / VK channel activity**: added `vk_channel_publish` for compact Afisha VK messenger/channel-style promos in the `80 историй о главном` campaign. It uses the documented `messages.send` contract only when an explicit `VK_AFISHA_CHANNEL_PEER_ID(S)` is configured, sends image attachments with a short one-link event copy, records `promo_exposure` evidence, and skips safely while VK's public Channel posting API is not documented.
- **Incident / future event date + source-default venue regressions (INC-2026-06-24)**: audited the active future production inventory, repaired high-confidence date/venue/non-event/description defects, and edited affected public `@kldevents` captions. The Telegram Monitoring prompt/schema now treats Russian numeric dates as `DD.MM`, keeps month-word/hashtag dates authoritative, forbids gate/floor/address/price/coordinate numbers as date/time anchors, skips retrospective reports without a future invite, and states that event-local venue/address evidence beats a source default. Added a narrow single-event source-date correction guard and server-side candidate grounding so an explicit offsite address can replace a seeded `source.default_location` when the extractor omitted venue. Production mitigation repaired events `2872`, `4795`, `5493`, `5766`, `5783`, `6213`, `6223`, `6252`, `6276`, `6286`, `6333`, and `6334`; closure remains gated on replay fixtures through Telegram Monitoring server import + Smart Update and a clean deploy SHA.
- **Contour SVG generator / FLUX line-art probe**: added a separate Kaggle
  research probe for FLUX raster line-art experiments. The default path uses
  public non-gated `ModelsLab/flux.1-dev` via `FluxImg2ImgPipeline` with
  bitsandbytes NF4 quantization on Kaggle T4, while official BFL gated backends such as
  `FLUX.1-schnell` / `FLUX.1-Canny-dev` are explicit and fail-loud without
  accepted HF credentials. The probe can run
  `direct_photo`, `edge_mask`, `CG3_fused_balanced`, and `CG4_minimal_clean`
  variants from the same source-photo/guide-bank inputs, saving `edge_mask.png`,
  raw FLUX outputs, normalized black-on-white line masks, burgundy previews,
  contact sheet and JSON report under a stable Kaggle notebook slug
  `zigomaro/contour-svg-flux-probe`.
- **Contour SVG generator / neural branch v0.2 line-art batch**: added a
  guide-only multi-mask ControlNet experiment for raster line-art research.
  New `contour_svg.guide_bank` builds role-separated `G*` and `CG*` guides
  from source photos, including `edge_mask.png`, object/occluder masks,
  silhouette, structure, detail and fused guides. New
  `contour_svg.line_art_experiments`, `kaggle/ContourSvgLineArtBatch`, and
  `scripts/run_contour_svg_line_art_batch_kaggle.py` run Lineart/Scribble
  ControlNet control-only and line-init branches across all images in
  `docs/features/countur_svg_generator/to_do`, with the prepared guide as the
  default generation input/control image instead of source-photo init. Each
  candidate now exports raw PNG, black-on-white line mask, cleaned mask,
  burgundy preview, JSON metrics/gates and contact sheets; SVG finalization is
  explicitly out of scope for this experiment.
- **Contour SVG generator / tower Kaggle run controls**: the stable
  `ContourSvgGenerator` Kaggle launcher now writes an explicit
  `contour_run_config.json`, so benchmark runs can select configs such as
  `examples/tower_92_11_16.yaml` without renaming the notebook. The launcher
  also includes registered `GOOGLE_API_KEY4` in the encrypted key payload and
  derived shared-limiter overflow pool. Full runs now export root/debug
  `edge_mask.png` (primary-object edges before occluder subtraction) plus
  typo-compatible `egde_mask.png` aliases next to the canonical
  occluder-subtracted `edge_map.png` for downstream neural probes and operator
  review; guide extraction now uses the primary object mask as its base instead
  of the already occluder-subtracted visible mask so over-aggressive occluder
  segmentation does not erase the architectural structure. The neural-branch
  Kaggle launcher can now mount a freshly downloaded artifact directory through
  `--artifacts` instead of being locked to the bundled sample, and the neural
  input preparation prefers `edge_mask.png` when available. Run slugs now keep
  the timestamp/UUID suffix even with long labels to avoid local artifact-folder
  collisions.
- **Contour SVG generator / neural branch line-init fix**: changed the separate
  neural branch default from source-photo img2img to line-to-line img2img:
  prepared edge/mask/feature line maps are now both init image and ControlNet
  condition, source-photo init is allowed only in explicit `photo_assisted`
  research mode, and positive prompts no longer mention photos. Added strict
  line-mask outputs plus transparent/burgundy previews and hard gates for
  photo/color leakage, line density and foliage-line overlap so bad
  thresholded-photo outputs cannot be selected as `result.png`.
- **Contour SVG generator / neural branch probe**: added a separate
  neural line-art probe (`contour_svg.neural_branch`,
  `python -m contour_svg neural-branch`, `kaggle/ContourSvgNeuralBranch`, and
  `scripts/run_contour_svg_neural_branch_kaggle.py`) that reuses the existing
  Kaggle status pattern under stable kernel `zigomaro/contour-svg-neural-branch`.
  The initial T4 run completed with five proposal-only PNG candidates,
  `result.png`, `result_raw.png`, `result_thresholded.png`, contact sheets and
  stage status events. That photo-init run is kept as a negative probe because
  it remained below the bold two-color postcard target; the follow-up line-init
  fix above is the current policy.

- **Contour SVG generator / recovery graph milestones**: added typed
  `EvidenceInventory`, `BuildingShell`, `PlaneGraph`, and `FeatureGraph` hard
  gates with JSON/overlay/score artifacts plus shell-only, plane-scaffold and
  feature-scaffold SVG/PNG diagnostic candidates for the `audit_1527` regression
  pack, so the pipeline proves global building mass, perspective planes and
  facade element ownership before final postcard rendering.
- **Smart Update — LLM dedup adjudicator over widened recall (INC-2026-05-30 opt 1)**: added a create-path-only last-line dedup gate that fixes the recall failure behind the active production duplicates. When every deterministic matcher + the match/create bundle + rescue + `_pre_create_duplicate_probe` returned no-match, Smart Update now re-fetches a WIDER candidate set (date ±1 day + soft-city, NOT gated by exact location/time), blocks it down by a cheap title/venue/ticket/poster key (top 8), and asks an LLM (`_llm_dedup_adjudicator`, decision-only JSON `action/match_event_id/confidence/reason_code/reason`) whether the candidate is a duplicate. The decision passes a deterministic guard ladder (`_dedup_adjudicator_accept_merge`): threshold `≥0.80` (`≥0.90` for `allow_parallel` venues); doors/start time skew accepted only as `doors_start_skew ≤90 min`; unrelated-title overrule except `junk_location_same_venue`; `generic_ticket_false_friend`; and a hard invariant that the same `source_url` + a time conflict always creates (legitimate multi-session split, e.g. `5426`/`5427` from `t.me/gusmuseum/4509`). This merges the doors/start (bucket A), venue-string-variant (B), junk-location (C) and two-ticket-vendor/identical-anchor (D) siblings the anchor-gated shortlist was dropping, while keeping multi-session / parallel / distinct same-venue events separate. Create-path only — it never overrides an existing match — skipped for `parser:*` and `anchor_forced`, and gated by `SMART_UPDATE_DEDUP_ADJUDICATOR` (default ON). The deterministic `opt 3` recall-widen and `opt 5` source_url idempotency guard from the original plan were dropped as unsafe/ineffective (they would merge legitimate multi-session/multi-event-from-one-post rows); both fold into this adjudicator. Covered by `tests/test_dedup_adjudicator.py` (14 cases incl. the same-source-url session-split veto that must hold even when the LLM says match) and documented in `docs/features/smart-event-update/README.md`.
- **Incident / active duplicate events — dedup recall gate (INC-2026-05-30)**: investigated current production duplicates against a freshly pulled prod snapshot (`db_prod_fresh_20260530.sqlite`, 2026-05-30 08:48 Europe/Kaliningrad; the prior local snapshot was 11 days stale and under-counted). Found **27 live duplicate pairs** in the future window (civic-generic titles excluded), with the bug actively producing dups within the last 1–2 days (`5446`, `5464`, `5496`, `5411`). Root cause is architectural: the dedup shortlist that feeds both `_llm_match_or_create_bundle` and `_pre_create_duplicate_probe` is gated by exact `location_name` + exact time-anchor pre-filters before any semantics run, so a sibling whose venue string drifts (alias/box-office/ticket-vendor) or whose time differs only as doors-vs-start/matinee skew is removed from recall and never compared (buckets A+B+C = 19/27). The smoking gun `5125`/`5126` has identical date/time/venue/address yet survived because two ticket vendors defeat probe Branch 1 and `location_name` was not yet canonicalised at probe time. Filed canonical incident record `docs/reports/incidents/INC-2026-05-30-active-duplicate-events-recall-gate.md`, added it to the active regression-contract index, and agreed an LLM-first fix order `3 → 5 → 1` (venue-resolve-before-filter + doors/start time-role → create-path idempotency guard → LLM dedup adjudicator over widened recall). Title-emoji normalisation (former opt 4) was dropped: on current data `_titles_look_related` already tolerates the VK writer's `🎤/🎭 + Спектакль/Концерт «…»` wrapper, so recall — not relatedness — is the bottleneck.
- **Incident / future event quality repair (INC-2026-05-17, 2026-05-28)**: ran a fresh production DB quality audit, LLM-first repair dry-run, and transactional high-confidence production data repair for duplicate/venue regressions. Collapsed duplicate clusters `5229/5330`, `4982/5014`, `4788/4832`, `2758/3655`, `4957/5239`, `5116/5210`, `5186/5187`; repaired venue fields for `4978`-`4981`, `4060`, `5345`, `5404`; rebuilt affected Telegraph/month surfaces and documented evidence in the incident record. Left `4870` review-only because no source-grounded venue was available.
- **LLM / gpt-4o daily spend guard**: added a shared wrapper-level cap for `gpt-4o` requests. `FOUR_O_GPT4O_DAILY_TOKEN_LIMIT` defaults to `950000`; before sending `gpt-4o`, the bot checks today's `token_usage` total when Supabase is available (falling back to in-process counters) and routes the request to `FOUR_O_GPT4O_FALLBACK_MODEL` (`gpt-4o-mini`) if the estimated call would cross the cap. Covered by an `ask_4o` fallback regression test and documented in `docs/llm/request-guide.md` / `.env.example`.
- **Partner promo — multi-activity in one campaign (2026-05-26)**: the campaign card now has a `➕ Активность` button that opens a condensed FSM (surface → slot → count → confirm) reusing the existing creation steps but skipping end-date and mode — both inherit from the campaign. Backed by `promo.add_partner_activity_to_campaign(PartnerActivitySpec)`; archived campaigns refuse new activities with an explicit "сначала восстановите" message. The card's "Активности:" section now lists every PromoActivity row with human-readable labels: technical keys (`video_general`, `popular_review`, `first_two_slots`) are translated through `_SURFACE_LABELS` / `_PROFILE_LABELS` / `_SLOT_POLICY_LABELS` and `_humanize_activity` to "🎬 Видеоанонс · Популярное · слот 1–2 · всего показов: 3". Live E2E verified end-to-end via @The_day_of_kk → @eventsbotTestBot on an isolated prod-snapshot copy: create campaign through 🎬, add second activity through ➕ Активность, card renders both with human labels. Added unit tests for `add_partner_activity_to_campaign` (happy path, archived rejection, vk_repost surface), card-keyboard tests (button shown when active / hidden when archived), and a card-text assertion that both activities appear with the new labels and no raw technical keys leak. Updated the canonical spec (`docs/features/promo-campaigns/partner-promo.md`) with §6.1 add-activity flow, Gherkin scenarios for the multi-activity card, and the human-label contract.
- **Guide excursions / VK digest MVP (2026-05-19)**: added postponed VK wall-post fanout for the latest successful guide `new_occurrences` digest issue to `vk.com/uhtykaliningrad` (`ENABLE_GUIDE_DIGEST_VK`, `GUIDE_DIGEST_VK_TARGET`, `/guide_digest_vk`). The VK render is one plain-text post with first-line count + months, uses `vk.cc` shortening for Telegram registration/source links, stores VK evidence in `guide_digest_issue.published_targets_json`, and reuses the shared `post_to_vk` 10-minute postponed queue/community-author contract. Added guide VK source seeds for `vk.com/ruin.keepers` and `vk.com/narodexcursovod`; documented the rollout pitfalls and smoke checks.
- **VK postponed publishing (2026-05-19)**: new outgoing VK community wall posts now go through postponed publication instead of immediate wall publishing. Shared `post_to_vk` reserves `publish_date` in `Europe/Kaliningrad`, keeps at least a 10-minute gap from now and from the latest already postponed post in the target community, and moves night slots before 06:00 to 06:00. The existing community-author contract (`owner_id=-<group_id>`, `from_group=1`, `signed=0`) is preserved; old posts are not changed. Added regression tests and documented the runtime knobs in `docs/features/vk-publishing/README.md`.
- **Incident / VK posts authored by personal user (INC-2026-05-19)**: fixed shared VK wall publishing so future `kenigeventsofficial` daily posts and `klgdevents` event posts are authored by the target community, not by the admin user. `post_to_vk` now always sends `from_group=1` and `signed=0` together with `owner_id=-<group_id>`, including the group-token actor path (`VK_TOKEN` / `VK_TOKEN_AFISHA`) that production uses first. Existing posts are intentionally left untouched per operator request. Added a regression test for group-token `wall.post` params and documented the authoring/smoke contract in `docs/features/vk-publishing/README.md`.
- **Partner promo — phase A (2026-05-18)**: shipped the partner-promo creation flow and the shared button-rich management menu that the prod incident `INC-2026-05-18` had to defang. The `🎬` button on `/events` now opens the 6-step FSM (surface → slot → count → end-date → mode → confirm) for the event-owning partner or any superadmin, replacing the never-used `video_include_count` counter. The flow creates a `PromoCampaign`+`PromoTarget`+`PromoActivity` via `promo.create_partner_event_promo_campaign`; campaign `ends_at` is clamped to `event.end_date or event.date`, partner default priority is `2`, superadmin default `1`. New `selection_policy=first_two_slots` constant is recognised by the creation path (resolver integration is part of phase B). New tables: `organization` (seeded with `Научная библиотека` — the canonical name that matches `user.organization` for @Ekaterina_Tikun — with `vk_source_group_ids=[30777579]`, `video_profile_key='konb'`, `sponsorship_default='Партнёрский материал · Научная библиотека'`) and `promo_vk_repost_job` (planner rows; runner ships in phase B). `/promo` (no args) now opens a button-rich menu shared by admin and partner: partner sees only their own non-archived campaigns, admin sees all plus a `Seed 80` shortcut; each row opens a campaign card with Pause/Resume, Archive, Stats, Rename, and (admin only) Priority `P0..P3`. Stats screen reads `promo_exposure`. Rename uses a TTL-scoped input session. VK-repost surface is wired but currently answers "появится в следующем релизе" until the scheduler/runner lands; the Site button is a documented placeholder alert. Added focused tests under `tests/test_partner_promo.py` and `tests/test_partner_promo_menu.py` (21 cases) and verified existing `tests/test_promo.py` (9 cases) still pass; the `create_app()` startup smoke from `INC-2026-05-18` continues to pass with the new modules in place. Promoted the spec from `docs/backlog/features/promo-campaigns/partner-promo.md` (now a redirect stub) to canonical `docs/features/promo-campaigns/partner-promo.md` with Gherkin scenarios covering FSM happy path, role authorization, end-date clamp, editorial mode, KONB-CherryFlash auto-promote rule (phase B), and the INC-2026-05-18 startup regression. The canonical spec also documents two phase-B additions surfaced by the operator this round: (1) the KONB-CherryFlash auto-promote rule — events of `Научная библиотека` that have a `guaranteed_any_position` campaign are lifted to slot 1–2 in KONB CherryFlash unless a higher-priority `first_slot`/`first_two_slots` partner-library campaign already occupies those slots; (2) `vk_repost` is now an accepted activity type in the schema (button visibility, click-time alert, and DB row creation will require the future runner) with the planner table already in place. Added an interface-only dry-run script `scripts/partner_promo_interface_dry_run.py` that walks 15 frames of the partner flow against a synthetic Tikun profile for visual verification before deploy.
- **Kenigsberg poetry stories — voice trim regression (2026-05-18)**: `--poetry-test` cut the voice-over a few seconds short twice in a row. Root cause: `render_frames` overrides the voice-derived `main_duration_target` with `slots[-1][1]` from `rhythm_slots_from_strong_beats`, and the rhythm builder's "extend to target_duration" fallback was gated on `current < MIN_STRONG_MAIN_DURATION (15s)` — a threshold sized for 18s thought stories. For a 55s voice, the strong-beat loop exhausted anchors at ~52s, the 15s gate blocked the tail slot, and `encode_video` trimmed the voice at 52s. Fix: added `extend_to_duration: bool = False` to `rhythm_slots_from_strong_beats`, `approximate_rhythm_slots`, and `beat_slots`. `main()` passes the flag when poetry voice is present, so the last slot always reaches `voice_duration` (appending a tail slot when the leftover is ≥0.45s, otherwise extending the last slot). Thoughts-mode behavior is unchanged (the strong-beat ending contract still applies without the flag). Added regression tests covering the 55s voice case, the unchanged thoughts-mode strict ending, and the approximate-fallback extension. Updated `docs/features/kenigsberg-stories/README.md` to document that voice-driven main duration is a hard constraint.
- **Kenigsberg poetry stories — round-2 test-run fixes (2026-05-18)**: two render bugs found in the post-round-1 `--poetry-test` output. (a) **Title cover invisible on frame 0.** `draw_poem_block` still computed `alpha = 232 * in_p * (1-out_p)` for the title branch, so at t=0 `in_p=0` → fully transparent stripe, and the first frame (the Telegram thumbnail) was just black. Also, the title cue itself started at `start_pad=0.18`, leaving the first ~5 frames empty regardless. Fix: title cues now start at timeline t=0 (`start_pad` is set to 0 when the first block is single-line), and the title branch holds full alpha through the cue with only a 0.24s fade-out at the end. (b) **Author signature glued to the last quatrain.** The inter-group gap (`group_extra`) was applied to `cursor_y` AFTER drawing the line, so for groups `[[L1..L4],[S1,S2]]` the extra landed between S1 and S2 instead of between L4 and S1 — the user saw "5 lines stuck + gap + 1 line" instead of "4 lines + gap + 2 lines". Fix: factored layout into a pure `poem_line_y_positions(...)` helper that inserts the extra BEFORE the first line of each new group; `draw_poem_block` now uses those positions verbatim. Added regression tests: title cue starts at 0 / non-title cue keeps the start pad; layout helper exercised against 4+2 and 4+3 signature shapes plus the no-group baseline; an image-level smoke test confirming the title cue paints non-background pixels at t=0.
- **Kenigsberg poetry stories — round-1 test-run feedback (2026-05-18)**: applied the three refinements from `docs/backlog/features/cherryflash/KenigsberPoetry.md` after the first `/kenigsberg --poetry-test` run. (a) **Per-poem footage dataset pinning.** Added optional `video_dataset` metadata to `poems.md` blocks. When set, `choose_video_dataset` is forced to that dataset (and fail-closed if it is not mounted), so a poem can stay visually anchored to a single period; absent value keeps the legacy weighted random pick. `poem-1` is pinned to `koenigsberg19191940`. (b) **Title-card style for 1-line opening blocks.** `build_poetry_text_cues` marks a first block with one line as `style="title"`, and `draw_poem_block` renders that cue at full stripe width and full alpha from t=0 (with a short fade-in) instead of the per-line slide-in animation, so the title reads as the video heading right away. (c) **Last quatrain shown together with the author signature.** Handler now extracts visible signature lines (`author` + `author_note`, dropping `@handle`), strips the trailing author-only block from `poem_blocks`, and forwards `poem_signature_lines`. The final cue carries `style="final"` and `groups=[last_stanza, signature]`; `draw_poem_block` lays out both groups in one block with an extra inter-group gap, so the signature stays on screen for the whole final stanza window. Updated `docs/features/kenigsberg-stories/README.md`; added regression tests for `video_dataset` parsing, payload signature stripping, cue style markup, and forced-dataset pinning (including fail-closed when the pinned dataset is missing).
- **Kenigsberg poetry stories (2026-05-18)**: added poetry mode for `/kenigsberg` with `docs/features/kenigsberg-stories/poems.md`, `/kenigsberg --poetry-test` test publication to `@keniggpt`, and `/kenigsberg --poetry-today` forced production poetry run. Scheduled Kenigsberg now automatically picks poetry every 3 days when poems are available and retries the same pending poem after failed publication; test publications do not consume the poem or move production cadence. Kaggle rendering can mount `zigomaro/kenigsberg-audio`, match files like `-poem-1-enhanced-v2.mp3`, sync poem blocks to a voice-over, keep poem lines unwrapped, mix background music very low under normalized voice with adaptive gain for higher `voice_risk` tracks, and shorten the outro under Telegram's 60s native story cap so a 55s voice-over still keeps the `МОСТ / В КЁНИГСБЕРГ` outro screen. Poetry production also adds a best-effort VK wall post to `vk.com/mostvkenig` with an LLM-generated hook, author mention lines, and fixed Kenigsberg hashtags.
- **Incident / KОНБ CherryFlash missed prod slot (INC-2026-05-18)**: fixed two production blockers for `partner_konb_library_001`. Partner-track render checks are now scoped by `profile_key`, so a slow `popular_review_eco` render no longer blocks the KОНБ slot scheduled 7 minutes later. KОНБ selection also has a last-resort `konb_recycle` pool: if fresh popularity and future fallback underfill, current/future events from prior KОНБ video issues may repeat after a Europe/Kaliningrad calendar-day boundary. The KОНБ partner pipeline can now opt into an even later emergency same-day recycle layer (`source_window=konb_same_day_recycle`, `anti_repeat_status=same_day_recycle`) so a production slot is not missed when the only usable current events already appeared in earlier same-day test/compensation runs. Same-video duplicates remain blocked, and same-day repeats remain blocked by default for normal selector calls. Added regression tests for scoped render locks, recycle fallback, default same-day repeat blocking, and KОНБ emergency same-day recycle; documented the incident contract and updated the partner-track schedule/retry docs.
- **VK publishing polish + cherryflash free-label fix + Geo-school VK source (2026-05-18)**:
  - **Fixed `cherryflash` "БЕСПЛАТНО" leak.** `_format_display_price` in `scripts/render_cherryflash_full.py` defaulted to "БЕСПЛАТНО" when there was no objective price info — a round-1 KONB override (library events are mostly free) that incorrectly leaked into the general cherryflash announce, so most events on the 2026-05-18 video showed "бесплатно" without DB evidence. Now: only return "БЕСПЛАТНО" when `is_free` is true or `pmin`/`pmax` are explicitly zero; otherwise return empty string (price block is skipped by the existing `if scene.price_line` guard in `_build_primary_blocks`).
  - **VK source-post photo fallback to Telegraph.** `sync_vk_source_post` in `main_part2.py` now backfills attachments from the event's Telegraph page (`extract_telegraph_image_urls(event.telegraph_url)`) when `event.photo_urls` is empty. Fixes the `wall-231920894_1088` symptom (telegra.ph/Rasprav-krylya-05-04-2 shows two images, VK post had none). The fallback only runs when the existing VK post has no photo attachments yet (probe via `wall.getById`) so repeat Smart Update syncs do not re-upload duplicate photos. Telegraph images are downloaded by `upload_vk_photo` and re-uploaded to the target group as native VK photos.
  - **Multi-photo VK posts now render as a grid.** Added `primary_attachments_mode=grid` to `wall.post` in `post_to_vk` and `_vkrev_handle_repost`, to `wall.edit` in `edit_vk_post`, and to the shortpost publish flow `_vkrev_publish_shortpost`. Triggered only when `len(attachments)` / `len(photos)` / `len(photo_attachments) > 1`. Replaces the default carousel rendering in modern VK clients so subscribers see all photos at once.
  - **Smart Update report shows VK post URL.** `AddedEventInfo` / `UpdatedEventInfo` (in `source_parsing/handlers.py`) and `TelegramMonitorEventInfo` (in `source_parsing/telegram/handlers.py`) gained an optional `vk_post_url` field, populated from `event.source_vk_post_url`. Rendered as a new `VK: пост` line after `ICS:` in three reports: `source_parsing/handlers.py` (Markdown), `vk_auto_queue.py` (HTML), `source_parsing/telegram/service.py` (HTML). `refresh_telegram_monitor_event_info` also refreshes the URL.
  - **Added `https://vk.com/club194393485` (Географическая школа) to VK community monitoring.** Idempotent `INSERT OR IGNORE INTO vk_source(group_id, screen_name, name)` seed in `db.init` next to the existing location seeds, so the source appears on next bot start and survives DB refresh. Source: operator request 2026-05-18.
  - **VK personal pages in monitoring.** `vk_source.owner_type` now distinguishes communities (`group`, negative wall owner id) from personal pages (`user`, positive wall owner id), and VK crawl/review/import/repost URL handling respects it. Seeded `vk.com/ivsguide` and `vk.ru/natakkaz` as `owner_type='user'` alongside the Geo-school community source. Unit tests can opt out of these default seeds with `DB_INIT_SKIP_VK_SOURCES_SEED=1`.
- **Guide excursions / VK publics in Kaggle monitoring (2026-05-18)**: guide source seeding now supports `platform='vk'` and adds `vk.ru/balticsyndicate` plus `vk.com/konb39` to the Kaggle guide-monitoring path. The Kaggle config now ships enabled Telegram and VK sources with `platform/source_url`, the encrypted secrets payload passes `GUIDE_MONITORING_VK_TOKEN` from the dedicated guide/Kaggle VK token env (`GUIDE_MONITORING_VK_TOKEN`, or `GUIDE_MONITORING_VK_TOKEN_ENV` defaulting to `VK_ACCESS_TOKEN5`), and the notebook runner fetches VK wall posts through VK API before the same guide screen/extract pipeline.
- **VK daily / today date line (2026-05-18)**: the morning `НЕ ПРОПУСТИТЕ СЕГОДНЯ` VK daily section now prints a separate full-date line under the header while keeping event rows one-line with time prefixes and VK post links.
- **Incident / prod startup missing partner promo module (INC-2026-05-18)**: guarded the optional partner-promo startup and lazy handler imports so a missing local-only `partner_promo` module cannot crash Fly production during `create_app()`; unavailable partner-promo callbacks now fail closed with an operator-visible message. `.dockerignore` now excludes `.venv/` so local test environments do not inflate emergency deploy contexts.
- **VK daily / compact `/daily` rows (2026-05-18)**: morning `НЕ ПРОПУСТИТЕ СЕГОДНЯ` rows now show event time instead of the current date, while evening `ДОБАВИЛИ В АНОНС` rows keep the future event date. VK daily title links now prefer the managed `vk.com/klgdevents` event post (`vk_repost_url`) and fall back to source VK wall posts (`source_post_url` / `source_vk_post_url`), including partner-created events, so both morning and evening VK daily posts expose links for most imported events.
- **Kenigsberg stories → VK community story fanout to `vk.com/mostvkenig` (2026-05-18)**: `/kenigsberg` (manual + scheduled `kenigsberg_story_daily` at `19:30 Europe/Kaliningrad`) now also publishes the generated story as a VK community story to `vk.com/mostvkenig`. Added a fourth entry to `_kenigsberg_story_targets()` in `handlers/kenigsberg_stories_cmd.py` with `peer=mostvkenig`, `transport=vk_story`, `mode=upload`, `delay_seconds=120`, `blocking=False`, `required=False`, `label=vk:mostvkenig:story`. The shared Kaggle helper already supported `transport=vk_story` (validated 2026-05-17 by the CherryFlash KONB round-3 prod launch publishing to `konb39`); the encrypted runtime bundle already ships `vk_access_token` from env `VK_ACCESS_TOKEN5`, so no new env var or secret rotation is needed. The VK target is intentionally best-effort: failure (missing admin rights in `mostvkenig`, VK upload errors, etc.) is logged in `story_publish_report.json` and must not block or fail the existing Telegram publish to `@mostvkenig` / `@loving_guide39` / `@jane_tour39`. Updated `tests/test_kenigsberg_stories.py::test_kenigsberg_production_story_config_uses_mostvkenig_and_native_profile` to assert the fourth target. Updated `docs/features/kenigsberg-stories/README.md` (renamed `Telegram publish contract` → `Publish contract`, documented the VK fanout).
- **VK publishing / klgdevents event post regression + VK weekly/weekend nav retirement (2026-05-18)**: fixed two regressions surfaced by the 2026-05-18 prod logs (`/data/runtime_logs/events-bot.log`) — Smart Update was processing events but `vk.com/klgdevents` got no new posts, and every nav-drain tick spammed superadmin with `Не удалось отредактировать пост https://vk.com/wall-231920894_981 … окно редактирования истекло`. Audit of yesterday's six VK commits (`4d8cc174`, `c18f76a5`, `bea7135d`, `3fcc2698`, `2909d95c`, `2024fa42`, `f04aa342`) showed `sync_vk_week_post` / `sync_vk_weekend_post` / `update_week_pages_for` were never touched — only the compact VK daily was rewritten, so the dead weekly/weekend wall-post publishers kept running.
  - **(a) vk_sync scheduling.** `schedule_event_update_tasks` previously skipped `vk_sync` whenever `event.source_vk_post_url` was non-empty. The 2026-05-17 import path also stores the external VK source URL there, so imported VK events never got a managed klgdevents post. The check now schedules `vk_sync` unless `source_vk_post_url` already points at the `VK_EVENTS_GROUP_ID` group (i.e. a klgdevents post we already published). Smart Update therefore publishes a klgdevents wall post for every imported event regardless of source (VK wall, Telegram, `/parse`). Confirmed via prod `ENQ [E5068] new` log — no `vk_sync:5068` was scheduled for the 2026-05-18 04:16 import of event `5068` despite the documented behavior. The standalone `/vk_auto_import` path (which produced `wall-231920894_1080` in yesterday's successful test) goes through its own publisher and was never affected.
  - **(b) VK weekly/weekend navigation retired end-to-end.** `JobTask.week_pages` is no longer enqueued anywhere (`schedule_event_update_tasks`, `ics_fix_nav`, `_drain_nav_tasks`, `publish_event_progress`). `update_week_pages_for`, `sync_vk_week_post`, `sync_vk_weekend_post` are stubbed no-ops kept only to drain pre-existing JobOutbox rows. `sync_weekend_page` no longer publishes to VK. Dead helpers removed: `build_week_vk_message`, `build_weekend_vk_message`, `_build_month_vk_nav_lines`, `_weekend_vk_lock`, `_week_vk_lock`, `_vk_week_next_run`, `_vk_weekend_next_run`, plus the unused `closest_week_page`/`weekend_count`/`cur_count`/`next_count` block inside `build_daily_sections_vk`. The handler binding `"week_pages": update_week_pages_for` stays registered for legacy queued jobs but is now a no-op; the enum and task labels remain for safe drain. This removes the recurring `edit_vk_post: skipping wall-231920894_{972,981,1020,…} post too old` warnings against the old klgdevents weekly/weekend posts and stops sending the matching superadmin notification, because the superadmin alert in `edit_vk_post` was restored and is now only triggered by legitimate paths (festival posts, manual edits).
  - **(c) Tests.** `tests/test_vk_week.py` deleted (covered only retired code). `tests/test_vk_weekend.py` now keeps only `test_sync_weekend_page_no_longer_publishes_vk` and `test_sync_vk_weekend_post_is_now_noop`, both asserting that `post_to_vk` / `edit_vk_post` are never called. `tests/test_vk_source.py` gets `test_managed_klgdevents_event_skips_vk_sync` and a stricter `test_vk_wall_source_still_gets_event_vk_sync` that sets both `source_post_url` and `source_vk_post_url` to the same external wall URL (the real production import shape), so the Bug 2 regression cannot resurface unnoticed.
- **CherryFlash / КОНБ prod launch (round-3 batch, 2026-05-17)**: shipped the КОНБ track in production mode for tomorrow's first prod run. (1) **Default publish mode flipped from `test` to `prod`** in `PARTNER_KONB_LIBRARY`. Operator can still force test mode with setting `partner_track_konb_publish_mode=test`. (2) **Prod story fanout is two independent best-effort targets** — `tg:@kaliningradlibrary:story` and `vk:konb39:story`, both `blocking=False, required=False`; success on one does not gate the other, and a failure on one does not fail the overall publish (operator brief: «вне зависимости от успеха публикации в какой-либо из них»). Round-1's `vk_story` `required=True` is removed. (3) **Schedule moved to `12:37 Europe/Kaliningrad`** — exactly 7 minutes after the eco/nature partner slot at 12:30; operator brief: «через 7 минут после запуска эко-природы». Updated in `PARTNER_TRACK_DEFAULT_TIMES["partner_konb_library_001"]`. (4) **Outro «при поддержке» gap tripled**: `extra_gap_before` on both the «при поддержке» row and the next «Полюбить» row raised from `1.0` → `2.0`, so the effective gap is now base + 2×base = 3×base on both sides of the caption (round-2 used 2× spacing — operator wanted more breathing room). (5) **Price line uses «руб.» instead of `₽`**: the CherryFlash title font (Bebas Neue) does not include the ruble codepoint and renders `.notdef` artefacts on paid events; `_format_display_price` now emits `N руб.` / `N–M руб.` / `ОТ N руб.` / `ДО M руб.`. Free events still emit `БЕСПЛАТНО`. Tests: 74 passed (`test_partner_tracks` updated to assert prod defaults + both prod targets non-required; `test_partner_track_scheduling` updated for 12:37). Docs: `docs/features/cherryflash/partner-story-tracks.md` КОНБ outro / selection-policy / schedule sections rewritten to the round-3 contract.
- **CherryFlash / КОНБ anti-repeat loosened (round-3 feedback, 2026-05-17)**: round-2 deploy left the КОНБ track failing with `CherryFlash popular review did not collect enough events (selected=0 min=1)` because the cooldown was effectively «no repeat unless ≥86400 sec since last show AND the event triggers a priority boost». A daily run that happens slightly earlier than yesterday's run left zero eligible events when the pool was small. Operator brief: «повторять анонс это не плохо, главное не в одном ролике и максимально не подряд». Fixes: (a) `_konb_event_priority` now sets `allow_repeat_after_days = 1` as the **default** for every КОНБ event (no longer gated on priority boosts), so all КОНБ events become repeat-eligible after one day. (b) `_priority_repeat_allowed` switches from the strict `≥86400 sec` check to a **calendar-day-boundary check in `Europe/Kaliningrad`** — an event shown yesterday-or-earlier is always allowed today, regardless of wall-clock alignment. (c) New `KONB_REPEAT_SCORE_PENALTY = 220.0` is subtracted from the score of every recently-shown КОНБ candidate (`_repeat_score_penalty`), so fresh events always sort ahead of repeats; a repeat only appears when the fresh pool can't fill `max_events`. Combined with the existing `_first_position_penalty` (~360 pts), a recently-slot-1 repeat pays ~580 pts and cannot pin to slot 1 the next day. Tests: 74 passed across `tests/test_partner_tracks.py`, `tests/test_cherryflash_full_render.py`, `tests/test_video_announce_popular_review.py`, `tests/test_partner_track_scheduling.py`, `tests/test_partner_track_isolation.py`. Docs: `docs/features/cherryflash/partner-story-tracks.md` КОНБ ranking-policy section rewritten to document the calendar-day-spaced repeat allowance and the fresh-first sort bias.
- **CherryFlash / КОНБ video announce — round-2 test-run feedback (2026-05-17)**: applied the operator's three-point review of the round-1 test render. (a) **Venue line collapsed into the bot's canonical single line** `ЛОКАЦИЯ • АДРЕС • ГОРОД` — the round-1 separate address row above the venue is removed; `_format_display_location` now accepts `address=…` and slots it between the location name and the city, falling back to `LOC • CITY` when the address is empty. The address rendering path in `_build_primary_blocks` and the `RenderScene.address_line` field were dropped. (b) **Outro is 30% smaller end-to-end** via the new `outro.global_scale` knob (`PARTNER_KONB_LIBRARY.outro["global_scale"] = 0.7`) — `_render_brand_outro_frame` multiplies stripe height, font size, and base gap by `global_scale`. Per-line `scale` ratios (1.0 / 0.42 / 0.8) are unchanged. (c) **«при поддержке» gets 2× empty space above and below**: new per-line `extra_gap_before` multiplier in the outro config — the «при поддержке» row sets `extra_gap_before=1.0` (gap above is doubled) and the next «Полюбить» row also sets it to `1.0` (gap below «при поддержке» is doubled too); the renderer adds the extra px before each stripe and includes them in the total-block-height centring math. (d) **3D-phone top-screen label both lines now use the SAME font** (`CYGRE_BOLD`, same size) — round-1 mixed `CYGRE_BOLD` large + `CYGRE_SEMIBOLD` small, which left «Калининградская област…» truncated on the second line; the new two-line top-label code in `make_screen_label_texture` picks the largest size that fits the wider of the two lines into the available width (range `s(58)…s(128)`), so the full «Калининградская областная / научная библиотека» reads as a single institution title at consistent size. The ambiguous «25%/30%» phrasing in the operator brief was resolved as 30% (the last-stated number); flag if the intended value was 25% — easy one-line fix in `partner_tracks.py`. Targeted tests pass (`45 passed` in `tests/test_partner_tracks.py` + `tests/test_cherryflash_full_render.py`). Docs: `docs/features/cherryflash/partner-story-tracks.md` КОНБ section updated with the round-2 intro/outro/scene-card contract.
- **CherryFlash / КОНБ video announce — round-1 test-run feedback (2026-05-17)**: applied the operator's 7-point review of the first `/v` → КОНБ run. (1) Intro overlay underline now spans below the actual last line of the kicker text (`make_overlay_texture` in [scripts/render_mobilefeed_intro_still.py](scripts/render_mobilefeed_intro_still.py)) — previously the stripe was hardcoded under the first line and so sat under `НАУЧНАЯ`, but the КОНБ kicker is `НАУЧНАЯ\nБИБЛИОТЕКА`, so the underline must follow `БИБЛИОТЕКА`. The new code iterates `kicker.splitlines()`, draws each line at its computed y, and places the stripe just below the bottom of the last line, width matching the last line. (2) `PARTNER_KONB_LIBRARY.intro_screen_top` (3D-phone screen top label) changed from `научная библиотека` to `Калининградская областная\nнаучная библиотека` so both lines render via the existing 2-line top-label path in `make_screen_label_texture`. (3) Each scene card now renders an explicit address line (e.g. `МИРА 9`) between the date and location lines, sourced from `event.location_address`. (4) Festival context still uses the existing `festival_line` slot in `_build_primary_blocks` (verified — no change needed; payload propagates `scene.festival` already). (5) КОНБ partner filter (`classify_event_konb_library` in [video_announce/partner_filters.py](video_announce/partner_filters.py)) no longer admits events purely on `Мира 9` address — the `мира 9` hint is removed from `KONB_LIBRARY_LOCATION_HINTS`, and a new `KONB_LIBRARY_EXCLUDED_LOCATION_HINTS` rejects any event whose `location_name`/title mentions `дом китобоя` / `музей китобоя`. Дом китобоя shares the building but is a different institution and must never pass through КОНБ ownership filtering. (6) Outro lines split into one stripe per word: «Калининградская» / «областная» / «научная» / «библиотека» at scale 1.0; «при поддержке» kept as a single small stripe (scale 0.42); «Полюбить» / «Калининград» / «Анонсы» at scale 0.8 (20% smaller than the library lines), per operator brief. (7) New free/price line rendered between the date and location lines in the same `DETAIL_COLOR` palette as the address: `БЕСПЛАТНО` when `is_free` (or both prices are absent/zero), otherwise the resolved `min ₽` / `min–max ₽` / `до max ₽` label from `ticket_price_min/max`. `build_payload` and the manifest `events` block now pass `location_address`, `is_free`, `ticket_price_min`, `ticket_price_max` to the renderer. Targeted tests: `tests/test_partner_tracks.py` (+ Дом-китобоя exclusion regressions), `tests/test_cherryflash_full_render.py`. Docs: [docs/features/cherryflash/partner-story-tracks.md](docs/features/cherryflash/partner-story-tracks.md) КОНБ section updated with the round-1 contract changes.
- **Fixed / CherryFlash КОНБ test publish**: fixed `partner_konb_library_001` test mode so `@keniggpt` receives the rendered video as a normal Telegram channel post, not as a channel story preflight that can fail with `BOOSTS_REQUIRED`. КОНБ test/prod modes now explicitly suppress inherited global Telegram Business fanout; only the configured КОНБ targets are present.
- **Fixed / CherryFlash east retry deferral**: the east-region `@natakkaz` watchdog now counts both new `skipped/missing_business_target` attempts and legacy `failed/did not create a session` attempts from the same local day, so already-running retry loops stop immediately after the retry budget is exceeded.
- **CherryFlash / КОНБ video announce**: added `partner_konb_library_001` (`popular_review_konb`) for Kaliningrad regional scientific library events. The first-run publish mode targets `@keniggpt`; production mode (`setting.partner_track_konb_publish_mode=prod`) publishes to `@kaliningradlibrary` Telegram Stories best-effort and `vk.com/konb39` VK Story as required. Selection has a КОНБ venue/source filter, all-future fallback when popularity hits are sparse, boosts for tickets/prices, explicit special guests, and 3-day/1-day pre-event exposure, plus first-slot anti-stickiness. Daily schedule defaults to `12:50 Europe/Kaliningrad`, just after the eco/nature partner slot. The custom outro uses `#780000`; the east-region `@natakkaz` partner track now stops same-day watchdog retries after the scheduled attempt plus one retry when the Business story target is still not connected.
- **VK publishing / announcement hashtags**: VK event posts in `klgdevents` and CherryFlash `vk_wall` video posts for `club231828790` now append announcement hashtags: base `#анонс #анонс39 #кудапойтиКалининград #афишаКалининград`, city tags for the selected/event cities, and both date forms (`#17мая` and `#17_мая`). CherryFlash derives the VK wall caption from the ready event selection rather than leaving the wall post at bare `Видеоанонс`.
- **VK publishing / plain headings**: VK event posts now sanitize Smart Update Markdown/HTML section headings before `wall.post`/`wall.edit`: unsupported `### Heading` text is rendered as an uppercase plain heading followed by a blank line, while event photos remain a single multi-photo attachment list so VK can render the media group as its native grid. Edits of managed event posts and photo uploads now go straight through the user-token actor when it is available, avoiding VK `code=27` group-auth retry loops; existing posts keep their current photo set if a re-upload is only partially successful during edit.
- **VK publishing / media, compact daily and CherryFlash fanout**: Smart Update event posts now target the dedicated VK events group (`VK_EVENTS_GROUP_ID`, defaulting to the historical afisha group), including events imported from VK wall posts; upload event media groups through the user-token actor instead of accidentally passing a group token to the photo upload flow; and default VK photo attachments to enabled unless `/vkphotos` explicitly disables them. VK daily is now compact and split by its existing slots: morning `НЕ ПРОПУСТИТЕ СЕГОДНЯ` and evening `N ДОБАВИЛИ В АНОНС`, with one-line event rows and links to event VK posts when available. CherryFlash now builds a mixed Telegram/VK story queue with 5-minute interleaving, publishes the video as a VK wall post plus VK stories for `club231828790` and `klgdevents`, passes `VK_ACCESS_TOKEN5` into encrypted Kaggle story secrets, and treats Telegram Business/story boost failures as target-local so VK and partner fanout can continue independently.
- **Incident / CherryFlash eco event-date recall**: opened `INC-2026-05-17-eco-cherryflash-underfilled-event-recall` after the 2026-05-17 `partner_eco_nature_001` story underfilled and missed same-day `Фестиваль «Зелёный Кёнигсберг»` because its source posts were from 2026-04-23, outside the 1/3/7-day popularity windows. The eco partner selector now adds bounded current/future event-date recall candidates (`source_window=partner_event_date_recall`) when the recent popularity pool underfills, while still requiring the existing LLM-first `eco_prirodnaya` partner filter before publication.
- **Guide Excursions / Source coverage**: added `@kaliningradlibrary` (`Калининградская областная научная библиотека`) to the canonical guide monitoring seed as an `organization_with_tours` source with `organization`, `mixed_topic`, and `library` flags, so library-led guided tours / walks / local-history excursions can enter the guide pipeline while ordinary library events remain LLM-screened noise.
- **Promo / `8 женщин` CherryFlash campaign and placement caps**: added production promo campaign `#2` for event `4617` (`Спектакль 8 ЖЕНЩИН`, show date 2026-05-22) ending 2026-05-21 with total exposure goal `2`, daily cap `1`, one `first_slot` CherryFlash exposure and one `guaranteed_any_position` CherryFlash exposure. The resolver now honors campaign/activity total goals, local-day caps, `slot=1` / `selection_policy=first_slot`, and allows an event campaign to end before the promoted event date. Deployed to Fly on 2026-05-17 as `bba67b5`.
- **Incident / CherryFlash eco promo leakage prevention**: extended `INC-2026-05-15-cherryflash-partner-fanout-promo-filter` after production sessions showed base `popular_review` promo candidates entering `popular_review_eco` without a bounded partner policy. The eco track now applies its partner `event_filter` to promo candidates; matching promo follows normal placement, while non-matching promo is limited to one item, only after at least three profile-matched eco/nature/local-history events are already available, and is downgraded to any-position placement. Other partner tracks still avoid base promo unless separately documented, and `manual_review` promo fails closed in automatic runs.
- **Incident / VK retrospective reschedule wrong postponement**: opened `INC-2026-05-17-vk-retrospective-reschedule-wrong-postponement` after production event `4617` (`8 женщин`) was wrongly marked `postponed` from an unrelated VK lecture post that said the current lecture was a replacement for a missed April meeting. Production data was repaired (`4617` restored active; bad `vk_cancel` source/fact/link removed; offending `vk_inbox` row marked skipped), and `vk_auto_queue` now keeps retrospective replacement wording on the normal LLM-first import path instead of the cancellation shortcut.
- **Incident / May 17 future event quality prevention**: opened `INC-2026-05-17-future-event-quality-regressions` after a fresh production DB snapshot found active future cards with person/prose venues (`Общая кухня`, `Закулисье театра`, `Сигнал`, `Открытое море`), section-label titles (`GROZA` / `неделя в театре`), date-as-time parsing (`17.05` -> `17:05`), and duplicate/split clusters. Telegram Monitoring is now hardened LLM-first for these shapes: service-heading title review covers theatre digest labels, venue review is triggered for obvious person names, server import drops person-name venues and date-marker times, unknown source defaults are split without fuzzy city-token remaps, and tests cover the Barn/GROZA regressions.
- **Incident / `kraftmarket39/235` TelegramMonitor false negative prevention**: opened `INC-2026-05-17-kraftmarket235-tg-monitoring-extraction-miss` after production evidence showed the Kaggle TelegramMonitor run scanned the clear `8 женщин` event post but returned `events=[]`, leaving no `event`, `event_source`, or `telegram_scanned_message` row. Producer extraction now has a narrow LLM single-event rescue for structurally clear dated/timed ticketed posts, and server import persists `producer_zero_events:clear_event_signals` diagnostics that are reprocessable when a later producer run returns valid events.
- **CherryFlash / festival context in video cards**: CherryFlash `payload.json` and `assets/cherryflash_selection.json` now preserve `event.festival`; the full-video renderer prints the festival name as its own line between title and date/location, so promoted festival items such as `80 историй о главном` remain visibly tied to the festival without forcing that context into the event title.
- **Incident / CherryFlash partner fanout, promo priority and eco fail-closed selection**: opened `INC-2026-05-15-cherryflash-partner-fanout-promo-filter` after the 2026-05-15 `partner_eco_nature_001` run published to shared story targets (`me`, `@kenigevents`, `@lovekenig`) in addition to the intended encrypted Business target and admitted unrelated eco candidates after `llm_error:ProviderError`. `story_publish` now treats explicit `story_targets_override=[]` as a real empty override, so partner tracks cannot inherit global Telethon channel fanout; partner auto-runs pass `admit_manual_review=False`; the eco classifier retries Gemma and then uses a `gpt-4o` fallback before failing closed. Promo campaigns now have `priority` (`0..3`, `0` highest), `/promo` and `/v` expose inline management buttons, `80 историй о главном` is normalized to priority `1`, and its video activity uses `guaranteed_any_position` so it is guaranteed into CherryFlash without forcing slot 1/2. Targeted checks: `47 passed` across partner tracks, story publish, promo, and popular-review tests.
- **Incident / INC-2026-05-16 Telegram location prose bypass + City Jazz fallback recurrence**: fixed two production-visible defect classes in `/digest` on 2026-05-16. (a) Prose-bypass: the server-side prose guard from [INC-2026-04-26](docs/reports/incidents/INC-2026-04-26-daily-location-fragments.md) dropped the LLM-supplied prose `location_name`, but `_infer_location_from_text` then re-picked the same prose as a venue candidate (because `_infer_city_from_location_string` treats any short non-numeric span like `"Это точка"` as a city, so the comma+city heuristic accepts `"Это точка, после которой ты уже не тот же."`). Added a final-stage prose gate in [source_parsing/telegram/handlers.py](source_parsing/telegram/handlers.py) that runs AFTER `normalise_event_location_from_reference` — only fires when normalisation did NOT resolve a canonical venue, so legitimate names containing prose-detector triggers (e.g. `Творческое пространство 12|55`) are not affected. Fixed events `4694` (`Шаманское путешествие` from `terkatalk/4818`) and `4990` (`Лабиринты Историй` from `terkatalk/4859`). (b) City Jazz fallback recurrence: added a known-venue grounding gate that drops an LLM-extracted location matching a canonical reference row when the venue is not mentioned in source text / poster OCR / `raw_excerpt`. Closes the class of `INC-2026-04-29-bar-bastion-city-jazz-location` for sources without a `default_location`. Fixed event `4991` (`Съёмки исторического кинопроекта` from `festdir/4357` — casting call with no venue in source, was assigned `Калининград Сити Джаз Клуб, Мира 33-35`). (c) `docs/features/telegram-monitoring/sources.yml`: seeded `default_location='Пространство Тёрка, Пл. Победы 4 (1 под. 2 этаж), Калининград'` for `terkatalk` — the channel belongs to that venue and previously had `default_location=NULL`, which made every venue-less post on this source a candidate for the prose fallback. (d) `docs/reference/locations.md`: added `СКЛАD, Ялтинская 20П, Калининград` (was missing for the `qtickets` Euphoria Party event `3801`); completed `Театральная гостиная Солёная ворона, Железнодорожная 1, Зеленоградск` (address was missing for VK source `194927034` Solenaya Vorona events including `4806`). (e) `docs/reference/location-aliases.md`: added aliases for both new/completed venues. New regression tests in [tests/test_tg_candidate_location_grounding.py](tests/test_tg_candidate_location_grounding.py): `test_tg_build_candidate_prose_inference_fallback_does_not_recreate_prose`, `test_tg_build_candidate_terkatalk_default_location_recovers_venue`, `test_tg_build_candidate_rejects_ungrounded_known_venue_from_extraction`.
- **CherryFlash / fanout: @LANGEANNA added**: extended the production main-track CherryFlash story fanout allowlist (`setting.video_announce_story_business_targets`) from `["@jane_tour39", "@Tatiana_K_39"]` to `["@jane_tour39", "@Tatiana_K_39", "@LANGEANNA"]`. The new target receives the same primary CherryFlash story as the other fanout accounts (no separate partner track / curation), through the existing `_business_story_targets` selector path. The partner must have granted the bot story-management rights once from their Telegram client; until the encrypted Business connection is cached, the selector silently skips the target.
- **Process / Requirements discipline rule**: added `Requirements Discipline` block to [CLAUDE.md](CLAUDE.md) plus a memory entry `feedback_requirement_discipline.md` after a round-4 user pushback on `afishathumb`. Rule: every refinement to a feature's requirements must land in the canonical doc (e.g. `docs/features/<name>/README.md`) the same turn it is stated by the user; contradictions with the original spec or with an earlier user statement must be surfaced (quote old + quote new + state intended interpretation) and confirmed BEFORE acting; each requirement change gets a CHANGELOG line. This applies even when the user says "just continue" — autonomy on execution does not extend to silently changing requirements. Without this rule the implementation kept drifting across 4 rounds of feedback on the same point (body material) because the previous correction was never recorded.
- **AfishaThumb round-8 placement discipline**: per a deeper operator review of round-7. (a) Title-banner heuristic refined — was "any multi-image event gets a banner" which duplicated the title on legitimate posters (4131 case); new rule: banner created ONLY when the LLM region detector reports `< 3` distinct info regions on the primary image (the signature of "this is a photo with one label" vs "this is a real event poster with title+date+location+price"). (b) Title sticker is a **BANNER** (wide aspect ≥ 3.5:1, dynamic sizing) placed ABOVE the primary image like a PowerPoint slide title — never inside the side-sticker stack (recorded as T1). (c) Round-7 multi-image cluster was stretching portrait primaries horizontally because `primary_h` was shrunk to make space for title + extras bands while `primary_w` stayed fixed — fixed by always computing primary at its aspect-correct dimensions and stacking the bands ABOVE / BELOW it (recorded as bug-of-round in the requirements ledger). (d) Round-7 extras strip was at `~26%` of primary's height — too small per operator's "max 1/2 of primary" rule (recorded as N1); now sized at exactly `50%` of the primary's longer side. (e) Side stickers' angular placement now anchors on the sticker's INNER edge instead of its centre, so wide stickers can never overlap the primary's arc regardless of width. (f) Strict paper-overlap validator added (round-8 T2) — every paper's (angular, z) bbox with tilt is intersection-tested against every other paper; collisions are printed as warnings so the operator can tighten placement. (g) New requirement ledger rows T1/T2/N1/N2/I4/F0 added to `docs/features/afishathumb/README.md`. F0 introduces a NEW phase before motion work: a 2D flat unrolled "Mercator" layout view of the planned cylinder surface showing every event's afishas + image cluster + all stickers + the camera path overlay, so the operator can approve the blueprint before the 3D render.
- **AfishaThumb round-7 multi-image cluster + camera grammar refinement**: per round-7 operator feedback. (a) Multi-image events (≥ 2 photos in `event.photo_urls`) now render as a real cluster: primary image keeps the prominent slot, up to 3 extras stack as a horizontal strip just below it; each extra is sized to fit its slot while preserving aspect. (b) When the event is multi-image, the `Title` sticker is always created and added to the cluster (because the LLM can mis-identify text on a sub-image as the event title — e.g. "Платакс Обыкновенный" on a fish photo inside an event titled "Музейная ночь"). (c) Per-paper `paper_offset` raised from `0.004` → `0.030+0.003 × layer_index` for stickers so heavily peeled poster corners (max lift `~0.019`) can no longer z-fight with sticker meshes (visible as "torn" vertical stripes in v5). (d) Cleanup list extends to `slot_wide.png` and `slot_close.png` to kill stale renders. (e) `render_date_card` font ratios: day `0.50 → 0.44`, month `0.16 → 0.24`, time `0.21 → 0.22` so «МАЯ»/«ИЮНЯ» reads at slot scale. (f) Cost sticker peel softened (`0.20–0.55 → 0.05–0.25`, peel-corner probability `0.30 → 0.12`) — the yellow «БЕСПЛАТНО» card no longer reads as crumpled. (g) Cylinder body voronoi tightened (`scale 7 → 22`, tone delta `±5%`) killing the "crocodile-skin patches" visible at distance. (h) Daylight lighting: sun `4.5 → 2.4`, fill `480 → 180`, bounce `220 → 110`, world `0.55 → 0.35`, exposure `-0.20`, AgX Medium-High Contrast — posters no longer read washed-out. (i) New helper `scripts/afishathumb/render_slot.sh` chains prepare → blender render → trace overlay so the camera trace is never out of sync with the latest render.
- **Docs / AfishaThumb camera grammar + LLM camera planner design**: added two new subsections to `docs/features/afishathumb/README.md`. "Camera grammar" specifies that the per-slot arc must combine multiple axes per beat — dolly+truck, crane/boom, tilt, angled (15-30° off-radial) approach, subtle dutch only on fast traversals — so the motion reads as a cinematographer's hand, not a turntable. "LLM-driven camera path planning" specifies the input contract (layout manifest + LLM region bboxes + event metadata + slot budget) and the output JSON schema for keypoints from `gemini-3.1-flash-lite`, with the deterministic planner staying in-loop as validator + fallback. Implementation deferred until per-slot visual layer is stable.
- **AfishaThumb Stage-2 v4 placement engine**: implemented the locked per-slot scene design end-to-end. New module `kaggle/AfishaThumb/scripts/poster_llm.py` calls `gemini-3.1-flash-lite` with the poster image and parses bbox coords back from Gemini's 0..1000 scale to 0..1, with 3 retries + on-disk cache + cv2-density fallback. `prepare_slot.py` now (a) skips date/location/cost/digest stickers when LLM confirms the info legibly on the poster (per-region area threshold 1.2%); (b) picks a per-event tightness budget in `[3°, 15°]` from a seeded RNG and uses it as the off-poster placement margin; (c) hard-rejects sticker candidates that overlap any LLM info region or any already-placed sticker; (d) prefers off-poster placement (−0.40 score) and falls back to poster edges before centre (−0.20 + edge bonus) when tightness is tight. `story_plan.py` rewritten under S1: 2 or 3 attention anchors (image + 1 or 2 key info focus pushes) instead of the previous 8-beat micro-stop chain; total slot budget ≈ 5.5 s with longer image dwell when only 2 anchors. Poster peel reduced under V3 to at most one strong + one optional diagonally-opposite mild corner with intensity 0.30–0.55. Cast iron body material rebuilt under V1 — no horizontal banding, uniform dark base + voronoi cells. First two test slots (event 4594 free landscape, event 4131 paid portrait) now read clean with 3 and 2 stickers respectively, both ≤ 5.5 s, all 6 coverage tests pass.
- **Docs / AfishaThumb per-slot algorithm locks**: C1 = sticker angular distance randomised per event in `[3°, 15°]` (operator confirmed `15°` cap with per-event variation, not a fixed value, so events don't look templated); S1 = 2 or 3 attention anchors per slot, chosen per event by seeded RNG `event_id` (operator left LLM-driven anchor count as a possible later variant once the deterministic path is stable); L1 = LLM region schema frozen at `title / date / time / location / price`, no extra fields; L3 = route-between-slots LLM optimisation deferred until per-slot algorithm is locked; Q6 = placement detail judgement reserved for generated examples rather than further doc-level iteration.
- **Docs / AfishaThumb V1 locked + per-slot scene design recorded**: V1 (body cylinder material) locked per operator confirmation 2026-05-15 — dark metal (cast iron or dark old steel), textured imperfect, may be black-painted on the poster-glue surface. Light cream/plaster interpretation from the LLM-generated spec block explicitly rejected. The supplementary LLM spec is kept in `requirements.md` (not deleted) but now formally classified as a hint that can have detail errors, with operator text + reference photo + chat refinements ranked above it. Added a new "Per-slot scene design (algorithm, awaiting operator review)" section to [docs/features/afishathumb/README.md](docs/features/afishathumb/README.md) covering: (a) inputs per event (DB row + poster image + LLM region detector + cv2 density fallback); (b) decision tree per info piece (poster vs sticker for each of image/title/essence/when/where/cost); (c) sticker placement algorithm with tight-cluster constraint `≤ 22°` off poster edge and LLM-region-avoiding scoring; (d) single-arc camera path (5.7 s) with 2 attention anchors (image + key-info) and all other info read drive-by; (e) six deterministic validation tests run before render. Multi-event route between slots deferred until per-slot algorithm is locked.
- **Docs / AfishaThumb source-of-truth fix + V1 unresolved**: corrected the canonical README header in [docs/features/afishathumb/README.md](docs/features/afishathumb/README.md) to explicitly flag that the `«Спецификация афишной тумбы для 3d»` block (lines 45+) in `afishathumb-requirements.md` is an auto-generated LLM supplement and **NOT** operator-authored — the actual canonical sources are (1) operator-authored text lines 1–44, (2) the reference photo `afishathumb-ref.png` (operator delegated geometry/material reconstruction to the photo on line 7), (3) `fon.png`, and (4) in-chat operator refinements. Hex codes from the LLM block (`#B0B5B0`, `#2A3B2C`, `#6C8E75`) are not requirements. V1 in the refined-requirements ledger is now marked **unresolved**: the reference photo shows a LIGHT weathered cylinder body (cream/whitish-grey), while operator chat rounds 1–4 called for DARK bare metal. Implementation paused on V1 pending operator pick between (A) follow photo, (B) follow chat, (C) reinterpret chat as referring to base/decoration only.
- **Docs / AfishaThumb refined requirements ledger**: opened a new "Refined requirements (feedback rounds 1–4)" section in [docs/features/afishathumb/README.md](docs/features/afishathumb/README.md) capturing all spec-vs-implementation deltas accumulated during Stage-2 iteration. Notable: V3 (peel must not hurt readability); C1 (cluster TIGHT around poster, ≤ ~25° off poster edge); S1 (camera path = 1–3 smooth arcs, NOT 8 micro-stops); S2 (inter-slot transitions = slide-with-mild-backout, not full pull-out); L1 (Gemini-lite poster region detection with cv2 density fallback) and L3 (LLM route optimisation deferred for decision after L1 lands).
- **Docs / AfishaThumb canonical scaffold**: opened canonical [docs/features/afishathumb/README.md](docs/features/afishathumb/README.md) for the new third video-announce product (3D advertising-column scene rendered entirely in Blender). Codifies product identity (`profile_key=afishathumb`, planned Kaggle slug `zigomaro/afishathumb`), the visual contract (column geometry per [requirements](docs/backlog/features/afishathumb/afishathumb-requirements.md), poster + info-sticker grammar, image-only posters with title moved to neighbour sticker, multi-image clusters up to 4 per event, near-flat crumple reuse from `CrumpleVideo`, promo "обратите внимание" stickers with `≤2` anchors / not first / never two-in-a-row), camera language (continuous motion, eased moves, image→info focus order, pre-computed path), selection contract (CherryFlash `popular_review` extended with up to 6 main slots + excursions + `search_digest` fallback), outro (two stickers «Полюбить Калининград Анонсы» + «Мост в Кёнигсберг» glued on the same cylinder), publication boundary (test `@keniggpt`, prod story `@mostvkenig`, no channel-chain fanout at MVP), and the four-stage rollout (selection probe → per-slot stills → fast camera pass → Kaggle HQ). Wired into [docs/routes.yml](docs/routes.yml) under `backlog.features.afishathumb` together with the requirements/reference/background asset paths. No code yet; selection + Blender scene + Kaggle runtime live as open implementation items.
- **Promo / CherryFlash reporting + slot order**: scheduled viewer-facing CherryFlash publications are now counted and reported as promo shows even when the legacy video session status is stored as `PUBLISHED_TEST`; `/promo report` shows per-session publication details, and general promo items are interleaved with organic picks so the first promo usually lands in slot 1 or 2 without taking both leading slots.
- **Promo Campaigns MVP / 80 Stories CherryFlash boost**: added the `promo_campaign` / `promo_target` / `promo_activity` / `promo_exposure` schema, `/promo` superadmin command, `/a` promo routing, flexible event/festival campaign creation, and the initial `80 историй о главном` campaign seed through 2026-07-18. CherryFlash now injects up to two eligible future promo events into organic popularity picks, stores promo provenance on `videoannounce_item`, rotates festival rows by viewer-facing exposure count, and daily "добавили в анонс" rows can mark promoted events with `✨` without printing `promo`.
- **CherryFlash / Partner tracks daily schedule + Kenigsberg slot shift to 19:30**: both partner tracks now publish automatically every day at fixed local Europe/Kaliningrad slots — `partner_eco_nature_001` at `12:30` and `partner_region_east_001` at `18:30` — through new APScheduler cron jobs `video_partner_track_eco` / `video_partner_track_east` driven by `_run_scheduled_partner_track`. Each track ships with a `*_watchdog` interval job running every 10 minutes that detects a missed slot (no confirmed Kaggle handoff for today's `target_date` under the track's `profile_key`) and re-launches the partner pipeline; retries stop at the hard local deadline `22:00` so nothing publishes overnight. Anti-repeat scoping by `profile_key=popular_review_<track>` keeps re-runs idempotent. Slot picks come from log-based analysis of existing heavy jobs (`source_parsing_day` 14:15, `video_tomorrow` 16:45, `guide_excursions_full` 20:10, plus base CherryFlash 10:15): the eco window has ~100 min of clean runway before 14:15 even on CPU; the east window has ~100 min of runway between `video_tomorrow` finish and the next heavy peak. To clear that next heavy peak `kenigsberg_story_daily` was moved from `20:10` to `19:30 Europe/Kaliningrad` (the previous slot was a daily double-peak with `guide_excursions_full`). Telegram-session impact: partner tracks publish only through Bot API `postStory` to encrypted Business targets and do not load `TELEGRAM_AUTH_BUNDLE_S22` at all, so there is no Telethon-session contention with base CherryFlash's channel chain or Kenigsberg's primary upload — a second Telegram session is not required. No feature flags: per user direction `ENABLE_*` flags are intentionally absent so the schedule cannot silently regress to off; only per-track time overrides `V_PARTNER_TRACK_ECO_TIME_LOCAL` / `V_PARTNER_TRACK_EAST_TIME_LOCAL` are env-tunable without redeploy. New: `_run_scheduled_partner_track`, `_partner_track_session_exists_today`, `maybe_dispatch_partner_track_watchdog`, `PARTNER_TRACK_TZ`/`PARTNER_TRACK_DEFAULT_TIMES`/`PARTNER_TRACK_RETRY_DEADLINE_LOCAL` in `scheduling.py`; `tests/test_partner_track_scheduling.py` covers dispatch on missed slot, skip when today's session already remote-handed-off, hard `22:00` deadline, before-slot silence, profile-key scoping (base CherryFlash success does not satisfy eco watchdog) and env override.
- **CherryFlash / Partner Story Tracks MVP (`partner_eco_nature_001` + `partner_region_east_001`)**: shipped the first two partner-specific CherryFlash story tracks end-to-end. `/v` now exposes one-click launches for `🍃 Природа и экология` and `🌾 Восток области`, each running through a dedicated `run_partner_track_pipeline()` that wires per-track `partner_track_id`/`profile_key`/`content_filter_id`/`geo_filter_id` into `selection_params` and publishes only to the per-track encrypted Telegram Business target (no `@kenigevents`/`@lovekenig` channel-chain fanout). Selection sits on top of the existing CherryFlash popularity pool: `kaliningrad_region_east` is a deterministic `exclude_over_include` geo gate keyed on `event.city`/`location_*` with included/excluded settlement lists from the spec, and `eco_prirodnaya` is an LLM-first Gemma 4 classifier (`models/gemma-4-31b-it`) returning native-schema `decision ∈ {matched, manual_review, exclude}` plus a keyword-hint pre-pass — `manual_review` is admitted with a warning so the partner universe does not starve. Anti-repeat (`POPULAR_REVIEW_ANTI_REPEAT_DAYS`) now scopes by partner `profile_key`. Partner targets resolve through new `Setting` rows `partner_track_eco_business_selector` / `partner_track_east_business_selector` (operator-supplied via `/check_business` selector value, e.g. a `@username` matched against the cached `username_hash`); raw handles never enter repo files. Parallel safety: the existing `has_rendering()` guard already serializes any RENDERING session, so partner tracks are mutually serialized with base CherryFlash without DB-schema changes. New: `video_announce/partner_tracks.py` registry, `video_announce/partner_filters.py` filters + Gemma 4 transport adapter, `tests/test_partner_tracks.py` covering registry + east deterministic + eco LLM-first contract.
- **CherryFlash / Per-track intro labels (`Природа и экология`, `Восток Калининградской области`)**: replaced the hardcoded `ПОПУЛЯРНОЕ` 2D-phone kicker and `популярное сейчас` 3D-phone screen-top with manifest-driven overrides. `scripts/render_mobilefeed_intro_still.py::_default_variants` accepts a new `kicker` parameter and `_load_runtime_selection` reads `variant.kicker`/`variant.screen_top` from `selection_manifest.json`. `video_announce/scenario.py::_build_cherryflash_selection_manifest` emits these overrides (plus the partner `selection_profile_key` and `partner_track_id`) from the new `selection_params["variant_overrides"]` bag; per-track values live in `PartnerTrack.intro_kicker`/`intro_screen_top` so future tracks plug in a one-line config.
- **CherryFlash / "Удалить неудачную партнёрскую публикацию" button**: `/v` now has a `🗑 Удалить неудачную партнёрскую публикацию` entry that opens a per-track menu, shows the last persisted story (id + publish time) per partner, asks for explicit confirmation, then invokes a new `_delete_business_story()` helper in `main.py` against Bot API `deleteStory(business_connection_id, story_id)`. Deletion is partner-only (no channel-chain reversal — partner tracks have no chain). Persisted on `VideoAnnounceSession` via new columns `partner_track_id` / `partner_story_id` / `partner_story_connection_hash` / `partner_story_deleted_at` (Alembic migration `20260514_partner_story_metadata` + `db.py` startup shim for SQLite ALTER), captured at poller-time from the existing `story_publish_report.json` by new `_extract_partner_story_metadata` / `_persist_partner_story_metadata` (it filters `transport=telegram_business` ok-targets with non-empty `story_id`).
- **CherryFlash / Leading-emoji title rendering fix**: event titles like `🎸 Концерт …` rendered as `.notdef` (unknown-glyph box) in the CherryFlash video because Bebas Neue has no emoji coverage and the rasterizer (`PIL.ImageFont.truetype`) has no fallback chain. `scripts/render_cherryflash_full.py::_build_render_scenes` now strips the leading emoji + whitespace via `_strip_leading_emoji()` (covers symbols/pictographs/emoticons/dingbats/regional-indicator-flags + ZWJ/variation selectors) before `RenderScene.title` is built; inline emoji inside the title are intentionally preserved (only the leading run is stripped). New `tests/test_cherryflash_emoji_strip.py` covers the parametrized cases (`moviepy`-gated).
- **Kenigsberg Stories / channel-first publish with `me` fallback + extra forwards**: `/kenigsberg` (and the scheduled `kenigsberg_story_daily`) now publishes the production story as the channel `@mostvkenig` so reposts attribute to the channel rather than the personal account, with the shared Kaggle helper transparently falling back to `peer=me` when channel-native story rights are still unavailable (e.g. `BOOSTS_REQUIRED`). After the primary story is live, the helper additionally reposts (`repost_previous` forward) it to `@loving_guide39` and `@jane_tour39` with the standard `600` second spacing, mirroring CherryFlash's fanout pattern. The contract is implemented through a new `fallback_peer` field on story targets in `kaggle/CrumpleVideo/story_publish.py` and `video_announce/story_publish.py::StoryTarget`, plumbed through `_parse_selection_targets` / `_parse_targets_json_env` and consumed by the shared `_story_targets_report` runtime. Canonical doc `docs/features/kenigsberg-stories/README.md` updated; new test coverage in `tests/test_kaggle_story_publish.py` (fallback success + primary success cases) and updated assertions in `tests/test_kenigsberg_stories.py::test_kenigsberg_production_story_config_uses_mostvkenig_and_native_profile`.
- **Incident / Kenigsberg wrong story fanout + Promise vocalise**: stopped Kenigsberg from inheriting the shared video-announcement Business story allowlist. Production story config now uploads to the configured Telethon account as the required target and attempts `@mostvkenig` only as best-effort `repost_previous`, with `story_business_targets=[]`. The mistaken Business stories from compensation issue `#44` were deleted through Bot API, the problematic first `The Promise` range (`3:44-4:26`) was removed, and music selection now prefers low-voice non-overlapping candidates before high-voice fresh-track fallback.
- **Incident / Kenigsberg production story preflight**: fixed the first production catch-up failure where direct Telethon story upload to `@mostvkenig` returned Telegram `BOOSTS_REQUIRED` and blocked the render before the fallback story path could publish.
- **Kenigsberg Stories / production schedule**: promoted Kenigsberg Stories to production publishing without Kenigsberg-specific launch/production ENV gates. Manual and scheduled runs now build the production story config for `@mostvkenig`; APScheduler runs `kenigsberg_story_daily` every day at `20:10 Europe/Kaliningrad` with startup catch-up after a missed same-day slot. Dataset period selection is weighted by mounted video-file counts, and production recency windows can be reset through `recent_usage_reset_at` while preserving hard `/a` source bans and issue history.
- **Kenigsberg Stories / no text truncation + stronger music selector**: removed the renderer's silent four-stripe cap that dropped tails such as `«приданое для невест»`; stripe wrapping now keeps the full text and allows up to seven rows on the vertical canvas before failing. Music selection now uses tiered pools and same-track fatigue instead of letting low raw `voice_risk` repeatedly pick recently used windows like `The Promise`; optional `music_ranges.json` / `kenigsberg_music_ranges.json` in the Kaggle music dataset can add whitelisted ranges for newly uploaded tracks.
- **Kenigsberg Stories / anti-repeat levels**: separated anti-repeat semantics for source footage. Operator `/a` bans stay hard, recent issue history is a soft distribution preference, and current-issue source overlap is strict with only an emergency fallback when no non-overlapping segment exists. Renderer manifests now distinguish `fresh`, `recent_soft_fallback`, and `current_emergency_fallback` selection modes.
- **Incident / Kenigsberg soft source exclusions**: fixed session `#279` failure where recent source exclusions and intra-run anti-repeat were treated as hard bans and the winter dataset could fail with `No source segment can avoid bans for slot 2`. User `/a` source bans remain hard, while `reason=recent_generation` and current-generation anti-repeat are now soft preferences with manifest/log flags when the renderer must fall back.
- **Incident / Kenigsberg repeated vocalized music windows**: Kenigsberg now passes recent music windows from issue manifests into Kaggle, records new music usage back into `kenigsberg_stories_state`, and scores candidate audio windows to avoid immediate same-track/overlapping repeats. The renderer also adds a best-effort `voice_risk` penalty for whitelisted fragments with vocalized audio and writes the score/repeat flags into manifest and render logs. The curated Kenigsberg thoughts file was expanded with the latest operator-provided entries.
- **Incident / Kenigsberg concurrent render gate**: replaced the global SQLite `RENDERING` uniqueness guard on `videoannounce_session.status` with a profile-scoped guard (`COALESCE(profile_key, 'default')`) so Kenigsberg can launch while an unrelated CrumpleVideo/default render is running, while still preventing two simultaneous Kenigsberg renders.
- **Incident / Kenigsberg text split 4o fallback**: kept Gemini lite as the primary semantic screen-split model for curated `thoughts.md` entries, but added an explicit validated `gpt-4o` fallback through `ask_4o` when Gemini lite fails provider checks or returns an invalid split. The path still disables shared Google/Gemma fallback and still fails before Kaggle if both models cannot preserve the source text exactly.
- **Kenigsberg Stories / rhythm resilience**: adjusted the beat-synced timing upgrade so strong-beat endings are preferred when the detected grid reaches a normal story length, but short/failed beat analysis falls back to an explicit target-duration timing path instead of publishing sharply shortened clips or blocking the render.
- **Kenigsberg Stories / rhythm audit and outro boundary**: tightened beat-synced montage construction so the main video now ends on a detected strong beat before the outro instead of padding the last scene to an arbitrary `18.0s` boundary. The manifest/render log now include raw detected `beat_times` and selected `strong_beat_times` so future issues can be audited against the actual selected music segment.
- **Incident / Kenigsberg text split fallback noise**: disabled the shared `GOOGLE_AI_FALLBACK_MODELS` chain and Telegram LLM incident notifications for Kenigsberg's text-screen split. The step now retries only the configured Gemini-lite model with Kenigsberg-specific delays (`KENIGSBERG_STORIES_TEXT_SPLIT_RETRY_DELAYS_SEC`) and still fails before Kaggle if all attempts fail or the split changes the curated `thoughts.md` text.
- **Incident / Kenigsberg launch command silence**: hardened the manual `/kenigsberg` command so it acknowledges immediately before admin/DB preflight and moves the long Kenigsberg preflight/Kaggle handoff into a background task. This keeps the Telegram update from sitting inside DB/Kaggle/LLM-adjacent work, reports a clear message if a previous Kenigsberg handoff is already in progress, and preserves the existing `profile_key="kenigsberg_story"` active-session gate so CherryFlash/CrumpleVideo/default video sessions do not block a Kenigsberg manual launch.
- **Incident / Kenigsberg LLM-only text split + beat-synced cuts**: fixed Kenigsberg `#13` text truncation and rhythm contract regressions. Story text now calls `gemini-3.1-flash-lite` only to choose semantic screen boundaries for the curated `thoughts.md` entry; validation fails before Kaggle if the LLM changes punctuation/words, drops the tail, returns overlong screens, or is unavailable after bounded retries. Kaggle no longer splits long text locally and rejects overlong unsplit `scene_lines`. Scene timing now uses `librosa` beat/onset analysis of the selected audio: first slot may be partial to the first strong beat, then cuts use only random `1x`/`2x` strong-beat spans; fake random rhythm grids are forbidden. The renderer also masks the bottom source strip (`KENIGSBERG_STORIES_BOTTOM_MASK_PX`, default `34`) so thin grey/light-text artifacts at the lower edge do not appear in stories.
- **Docs / Promo campaigns design**: added the canonical backlog spec for campaign-based event/festival promotion across `/promo`, `/a`, video announcements, daily announcements, and Telegraph month/weekend pages. The design includes campaign/activity/exposure data model, subtle `✨` highlighting for "добавили в анонс" without printing `promo`, CherryFlash/CrumpleVideo placement rules, reporting requirements, the initial `80 историй о главном` test campaign through 2026-07-18, and the `INC-2026-05-05-80-stories-video-promo-gap` regression checks.
- **Incident / Kenigsberg story-helper import regression**: fixed session `#267` failure in `zigomaro/koenigsberg-stories` where the notebook imported the shared story helper during a normal test render without `story_publish.json`; Kaggle did not have `telethon`, so rendering failed before `render_kenigsberg_story.py` started. The notebook now checks `story_publish_requested` first and imports/preflights the helper only when story publishing is actually requested; it also installs `telethon`, `requests`, and `cryptography` for the future production-story path. Failed renders no longer consume the selected thought from the shuffle-bag: `used_thought_ids` is updated only after a successful issue manifest is registered.
- **LLM / Guide Excursions Monitoring narrow Gemini-lite migration**: applied the same narrow split that Smart Update used on `facts_extract` + writer to the guide-excursions monitoring pipeline. Two stages are now routed to `gemini-3.1-flash-lite` by default with transparent fallback to `gemma-4-31b-it` through `GOOGLE_AI_FALLBACK_MODELS`: (a) Kaggle-side Tier-1 announce extraction `trail_scout.announce_extract_tier1.v1` and its `tier1_extract_block` rescue variant (consumers `guide_scout_announce_tier1_extract` / `guide_scout_tier1_extract_block`) via new `DEFAULT_GUIDE_MONITORING_EXTRACT_MODEL` in [kaggle/GuideExcursionsMonitor/guide_excursions_monitor.py](kaggle/GuideExcursionsMonitor/guide_excursions_monitor.py) and the env override `GUIDE_MONITORING_EXTRACT_MODEL`; (b) server-side `guide_excursions_digest_batch` Lollipop Trails writer in [guide_excursions/digest_writer.py](guide_excursions/digest_writer.py) via env override `GUIDE_DIGEST_WRITER_MODEL`. Motivation: extraction completeness is a known bottleneck (Gemma 4 `GE-EVAL` final `6/7` pass; shared miss `GE-EVAL-02` is the announce-in-reportage-tail class where Smart Update Lite shines), and digest writer copy is the daily user-facing surface — the same pair Smart Update moved on 2026-05-09 with a clear quality lift. Stages intentionally **not** moved: `trail_scout.screen.v1` (highest volume, Gemma 4 canary `2026-04-20` clean), `trail_scout.status_claim_extract.v1`, `trail_scout.template_extract.v1`, `route_weaver.enrich.v1`, server-side `guide_occurrence_enrich` (both `main_hook` and `audience_region_fit` batches), `guide_profile_enrich`, `guide_excursions_dedup` pair-judge, and `guide_scout_ocr` — they stay on Gemma 4 so the Lite RPD budget is not burned on classifier-style or multimodal work. Per-key budget check: under current load (3 scheduled runs/day = 1 full + 2 light × 10 sources) the Lite spend is `~25-35` requests/day vs the `500 RPD` cap on `GOOGLE_API_KEY2` (~5-7% of budget); the same key services Smart Update via `GOOGLE_API_KEY`, not `GOOGLE_API_KEY2`, so no cross-feature contention. Rollback without redeploy: set `GUIDE_MONITORING_EXTRACT_MODEL=models/gemma-4-31b-it` and `GUIDE_DIGEST_WRITER_MODEL=gemma-4-31b`. Docs updated in [docs/features/guide-excursions-monitoring/README.md](docs/features/guide-excursions-monitoring/README.md) (model split section + `Что уже мигрировано` migration `2026-05-12` line).
- **Kenigsberg Stories / intra-run anti-repeat and production story readiness**: fixed the renderer so one generated story keeps an in-memory source-range exclusion map and cannot reuse an overlapping or near-adjacent interval from the same source video later in the same issue; the rhythm grid and payload seed are now written to manifest/log evidence for cadence audits. Kenigsberg also now bundles the shared CherryFlash/Crumple story helper and can generate per-run encrypted story publish config for `@mostvkenig` only when `KENIGSBERG_STORIES_PRODUCTION_ENABLED=1`; production story publishing and scheduling remain disabled until the explicit production command.
- **Incident / Kenigsberg local handoff lock**: extended `INC-2026-05-12-kenigsberg-postprocess-db-lock-and-final-copy.md` after session `#266` created and bound `zigomaro/kenigsberg-session-266-1778610442` on Kaggle but failed to persist `kaggle_dataset`/`kaggle_kernel_ref` because SQLite was locked, leaving the row as `RENDERING + local:KoenigsbergStories`. Kenigsberg launch handoff writes now retry SQLite locks, stale `local:*` pre-handoff rows auto-fail on the next `/kenigsberg`, and `/kenigsberg unlock` can manually fail a stuck local handoff so a new run can start.
- **Incident / Kenigsberg post-processing lock + final copy source**: opened `INC-2026-05-12-kenigsberg-postprocess-db-lock-and-final-copy.md` after session `#265` had reached Kaggle `COMPLETE` but `/kenigsberg` still answered with a generic rendering lock while local download/publish/status work was delayed by SQLite contention from VK auto-import. Kenigsberg active-session checks now scope to `profile_key="kenigsberg_story"` and report Kaggle `COMPLETE` as finalization/download/publish, video session status updates and Kenigsberg state writes retry transient SQLite locks, `/a kenigsberg покажи список банов` canonicalizes to `/kenigsberg bans`, story text is now taken from curated `docs/features/kenigsberg-stories/thoughts.md` as final copy with only non-rewriting screen splitting (`text_source=thoughts_md`), and source scenes are decoded through ffmpeg CFR `30fps` extraction before overlays to avoid visible freezes from repeating the last frame of low/VFR-fps source clips.
- **Incident / Kenigsberg `/a` ban command routing and range precision**: opened `INC-2026-05-12-kenigsberg-assist-ban-routing-and-dominant-range.md` after `/a Kenigsberg #4 бан 4-6` executed `/kenigsberg #4 бан 4-6`, which the command rejected, leaving bans empty. `/a` and direct `/kenigsberg` now canonicalize reordered ban args to `/kenigsberg ban #N ranges`; timeline bans now map each whole-second operator range to one dominant source segment by maximum overlap instead of banning every edge-overlapped scene.
- **Incident / Kenigsberg deterministic text fallback quality**: opened `INC-2026-05-12-kenigsberg-deterministic-text-fallback-quality.md` after issue `#3` launched with `text=fallback` and produced visibly broken semantic cuts. The initial mitigation removed Gemma 4 from the text path and disabled Kaggle-side deterministic splitting; the current publication contract is superseded by the final-copy `thoughts.md` path above.
- **Incident / Kenigsberg music range overrun into vocals**: opened `INC-2026-05-12-kenigsberg-music-range-overrun-into-vocals` after test publication `https://t.me/keniggpt/1944` used audio outside the configured instrumental whitelist. Root cause: the renderer validated only the 18-second main montage against the allowed range, then encoded the full story including outro. Music selection now requires the full encoded duration to fit inside the allowed range, skips unlisted tracks instead of falling back to whole-track audio, matches track names more robustly, and records selected start/end plus allowed range in the manifest/render log.
- **Incident / Kenigsberg command silent during Gemma retry**: opened `INC-2026-05-12-kenigsberg-command-silent-during-gemma-retry` after production `/kenigsberg` appeared silent for 142 seconds while the pre-launch Gemma 4 rewrite retried a provider `503 UNAVAILABLE`. The command now sends an immediate operator acknowledgement after reserving the issue/thought; the follow-up text-quality incident moved rewrite to `gemini-3.1-flash-lite` and fail-closed semantics instead of deterministic story text.
- **Kenigsberg Stories / animation and local Kaggle smoke polish**: aligned the Kenigsberg outro with CherryFlash `brand_outro` mechanics (black background, yellow strip blocks, condensed uppercase type, alternating slide-in with exponential ease) while keeping the required two screens; added a separate Gemma 4 rewrite step for `hook` + `scene_lines` before Kaggle launch, decoupled text cue timing from video segment timing, delayed text reveal until the stripe is substantially visible, moved scene text lower, switched stripe reveal to eased/back inertia, extended hold time for short text, added real two-frame scene crossfades, stopped repeating source frames on decode fallback, seeded renders from `secrets.randbits()` + `time_ns()` instead of predictable issue/time seconds, randomized the fallback rhythm grid more broadly, sent recent source segments from issue manifests into the next run as temporary source exclusions, copied `thoughts.md` into each session bundle for auditability, added `kenigsberg_render_log.json` with mounted video samples, and deleted the full frame sequence after encoding so Kaggle output now downloads the final MP4, manifests/log JSON and three preview frames instead of hundreds of JPEGs. Local Kaggle smokes through `zigomaro/kenigsberg-session-local-1778585647` completed with downloadable `kenigsberg_story_final.mp4` outputs under 4 MB.
- **Incident / Kenigsberg video dataset mount discovery**: updated `INC-2026-05-12-kenigsberg-winter-dataset-not-mounted` after the third production `/kenigsberg` smoke showed Kaggle mounting static inputs under `/kaggle/input/datasets` rather than top-level dataset directories. Removed server-side period/dataset selection and the `KENIGSBERG_STORIES_PERIODS` env switch entirely; the Kaggle renderer now recursively discovers mounted video datasets, randomly chooses among the available periods inside Kaggle, handles nested Kaggle layouts, and reports mounted input directories when video/music discovery fails. Tests now pin nested dataset discovery and random selection across mounted datasets.
- **Incident / Kenigsberg notebook escaped newlines**: opened `INC-2026-05-12-kenigsberg-notebook-escaped-newlines` after the first production `/kenigsberg` smoke created session `#253` but Kaggle failed in `zigomaro/koenigsberg-stories` cell 1 with `SyntaxError: unexpected character after line continuation character`; root cause was literal `\\n` sequences in `kaggle/KoenigsbergStories/koenigsberg_stories.ipynb` code-cell source. Fixed the notebook to use real line breaks, bumped the notebook version to `v2-mvp-heuristic-render`, and added `tests/test_kenigsberg_notebook.py` to parse the notebook, reject literal `\\n` in joined code cells, and compile each code cell before deploy.
- **Kenigsberg Stories / manual Kaggle MVP render**: wired `/kenigsberg` to launch a real manual Kaggle render when `KENIGSBERG_STORIES_KAGGLE_ENABLED=1` (enabled in `fly.toml` for manual-only testing). The command now creates a `kenigsberg_story` `VideoAnnounceSession`, selects a thought from `docs/features/kenigsberg-stories/thoughts.md`, reserves an issue number, creates a per-run `kenigsberg-session-*` Kaggle dataset, deploys the new local kernel `kaggle/KoenigsbergStories`, and lets the existing video poller post the generated MP4 to `@keniggpt`; period selection belongs to the Kaggle renderer, which chooses from mounted video datasets. Added `scripts/render_kenigsberg_story.py`, a first `heuristic_v1` renderer using source video datasets, `zigomaro/koenigsberg-music`, bottom crop for VEO, stripe typography, watermark, two-screen outro, H.265 story-safe encoding, and `kenigsberg_issue_manifest.json`; the poller imports that manifest back into `setting.kenigsberg_stories_state` so `/a`/`/kenigsberg ban` can map generated seconds to source-video bans after a successful run.
- **Kenigsberg Stories / safe command scaffold + `/a` bans**: added the superadmin-only `/kenigsberg` command surface for the upcoming `Мост в Кёнигсберг` story generator with launch gated by `KENIGSBERG_STORIES_KAGGLE_ENABLED`, plus `status`, `bans`, `ban #N ranges`, and `bans reset` subcommands. Added MVP state helpers in `kenigsberg_stories.state` that parse generated-video second ranges and map them back to source-video coordinates from persisted issue manifests before storing source bans in `setting.kenigsberg_stories_state`. `/a` now has an allowlisted `kenigsberg` action and a deterministic heuristic for requests like `в выпуске kenigsberg #15 бан 1-3, 7, 16-17`, routing them to `/kenigsberg ban #15 1-3, 7, 16-17` after confirmation. Canonical docs now spell out the `/a` control layer and explicitly defer full Gemma 4 visual clip judging to `gemma4_clip_judge_v2`, keeping MVP cuts on logged `heuristic_v1`.
- **Docs / Kenigsberg Stories MVP spec**: added the canonical feature draft for the Kaggle-based `Мост в Кёнигсберг` Telegram Story generator under `docs/features/kenigsberg-stories/README.md`, including CherryFlash reuse boundaries, beat-driven montage contract, Telegram Business story publishing boundary, `/kenigsberg` and `/a` command expectations, scheduling risks, and open questions. Added the initial wisdom-thought pool in `docs/features/kenigsberg-stories/thoughts.md` and wired the feature into `docs/features/README.md` plus `docs/routes.yml`.
- **Incident / zoo lecture premium-emoji `is_free` lost + lecture bullet blocks truncated**: opened `INC-2026-05-11-zoo-lecture-premium-emoji-and-bullet-block-truncation` after operator review of production event 4798 («Зоопарку — быть!», 2026-06-26 18:30, source `t.me/kraftmarket39/…`) showed two visible defects: `is_free=false` even though the post carried four premium `🆓🆓🆓🆓` custom-emoji marking free attendance, and the lecture content blocks «О чём поговорим» (3 bullets) and «Правда ли, что» (2 bullets) survived as one bullet each in `event_source_fact`, leaving a stub description. Two-stage LLM-first fix: (a) `kaggle/TelegramMonitor/telegram_monitor.py::strip_custom_emoji_entities` no longer replaces every custom-emoji range with spaces — it now consults a new helper `_custom_emoji_fallback_is_meaningful` that classifies the Unicode fallback by codepoint block (Pictographs `U+1F300..U+1FAFF`, Enclosed Alphanumerics `U+1F100..U+1F1FF`, Misc Symbols / Dingbats `U+2600..U+27BF`, Misc Technical `U+2300..U+23FF`, Geometric Shapes `U+25A0..U+25FF`); real pictographs are preserved so `🆓` reaches the LLM, PUA / non-pictograph placeholders are still replaced. Mirrored into `kaggle/TelegramMonitor/telegram_monitor.ipynb` cell 1 — the Kaggle kernel deploy carries the change to prod. (b) `smart_event_update.py::rich_facts_extract` `program_or_examples` rule now enumerates the common Russian lecture bullet-block headers (`О чём поговорим`, `Правда ли, что`, `Темы`, `Вопросы`, `В программе`, `Что обсудим`, `План встречи`) and explicitly forbids collapsing a 3-bullet block into one summary fact (`Если в источнике 3 bullet'а под "О чём поговорим" — верни 3 факта`). Three new tests in `tests/test_tg_monitor_gemma4_contract.py` pin the strip behaviour (static + functional via `exec`), one new test in `tests/test_smart_update_native_schema.py` pins the bullet-preservation rule against the real 4798 source excerpt. After both the Kaggle kernel re-deploy and the Fly main deploy, event 4798 must be re-imported to apply the new prompt and to ingest the post text without the destructive strip.
- **LLM / event_parse defender + escalation POC (bare `<event_type> — <venue>` title)**: opened `INC-2026-05-11-event-parse-defender-and-escalation-poc` to land the first deterministic defender on `parse_event_via_llm`: after Gemma 4 returns, `_event_parse_defender_check` walks the events list and flags any title that matches the bare `<event_type> — <venue>` shape (`Концерт — Бар Бастион`, `Спектакль — Музыкальный театр`, `Лекция — Музей янтаря`) that is already explicitly forbidden by `docs/llm/prompts.md:58` but that Gemma 4 occasionally falls into stochastically (see Bar Bastion and Vasnetsov incidents). When the defender flags anything, the entire batch is re-parsed on `gemini-3.1-flash-lite` (configurable via `EVENT_PARSE_DEFENDER_ESCALATION_MODEL`, empty disables the step) and the new result replaces the original; on escalation timeout the un-escalated Gemma output is returned with a warning log. Quoted-programme titles (`Концерт «Скитальцы»`, `Спектакль «Жили они долго и счастливо»`) are explicitly not flagged. Four new tests in `tests/test_prompt_json.py` pin the defender rule, the per-event reasons list, the escalation flow with `gemma_model=gemini-3.1-flash-lite`, and the no-escalation-on-clean-output case. Live smoke on the Скитальцы source confirms exactly one Gemma call on a clean output (no escalation, ~55s). Future defenders for other principal failures (address-shaped `location_name`, multi-event title clones, etc.) will extend the same `_event_parse_defender_check` helper.
- **Incident / pre-create dup probe missed identical-ticket merge**: opened `INC-2026-05-11-pre-create-dup-probe-missed-identical-ticket-merge` after operator review of production events 4156 and 4752 (both «Жили они долго и счастливо», 2026-05-11 20:00, Дом молодёжи) showed the two rows carrying the **identical** ticket URL `https://actop.us/performances/11-05-zhili-oni-dolgo-i-schastlivo`. Branch 1 of `_pre_create_duplicate_probe` (`identical normalised ticket_link + overlapping date + no time conflict + related titles`) should have merged the second candidate into the existing event but did not. Three plausible root causes — shortlist did not include event 4156 at probe time, candidate `ticket_link` was empty at probe entry, or `_titles_look_related` rejected the obviously related title pair — cannot be distinguished from the post-state evidence alone. Status: **open**. Code-side mitigation deferred; follow-ups include adding structured logging to the probe path (shortlist size, ticket-link match count, per-branch reject reason) and writing a focused replay test under `tests/replays/INC-2026-05-11-pre-create-dup-probe-missed-identical-ticket-merge/` with the two `vk.com/wall-69311452_…` sources. Operator-side action: archive one of the two events through the bot.
- **Locations / Дом молодёжи aliases (event 4582 / 4156 / 4752 dup family)**: extended `docs/reference/location-aliases.md` with twelve aliases that normalise common ways of referring to the «Дом молодёжи» building at Октябрьская 76 in Калининград — including the address-only forms (`Ул. Октябрьская, 76`, `Октябрьская 76`, `октябрьская, 76`, …) and the in-house theatre brand (`Театр современной драмы Акт.Опус`, `Актопус`, `Акт.Опус`, …). Motivation: production event 4582 was created with `location_name="Ул. Октябрьская, 76"` (a literal address in the venue-name field, a master-prompt rule violation) because there was no alias to snap any address-only mention of `Октябрьская 76` to the canonical Дом молодёжи row, and event 4156 was kept on the theatre brand instead of the building. Operator-side action: archive the legacy duplicates 4156 and 4582 through the bot; future imports for this venue should normalise to `Дом молодёжи, Октябрьская 76, Калининград` on either name path.
- **Incident / standup-excursion meeting point snapped to nearby Known venue**: opened `INC-2026-05-11-standup-excursion-meeting-point-snapped-to-zoo` after operator review of production event 4687 («Стендап-Экскурсия по Калининграду», 2026-05-11 14:00) found `location_name="Калининградский зоопарк"` + `location_address="просп. Мира 2"` while the source post explicitly says the meeting point is `Скульптура "Борющиеся зубры" просп. Мира, 2 / остановка "Технический университет"`. The bull sculpture and the zoo sit on the same avenue but at different addresses (the zoo is at пр-т Мира 26, not 2), and the zoo is not mentioned anywhere in the post. A 2026-05-11 probe of the unchanged master prompt reproduced the bug deterministically — Gemma 4 was snapping the meeting-point address to the geographically closest "Known venues" entry, ignoring the address mismatch. Fix: added a "Meeting-point override" bullet to `docs/llm/prompts.md` near the venue-grounding rules (line 113 area), explicitly listing the meeting-point markers (`Встреча:`/`Место встречи:`/`Сбор:`/`Точка старта:`/`Встречаемся у/возле/около/на`) and the landmark family (sculpture/памятник, остановка, площадь, ворота, мост, фонтан, угол улиц, park entrance) for which the override applies, with the 4687 example as a forbidden anti-pattern. Re-probe after the fix returned `location_name="Скульптура «Борющиеся зубры»"`, `location_address=""`, `city="Калининград"` — accepted per operator framing (the rule allows either the landmark form or the empty form with city only). Regression test `tests/test_prompt_json.py::test_base_prompt_includes_meeting_point_override_rule` pins the rule text. Event 4687 still needs a manual re-import via Smart Update to apply the new prompt output to the public card.
- **Incident / poster near-duplicate kept + semantically relevant tram photo dropped**: opened `INC-2026-05-11-poster-near-duplicate-and-tram-photo-dropped` after operator review of production event 4727 («Аудиоспектакль "Путешествие налегке"», Telegraph `Audiospektakl-Puteshestvie-nalegke-05-08`) showed the published page rendering cover + two near-duplicate copies of the VK poster (Supabase URLs `d067…0022a.webp` and `d067…0002a.webp`, byte-different but pixel-near-identical with OCR misread `налегке` vs `на плечах` on the same image) while the tram photo `C75B5B35-…-big.jpg` (OCR `в ДЕПО`) — the natural visual anchor for an «аудиоспектакль в театральном трамвае» — was silently dropped by per-poster scoring. Root cause is two layered defects: (a) `_select_eventposter_render_urls` ([main.py:1907-1958](main.py)) groups posters by OCR signature; the phash fallback at line 1953 only activates when OCR is absent, and `EventPoster.phash` is populated for only 1 of 6 rows on this event anyway, so OCR-divergent near-duplicates from one VK upload survive into the render set; (b) `_score_eventposter_against_event` ([main.py:2028-2111](main.py)) is token-only, so the tram photo gets score 0 against the event title and is filtered out by the `score >= max(2.0, best_score-2.0)` cut at `main.py:16502`. Status: open — fix deferred to backlog as a two-layer pipeline change (mandatory phash + LLM `poster_relevance` judge for near-threshold low-score posters). No code change in this CHANGELOG bullet; the incident record carries the regression contract.
- **Incident / lecturer name+title silently dropped from description**: opened `INC-2026-05-11-lecturer-name-and-title-dropped-from-description` after operator review of production event 4759 (`Лекция главного архитектора Калининграда`, Telegram source `t.me/kraftmarket39/219`) found the public Telegraph description missing both the lecturer's name (`Андрей Анисимов`) and the explicit job title (`главный архитектор Калининграда`), even though the source post contained both in a dedicated `О спикере` section. Root cause: the `rich_facts_extract` `people_org_facts` rule was generic and let Gemma 4 collapse `<Имя>, <должность>` into the impersonal paraphrase `Профессиональная позиция спикера находится на пересечении градостроительной политики…`, stripping the load-bearing identity. Fix: tightened the `people_org_facts` bullet in the `rich_facts_extract` prompt ([smart_event_update.py:6973+](smart_event_update.py)) to require keeping ИМЯ and ДОЛЖНОСТЬ/РЕГАЛИИ in one named fact (`Лектор: Андрей Анисимов, главный архитектор Калининграда`), explicitly forbid the `профессиональная позиция спикера…` / `спикер представит позицию…` collapse, and treat dedicated `О спикере`/`Лектор:`/`Спикер:`/`Ведущий:`/`Автор:` sections as load-bearing. Two regression tests in `tests/test_smart_update_native_schema.py` pin (a) the rule text against the real 4759 source excerpt and (b) that a properly named `people_org_facts` entry survives `_flatten_g4_rich_facts_payload` into `facts_text_clean`. Event 4759 still needs a manual re-import via Smart Update so the new prompt regenerates its `event_source_fact` ledger and public description.
- **Incident / Vasnetsov 30 May stochastic title clone**: opened `INC-2026-05-11-vasnetsov-30may-stochastic-title-clone` after operator review found production event 4761 (`2026-05-30 16:00` at `Сигнал`) carrying the title `Виктор Васнецов: богатырь, написавший русскую сказку` while the source Telegram post `t.me/signalkld/10657` is a multi-event digest by «Культур-Мультур» announcing **two** lectures (15 May 19:00 Васнецов + 30 May 16:00 `Зинаида Серебрякова: нежность, пережившая катастрофу`). `event_parse` correctly split the dates but cloned the first event's title onto the second event, and `rich_facts_extract` even noted the parallel Серебрякова lecture in a fact while still leaving the title wrong. A 2026-05-11 probe of `parse_event_via_llm` on the unchanged master prompt returned the correct two distinct titles, confirming the failure is a stochastic Gemma 4 lapse on this single import, not a deterministic prompt gap. No code change landed; closure relies on operator-side re-import of event 4761 via the bot's admin delete path so the source post is parsed again. A secondary anomaly is flagged for follow-up: the same source produced two `event_source` rows (1826481, 1826482) 90 seconds apart.
- **Incident / Bar Bastion stochastic `Концерт — <venue>` title and semantic duplicate**: opened `INC-2026-05-11-bar-bastion-stochastic-title-fallback-and-semantic-dup` after operator review flagged production events 4765 (`2026-08-15 20:00`) and 4788 (`2026-07-04 19:00`), both at `Бар Бастион`, with the explicitly forbidden bare title `Концерт — Бар Бастион` (`docs/llm/prompts.md:58`). Both source posts had clearly title-eligible programme info (`тур «Скитальцы»`/`Артур БЕРКУТ` + `Сергей МАВРИН` and `«БАСТИОН», опен-эйр ДЕНЬ ГОРОДА`), and a fresh probe of `parse_event_via_llm` on event 4765's source returned the correct `🎸 Концерт «Скитальцы»: Артур Беркут и Сергей Маврин`, confirming a stochastic Gemma 4 fallback rather than a prompt gap. Event 4765 is additionally a semantic duplicate of legitimate event 4486 (`Скитальцы: Сергей Маврин и Артур Беркут`, 2026-08-15 21:00 at `Бар Бастион`); `_pre_create_duplicate_probe` did not merge because `ticket_link`s differ (`qtickets.events/232664-…` vs `vk.cc/cXi4Uk`) and times differ (20:00 vs 21:00). No code change landed; closure relies on operator-side delete of event 4765 (dup) and event 4788 (bad title) via the bot. A semantic dup-probe extension (same date + same venue + similar time ±2h + related programme cue) is captured as an open follow-up.
- **LLM / Smart Update G4 `rich_facts_extract` named-speaker rule**: tightened the `people_org_facts` rule in the `rich_facts_extract` prompt ([smart_event_update.py:6973+](smart_event_update.py)) so that named lecturers/speakers/hosts/guests/authors with an explicit job title or credentials (главный архитектор, профессор, режиссёр-постановщик, кандидат наук, художественный руководитель, член Союза …) must be preserved as one named fact like `Лектор: Андрей Анисимов, главный архитектор Калининграда`. Model is explicitly forbidden from collapsing `<Имя>, <должность>` into impersonal paraphrases such as `профессиональная позиция спикера…` or `спикер представит позицию…`, and a dedicated `О спикере`/`Лектор:`/`Спикер:`/`Ведущий:`/`Автор:` section must yield a named fact whenever it contains either a name or a title. Motivation: prod event 4759 (`Лекция главного архитектора Калининграда`, source `t.me/kraftmarket39/219`) had both the speaker name (`Андрей Анисимов`) and the title in the source post, but `rich_facts_extract` produced an impersonal `Профессиональная позиция спикера находится на пересечении…` fact that stripped both, leaving the public Telegraph description with no mention of who reads the lecture. Two regression tests in `tests/test_smart_update_native_schema.py` pin (a) the new rule text in the prompt against the real 4759 source excerpt and (b) that a properly named `people_org_facts` entry survives `_flatten_g4_rich_facts_payload` into `facts_text_clean`. See `INC-2026-05-11-lecturer-name-and-title-dropped-from-description` for the full incident record. Event 4759 itself still needs a manual re-import via Smart Update to regenerate `event_source_fact` and `description` against the corrected prompt.
- **CherryFlash / story fanout adds `@catwithbag`**: extended the ordered cherryflash story fanout in `video_announce/scenario.py::_popular_review_selection_params.story_targets_override` to repost to `@catwithbag` after `@loving_guide39` with the standard `600` second delay and `mode=repost_previous`, matching the existing channel-chain pattern. New chain: `@kenigevents → @lovekenig (+600s) → @loving_guide39 (+600s) → @catwithbag (+600s) → encrypted Telegram Business targets`. Canonical doc `docs/features/cherryflash/README.md` updated (current-state bullet + acceptance checklist line). Userbot is already an admin in `@catwithbag` per operator confirmation, so no runtime preflight change was needed.
- **LLM / `event_parse` large-post pre-routing + provider-level timeout**: `parse_event_via_llm` (in `main.py`, the entry every VK / Telegram / guide-excursions auto-import goes through to split a post into event drafts) now pre-routes oversized posts directly to a different model instead of waiting for Gemma 4's thought-loop / 5xx storm before fallback. New env: `EVENT_PARSE_LARGE_POST_THRESHOLD_CHARS` (default `2500`) and `EVENT_PARSE_LARGE_POST_MODEL` (default `gemini-3.1-flash-lite`). Threshold counts `len(text) + len(poster_summary) + sum(len(poster_texts))`; size, not provider-reported `input_tokens`, is used because the system prompt (~6000 tokens of venues/holidays/rules) dominates `input_tokens` and would mask the per-post signal. Motivation: a 2026-05-09 A/B on real prod fixtures showed Gemma 4 entering thought-loop on a 2587-char 9 May digest (~32k thought tokens, no output, hangs for 15 minutes — the same failure mode that killed `wall-69311452_2727` against the live `EVENT_PARSE_GEMMA_WALL_CLOCK_SEC=240` cap), while `gemini-3.1-flash-lite` parsed the same digest into 15 grounded drafts in 11s. Posts below the threshold (typical single-event VK posts) keep Gemma 4 as primary because it's faster on small payloads and we want to spread the daily Gemini Flash Lite RPD budget. Routing is logged via `event_parse: large_post route ... primary=...` so operators can see in `/data/runtime_logs/events-bot.log` which posts went where. Set threshold to `0` or `EVENT_PARSE_LARGE_POST_MODEL=` to disable. Paired with `GOOGLE_AI_PROVIDER_TIMEOUT_SEC=120` (per-call timeout that turns hangs into retryable TimeoutError so `_build_model_chain` can transparently swap models) and `GOOGLE_AI_FALLBACK_MODELS=gemini-3.1-flash-lite,gemma-4-31b-it` (bidirectional fallback chain — Smart Update Gemini-primary stages fall back to Gemma 4 on Gemini outages, while Gemma-primary stages including `event_parse` fall back to Gemini on Gemma 5xx/timeouts).
- **LLM / Smart Update facts+writer primary moved to `gemini-3.1-flash-lite`**: the two heaviest user-visible Smart Update stages — `facts_extract` / `rich_facts_extract` and the main writer (`fact_first_desc`, `split_description_writer`) — now route to `gemini-3.1-flash-lite` first and fall back to `gemma-4-31b-it` through the existing `GoogleAIClient` model chain (set `GOOGLE_AI_FALLBACK_MODELS=gemma-4-31b-it` on prod). Motivation: a 2026-05-09 production probe across all three Google API keys (`GOOGLE_API_KEY`, `GOOGLE_API_KEY2`, `GOOGLE_API_KEY3`) showed `gemma-4-31b-it` mass-returning instant `500 INTERNAL` (~58% of single requests, all keys, all configs — schema/no-schema/json-mime), while `gemini-3.1-flash-lite` succeeded on 6/6 probes and matched Gemma's writer/facts quality on real VK fixtures (slightly more verbose prose; same factual grounding). Other Smart Update LLM stages (coverage, revise, rewrite, short_description, search_digest, lollipop, reflow, poster_relevance) are intentionally **not** moved — they keep `SMART_UPDATE_MODEL` so this rollout stays a minimal-blast-radius switch on exactly the two stages the user asked for. Routing is controlled by new env overrides `SMART_UPDATE_FACTS_MODEL` / `SMART_UPDATE_WRITER_MODEL` (defaults: `gemini-3.1-flash-lite`); set them to `gemma-4-31b-it` to roll back without redeploy. New limiter row: `migrations/005_gemini_flash_lite_limits.sql` registers `gemini-3.1-flash-lite` in `google_ai_model_limits` with a defensive 10% safety margin under the AI Studio published Free Tier cap (`RPM=13/15`, `RPD=450/500`, `TPM=240000/250000`) so the Supabase reserve never approaches the hard daily cap that would lock the key for ~24h. Headroom on three keys at current load (~30 events/day, peak 67) is `≥3×` even when each event triggers 2 update passes; fallback to Gemma exists for Google-side outages on the lite model. Per-stage model is logged in `smart_update: gemma {json,text}_call ... model=...` and in the `GoogleAIClient` JSON line (`requested_model` / `provider_model_name` / `invoked_model`) so post-rollout observation of routing and latency is straightforward.
- **Ops / `parse_debug` log cleanup**: removed 127 stale per-run `source_parsing_*.log` files (>30 days old) from `/data/parse_debug` on prod; this directory has a writer (`source_parsing/handlers.py`) but no readers in the codebase and no rotation, so it had been silently growing since January. Freed ~10 MB; `/data` went from `47%` to `46%`. `runtime_logs` already has a working `TimedRotatingFileHandler` with 24h retention and was not touched.
- **Incident / May 9 event venue alias, free-status, phone and duplicate regressions**: opened `INC-2026-05-09-event-location-alias-free-dup-regressions` after operator review found a new batch of public Telegraph/daily quality defects: wrong or incomplete venues/addresses (`#МЫВМЕСТЕ`, `Любовь по-итальянски`, `Шаманское путешествие`, `Социальный рупор`, `Военный парад`), venue alias drift (`Сигнал`, `Кинозал`, `Научная библиотека`, missing bar aliases), poster/OCR address loss, uncertain or false free labels, duplicate cards (`Музей изнутри`, `Будь здоров, школяр!`, `Нам нужна одна Победа`), prose in `location_name`, and phone-only contact rendering. The first prevention pass keeps the path LLM-first: the existing separate Telegram Monitoring Gemma 4 `location_review` native-schema stage now also triggers when extracted venue fields are ungrounded but source/OCR/context has venue or address cues, while `docs/reference/locations.md` / `docs/reference/location-aliases.md` gained verified reference rows/aliases for `Дворец спорта «Янтарный»`, `Шоурум Mysig`, `Бар Дредноут`, `Сигнал`, `ИЦАЭ`, and `Научная библиотека` variants. `location_reference` now force-applies curated aliases across `location_name/location_address/city`, matching the existing main parser wrapper. Replay fixture: `tests/replays/INC-2026-05-09-event-location-alias-free-dup-regressions/sources.json`; targeted reference checks: `4 passed`.
- **CherryFlash / ИЦАЭ Partner Track (spec)**: documented planned `partner_icae_001` / `icae_events` CherryFlash Business Story track in `docs/features/cherryflash/partner-story-tracks.md`. Repo-visible docs intentionally avoid the raw Telegram handle and refer to the target only through the encrypted Business target contract.
- **Incident / VK Quality False Skips**: opened `INC-2026-05-08-vk-quality-false-skips` after production VK auto-import / Smart Update lost three real VK events and published one Telegraph proper-name typo: event 4717 used `Симюран` instead of source-grounded `Симуран`; `wall-48383763_40430` was skipped as `non_event_notice` despite a paid zoo excursion; `wall-78248807_6006` was rejected as `unknown_region` despite Fort 11 Doenhoff being in Kaliningrad; `wall-138053522_2532` was skipped as `online_event` despite describing an offline art market. The fix keeps the path LLM-first: VK Gemma 4 draft prompting now treats one-place/one-day art-market or holiday programmes as one umbrella event unless independent anchors prove separate events; Smart Update narrows `non_event_notice` and `online_event` only for LLM-grounded physical candidates; Fort 11 Doenhoff was added to canonical locations/aliases; and source-grounded known-spelling restoration protects the `Симуран` surname. Regression fixture: `tests/replays/INC-2026-05-08-vk-quality-false-skips/sources.json`; targeted checks: `19 passed` across Smart Update guard/location tests.
- **Incident / VK + TG May 8 prompt regressions and missing dup probe**: opened `INC-2026-05-08-vk-tg-prompt-and-dup-probe` after the May 8 `/daily` surface shipped with eight quality regressions visible in production: (a) duplicate cards for `Окна Победы` (4173/4200), `Ансамбль Балтийского флота` (2819/4038), `Дегустация сыров и вин` (4350/4396/4397), `Барн "Малыш"` (4584/4585), `Эдит Пиаф` (3824/3983); (b) `location_address` hallucinations — `Потемкина 20 asignatura` on event 4397, `ТРЦ "Европа" 2 этаж` as venue address for `Янтарь холл` on events 4038/3983 (`ТРЦ "Европа"` is the box-office point, not the venue), 200-char curator-quote prose in `location_name` on 4584/4585; (c) bare `Концерт — Янтарь холл` title on event 4670 because the source post had no explicit programme name; (d) hallucinated content on event 4645 («Мастер-класс по созданию ёлочных игрушек» description fused unrelated DJ/90s programme fragments); (e) two May 15 events `4664`/`4705` published into `/daily` without `telegraph_url`. Auto-import run on 2026-05-08 06:14–08:05 also surfaced repeated Gemma 4 `500 INTERNAL` provider errors on `event_parse`, a `TimeoutError ... 0.0s` on `telegraph_render_remove_logistics`, and one row pinned for the full 1800s `VK_AUTO_IMPORT_ROW_TIMEOUT_SEC`. LLM-first hotfix landed on this branch: master prompt now forbids foreign-language tokens, ticket-sales points, and prose in `location_address` (with explicit `Янтарь холл` ↔ `ТРЦ "Европа"` separation rule), forbids the `<event_type> — <venue>` title fallback (return `[]` when neither name nor programme theme is recoverable), and `smart_event_update.py` gained a deterministic `_pre_create_duplicate_probe` last-line safety net before `INSERT event` — gated to non-`parser:*` sources, with two branches (identical normalised `ticket_link` + overlapping `date` + no time conflict + `_titles_look_related`; identical normalised `location_name` + overlapping `date` + identical non-empty time anchor + `_titles_look_related`). Probe is covered by 7 tests in `tests/test_pre_create_duplicate_probe.py`. Follow-ups still pending: (1) wrap `main._parse_event_via_gemma` in `asyncio.wait_for(EVENT_PARSE_GEMMA_WALL_CLOCK_SEC)` so a Gemma 4 5xx storm cannot consume the row timeout; (2) locate the description-truncation step that cut event 3983 to `> Спектакль-байопик «Эдит Пиаф.`; (3) investigate `joboutbox::telegraph_build` failures for events 4664/4705; (4) compensating data remediation (archive duplicates, reset `vk_inbox` for 4670/4645).
- **Telegraph / VK / Telegram: phone-only ticket as visible contact line**: when `event.ticket_link` is a `tel:+...` URI (the case for events whose only point of registration is a phone number; produced by the Gemma 4 vk_intake `phone-as-tel` rule from `INC-2026-05-07-vk-auto-import-merge-regression-gemma4`), the public infoblock and the `/daily` Telegram / VK renderers now emit the phone as a separate `📞 +7 (XXX) XXX-XX-XX` line instead of trying to wrap the word `Билеты` in a `<a href="tel:...">` anchor. Telegraph silently strips `tel:` from `<a href>` (only `http`/`https`/`mailto` survive its allowlist), so the previous rendering collapsed to a plain `Билеты` word with no clickable phone — confirmed on the live page for event 4684 (`https://telegra.ph/Semejnyj-den-na-prirode-v-AgroParke-Nekrasovo-pole-05-07-2`). New shared helper `markup.format_tel_link_for_display` formats `tel:` URIs as Russian-style `+7 (911) 474-30-04` strings; covered by `tests/test_format_tel_link_for_display.py`. The historical `feat(telegraph): add clickable phone numbers (tel: links)` (commit `4b8b2114`) auto-linkifier in `linkify_for_telegraph` is now redundant for Telegraph (Telegraph drops the produced anchor anyway) but is left in place because it still helps legacy paths that don't go through Telegraph.
- **CherryFlash / Partner Story Tracks (spec)**: landed `docs/features/cherryflash/partner-story-tracks.md` as the canonical product specification for partner-specific CherryFlash story releases over Telegram Business Stories. Status is explicitly `Product specification / not implemented in code yet`. Captures the per-partner track model (content/geo filters, source allow/deny, render profile, schedule overrides), the privacy / encrypted-target contract (`connection_hash`/`user_hash`/`username_hash`/`partner_id`, no raw handles or `business_connection_id` in repo/code/env/Kaggle), and the rollout plan that builds on the existing `telegram_business.load_business_story_targets` / `setting.video_announce_story_business_targets` infrastructure. The CherryFlash README now cross-links to this spec.
- **Incident / VK Auto-Import Merge Regression on Gemma 4**: opened `INC-2026-05-07-vk-auto-import-merge-regression-gemma4` after VK auto-import created `event` 4679 (`Портрет девушки-бойца`, 2026-05-08 19:00 at `Научная библиотека`) as a duplicate of the existing 4445 (`Концерт «Портрет девушки-бойца»`) sharing the **identical** ticket_link, while same-day VK posts also showed thinned writer descriptions, a leaked `&quot;` HTML entity in `event.description.4679`, a hallucinated `Киноленд, Киевская 71` venue on event 4681 (source: «бывшая пивоварня Понарт»), a lost-only-contact phone (`8-967-356-9479`) for event 4681, and a production-blocker on `wall-194968_17449` (4-spectacle digest post) where Gemma 4 vk_intake collapsed four bullets into one fabricated `🎭 ПИРОСМАНИ` candidate with `city=Пятигорск` + Калининград venue, the merge LLM hallucinated a Bach/Mozart/Beethoven program (rejected by grounding guards), then the Gemma merge call timed out on `500 INTERNAL` for ~15 minutes (`duration_ms=920763`) and the 4o fallback never wrote `vk_inbox.status` back, leaving the row stuck at `pending`. Production-data hand-fixed: 4679 archived (`lifecycle_status=cancelled`, VK source moved to 4445); `vk_inbox.id=6728` flipped to `status='rejected'`; backups in `incident_vk_merge_regression_backup_20260507`. `ENABLE_RUNTIME_FILE_LOGGING=1` enabled on prod for evidence collection. Reference docs `docs/reference/locations.md` and `docs/reference/kaliningrad_oblast_places.md` updated to seed `АгроПарк «Некрасово поле»` and `Некрасово` for event 4678 address recovery. Code-side hardening landed on this branch: `SMART_UPDATE_GEMMA_JSON_WALL_CLOCK_SEC` (default `90s`) wraps every `_ask_gemma_json` call so a provider 500-storm cannot pin smart_update; matching `SMART_UPDATE_GEMMA_TEXT_WALL_CLOCK_SEC` (default `120s`) bounds `_ask_gemma_text`; `vk_intake.parse_event_via_llm` now `html.unescape`s VK post text and OCR poster text before prompt input so source HTML entities cannot leak into writer output; `smart_event_update.smart_update_event` now runs a deterministic post-decision duplicate probe on `(date,time,location_name,ticket_link)` parity before `INSERT`, switching to merge with `match_reason='post_decision_ticket_anchor'`; vk_intake parser schema gained `is_multi_event_digest` so digest-only posts are skipped at vk_inbox without sending a single LLM-fabricated candidate to smart_update; vk_intake prompt rewrote location/title rules under Gemma 4 contract — anti-fabrication for `location_name`/`location_address`, format-anchor preservation in title (`мастер-класс`/`лекция`/`спектакль`/`концерт`), phone-only contact captured as `ticket_link='tel:<digits>'`. Existing remediation evidence is in `artifacts/codex/INC-2026-05-07-vk-merge-regression-gemma4/`.
- **Incident / VK Time Reschedule Wrong Match**: opened `INC-2026-05-07-vk-time-reschedule-wrong-match` after `/vk_auto_import 1` treated `8 мая время начала Винного вечера перенесено на 19.30` as a cancellation/postponement and marked unrelated old `event_id=2029` inactive. `vk_auto_queue` now keeps explicit start-time reschedule notices on the normal LLM-first VK import path, parses Russian month-name dates locally without importing Smart Update, continues past invalid `dd.mm` candidates such as `19.30`, and refuses cancellation matching when both date and title anchors are absent.
- **LLM / Smart Update G4 Lollipop-Light Writer v3 + Venue Leak Suppression**: tightened the Gemma 4 lollipop-light final writer system prompt to `final_writer.v3` so it (1) emits `- item` bullets only for sections whose writer_pack actually has non-empty `literal_items`, and (2) merges several narrative facts that differ only by a named entity (composer/performer/work/role) into one compact sentence with comma-separated names instead of repeating the surrounding phrase. This prevents the previous "одно-слово / повторяющийся префикс" bullet spam (`- произведения Баха / - произведения Шуберта / …`) while keeping legitimate program/repertoire literal lists unchanged. Additionally, `_g4_lollipop_light_normalize_bucket_payload` now suppresses short standalone venue brand names (e.g. `Сигнал`, `Дом`) from the writer-pack `infoblock` constraint when `location_name` has no address-word/digit/multi-comma signals, so the writer-pack leak validator no longer raises false-positive `infoblock.leak:LG03` and triggers a useless gemma4 retry — the existing narrative-strip path already protects natural mentions like «в Сигнале». Address-like `location_name` values (street word + number + commas) keep the leak guard intact. Captured by new tests `test_g4_lollipop_light_normalize_bucket_suppresses_short_venue_name_from_infoblock` and `test_g4_lollipop_light_normalize_bucket_keeps_address_like_location_in_infoblock`. Full-pipeline VK upstream smoke on the harder PRODDB-4594 fixture (`artifacts/codex/smart_update_g4_upstream_vk_smoke_4594_*`) confirms `raw source_text -> build_event_drafts_from_vk -> EventCandidate -> smart_event_update lollipop-light` on Gemma 4, status `created`, sane anchors, no `4o` token spent (`FOUR_O_TOKEN` / `FOUR_4O_TOKEN` / `OPENAI_*` scrubbed before run).
- **LLM / Smart Update Gemma 3 Flow Audit**: moved the shared VK/TG draft parser default from `gemma-3-27b-it` to `gemma-4-31b-it`, disabled its implicit JSON-error fallback to 4o unless `EVENT_PARSE_ENABLE_4O_FALLBACK=1`, and moved Smart Update's region-filter LLM fallback to `gemma-4-31b-it` via `GEO_REGION_GEMMA_MODEL`. This closes production-relevant Gemma 3 defaults ahead of the lollipop-light Smart Update benchmark without adding regex-based semantic extraction. The follow-up Gemma-only lollipop-light replay (`smart_update_g4_full_surface_benchmark_20260507T111913Z`) created all three known fixtures with `0` field/infoblock diffs and no 4o calls; manual review keeps it gated on dense-list writer quality (`4594`) and logistics duplication (`4538`). A narrow lollipop-light prompt/cleanup pass now discourages one-word bullets for interests/examples and strips hard logistics after the final writer; the real VK upstream smoke (`smart_update_g4_upstream_vk_smoke_20260507T115350Z.recovered`) confirmed `source_text -> build_event_drafts_from_vk -> smart_event_update` on Gemma 4 for `4598`, with correct persisted anchors and no 4o call.
- **LLM / Smart Update G4 Full-Surface Lollipop-Light Candidate**: added an off-by-default production create-path switch `SMART_UPDATE_G4_LOLLIPOP_LIGHT_CREATE=1` that keeps the heavy `create_bundle` fact extraction, then runs lollipop-light bucket/prioritize/layout stages through Gemma 4 native schema and writes the final public body through `SMART_UPDATE_G4_LOLLIPOP_LIGHT_WRITER_LANE=gemma4|4o|adaptive`. Dense adaptive packs can route to one explicit final `4o` call (`SMART_UPDATE_G4_LOLLIPOP_LIGHT_4O_FACT_THRESHOLD`, default `14`), while smaller packs stay on Gemma 4; if the 4o writer output fails validation, the path may repair with a Gemma-only correction pass without spending a second 4o request. The light native stages now retry transient provider errors once (`SMART_UPDATE_G4_LOLLIPOP_LIGHT_STAGE_RETRIES`, default `2`) and the benchmark can replay older prod snapshots with `--allow-past-events`. Full-surface sandbox evidence on the current prod snapshot keeps persisted fields/infoblocks at `0 diff`: `4598` accepted `16/16`, `4538` accepted `11/11`, and the tightened dense `4594` run improved to `21/22` with only one minor loss; the first local adaptive `4o` full-surface proof used exactly one `writer.final_4o` call but failed text validation, so adaptive `4o` remains gated behind writer prompt/repair evidence.
- **LLM / Smart Update G4 Adaptive Lollipop-Light Benchmark**: `scripts/inspect/benchmark_smart_update_g4_stages.py` now supports `--writer-lane gemma4|4o|adaptive` with an adaptive dense-fact threshold and explicit `writer_lane_selected` / `four_o_calls_observed` reporting. The production create-bundle fact contract was tightened to preserve organizers, goals, methodology/background, and exact numbers before decorative facts, and the non-split create-bundle fact cap increased from `18` to `24`. Latest prod-snapshot staged evidence (`smart_update_g4_stage_benchmark_20260507T030037Z`) keeps `PRODDB-4594` on one final `gpt-4o` writer call and leaves the smaller `4598` / `4538` cases on Gemma 4: `4594` improves to `21/22` grounded facts with `0` major losses, `4598` stays `14/16` with no critical/major/minor losses, and `4538` remains accepted at `11/11`.
- **LLM / Smart Update G4 Split Create v2**: expanded the off-by-default `SMART_UPDATE_G4_SPLIT_CREATE=1` probe into `g4-split-create-v2-rich-facts`: the critical extraction stage now uses a richer sectioned native-schema payload (`rich_facts_extract`) with a larger source budget and up to 40 persisted candidate facts; the main body is written by the separate, responsible `split_description_writer`; and lightweight `split_derived_fields` owns only `short_description` / `search_digest`. `rich_facts_extract` remains the heavy fact-ledger stage and may fall back from native schema to prompt schema when the provider rejects native output; `split_description_writer` is capped by `SMART_UPDATE_G4_DESCRIPTION_WRITER_TIMEOUT_SEC` (default `90`), while `split_derived_fields` is capped by `SMART_UPDATE_G4_DERIVED_FIELDS_TIMEOUT_SEC` (default `20`). The description writer does not double-call via prompt-schema fallback unless `SMART_UPDATE_G4_SPLIT_CREATE_PROMPT_FALLBACK=1` is explicitly set, while the lightweight derived-fields stage may use prompt-schema fallback. Split-create stages disable the legacy 4o fallback so Gemma 4 migration benchmarks stay model-clean. If the description writer is unavailable after facts are extracted, create uses a bounded fact-ledger fallback instead of the legacy multi-step fact-first/rewrite/reflow cascade. The split cleanup now strips hard infoblock duplicates without rejecting route words such as streets/districts in excursion copy. The full-surface benchmark gained `--skip-llm-reviewer` so inner-loop probes do not spend extra Gemma calls on fact review; artifacts remain suitable for direct manual/Codex comparison.
- **LLM / Smart Update G4 Split Create Probe**: added off-by-default `SMART_UPDATE_G4_SPLIT_CREATE=1` experiment (`g4-split-create-v1`). It disables the heavy combined `match_create_bundle` / `create_bundle` create path, extracts `facts_text_clean` first, then asks a smaller `split_create_writer` JSON stage for `description`, `short_description`, and `search_digest`; if the writer fails, the existing fact-first fallback still owns description generation.
- **LLM / Smart Update G4 Latency Diagnostics**: added per-call Smart Update LLM tracing to the full-surface benchmark so artifacts show stage labels, durations, statuses, retry/provider-error counts, and top latency contributors. Added an opt-in `SMART_UPDATE_FACT_FIRST_TIMEOUT_SEC` guard for diagnostic fail-open runs of fact-first description generation; it defaults to `0` because the first 90s timeout probe sped up two fixtures but regressed fact coverage on one (`16/16 -> 15/16`) and the third fixture still exposed a separate long `create_bundle` provider call after repeated `500` errors.
- **LLM / Smart Update Gemma Retry Bound**: Smart Update Gemma wrappers now default `SMART_UPDATE_GEMMA_RETRIES` to `1` because `GoogleAIClient` already retries retryable provider failures. This prevents one failing `create_bundle` / fact-first stage from expanding into up to `9` provider calls; operators can still raise `SMART_UPDATE_GEMMA_RETRIES` explicitly for local probes.
- **LLM / Smart Update G4 Native Schema Latency Probe**: `event_topics` now uses `gemma-4-31b-it` native `response_schema` by default with prompt-schema fallback, cutting the three-fixture topics probe from `71.824s` to `11.099s` while preserving `3/3` success. Added off-by-default Smart Update JSON-stage native schema support (`SMART_UPDATE_GEMMA_NATIVE_SCHEMA=1`, default stages `facts_extract,create_bundle`) for follow-up full-surface benchmarks; it remains gated because `smart_update_g4_full_surface_benchmark_20260506T141044Z` was faster on two fixtures but regressed fact coverage (`15/22 -> 12/22`, `16/16 -> 13/16`) and became slower/reviewer-blocked on the third fixture.
- **LLM / Smart Update G4 Full-Surface Sandbox Benchmark**: added `scripts/inspect/benchmark_smart_update_g4_full_surfaces.py`, which copies a production SQLite snapshot into `artifacts/codex/`, recreates selected events through the real `smart_event_update()` create path on `gemma-4-31b-it`, and compares persisted event fields / infoblock, `event_source_fact`, `facts_text_clean`, Telegraph body, `short_description`, and `search_digest`. Current three-fixture evidence (`smart_update_g4_full_surface_benchmark_20260506T094705Z`) has `0` field/infoblock diffs, but only `1/3` accepted fact coverage and unacceptable latency/provider stability.
- **LLM / Smart Update And Event Topics Gemma 4 Defaults**: `SMART_UPDATE_MODEL` and `EVENT_TOPICS_MODEL` now default to `gemma-4-31b-it` instead of the unavailable Gemma 3 model. Event topics no longer inherit `TG_MONITORING_TEXT_MODEL`, keeping the Smart Update persistence benchmark on the same Gemma 4 runtime path instead of disabling topic classification.
- **LLM / Smart Update G4 Benchmark Coverage Surfaces**: `scripts/inspect/benchmark_smart_update_g4_stages.py` now reports candidate logistics / infoblock facts separately from `facts_text_clean`, carrying logistics-like raw facts plus canonical date/time/venue/address/city/free/ticket/price/Pushkin-card fields into the fact-coverage payload. Reviewer provider failures are now surfaced as `review_error` instead of being normalized into a false `accepted` verdict.
- **LLM / Smart Update G4 Prod-DB Benchmark**: `scripts/inspect/benchmark_smart_update_g4_stages.py` now runs multi-fixture staged comparisons from a local production SQLite snapshot via `--prod-db --event-ids`, using frozen Gemma 3-era production `description` / `short_description` / `search_digest` / `event_source_fact` as baseline and source evidence only for the Gemma 4 candidate. Reports now fence generated markdown descriptions, include baseline/candidate Telegraph previews with infoblock/search/description, checkpoint after each completed fixture, and run the final writer as primary `Gemma 4` (`writer.final_g4_primary`, `four_o_calls_observed=0`) while keeping the old 4o-primary branch commented for rollback.
- **LLM Gateway / Google GenAI SDK Migration**: `GoogleAIClient` now prefers the current `google.genai` SDK for provider calls and keeps deprecated `google.generativeai` only as a lazy compatibility fallback. The Smart Update G4 benchmark routes Gemma JSON stages through this shared gateway instead of direct legacy SDK calls, and benchmark imports no longer emit the `google.generativeai` deprecation warning.
- **LLM / Smart Update G4 Frozen Baseline Benchmark**: `scripts/inspect/benchmark_smart_update_g4_stages.py` now supports `--reuse-baseline-artifact`, loading preserved Gemma 3 baseline facts/text/timings from `artifacts/codex/lollipop_g4_benchmark_20260501T212029Z.json` or a previous single-fixture staged artifact instead of trying to rerun the now-unavailable Gemma 3 baseline. The generated staged report records `baseline_path=frozen_current_smart_update_baseline` and `baseline_source_artifact=...`; candidate generation remains baseline-free.
- **LLM / Smart Update G4 Single-Fixture Recovery**: tightened the G4 create-bundle prompt so object/craft exhibition facts preserve source-local qualities (technique, secret production details, visual signature, diversity/uniqueness, freedom of execution, typical plots/forms) and derived-field prompts avoid CTA/promo register. The staged benchmark now reuses valid bundle `short_description` / `search_digest` before spending extra Gemma calls, and falls back to a compact structured Gemma 4 writer payload when final `4o` is unavailable. Latest `RED-COSMOS` evidence (`artifacts/codex/smart_update_g4_stage_benchmark_20260502T145722Z.{md,json}`) reaches accepted gates for facts (`12/12` baseline covered, `0` lost), final description (`747` chars, `4` semantic headings, `7` bullets, no writer validation errors), and derived fields; latency remains a warning (`131.30s` vs `36.98s`, ~`3.55x`) and 4o still returns `429 insufficient_quota`.
- **LLM / Smart Update G4 Stage Benchmark**: added `scripts/inspect/benchmark_smart_update_g4_stages.py`, a single-fixture staged benchmark for the real Smart Update create path. It compares current Smart Update `Gemma 3` baseline with `Smart Update G4 variant 2 + lollipop-light` across source evidence, create bundle fields, raw facts, `facts_text_clean`, lollipop bucket/weight/lead/layout/writer_pack, final writer, derived `short_description`/`search_digest`, fact coverage, and per-stage timings. First evidence (`artifacts/codex/smart_update_g4_stage_benchmark_20260502T072137Z.{md,json}` on `RED-COSMOS-7902`) shows: raw facts `12 vs 12`, grounded baseline coverage `10/12` with two minor losses, lollipop-light writer_pack restored three semantic headings, final Gemma 4 writer fallback produced a non-empty structured text after `4o` returned `429 insufficient_quota`, but derived fields were empty and latency regressed hard (`36.98s` baseline vs `245.23s` candidate; biggest blockers `create_bundle_g4`, `search_digest_g4`, `short_description_g4`). Status: diagnostic only, not accepted for rollout.
- **LLM / Lollipop G4 Benchmark Diagnostics**: made `smart_update_lollipop_lab.full_cascade.run_full_cascade_variant` fail open when the final `writer.final_4o` call errors (for example OpenAI `429`). The benchmark now keeps upstream Gemma/lollipop stage payloads, writer pack, timings, and a visible `writer.final_4o.error:*` validation error instead of aborting before writing an artifact. The local `_ask_4o_json` helper now records structured OpenAI HTTP error details (`type`, `code`, message, `Retry-After`, rate-limit headers) and uses bounded jittered retry for retryable 429s, while avoiding blind retry for `insufficient_quota`. Layout cleanup now also drops invalid one-letter/generic headings before writer_pack so a model typo like `s` does not become an exact heading contract.
- **Docs / Smart Update G4 Variant 2 Benchmark Plan**: reframed the Smart Update Gemma 4 migration docs around the real production Smart Update path, not an abstract writer swap. The canonical target now states that the candidate path must remove live Gemma 3 calls, while the final public writer may be either a Gemma 4 writer lane or an explicit final 4o lane chosen by measured output quality. Documented the selected next path as variant 2 (`G4 parity Smart Update + lollipop-light description`) and pinned the risk that lollipop layout/writer_pack must not lose baseline writer strengths (epigraphs, semantic headings, lists, style, logistics separation). Added a professional stage-by-stage benchmark protocol: source evidence parity, field/merge safety, fact extraction coverage, Smart Update buckets, lollipop-light layout/writer_pack, final description, derived public fields, latency/cost, single-fixture gates before five-fixture expansion, and mandatory writer-lane reporting.
- **LLM / Lollipop Legacy Full-Source Fact Benchmark**: corrected the five static `lollipop_legacy.v14` benchmark fixtures to use full Telegram post snapshots instead of shortened source excerpts (`AUDIO-WALK`, `SACRED-LECTURE`, `WORLD-HOBBIES`, `RED-COSMOS`; `PETER-FLEET` was already corrected in the previous pass), and made Telegram public-page extraction target the exact `data-post` via `?embed=1&mode=tme` instead of the first message on `t.me/s/...`. The markdown report now renders source excerpts with a larger limit for manual audit. Gemma 4 extraction prompt was tightened for dense audio-route / lecture / object-exhibition posts, preserving participant-control details, source/methodology, craft/object attributes, and qualitative source-local facts without deterministic semantic repair. The fact-coverage reviewer timeout is now larger and has a benchmark-only 4o fallback for reviewer timeouts; generation payloads remain baseline-free. Latest full-source evidence (`artifacts/codex/lollipop_g4_benchmark_20260501T212029Z.{md,json}`): `55/56` grounded Gemma 3 baseline facts covered, `0` critical/major losses, `3/5` accepted (`PETER`, `SACRED`, `WORLD`), `2/5` partial (`AUDIO` due suspicious/fragmentary G4 facts despite 14/14 baseline coverage; `RED` due one minor craft-quality fact loss). Latency remains not accepted (`8.7x..11.4x` vs baseline), so this is a fact-layer recovery artifact, not rollout evidence.
- **LLM / Lollipop Legacy v14 Fact-Coverage Reviewer**: bumped `LEGACY_CONTRACT_VERSION` to `lollipop_legacy.v14` and added an LLM-first fact-coverage reviewer to the benchmark. After Gemma 4 extracts public/logistics facts and the writer runs, a separate Gemma 4 reviewer reads the source excerpt, the Gemma 3 baseline facts, and the Gemma 4 facts, and judges per-fact grounding, baseline coverage, useful additions, and suspicious facts; output is a structured `coverage_summary` (public/logistics/named_entity/format_topic_program/overall_verdict) plus `lost_baseline_facts[]` / `added_g4_facts[]` / `suspicious_g4_facts[]`. The reviewer is benchmark-only — baseline facts are allowed in its payload, but the extractor and writer payloads still receive zero baseline text/facts (regression-pinned by `test_lollipop_legacy_reviewer_payload_uses_baseline_facts_but_generation_does_not`). A deterministic verdict floor cross-checks the LLM judgement: a single critical loss of a grounded baseline fact, or three+ ungrounded G4 facts, force `rejected`. Markdown reports now expose every fact surface needed for manual audit: raw Gemma 3 `per_source_facts`, filtered baseline `facts_text_clean`, metadata anchors, and exact Gemma 4 public/logistics facts. The `PETER-FLEET-LECTURE-5600` fixture was corrected from a shortened manual excerpt to the full post snapshot; the earlier `T095915Z` fact-coverage artifact is therefore superseded for that fixture. Latest evidence (`artifacts/codex/lollipop_g4_benchmark_20260501T105522Z.{md,json}`): 4/5 fixtures `accepted`, `PETER-FLEET` `partial` because Gemma 4 missed the grounded baseline fact that the доклад is based on service documents and personal-origin sources. No writer prompt was tuned in this pass.
- **LLM / Lollipop Legacy v13 Simplification**: rewrote the `lollipop_legacy` lab variant from the multi-stage `v7..v12` pipeline (per-source extract + enrichment + plan + paragraph-bound writer + repair) to a tight baseline-equivalent Gemma 4 path with a 4o final-writer fallback. `smart_update_lollipop_lab/legacy_writer_family.py` now exposes only `build_extraction_system_prompt`, `extraction_response_schema`, `normalize_extraction_payload`, `merge_extraction_facts`, `build_writer_system_prompt`, `writer_response_schema`, `build_writer_payload`, `apply_writer_output`, `validate_writer_output` (read-only), and `compare_to_baseline` (read-only). All `enhancement` / `enrich_v8` / `plan_v8` / `writer_v7` / `source_writer` / `source_fact` stages and helpers (`_baseline_fact_list`, `_legacy_event_fact_floor`, `_legacy_required_fact_floor`) are removed. `scripts/inspect/benchmark_lollipop_g4.py::_run_lollipop_legacy_variant` is now: per-source Gemma 4 extraction → single Gemma 4 writer → 4o final-writer fallback when Gemma 4 writer times out / errors / returns empty. No baseline text or facts enter any generation payload (Gemma 4 or 4o), no repair pass, no source-draft fallback, no regex post-processing, and `--legacy-g4-extract` is kept only as a deprecated CLI no-op. `_ask_4o_json` now reads `FOUR_4O_TOKEN` (with `FOUR_O_TOKEN` legacy fallback) and converts Gemma uppercase JSON-Schema types to OpenAI lowercase before calling structured-outputs. Latest evidence (`artifacts/codex/lollipop_g4_benchmark_20260430T201038Z.{md,json}`): `5/5` non-empty legacy outputs, `0` critical validation errors, `0` baseline leakage; `SACRED-LECTURE`, `WORLD-HOBBIES`, `RED-COSMOS` accepted on Gemma 4 alone (speed `0.97x..2.57x`); `AUDIO-WALK` and `PETER-FLEET` succeeded on the 4o fallback after Gemma 4 writer timeouts (speed `3.10x..3.20x`, recorded as warnings, not errors). Status: **partial accepted** — non-empty stability and zero baseline leakage achieved; further work needed on 4o-fallback register and Gemma 4 writer reliability for sparse sources.
- **LLM / Baseline G4 Translation Benchmark**: added a `baseline_g4` benchmark variant for a 100% LLM-first Gemma 4 baseline translation attempt: Gemma 4 native-schema fact extraction, Gemma 4 writer, Gemma 4 reviewer, no Gemma 3 generation fallback, and no deterministic semantic text repair. The harness now renders a Baseline vs Baseline G4 comparison table with chars, quality, validation, speed ratio, and Gemma calls. Current evidence is **not accepted as complete**: `AUDIO-WALK-QUARTER-971` can pass with `errors=0` and reviewer `accepted`, but `RED-COSMOS-7902` remains a blocker due Gemma 4 writer timeout/repetition/dry-copy instability on thin object-list sources.
- **LLM / Lollipop Legacy v7 Gemma 4-only Contract**: replaced the failed `v3` source-draft/repair experiments with a stricter `lollipop_legacy.v7` path: Gemma 4 `facts_v7` extracts source-derived public/logistics facts, Gemma 4 `writer_v7` now returns paragraph records bound to `public_fact_indexes` / `logistics_fact_indexes`, and `description_md` is assembled deterministically without rewriting. Baseline text/facts, source draft, text repair, and fallback are all absent from generation. Added source-span fact checks, source-fidelity comparison against the Gemma 3 baseline, filler/adjacent-stem guards, and `length.below_public_min` for empty public copy. Regression tests cover the two-call Gemma 4-only route, source-fidelity quality delta, and validation behavior. Latest five-fixture evidence (`lollipop_g4_benchmark_20260430T153849Z`) is boundary-correct but **not accepted** as a quality replacement: `5/5` pass latency and `0` repair/fallback, but the stricter contract over-compresses source facts; `AUDIO-WALK-QUARTER-971`, `SACRED-LECTURE-ZYGMONT-3170`, and `RED-COSMOS-7902` still have validation errors, while the remaining rows are too thin for public-copy rollout.
- **LLM / Lollipop Legacy v3 Audit Fix**: corrected `lollipop_legacy` from the baseline-assisted `v2` prototype to a real Gemma 4-only lab candidate. The benchmark generation path now records `generation_uses_baseline=false`, `uses_baseline_fact_floor=false`, `includes_baseline_stage=false`, and `writer_fallback_to_baseline=false`; baseline is comparison-only and never enters source-facts, writer, repair, or fallback payloads. Added Gemma 4 `source_facts.v3`, source-draft timeout fallback, provider `500 Internal` retry handling, and regression tests that fail if baseline facts/description are sent into legacy generation. Current five-fixture evidence (`lollipop_g4_benchmark_20260430T141614Z`) is honest but **not accepted**: `3/5` improved, `2/5` regressed, and `3/5` exceed the `<=3x` latency gate, so `v3` is a corrected boundary plus failing quality baseline, not a pinned release.
- **Docs / Lollipop Legacy Version Pin**: historically pinned `lollipop_legacy.v2` in the canonical funnel doc with git tag `lollipop-legacy-v2` and acceptance artifact `lollipop_g4_benchmark_20260430T115455Z`; after the v3 audit this entry is treated as the baseline-assisted prototype record, not as the Gemma 4-only accepted contract.
- **LLM / Lollipop Legacy Prompt + Quality Tuning**: added a narrator-frame lead ban (`Погружение в ...`, `Знакомство с ...`, `Путешествие в мир ...`, `Прогулка по миру ...`, `Окунитесь в ...`, `Откройте для себя ...`, `Добро пожаловать в ...`, `Приготовьтесь ...`) plus concrete positive lead exemplars to the `lollipop_legacy.v2` writer prompt, so the editor opens with a grounded object/actor/quote/event-action instead of a stock copywriter narrator pose. The objective `compare_to_baseline` guard now treats a narrator-frame opening as a regression when the baseline did not have one, rewards narrator-frame avoidance, and emits soft warnings for `quality.lost_baseline_headings` (≥2 baseline `### ` blocks collapsed to none) and `quality.lost_baseline_epigraph` (baseline `>` opener dropped). Validator now also rejects the recurring Gemma 4 `,, ` double-comma artifact as `text.double_comma`. After the prompt + guard tightening on the same five-fixture pack, every fixture remains `quality_delta_status=improved`, narrator-frame leads disappear in `peter_fleet_lecture` and `red_cosmos`, the dropped `### ` structure is restored on `audio_walk` (1 heading) / `peter_fleet_lecture` (3) / `sacred_lecture` (2), the writer repair pass reliably fixes one observed double-comma artifact in `peter_fleet_lecture`, and all five outputs stay inside the `1.0 < speed_ratio <= 3.0` gate (max 2.84). Captured in `artifacts/codex/lollipop_g4_benchmark_20260430T115455Z.{md,json}`.
- **LLM / Lollipop Legacy Lab**: added and tightened the experimental `lollipop_legacy.v2` benchmark variant for Smart Update copy. It runs the current Gemma 3 baseline first and counts that stage in timing, but now treats non-logistics baseline facts as the mandatory public floor while keeping date/time/ticket/address facts as compact logistics context instead of forcing them into narrative prose. Gemma 4 31b runs a bounded baseline-editor pass with an objective no-worse quality gate, optional repair pass for validation/quality regressions, and baseline fallback only after repair failure or timeout. The benchmark harness supports `--variants baseline,lollipop_legacy`, ships five real-post fixtures, records the stricter `1.0 < speed_ratio <= 3.0` gate, validates style/promo/report leakage plus duplicate word/tail artifacts, and reports `quality_delta_vs_baseline`.
- **Incident / 80 Stories Source Coverage**: opened `INC-2026-05-05-80-stories-source-coverage` after `80 историй о главном` concrete event posts were weakly accumulated from `@kraftmarket39` and VK. VK crawl now preserves Russian month-name dates such as `16 мая 2026 г. в 16:00`, fails open to the normal LLM import path for event-like posts with uncertain timestamp hints, and Telegram Monitoring routes festival program-like posts through the main LLM extractor instead of immediate schedule suppression.
- **Incident / Event Source Media Aggregation**: opened `INC-2026-05-05-event-source-media-aggregation-gap` after `Куплю гараж. Калининград` showed four sources but only one Telegraph image. Event Telegraph rebuild now best-effort rehydrates missing posters from attached Telegram/VK `event_source` rows and persists unique images into `eventposter`/`event.photo_urls`.
- **Incident / 80 Stories Video Promo Gap**: opened `INC-2026-05-05-80-stories-video-promo-gap` to track the separate product gap that `80 историй о главном` had no meaningful CherryFlash/CrumpleVideo public exposure; selection-policy repair is deferred to the future `promo` feature after source backfill.
- **Incident / Smart Update Gemma 3 Fallback**: opened `INC-2026-05-05-smart-update-gemma3-fallback-hallucination` after the `80 историй` backfill exposed stale `gemma-3-27b-it` model configuration and an unsafe writer fallback attempt; source backfill was rerun in deterministic-safe mode, while model-chain/fallback repair remains a dedicated follow-up.
- **Incident / Kitoboya Garage Exhibition Date**: opened `INC-2026-05-05-kitoboya-garage-date` after production showed three active `Куплю гараж. Калининград` cards dated from 1/2 May instead of the source-confirmed 13 May opening. Telegram Monitoring and VK extraction prompts now fail closed on exhibition/fair teasers without exact day/range/end date, Smart Update skips unsupported exhibition teaser dates, `кураторские экскурсии` no longer trip the broad course-promo guard on a dated ticketed exhibition announcement, inferred long-run exhibition ranges can be corrected by a later source-grounded date, and incident closure docs now require raw-source replay through import + Smart Update for source-import quality incidents.
- **Incident / Event Quality Regression**: opened `INC-2026-05-05-event-quality-regression` after production still showed duplicate active event cards, prose/default location drift, and false free labels. Smart Update, VK intake, and Telegram import now fail closed for these classes: zero ticket price no longer implies `is_free=true`, giveaway/included-entry/positive-price evidence clears false free, library venue defaults no longer imply free without explicit free wording, rental/booking availability posts skip as non-events, unsupported Telegram locations no longer fall back to unrelated `default_location`, Kaggle preserves `default_location` as source context instead of writing it into empty venue fields, and same specific ticket/date/place or near-identical same-slot source text now merge before creating duplicates.
- **Incident / CherryFlash Disk Full**: opened `INC-2026-05-05-cherryflash-disk-full` after the 2026-05-05 CherryFlash popularity slot hit `sqlite3.OperationalError: database or disk is full` with Fly `/data` at `100%`; Guide monitoring result persistence now prunes old `/data/guide_monitoring_results/guide-excursions-*` bundles by age/count/size/free-space guard before and after each new copy so recovery artifacts cannot fill the SQLite volume again.
- **Reference / Pre-Daily Locations**: added/corrected references for the confirmed `INC-2026-05-02-pre-daily-event-quality` venues: `Винный факультет`, `РК Планета`, `Библиотека им. Лунина`, and `Замок Лабиау`; fixed the stale `винный факультет` alias and the `Библиротека` typo so future imports can ground these venues directly.
- **Incident / Pre-Daily Event Quality**: opened `INC-2026-05-02-pre-daily-event-quality` after a fresh production audit before the 2026-05-02 daily announcement found future/today duplicate cards, wrong inherited venues (`Бар Советов`, `Стендап клуб Локация`, `Понарт`), and placeholder/prose venue fields. Production rows were repaired with row-level backups, affected Telegraph event pages were rebuilt without rerunning daily, and Telegram/VK extraction prompts now require event-local venue grounding, reject literal field-name placeholders, and preserve canonical ticket/program titles over in-character promo copy.
- **Incident / Future Event Quality Audit**: opened and mitigated `INC-2026-05-01-future-event-quality-audit` after a fresh production snapshot confirmed future active events with prose/schedule fragments in `location_name` and duplicate active cards for Bar Bastion, Locostandup, tango, and film-schedule repost cases. Production data was repaired, affected event Telegraph pages were rebuilt, Telegram candidate import now drops prose-like `location_address` fragments while recovering known venues, the reference layer gained the confirmed future-event venues, month/weekend permanent-exhibition sections now stay compact and bounded while the month splitter handles oversized exhibition tails instead of hitting Telegraph `CONTENT_TOO_BIG`, and month nav-refresh fallback rebuilds no longer recursively trigger another full nav refresh.
- **Incident / Daily Location Drift**: opened `INC-2026-05-01-daily-location-drift` after the 2026-05-01 daily announcement exposed prose/schedule fragments in `location_name`, unsupported extracted times creating doubtful duplicates, a stale VK City Jazz default, and missing venue references. Telegram Monitoring now adds an LLM-first Gemma venue-review pass for suspicious venue fields, Telegram candidate import marks unsupported extracted times as weak `time_is_default` anchors, known VK source defaults are repaired away from `Калининград Сити Джаз Клуб`, and the reference layer gained `Сырный магазин Камамбер`, `Бар ЛЕС`, and the Gusev railway station aliases.
- **Incident / Telegram Monitoring Event Quality Regressions**: opened `INC-2026-04-30-tg-monitoring-event-quality-regressions` after the 2026-04-30 Telegram batch produced work-hours event cards, duplicate public cards, and paid/unknown-price events marked as free. The LLM-first policy now explicitly covers semantic fields such as `is_free`, `ticket_status`, work-hours/non-event classification, venue/title meaning, and duplicate/match decisions; Telegram Monitoring Gemma prompts/schema now state that missing price is unknown rather than free, ticket links/status/sale wording require explicit free-entry evidence before `is_free=true`, and schedule rescue must return `[]` for institution work-hours notices. A follow-up production audit of all active future free-labeled events cleared `is_free` on 69 additional rows without explicit free-attendance evidence, leaving only explicit-free or explicit-free-with-registration rows marked free.
- **Incident / Telegram Monitoring Work Schedule False Skips**: opened `INC-2026-04-30-tg-monitoring-work-schedule-false-skips` after `@kenigatom/496` and `@kraftmarket39/199` were extracted by Telegram Monitoring but skipped as `skipped_non_event:work_schedule`; the Gemma extract prompt now explicitly keeps lectures/shows/festival slots at museum/library venues importable, while Smart Update limits its deterministic guard to explicit work-hours/closure wording and no longer infers schedule notices from venue words plus dates.
- **Reference / Location Audit**: added checked venue references and aliases for `Бар Ельцин`, `Частная школа Дирижабль`, `Стендап клуб Локация`, `Бар Чилинтано`, `ДК Машиностроитель`, `Виштынецкий эколого-исторический музей`, and Зеленоградский ГЦКИ after the 2026-04-28 fresh-event location audit found missing addresses and prose-fragment venue drift in Telegram imports.
- **Guide Excursions / Source Catalog**: added `@murnikovaT` to the canonical guide monitoring source seed as a personal Kaliningrad guide channel.
- **Incident / VK Smart Update False Skips**: opened `INC-2026-04-28-vk-smart-update-false-skips` after two normal VK events were rejected as `skipped_festival_post` and `skipped_non_event:online_event`; Smart Update no longer treats `онлайн-регистрация` as online-only, festival routing rescues a single concrete event inside a cycle/program from `festival_post` even when the post has bullet-listed materials/conditions, and the event-parse prompt now distinguishes whole-festival posts from `event_with_festival` single events.
- **Incident / CherryFlash Missing Rehydrated Posters**: opened `INC-2026-04-27-cherryflash-missing-photo-urls` after the scheduled CherryFlash loop repeatedly failed before Kaggle because selected events had in-memory rehydrated posters but empty persisted `photo_urls`; selection now writes rehydrated Telegram/VK poster URLs back to the event row before session/render payload creation.
- **CherryFlash / Rehydrated Poster SQLite Lock Guard**: rehydrated poster persistence now retries transient SQLite lock failures and, if the repair still cannot be made durable, skips only that candidate instead of crashing the entire popularity selection or selecting an event that will reload without photos.
- **CherryFlash / Business Story Secret Cohesion**: CherryFlash now co-locates encrypted story secrets with the per-run `cherryflash-session-*` dataset and marks configured Telegram Business targets as blocking/required, so a missing Business connection secret fails preflight before render instead of silently producing an incomplete personal-account fanout.
- **CherryFlash / Stale Kaggle Bundle Guard**: CherryFlash kernel deploys now prune older `cherryflash-session-*` dataset sources, require Kaggle metadata to confirm the fresh session dataset before persisting handoff, and log story runtime config/secrets matching inside Kaggle so stale mounted bundles cannot masquerade as a successful daily run.
- **CherryFlash / Scheduled Runner Visibility**: scheduled `popular_review` now fails `ops_run(kind='video_popular_review')` if the pipeline returns without creating a session, instead of recording a misleading success for a no-op catch-up.
- **Telegram Business Stories / Profile Page Visibility**: Business story posts from CherryFlash and `/check_business` now send Bot API `post_to_chat_page=true`, so accepted stories are intended for the account page/profile story list, not only the active story ring.
- **Incident / Prod Unresponsive During CherryFlash Recovery**: opened `INC-2026-04-27-prod-unresponsive-during-cherryflash-recovery` and made production health/webhook readiness a required closure check for long CherryFlash catch-up validation.
- **Incident / Telegram Monitoring Sticky Skipped Post**: opened `INC-2026-04-27-tg-monitoring-sticky-skipped-post` after `@kraftmarket39/193` was extracted by Kaggle but stored as `telegram_scanned_message.status=skipped` with `events_imported=0`, keeping a valid May 15 lecture out of `/daily` and video-announcement inventory. Telegram Monitoring now reprocesses legacy incomplete skipped/partial/error scan rows when they have no diagnostic reason and no attached `event_source`, while new incomplete skips persist a compact `skip_breakdown` so intentional skips remain terminal. Telegram import also treats a zero extracted ticket price as free even when the LLM returned `is_free=false`, covering `80 историй о главном` posts where Telegram custom emoji `🆓` can be stripped before extraction.
- **Telegram Monitoring / Remote Session Guard**: Kaggle `CANCEL_ACKNOWLEDGED` and `CANCELED` states are now treated as terminal by the shared remote Telegram session guard, so a manually cancelled monitoring kernel no longer blocks the next catch-up as `remote_telegram_session_busy`.
- **Telegram Sources / `@ecoklgd`**: added `@ecoklgd` to the canonical Telegram Monitoring source catalog and fixed `normalize_tg_username()` so public `t.me/...` and `tg://resolve?domain=...` links normalize to usernames instead of being rejected by double-escaped URL patterns.
- **Telegram Business Stories / `/check_business` Tester**: added admin-only `/check_business` that lists every cached Business connection with `is_enabled=True` and `can_manage_stories=True`, labels rows with `@username` (fallback to `hash:<8>` when username is missing), and on click puts the operator into a 10-minute photo session — the next image (photo or `image/*` document, `/cancel` aborts) is uploaded via Bot API `postStory` (`active_period=21600`) on behalf of the chosen partner so the operator can verify a connection end-to-end without waiting for a CherryFlash slot.
- **Telegram Business Stories / Cache Write Hotfix**: `cache_business_connection` no longer crashes on the live aiogram update because `BusinessConnection.date` is now coerced from `datetime` to a unix timestamp before JSON-encoding, so the Fernet-encrypted store is actually written on every webhook event. `load_cached_business_connections` skips entries that fail to decrypt with a warning instead of taking the whole story-secrets build down. The superadmin now receives a DM from the production bot whenever a Business connection is newly cached or its `is_enabled`/`can_manage_stories` state changes (both via the dedicated `business_connection` event and via the `business_message` recovery path), so connection health is visible without inspecting `/data`.
- **Incident / CrumpleVideo Required Story Fanout**: opened `INC-2026-04-26-crumple-story-required-channel-fanout` after the scheduled CrumpleVideo story published only to `@lovekenig` while `@kenigevents` returned `BOOSTS_REQUIRED`; story targets now distinguish the self-account render gate from required channel fanout, so `me` can keep the render alive while missing required channels make final story publish fail instead of ending green.
- **Telegram Business Stories / Existing Connection Recovery**: webhook updates now include `business_message` / `edited_business_message`, and those updates recover and encrypted-cache `business_connection_id` through `getBusinessConnection`, so already-connected Business accounts can be captured without reconnecting the chatbot.
- **CherryFlash / Business Story Target Storage**: personal Telegram Business story targets now come from runtime DB setting `video_announce_story_business_targets` instead of repo env/code, while `story_publish.json` still carries only hash labels and encrypted story secrets carry the Bot API connection data.
- **CherryFlash / Telegram Business Stories Fanout**: scheduled CherryFlash story publish now appends encrypted Telegram Business targets after the existing Telethon channel-story chain, keeps `600s` spacing between all targets, posts Business stories through Bot API `postStory`, and stores only hash labels in config/docs while `business_connection_id` stays inside encrypted story secrets.
- **Codex / Telegram Business Stories Skill**: added the project-local `.codex/skills/telegram-business-stories` playbook for safe Business Bot API story publishing, webhook/capture recovery, encrypted connection-cache handling, and prod verification.
- **Telegram Business Stories / Webhook Contract**: production webhook now includes `business_connection`, startup uses a canonical allowed-updates list, and incoming Business connections are cached only as Fernet-encrypted payloads with hash-only logs so story publishing no longer requires a manual capture window after connection changes.
- **Incident / Prod Slow During VK Daily Catch-Up**: opened `INC-2026-04-26-prod-slow-during-vk-daily-catchup` after a manual full-bot VK daily catch-up attempt on the serving Fly machine slowed `/healthz` and produced `/webhook` proxy errors; recovery now records the safer compensation path and adds a follow-up for a lightweight VK daily catch-up tool/runbook.
- **Incident / VK Daily Message Limit**: opened `INC-2026-04-26-vk-daily-message-limit` after the scheduled VK daily announcement generated a single oversized `wall.post` payload and VK rejected it with `message_character_limit`; VK daily sections now split into bounded chunks via `VK_DAILY_POST_MAX_CHARS` and only mark the slot sent after every chunk returns a VK post URL.
- **VK Auto Queue / Gemma 4 Draft Extraction**: scoped scheduled/manual VK auto-import draft parsing to `VK_AUTO_IMPORT_PARSE_GEMMA_MODEL`, defaulting to `models/gemma-4-31b-it`. The override flows through `vk_intake` into the Gemma event parser only for `vk_auto_queue`; global `/parse`, generic `event_parse`, and Smart Update routing remain unchanged.
- **Codex / Gemma 4 Migration Skill**: updated `.codex/skills/gemma-4-migration-playbook/SKILL.md` with the completed Telegram Monitoring rollout, including `GOOGLE_API_KEY3` isolation, Gemma 4 smell checks, production/import closure evidence, the location-fragment incident lessons, and the stricter closure bar for future Gemma 3 -> Gemma 4 migrations.
- **Telegram Monitoring / Gemma 4 Venue Prompt Contract**: tightened the Kaggle producer `location_name` schema/prompt so Gemma 4 must return a real venue/place name rather than copying prose, speaker bios, schedule commentary, film metadata, ticket instructions, or event descriptions into `location_name`; schedule rescue now passes full-message shared venue context to each day-block prompt so trailing lines like `📍Остров Канта` are LLM-visible for all extracted schedule rows.
- **Incident / Daily Location Fragments**: opened `INC-2026-04-26-daily-location-fragments` after the 08:00 daily announcement exposed Gemma 4 Telegram extraction regressions where prose fragments were saved as `location_name`; Telegram import now drops prose-like venue strings and recovers from `default_location`, known venue aliases/addresses, source text, or OCR, the location reference gained missing venues/aliases, known venue normalization now stores structured `location_name`/`location_address`/`city` instead of the full reference line, daily city hashtags no longer disappear just because a venue name contains an adjectival form like `Светлогорского`/`Калининградского`, and `/daily` splitting now keeps each event card whole in one Telegram post.
- **Incident / Prod Bot Unresponsive After Telegram Monitoring Smoke**: opened `INC-2026-04-25-prod-bot-unresponsive-after-tg-monitoring-smoke` after the production bot stopped responding to `/start` and `/healthz` during Telegram Monitoring Gemma 4 post-deploy validation; the incident contract now requires immediate escalation on `/healthz` or `/webhook` unresponsiveness, production-safe smoke isolation, runtime log mirror checks before fallbacks, and post-mitigation `/start`/webhook/`ops_run` evidence.
- **Operations / Fly Health Check Config**: production `fly.toml` now uses the active `[[services.http_checks]]` syntax for `GET /healthz` with `interval=15s`, `timeout=5s`, and `grace_period=60s`; the previous `[[services.checks]]` block looked valid locally but was absent from `flyctl config show`, leaving the deployed app without a service-level health check.
- **Operations / Incident Escalation Trigger**: project and incident-management instructions now treat production `/healthz` timeouts, Fly proxy `/webhook` errors, bot non-response to `/start`, and critical scheduled-slot hangs as automatic incident workflow triggers even when the user has not supplied an `INC-*` id yet.
- **Operations / Runtime Log Investigation Workflow**: project instructions now require agents to check the production `/data/runtime_logs` file mirror, active and rotated log files, and runtime log env before claiming logs are unavailable; if the mirror is disabled or retention has expired, agents must say so explicitly and continue with Fly logs, Kaggle output/logs, `ops_run` rows, and `artifacts/codex/` evidence.
- **CrumpleVideo / Story Channel Boosts Hotfix**: production `/v tomorrow` stories now publish first to the authenticated Premium self-account (`me`) and treat `@kenigevents` / `@lovekenig` as `repost_previous` best-effort fanout targets, so Telegram `BOOSTS_REQUIRED` on channel stories no longer prevents the daily video render. Added `INC-2026-04-24-crumple-story-channel-boosts-required` as the regression contract.
- **CherryFlash / Scheduled Handoff And Catch-Up Guard**: scheduled `popular_review` now waits until the CherryFlash run persists a real Kaggle dataset and non-local kernel ref before marking `ops_run` success. Failed local-only handoffs for today's slot now trigger same-day startup/watchdog catch-up, while existing remote handoffs suppress duplicate reruns even if local status later drifts.
- **Guide Excursions / Digest Completeness Follow-Up**: guide digest candidate selection now compares fresh candidates against already published future occurrences via the existing LLM-first dedup stage, so reposted aggregator/source updates do not crowd out truly new cards. Digest candidates also require ISO dates to avoid recurring text like `every Thursday` leaking through SQLite string comparisons. Multi-block Kaggle rescue now passes shared post context into the block Gemma prompt for common booking/contact/price facts, and public identity, dedup, and digest-writer polish are timeout-bounded so they cannot stall digest publication.
- **Guide Excursions / OCR And Multi-Block Rescue Hardening**: fixed the guide Kaggle OCR media path missing its top-level `hashlib` import, which made image OCR fail open with `NameError` on poster/photo posts. Multi-date `announce_multi` extraction now also lets block-level Gemma rescue continue when the full-post Gemma call times out, and caps that broad full-post attempt with `GUIDE_MONITORING_ANNOUNCE_MULTI_FULL_TIMEOUT_SEC` and no same-prompt timeout retry, so one slow broad extract cannot erase or stall all individually scheduled blocks from the same post.
- **Guide Excursions / OCR Observability And Eligibility Guardrail**: guide OCR success/empty/error logs now include source username, source post, media message id, image index, short media hash, text length and OCR signal flags, and Gemma retry logs can carry the same per-call context. Digest eligibility normalization now treats LLM-provided disqualifying reasons such as `tentative_or_free_date` as authoritative false flags even if the boolean field is inconsistent.
- **Telegram Monitoring / Bridge-Lifting Events**: `@klgdcity` bridge lifting notices (`развод/разводка мостов`, `развести/разведут мосты`) are now treated as official city events by the Gemma 4 Telegram producer, with a narrow Gemma rescue-pass plus grounded `@klgdcity` structural fallback for empty or malformed bridge model output; the existing `/daily` bridge notice hook stays behind successful `event_id` creation.
- **Guide Excursions / Emoji-Date Schedule Extraction**: fixed `announce_multi` guide posts whose schedule lines use Telegram keycap emoji digits (`3️⃣ мая`, `1️⃣3️⃣ мая`) instead of plain numerals. The Kaggle runner now normalizes keycap digits only for prefilter/block-splitting schedule anchors, strips decorative separator-only lines from block text, passes normalized `schedule_blocks` / `schedule_anchor_text` to Gemma as reading aids, runs full-post extraction before block rescue, excludes explicitly tentative/free-date blocks from digest readiness, and fails open per block/enrichment call when one Gemma call times out so already extracted schedule lines are not lost. Occurrence materialization remains LLM-first.
- **Guide Excursions / Gemma 4 Digest-Loss Prompt Tuning**: tightened the guide `trail_scout.screen`, `trail_scout.announce_extract_tier1`, block rescue, and `route_weaver.enrich` prompts after `INC-2026-04-23-guide-digest-extraction-loss`, so multi-date schedules preserve each available dated excursion as digest-ready, sold-out lines stay excluded, no-date/on-demand offers no longer default to digest-ready, volunteer cleanup/subbotnik posts stay out of excursion scope, and `title_normalized` stays a stable route identity core. Added prompt-contract regression coverage and a canonical incident record; live Gemma 4 eval artifacts for the production cases are stored under `artifacts/codex/guide-gemma4-incident-eval/`.
- **Telegram Monitoring / Gemma 4 OCR Title Regression Guard**: after forced A/B smoke on the same 16 Telegram posts (`g3cmp095e0785bc` legacy Gemma 3 vs `abfull095ef8e2d2` current Gemma 4), tightened the LLM-first extraction prompt so poster OCR service headings like `НАЧАЛО В ...`, `БИЛЕТЫ`, `РЕГИСТРАЦИЯ`, dates/times, prices, age limits, or venue labels do not replace a real named event from the message caption as `title`; OCR remains authoritative for date/time/venue/ticket details. Targeted smokes `sig10512b518272c` / `sig10512r6cb27e5` showed prompt-only guidance and full-event repair were still ignored on `@signalkld/10512`, so a narrow compact LLM title-review stage now asks Gemma 4 for replacement title/event_type/search_digest only, then applies the LLM-selected title while preserving event count/order and leaving semantic title choice LLM-owned. Targeted validation `sig10512u8402a5b` fixed the regression (`НАЧАЛО В 19:00` -> `Второй Большой киноквиз`, `event_type=квиз`); full forced regression `abfinal095edeb15` on the same 16 posts extracted `14` events with `0` checked leak/ghost/empty-date/bad-date/English-city/English-event_type/unknown/service-heading smells, compared with legacy Gemma 3 `10` events plus `empty_date=1` and `english_event_type=4`.
- **Telegram Monitoring / Gemma 4 Date-Anchor Prompt Contract**: after controlled Kaggle smoke with local `GOOGLE_API_KEY2` mapped into the `GOOGLE_API_KEY3` env path (`tg_g4_key2_as_key3_forced_eval_70b4fc14`, focused extraction-only `tg_g4_key2_as_key3_focused_eval_90e527f5`), tightened the Gemma 4 extraction prompt so non-exhibition single events such as lectures/talks/excursions must not use `message_date` as a fallback event date when text/OCR has no explicit date or relative anchor. `message_date` remains context for resolving explicit `сегодня`/`завтра`/`послезавтра` anchors and for museum/exhibition as-of merge cases; a narrow post-LLM enforcement guard drops non-exhibition rows that still lack a supported date or borrow unanchored `message_date` without rewriting any event semantics.
- **Telegram Monitoring / Gemma 4 LLM-First Prompt Tuning (Local-Only Eval)**: continued the Gemma 4 prompt-quality pass against the curated `TG-G4-EVAL-01..10` pack using local-only `GOOGLE_API_KEY2` (**not production-equivalent**; production Telegram Monitoring still requires `GOOGLE_API_KEY3`). Removed the earlier semantic fallback direction and kept the extraction LLM-first by adding narrow staged Gemma prompts for single invited lectures, named ongoing exhibitions, museum spotlight cards, and schedule chunks. Local full-path checks now produce clean rows for `TG-G4-EVAL-02` (`Космос красного`, no `unknown`), `-03` (Amber Museum lecture with OCR date/time), `-04` (museum spotlight as exhibition card), `-07` (single lecture, no duplicate/venue-only row), and `-10` (positive-control exhibition remains one row). `TG-G4-EVAL-08` now avoids the previous garbage placeholder row and extracts real zoo schedule rows through chunked schedule prompts, but provider `500`/timeout on individual chunks can still create partial recall; production-equivalent smoke is still required before calling quality parity done.
- **Telegram Monitoring / Gemma 4 Prompt-Quality Iter2 Safety-Net (Local-Only Eval)**: kept the deterministic post-LLM safety-net strictly syntax-level: `_sanitize_extracted_events` strips HTML-like tags, trailing `own title/id/type/event/field` meta tails, markdown/comment leaks, placeholder literals such as `unknown`/`n/a`/`none`/`title`, and drops rows that do not have a real title after cleanup. No semantic regex extraction or English→Russian `event_type` normalizer is present.
- **Telegram Monitoring / Gemma 4 Prompt-Quality Hardening Wave (Fine-Tuning)**: audited Kaggle producer prompts against real Gemma 4 output in `run_id=48fa98294333486d94dd0e14785d774f` (84 events across 69 messages) and shipped targeted fixes: `EVENT_ARRAY_SCHEMA` gained `description` guidance on `title`/`city`/`event_type`/`date`/`time`/`location_*`; `extract_events`, exhibition fallback, and all three JSON-fix retry prompts now forbid inline `//`/`#` commentary, meta-commentary, and markdown markers inside JSON values (regression from `@barn_kaliningrad/971` where `title` contained a leaked `(// a single event with multiple dates..."` tail and `city` leaked the Korean token `여러`), forbid placeholder events with empty `title` and empty `date` (regression from 26/84 ghost rows in the full run), forbid the literal string `"unknown"`, require lowercase Russian `event_type` tokens instead of the `exhibition`/`meetup`/`party`/`stand-up` drift we observed, skip fundraiser / video-content / book-review posts without a forward invite, and constrain `city` to the venue city (fixes `Музей Янтаря … Калининград → city="Saint Petersburg"` from a parenthetical museum-origin note). Added a deterministic LLM-output safety-net `_sanitize_extracted_events` that trims leaked `//`/`#` tails, strips stray `**`/`__`/``` ``` ``` markdown markers, normalizes `"unknown"`/`"n/a"`/`"none"` to `""`, and drops ghost rows with no title and no date, so known Gemma 4 failure modes cannot reach Smart Update. Also closed a latent post-migration regex regression: `extract_events`'s `open_call_re` and `anchor_re` guards were shipped as double-escaped raw strings (`r"\\b..."`) in the first Gemma 4 migration commit, so they never matched real text — silently broke open-call filtering and, worse, dropped valid events whose only anchor was a word like `сегодня`/`23 апреля`. Regression contracts extended in `tests/test_tg_monitor_gemma4_contract.py`.
- **Telegram Monitoring / Gemma 4 Eval Pack**: added `tests/fixtures/telegram_monitor_gemma4_eval_pack_2026_04_23.json`, a curated 10-case fixture carved out of full run `48fa98294333486d94dd0e14785d774f`, plus a contract test that pins the real failure families we still care about: thought leak, ghost rows, `unknown` placeholders, city drift, English `event_type`, retrospective/non-event false positives, and one positive-control extraction that future prompt tuning must not regress.
- **Telegram Monitoring / Gemma 4 Runtime Isolation + Timeout Hardening**: Kaggle secrets now ship only the selected Telegram monitoring key (`GOOGLE_API_KEY3`) plus a legacy `GOOGLE_API_KEY` alias pointing to the same value, instead of leaking unrelated Google key pools into the notebook. Fixed empty scoped-key cache handling so missing `GOOGLE_API_KEY3` registry rows stay on the process-local limiter across repeated calls, and added `GOOGLE_AI_PROVIDER_TIMEOUT_SEC` / `TG_MONITORING_LLM_TIMEOUT_SECONDS` with a `45s` Telegram default to cap slow provider calls before Gemma 4 `500/504` stalls can consume a full Kaggle window.
- **Telegram Monitoring / Gemma 4 Full Scheduled Evidence**: scheduled full run `48fa98294333486d94dd0e14785d774f` produced Kaggle output on `models/gemma-4-31b-it` for 45 sources (`messages_scanned=177`, `messages_with_events=69`, `events_extracted=84`) with `GOOGLE_API_KEY3`, no `GOOGLE_API_KEY2`, and no Gemma 3 fallback; recovery import `ops_run id=803` finished `success`, `errors_count=0`, `events_imported=14`. Follow-up post-`45s` smoke `tg_g4_45s_smoke_20260423a` finished through the primary `ops_run id=807` as `success` (`sources_scanned=3`, `messages_processed=3`, `messages_with_events=2`, `errors_count=0`) and confirmed fast fail-open `45s` timeouts without recovery.
- **LLM Gateway / Scoped Key Isolation Fallback**: when a `GoogleAIClient` runtime is scoped to a non-default key env such as Telegram Monitoring's `GOOGLE_API_KEY3`, a missing Supabase `google_ai_api_keys` row no longer silently widens reservation to the shared key pool; the client now falls back to the process-local limiter while still using the scoped env key. Telegram Monitoring's Kaggle key candidate resolver now applies the same rule and logs `action=local_primary_limiter`.
- **Telegram Monitoring / Gemma 4 Live Canary Evidence**: live Kaggle subset run `tg_g4_live_smoke_subset_20260422g` produced `telegram_results.json` on `models/gemma-4-31b-it` (`sources_total=3`, `messages_scanned=2`, `messages_with_events=1`, `events_extracted=4`) and server import/recovery finished successfully (`ops_run` `797` and import-only repeat `798`, `errors_count=0`).
- **Telegram Monitoring / Gemma 4 Prompt Hardening**: tightened the Kaggle `Gemma 4` source-metadata prompt/sanitizer so `suggested_website_url` no longer accepts social/profile links (`Telegram`, `Telegra.ph`, `Instagram`, `VK`, `YouTube`, `Linktree`, `Taplink`, `Boosty`, `Patreon`), and strengthened the structured Telegram extract prompt to merge OCR venue/date/time evidence into the event object, avoid whitespace-only strings, and avoid inventing `end_date` for single-date events. Added regression contracts in `tests/test_tg_monitor_gemma4_contract.py`.
- **Telegram Monitoring / Gemma 4 Kaggle Notebook Entrypoint**: generated Kaggle notebooks now strip the script-only `asyncio.run(main())` / already-running-loop guard and invoke `main()` from a dedicated `nest_asyncio` notebook cell, fixing the live Papermill failure `telegram_monitor.py should not be imported while an event loop is already running`.
- **Telegram Monitoring / Gemma 4 Kaggle Bootstrap Fix**: the generated Kaggle notebook now embeds `google_ai` sources directly into the `.ipynb` bootstrap and the `telegram_monitor` runner still checks kernel root, `/kaggle/working`, and `/kaggle/input` before its first import, fixing the live `ModuleNotFoundError: No module named 'google_ai'` failure on Gemma 4 kernels. Added regression contracts in `tests/test_tg_monitor_gemma4_contract.py`.
- **Telegram Monitoring / Gemma 4 Kaggle Runtime Migration**: Telegram Monitoring Kaggle producer now has a canonical `kaggle/TelegramMonitor/telegram_monitor.py` source synced into `telegram_monitor.ipynb` before push, stages local `google_ai` into the kernel bundle, defaults text/vision to `models/gemma-4-31b-it`, routes structured text/OCR/source-metadata stages through shared `GoogleAIClient` with native `response_schema`, and isolates the producer to `GOOGLE_API_KEY3` / `GOOGLE_API_LOCALNAME3` with explicit fallback only to the legacy bot key/account envs. Local migration contracts are covered by `tests/test_google_ai_client.py` and `tests/test_tg_monitor_gemma4_contract.py`; live Kaggle validation still requires real secrets in the operator environment.
- **Guide Excursions / OCR Through Shared Gemma Gateway**: guide Kaggle monitoring now runs candidate poster/image OCR through the shared `GoogleAIClient` multimodal path (`guide_scout_ocr`) instead of a text-only extraction boundary, threads `ocr_chunks` into `trail_scout.screen.v1`, `trail_scout.*extract*`, and `route_weaver.enrich.v1`, and upgrades the gateway prompt-estimator so multimodal `inline_data` blobs reserve sane TPM without stringifying raw bytes.
- **Docs / Gemma 4 Repo-Wide Status Inventory**: added `docs/reports/gemma-4-migration-status-2026-04-22.md`, a canonical snapshot of all Gemma surfaces actually found in the repo, which migration docs already exist, which paths are already on Gemma 4 (`guide-excursions`), which still default to Gemma 3 (`smart_update`, `event_parse`, `event_topics`, `TelegramMonitor`, `UniversalFestivalParser`, `admin_assist`, `geo_region`, `video_announce`), and where direct `google.generativeai` paths still bypass the shared gateway.
- **Codex / Gemma 4 Migration Skill**: added the project-local skill `.codex/skills/gemma-4-migration-playbook/SKILL.md`, wrapping the successful `guide-excursions` Gemma 4 rollout into a reusable playbook with canonical doc links, proven canary evidence, and regression-check guidance for future migrations.
- **Ops / Prod Tooling Self-Bootstrap Rule**: project instructions now explicitly require agents handling prod-bound tasks to self-bootstrap deploy tooling instead of treating a missing CLI in the current `PATH` as a blocker; release checks must look for user-level installs like `~/.fly/bin/flyctl`, use absolute paths or export `PATH`, and only call the task blocked after a real bootstrap/install attempt.
- **CherryFlash / Published-Only Anti-Repeat Guard**: CherryFlash `popular_review` no longer backfills cooldowned events via `repeat_fill`; the 7-day guard now stays a hard exclusion for already published CherryFlash outputs, and `PUBLISHED_TEST` sessions now stamp `published_at` so cooldown queries and future story-success evidence do not silently miss successful runs.
- **CherryFlash / Recovery Handoff + Admin-Only Service Routing**: restart recovery now gives fresh `local:CherryFlash` handoffs a bounded grace window before failing them as pre-Kaggle orphans, while still failing truly stale local refs closed; normal `start_render()` now persists `notify_chat_id`, and recovery/service diagnostics no longer fall back to publish channels like `test_chat_id`, routing only to explicit operator/admin targets or the resolved superadmin DM.

- **Guide Excursions / Scheduled Digest Partial Gate**: scheduled `full` guide scans now treat Kaggle post-level `partial` results from isolated LLM timeouts/provider errors as non-blocking warnings instead of `result.errors`, so `ENABLE_GUIDE_DIGEST_SCHEDULED=1` can still publish fresh eligible `new_occurrences`; `/guide_report` and completion messages keep the warnings visible, `/guide_runs` now includes `llm_err`, and the Kaggle Gemma wrapper adds bounded retries for `asyncio.TimeoutError` and provider `5xx` without retrying schema/config errors. Local Gemma 4 digest-preview stages (`enrich`, `dedup`, `digest_writer`) now also have bounded per-call timeouts and fall back to existing deterministic content instead of hanging the scheduled digest/catch-up.
- **Video Announce / About-Fill Emergency Bypass**: scheduled `/v tomorrow` compensating reruns can now temporarily set `VIDEO_ANNOUNCE_DISABLE_ABOUT_FILL=1` to fail open past the LLM `about_fill` step on the pre-Kaggle critical path, so an LLM-side stall no longer has to block today’s render recovery.
- **Video Announce / Local-Kernel Recovery Guard**: startup recovery now refuses to resume `RENDERING` sessions that still carry repo-local refs like `local:CrumpleVideo` / `local:CherryFlash`; those sessions are failed explicitly as interrupted-before-Kaggle-handoff instead of getting stuck behind impossible Kaggle `kernels_status` polling, and `/v tomorrow` no longer tells operators that Kaggle has started before render prep actually reaches that handoff.
- **Guide Excursions / Gemma 4 Canonical Eval Pack + Screen Model Swap + Live Kaggle Canary (`2026-04-20`)**: добавлен канонический live-eval pack на 7 реальных постах из Калининградской области (`artifacts/gemma4-migration-2026-04-20/eval_fixture.json`) и harness реальных Gemma-вызовов через production `screen_post` + extract (`run_eval.py`, `verdict.py`). Eval выявил, что `models/gemma-4-26b-a4b-it` non-deterministically зависает ≥120s на длинных русскоязычных reportage-постах под `response_schema`, тогда как `models/gemma-4-31b-it` проходит те же кейсы за 4-5s при одинаковых квотах. Канонический `trail_scout.screen.v1` model routing переведён с `gemma-4-26b-a4b-it` на `gemma-4-31b-it` ([kaggle/GuideExcursionsMonitor/guide_excursions_monitor.py:138](/workspaces/events-bot-new/kaggle/GuideExcursionsMonitor/guide_excursions_monitor.py#L138)). Тот же prompt дополнительно ужесточён двумя `LLM-first` правилами — "trailing-CTA в reportage — это announce/status_update" и "multi-region round-up не материализуется как announce даже если один пункт внутри base_region" — без regex/keyword shortcuts. Итоговое сравнение на канонических кейсах: `Gemma 3 baseline 4/7 pass / 3.53s mean` → `Gemma 4 final 6/7 pass / 4.26s mean / 0 timeouts`, строго `no-worse` с двумя улучшениями (`GE-EVAL-01` announce; `GE-EVAL-05` multi-region round-up больше не материализует out-of-region фестивали). После этого проведена четырёхступенчатая live Kaggle canary (`artifacts/gemma4-migration-2026-04-20/canary_push.py` + `canary_runs/`) через `zigomaro/guide-excursions-monitor` на `TELEGRAM_AUTH_BUNDLE_S22` и `GOOGLE_API_KEY2`: Stage-1 `@tanja_from_koenigsberg`, Stage-2 `@ruin_keepers + @twometerguide`, Stage-3 `+@excursions_profitour`, Stage-4 full `light` smoke (5 sources, `GUIDE_DAYS_BACK_LIGHT=3`). На всех стадиях — `0 llm_error`, `0 schema/provider reject`, `0 Gemma 3 fallback` (screen/extract закреплены на `models/gemma-4-31b-it`), `0 out-of-region materializations`, mean screen latency ~5-9s. Stage-3 подтвердил корректные live-материализации `GE-EVAL-02` (ruin_keepers/5209 announce/inside) и `GE-EVAL-03` (excursions_profitour/917 announce/inside). Изолированный `llm_deferred_timeout` на `twometerguide/2908` воспроизводится только в Kaggle (direct-run 5/5 OK @ ~5s, decision=`announce`); трактуется как Kaggle-runtime transient, не prompt/model regression, и задокументирован как fail-closed false-negative со следующей задачей на runtime hardening Kaggle-gateway. Canonical docs (`docs/reports/gemma-4-migration-research-2026-04-19.md`, `docs/features/guide-excursions-monitoring/README.md`) обновлены с результатом canary и известным исключением; миграция считается production-ready.
- **Guide Excursions / LLM-Owned `base_region_fit` + Gemma 4 Prompt Tightening**: removed the deterministic `_region_fit_label` keyword fallback from the Kaggle guide runner so `base_region_fit` is now fully Gemma-owned; `_clean_occurrence_payload` chains `occurrence → screen → unknown` and only rejects on an LLM-declared `outside`. `trail_scout.screen.v1`, `trail_scout.announce_extract_tier1.v1`, block-level rescue, and `route_weaver.enrich.v1` prompts now explicitly require per-stage ownership of `base_region_fit` against `source.base_region`, matching the README's `LLM-first` policy lock. Canonical docs (`docs/features/guide-excursions-monitoring/README.md`, `docs/reports/gemma-4-migration-research-2026-04-19.md`) updated with the policy fix.
- **Guide Excursions / Empty Digest Bot-Only Ack**: scheduled and manual guide digest publication no longer sends service-only `Новых экскурсионных находок пока нет.` / `Сигналов ... пока нет.` posts into target channels; empty issues are marked as `empty`, channel publish is skipped, and the operator gets a bot-only acknowledgement with the `issue_id` so automation still proves it ran.

### Added
- **CherryFlash / `/v` One-Click Launch**: `/v` now exposes CherryFlash as a dedicated direct-launch button plus a separate channel-settings button, and both the direct callback and `vidstart:popular_review` route now dispatch straight into `run_popular_review_pipeline()` instead of falling back to the generic manual-selection session flow.
- **Media Storage / Yandex Object Storage Posters**: server-side image uploads (`upload_images`, Telegraph cover mirrors, festival/source-page cover uploads) now prefer Yandex Object Storage when `YC_SA_BOT_STORAGE[_KEY]` is configured, Telegram Monitoring passes Yandex credentials into Kaggle, and managed-storage URL detection/cleanup now understand `storage.yandexcloud.net` while keeping legacy `supabase_url/supabase_path` field names for backward compatibility.
- **Agent Workflow / Reuse Audit + Product-Line Guardrails**: `AGENTS.md` now requires a mandatory `reuse audit` before adding new helpers, modes, fallbacks, or parallel pipelines, prioritizes extension of `production-proven` paths, formalizes `common stable capability` vs `variation points` for sibling products, and explicitly forbids both duplicate helper creation and over-generic “super-abstractions” when product lines have different contracts.
- **CherryFlash / CrumpleVideo Bootstrap Parity**: the CherryFlash Kaggle notebook now installs the same shared story-helper runtime dependencies used by `CrumpleVideo` (`opencv-python`, `requests`, `telethon`, `cryptography`) before importing the common `story_publish.py`, preventing notebook bootstrap failures like `ModuleNotFoundError: telethon` while keeping actual story publish gated by config/preflight.
- **CherryFlash / Single-Step Kaggle Dataset Upload**: CherryFlash now uploads each unique `cherryflash-session-*` runtime bundle through one `CreateDataset` call instead of the old bootstrap `CreateDataset` + `CreateDatasetVersion` sequence, because the version-upload stage could stall on prod before any visible `zigomaro/cherryflash` kernel run appeared.
- **CherryFlash / Fast-Fail Catbox Poster Prefetch**: CherryFlash scene/test-poster prefetch now treats `files.catbox.moe` as a best-effort unstable source and uses a much shorter timeout/retry budget before continuing to Kaggle, so dead Catbox poster URLs no longer stall a live run for minutes before upload.
- **CherryFlash / Papermill-Safe Story Preflight**: CherryFlash notebook story preflight/publish now uses the same thread-safe async bridge pattern as `CrumpleVideo`, preventing papermill failures like `asyncio.run() cannot be called from a running event loop` when the shared story helper is mounted.
- **CherryFlash / Future-Only Selection + Kernel Bind Guard**: CherryFlash now excludes past-start events from `popular_review` even when they are still technically ongoing via `end_date`, the intro bundle carries raw `date_iso/time/city/location_name` fields for real date-strip generation, and the video launcher now waits for Kaggle `dataset_sources` metadata to bind the freshly pushed `cherryflash-session-*` dataset before treating the kernel run as started.
- **CherryFlash / Live Runner**: added `scripts/run_cherryflash_live.py` as the canonical live launcher, so real CherryFlash runs can be started through the same scheduled scenario path as production and kept alive until a terminal session status instead of stopping at a manual notebook trigger; for stale local snapshots it can also explicitly reset a stuck `RENDERING` session via `--force-reset-rendering` before launch.
- **Kaggle Client / Response Diagnostics**: Kaggle dataset create/version/delete failures now include the raw Kaggle API response body in the raised runtime error, so incidents like invalid tokens or dataset contract violations stop collapsing into a blind `400/403`.
- **CherryFlash / Common Story Publish Helper Path**: CherryFlash now ships the same Kaggle-side `story_publish.py` helper used by `CrumpleVideo`, writes story config/secret datasets through the shared server-side builder when the profile flag is enabled, and the CherryFlash notebook now runs the common story preflight/publish hooks while keeping the path disabled by default for `popular_review`.
- **CrumpleVideo / Story Gesture Onboarding**: implemented a lightweight 3-step Telegram-stories CTA inside the first folded-paper interstitials, rendered in `Cygre` and composited under the paper mask so the hint stays secondary and disappears naturally during unfold without changing video duration or shot order.
- **CrumpleVideo / Poster Preflight Checklist**: the Kaggle notebook now logs an explicit `Poster preflight` checklist with `✅/❌` lines for remote poster sources and scene readiness plus a final render-readiness summary, so one broken poster no longer reads like a total media loss during `/v` runs.
- **Operations / Repository Workflow**: added a canonical branch/worktree workflow for parallel feature work, prod-safe hotfix isolation, and recovery, and linked it from `docs/README.md`, `docs/routes.yml`, and `AGENTS.md` so dirty local development no longer becomes an excuse for abandoned or unsafe production rollouts.
- **CherryFlash / Full Popular Review Runtime**: added a dedicated `popular_review` runtime path in `video_announce`, including a separate CherryFlash scheduler slot (`ENABLE_V_POPULAR_REVIEW_SCHEDULED` / `V_POPULAR_REVIEW_*`), default publish routing to `@keniggpt`, a CherryFlash-specific Kaggle dataset bundle with mounted runtime scripts/assets, and a full-render notebook path that now assembles the complete daily `2..6` scene release instead of only `intro + scene1`.

### Changed
- **LLM Gateway / Requested Model Head-Of-Chain**: `GoogleAIClient` больше не переставляет все Gemma-текстовые запросы на `gemma-3-27b` как первый hop model-chain; теперь gateway сохраняет `requested_model` первой попыткой, а fallback-модели использует только как хвост, что разблокирует реальный rollout `Gemma 4` для guide monitoring.
- **Guide Excursions / Gemma 4 First-Stage Migration**: guide monitoring now defaults to a Gemma 4 split tuned from the `lollipop g4` research track: `trail_scout.screen` runs on `gemma-4-26b-a4b-it`, while guide extract / enrich / dedup / digest-writer stages use `gemma-4-31b`, keeping the guide-only runtime on `GOOGLE_API_KEY2`.
- **LLM Gateway / Gemma 4 Structured Output Contract**: `GoogleAIClient` now preserves native `response_mime_type=application/json` and `response_schema` for Gemma 4 callers while still stripping legacy JSON knobs for older Gemma models, and it filters `parts[].thought=true` before parsing response text so Gemma 4 hidden reasoning does not leak into JSON pipelines.
- **Guide Excursions / LLM-First Gemma 4 Policy Lock**: canon docs now explicitly lock guide `screen/extract` migration to `LLM-first`: semantic decisions must stay inside Gemma stages, the current `Gemma 4` risk is documented as a legacy prompt-contract mismatch rather than a model-quality downgrade, and regex/keyword shortcuts are recorded as a non-canonical fix path for this surface.
- **CherryFlash / Story Repost Fanout Extension**: CherryFlash `popular_review` keeps the story upload on `@kenigevents`, reposts it to `@lovekenig` after `600` seconds, and now also reposts the already-published story to `@loving_guide39` after another `600` seconds, preserving the shared `repost_previous` publish contract instead of uploading the media a second or third time.
- **CherryFlash / Kaggle SaveKernel Response Validation + CPU Fallback**: CherryFlash no longer treats `api.kernels_push()` as successful just because the Python call returned. The launcher now inspects `ApiSaveKernelResponse` directly, fails on non-empty `error`, retries once on CPU when Kaggle rejects the push with the weekly GPU quota error, and treats `invalidDatasetSources` for the fresh `cherryflash-session-*` bundle as a retryable bind-lag instead of silently logging a stale-kernel “success”.
- **CherryFlash / Non-Fatal Kernel Metadata Bind Check**: the live `#163` incident showed that Kaggle can successfully save and start `zigomaro/cherryflash` while `GetKernel` still exposes only the static story-secret datasets in `dataset_sources`. CherryFlash now treats this post-push metadata bind check as telemetry/warning and continues into normal Kaggle status polling after a successful `kernels_push`, matching the production-proven launch model used by the other working Kaggle paths.
- **CherryFlash / Kaggle Dataset File Pagination**: the `#162` prod incident showed that CherryFlash session bundles can have more than `20` files, so a first-page-only `dataset_list_files` readiness check never saw `payload.json` even though Kaggle had already uploaded the full bundle. Kaggle dataset file inspection now follows pagination and readiness no longer aborts just because `payload.json` landed beyond the first page.
- **CherryFlash / Kaggle Session Dataset Readiness**: the live `#161` incident showed that CherryFlash could `CreateDatasetVersion` and `kernels_push` successfully while Kaggle still had not made the fresh `cherryflash-session-*` dataset bindable, so the kernel metadata never picked up the new session bundle and the run failed as `kaggle push failed`. The launcher now waits for real Kaggle dataset readiness (`dataset_status + dataset_list_files`, requiring `payload.json`) instead of a blind `sleep(15)`, and it persists the actual deployed kernel slug (for example `zigomaro/cherryflash`) immediately after `kernels_push` so recovery/poller paths never fall back to querying the non-Kaggle pseudo-ref `local:CherryFlash`.
- **CherryFlash / Prod Story Autopublish + Repost Fanout**: `popular_review` now enables the shared Kaggle-side story publish path by default, but keeps its target routing local to CherryFlash selection params: first publish goes to `@kenigevents`, then after `600` seconds `@lovekenig` receives a `repost_previous` story instead of a second media upload. The shared story target config/parser now supports that repost mode as an explicit variation point.
- **CherryFlash / Single-File HEVC Telegram Publish**: CherryFlash channel/test publish no longer relies on a separate Telegram-only H.264 sidecar. The final artifact stays a single HEVC mp4 and now uses direct `ffmpeg image2` muxing with `libx265`, `hvc1`, `+faststart`, fixed one-second GOP, repeated headers, and a closed GOP so Telegram can use the same compact release file for normal playback and feed preview.
- **CherryFlash / Story Config Hard-Fail**: when CherryFlash requests story publish, dataset creation now fails immediately if `story_publish.json` was not generated, instead of silently uploading a Kaggle bundle that logs `story publish disabled for this run`.
- **CherryFlash / Kaggle Story Runtime Hard-Fail**: the CherryFlash notebook now also fails closed if the mounted bundle says story publish was requested but the shared story helper or `story_publish.json` is missing inside Kaggle input, preventing another silent mp4-only run after upload/deploy drift.
- **CherryFlash / Story Selection-Param Merge Fix**: the last missing story-publish bug was traced to `_create_dataset()` preferring payload-level `selection_params`, even though `payload_as_json()` intentionally strips them down to viewer/runtime metadata. CherryFlash dataset assembly now merges `session.selection_params` first, so `story_publish_enabled`, `story_publish_mode`, and `story_targets_override` survive into Kaggle bundle creation instead of being silently dropped before `story_publish.json` is written.
- **CherryFlash / One-Pass Telegram-Native Story Encode**: CherryFlash final mode now renders the exact story upload artifact in one pass as `720x1280` `H.265/AAC` (`libx265`, `hvc1`, `30fps`, one-second GOP, `yuv420p`, `+faststart`, `128k` stereo `48kHz` audio) with a compact fixed bitrate budget tuned for the current `~53s` max run shape instead of relying on a second lossy upload-side transcode.
- **CherryFlash / Validator-Only Story Upload Path**: when CherryFlash requests story publish, the shared Kaggle `story_publish.py` helper now validates and reports the final Telegram-native mp4 instead of re-encoding it by default, so production story upload preserves the render’s audio/video quality while still failing closed on non-native media.
- **CherryFlash / Prod Daily Scheduler Enablement**: production `fly.toml` now explicitly enables the independent CherryFlash daily cron slot via `ENABLE_V_POPULAR_REVIEW_SCHEDULED=1` with `V_POPULAR_REVIEW_TZ=Europe/Kaliningrad` and `V_POPULAR_REVIEW_TIME_LOCAL=10:15`.
- **CherryFlash / Direct ffmpeg Image-Sequence Encode + Compact HEVC Final Profile**: CherryFlash no longer relies on `MoviePy.ImageSequenceClip.write_videofile()` for the final mp4. The reproduced “frozen / near-frozen” 2D pairs were traced to MoviePy frame-timing jitter in output PTS, which caused certain decoded frames to map back to the previous source PNG. The final renderer now calls `ffmpeg` directly with `-framerate <FPS> -i frame_%04d.png`, and final publish mode uses a compact HEVC (`libx265` + `hvc1`) profile on that same path so a full intro + `2..6` scene + outro release can target the `<=15 MB` delivery budget without reverting to the duplicate-frame artefact. This remains `Not confirmed by user` until the next manual prod validation run.
- **CherryFlash / Viewer-Facing Date/Location Formatting**: the final CherryFlash renderer now reuses the approved first-scene viewer formatter for `date_line` / `location_line`, so ISO dates and raw address strings no longer leak into the final scenes.
- **CherryFlash / Kaggle Apt Bootstrap Resilience**: the CherryFlash notebook setup now disables the flaky `cloud.r-project.org` jammy CRAN apt source and retries `apt-get update` with explicit apt retry options before installing runtime packages, so transient mirror-sync mismatches no longer fail the run before the renderer starts.
- **CherryFlash / First Scene Beat-Locked Handoff Restore**: the full CherryFlash renderer now reuses the already-approved `SCENE1_START_LOCAL = 1.80` handoff timing from the `intro + scene1` approval path for the first primary 2D scene only, so the cut from 3D lands directly in the visible `move_up` window on the strong beat again; scenes `2+` and follow-up beats still keep the full local timing contract.
- **Operations / Runtime Log Retention**: production can now mirror the root runtime logger into hourly rotated files under `/data/runtime_logs`, with retention capped at about 24 hours through `ENABLE_RUNTIME_FILE_LOGGING`, `RUNTIME_LOG_DIR`, `RUNTIME_LOG_BASENAME`, and `RUNTIME_LOG_RETENTION_HOURS`.
- **CrumpleVideo / MobileFeed Intro Scene1 Final Export**: the `Мобильная лента` `intro + scene1` export path now produces a clean final validation clip under `artifacts/codex/mobilefeed_intro_scene1_final/`, stretched to the new music-locked duration, with a stronger render-quality budget for the Blender intro and the same legacy `Pulsarium.mp3` cue path used by `video_afisha`.
- **CrumpleVideo / MobileFeed Intro Scene1 Approval Export**: added `scripts/render_mobilefeed_intro_scene1_approval.py`, which renders the `Мобильная лента` Blender intro in full `1080x1920`, continues into the first legacy-style `video_afisha` scene, and muxes the same `Pulsarium.mp3` cue path used by the original pipeline so handoff approval can happen on a real `intro + scene1 + music` clip instead of on a draft-only preview.
- **CrumpleVideo / MobileFeed Intro Draft Handoff Preview**: added a canonical `9:16` low-sample preview path for `Мобильная лента` via `scripts/render_mobilefeed_intro_preview.py`, now producing a `~1.9s` Blender intro draft with a matched late-tail cut into `video_afisha`, together with storyboard, frame exports, and late-zoom 2D reference frames for visual verification.
- **LLM / Lollipop G4 Full-Cascade Retune**: the experimental `lollipop g4` lab now keeps all three `KALMANIA` sources in scope for Gemma 4, runs native structured output on extract and merge families, chunk-splits `facts.dedup` with a final reconcile pass, restricts `literal_items` to true program lists, and tightens `writer.final_4o` so rich named casts are less likely to collapse into `и другие` while keeping the architecture `Gemma 4 upstream + final 4o`.
- **CrumpleVideo / MobileFeed Intro Still Pipeline**: added a dedicated Blender still path for the new `Мобильная лента` concept via `kaggle/CrumpleVideo/mobilefeed_intro_still.py` and `scripts/render_mobilefeed_intro_still.py`, using the local `iphone_16_pro_max.glb`, a real stitched poster atlas from the April 6 popularity payload, and a desk-level product-shot camera with post-composited external CTA over the 3D phone/ribbon render.
- **Docs / CrumpleVideo Popular Quick Review**: added a canonical backlog spec and separate design brief for a popularity-driven `/v -> Быстрый обзор` mode with a `2..6` event output cap, `/popular_posts`-based candidate pool, 7-day anti-repeat rule, phase-1 publication to `@keniggpt`, story-ready-but-disabled rollout, and an intro/cover concept pack for approval.
- **CrumpleVideo / Popular Review Blender Still Approval Pack**: added a real Blender-based static intro approval pipeline for the upcoming `popular_review` mode via `kaggle/CrumpleVideo/popular_review_intro_stills.py` plus `scripts/render_popular_review_blender_stills.py`, using the fresh April 6, 2026 prod snapshot payloads and the repo typography stack (`DrukCyr`, `Akrobat`, `BebasNeue`) instead of pseudo-3D paintovers.
- **CrumpleVideo / Popular Review Single-Scene 3D Refinement Pack**: added a second approval track for one-scene low-sample Blender stills via `kaggle/CrumpleVideo/popular_review_single_scene.py` plus `scripts/render_popular_review_single_scene.py`, keeping the approved poster composition as unlit face artwork on real 3D slab cards so intro exploration can focus on premium material/light/shadow before animating the `1.0-1.5s` handoff.
- **LLM / Gemma 4 Benchmark Harness**: added `scripts/inspect/benchmark_lollipop_g4.py` for live `baseline / lollipop / lollipop g4` comparisons with the canonical `Gemma 4 upstream + final 4o` architecture, including native-`system_instruction` attempts with automatic inline-system fallback when the Google Gemma transport rejects developer instructions on older models.
- **CrumpleVideo / Kaggle Story Publish**: `/v` can now publish Telegram stories directly from inside the `CrumpleVideo` Kaggle notebook via Telethon, using encrypted split-datasets for auth delivery, `story_publish.json` for target config, a JSON `story_publish_report.json` output, and a dedicated `kaggle/execute_crumple_story_smoke.py` image-only smoke runner for fast channel checks before a full video render.
- **LLM Gateway / Gemma 4 limiter caps**: added canonical `google_ai_model_limits` seed coverage for `gemma-4-31b` and `gemma-4-26b-a4b`, matching the Google AI Studio project quotas verified on April 6, 2026; Gemma 4 `Unlimited TPM` is now represented in the limiter as the integer sentinel `2147483647` so reserve cannot silently under-cap these models.
- **Docs / Release Governance**: added canonical production release policy in `docs/operations/release-governance.md`, routed it from `docs/README.md` and `docs/routes.yml`, locked the GitHub Fly workflow to checkout and verify `main`, and documented clean-worktree / back-merge rules for manual `flyctl deploy`.
- **Agent Workflow / Requirements Governance + Push Policy**: `AGENTS.md` now requires re-reading canonical requirements docs before implementation, presenting requirement changes as explicit document deltas, stopping for user approval on requirement conflicts, and keeping `origin` regularly synchronized with explicit stage/commit/push hygiene for durable task-related files only; the repo contract now also includes a visible `Requirements Confirmation Gate` (`Confirmed` / `Conflict`, plus `Already present` / `Needs clarification` / `Missing` for requirement-diff tasks), and `docs/tools/codex-cli.md` plus `CLAUDE.md` point to the same workflow contract.
- **Docs / Scheduler Routing**: added explicit scheduler routing to `docs/README.md`, `docs/routes.yml`, and `docs/operations/cron.md`, so schedule changes now have a canonical path: policy in `docs/operations/cron.md`, APScheduler defaults in `scheduling.py`, production overrides in `fly.toml`, and local env examples in `.env.example`.
- **CrumpleVideo / Scheduled Tomorrow Test**: added an optional scheduler job for fully automatic `🧪 /v - Тест завтра`, running the existing `VideoAnnounceScenario.run_tomorrow_pipeline(... test_mode=True)` flow at a configurable local-time slot and sending the finished video to the configured test channel or back to the operator/superadmin chat when no test channel is configured.
- **Guide Excursions / Scheduled Auto-Publish**: scheduled guide monitoring can now auto-publish the `new_occurrences` digest immediately after a successful `full` scan/import when `ENABLE_GUIDE_DIGEST_SCHEDULED=1`, avoiding a separate digest cron slot and keeping publish tied to fresh Kaggle facts.
- **Docs / Guide Kaggle Session Incident**: added a canonical postmortem for the March 16, 2026 Telegram session-boundary incident, documenting why `TELEGRAM_AUTH_BUNDLE_S22` and `TELEGRAM_AUTH_BUNDLE_E2E` are not interchangeable and what runtime/process guardrails now prevent a repeat.
- **Guide Excursions / Source Seed Expansion**: added `@art_from_the_Baltic` to the canonical guide monitoring seed and casebook as a provisional `guide_project` source pending a fuller deep-scan review.
- **Guide Excursions / Guide Profile Enrichment**: added a separate Gemma-only `guide_profile` enrichment pass that materializes grounded public guide name/line, credentials, and expertise tags from `guide_source.about_text` plus sample excursion context into `guide_profile.summary_short` / `facts_rollup_json`.
- **Guide Excursions / Hook + Region-Fit Enrichment**: added two server-side Gemma-only enrich passes for guide occurrences: `main_hook` and `audience_region_fit (locals|tourists|mixed)`, materialized into `fact_pack_json` and `GuideFactClaim` so digest copy can lead with a grounded hook while admin facts remain inspectable.

### Fixed
- **Telegram event medallions**: restricted ordinary venue-medallion alias matching to event location fields and repaired Afisha posts where description/festival text had added `kant-island` or `simfoniya-vetra` incorrectly.
- **CrumpleVideo / CherryFlash Story Fanout Blocking Rule**: the shared Kaggle `story_publish.py` helper now treats only the first ordered story target as the blocking gate for render/publish success; downstream repost/fanout targets are best-effort by default, so `BOOSTS_REQUIRED` or another target-local failure on `@lovekenig`/later channels no longer aborts video generation or prevents attempts on subsequent targets that can still accept the repost.
- **CherryFlash / Telegram Story Media Profile**: the shared Kaggle story helper now prepares the exact `SendStoryRequest` video as a stricter Telegram-safe `720x1280 H.264/AAC` file (`b:v=900k`, `maxrate=1200k`, `bufsize=2400k`, `bf=0`, `avc1`, `+faststart`, `AAC 128k`) and writes media diagnostics into `story_publish_report.json`, after the `v16-story-native-720p` runs showed that a render can pass preflight but still fail with `MEDIA_FILE_INVALID` on media upload.
- **Operations / Prod Disk Pressure Recovery**: production Fly volume `/data` was exhausted by accumulated sqlite backups plus runtime file logs, which made the bot fail during startup logging with `OSError: [Errno 28] No space left on device`. Old backup artifacts were cleaned from the volume, the bot was restarted successfully, and production `ENABLE_RUNTIME_FILE_LOGGING` is now disabled by default again to avoid another silent disk-pressure outage on the current volume budget.
- **Telegram Monitoring / Gate Venue Grounding**: candidate build now cross-checks extracted gate venues against message text and poster OCR, replacing unsupported extractor guesses with the explicitly grounded gate venue from the same Telegram post when available.
- **Smart Event Update / Sensitive Fact Grounding**: fact-first canonical facts now reject ungrounded linked-source claims about age limits, group-size limits, durations, and concert/music details before they enter `event_source_fact`, `description`, `search_digest`, or `short_description`.
- **Locations / Kaliningrad Gate Spaces**: `docs/reference/locations.md` now explicitly includes `Закхаймские ворота`, `Фридландские ворота`, and `Железнодорожные ворота`, and Smart Update no longer treats bare `Ворота` as a safe alias for Zakheim.
- **Operations / Prod DB Sync CLI Parity + Fast-Fail Diagnostics**: `scripts/sync_prod_db.sh` now uses the current Fly CLI file-transfer path (`fly sftp get`) instead of legacy `fly ssh sftp`, enforces an explicit timeout for both remote snapshot creation and download, and points operators to concrete Fly/WireGuard troubleshooting steps instead of hanging indefinitely on `Connecting to fdaa...`.
- **CherryFlash / Renderable Poster Selection Gate**: `popular_review` selection now rejects catbox-only events unless source-specific rehydrate recovers at least one direct renderable poster URL (`t.me` public-page poster fallback or production `VK wall.getById`), so CherryFlash no longer uploads guaranteed-broken runtime bundles that crash later on missing `assets/posters/*` files.
- **CherryFlash / Intro Poster Candidate Materialization**: CherryFlash selection manifests now keep the full `poster_candidates` list alongside `poster_file`, and the intro runtime can materialize remote poster candidates on Kaggle when local `assets/posters/*` prefetch did not produce a mounted file, preventing `FileNotFoundError` crashes like missing `assets/posters/7fp9nh.jpg`.
- **CherryFlash / Phone Screen Cygre + Count Copy**: the CherryFlash phone-screen UI labels now use plural-safe Russian event counters (`4 события` instead of `4 событий`) and wider `Cygre` weights for both the top count cluster and the bottom city cluster, removing the previous narrow fallback-like look on the phone surface.
- **CrumpleVideo / Story Gesture Timing Alignment**: the CTA onboarding layer now starts on the tail of the preceding paper fold instead of only on `hold_ball + unfold`, so the instruction appears slightly earlier and reads as part of the folded-paper interstitial rather than lagging behind the shot transition.
- **CherryFlash / SQLite Mixed-Access Lock Guard**: `db.raw_conn()` now tolerates a transient `database is locked` failure when reapplying `PRAGMA journal_mode=...`, so the live `popular_review` path can survive the `ensure_access/has_rendering -> /popular_posts raw_conn()` sequence instead of aborting before the CherryFlash session is even created.
- **CherryFlash / Kaggle Audio Mux Compatibility**: the full CherryFlash renderer and the `intro + scene1` approval renderer no longer assume one specific `moviepy` volume-scaling API; both now fall back across `with_volume_scaled`, `volumex`, effect-based scaling, and finally the original audio level, preventing Kaggle notebooks from failing after all scenes have already rendered.
- **CherryFlash / Full Runtime Duration + Outro Guard**: the full CherryFlash assembler now keeps hash-based frame dedupe limited to the intro segment, preserving intended hold frames in later 2D scenes instead of silently shortening and roughening the video, and it now carries the canonical final-brand reference asset through the mounted dataset so the release no longer ends before the branded finish stage.
- **CherryFlash / Viewer-Date Payload Compatibility**: the intro approval loader now accepts either ISO dates or already formatted viewer-facing date strings from the CherryFlash selection manifest, so the Kaggle runtime no longer crashes on real payload dates like `3 мая`.
- **CherryFlash / Low-Event Follow-up + Exact Frame Dedupe**: `payload_as_json()` now expands low-count `popular_review` runs with a follow-up `move-left` scene when an event has a second image, and the full CherryFlash render path now removes exact consecutive duplicate frames before muxing audio, shifting the audio offset only when duplicate removal happens before the first approved `move_up` beat anchor.
- **CherryFlash / Animated Outro + Palette Match**: the full CherryFlash renderer now reuses the proven `Video Afisha` three-line slide-in outro grammar instead of ending on a static card, while keeping the shared black video background and inverting only the strip colors to the `Final.png` family (`yellow strips + dark typography`).
- **CherryFlash / 2D Primary Cadence**: the full CherryFlash renderer now keeps the original gentle post-`move-up` drift for primary 2D scenes, but renders it through the subpixel frame compositor instead of the integer-snapping MoviePy composition path, removing the “effective 15 fps / every-second-frame” cadence without flattening the motion into a static hold.
- **CherryFlash / Phone Label Aspect**: the mobile-feed phone-surface label textures now match the real on-phone plane aspect so `Cygre` copy is no longer horizontally squeezed into a narrow fallback-like look.
- **CherryFlash / Audio Encode Bitrate**: the full CherryFlash export and the `intro + scene1` approval mux now encode AAC audio at `192k` instead of `96k`, avoiding the previous audible quality drop relative to the `Pulsarium.mp3` source.
- **CherryFlash / Kaggle Session Bundle Resolution**: the CherryFlash notebook bootstrap no longer recursively grabs the first `scripts/render_cherryflash_full.py` under `/kaggle/input`; it now resolves the newest mounted top-level `cherryflash-session-*` bundle deterministically, preventing a fresh rerun from silently rendering an older attached dataset like `session-142` instead of the newly uploaded runtime.
- **CherryFlash / Live Popular Payload + Bottom City Label**: `kaggle/execute_cherryflash_intro_scene1.py` now builds the runtime dataset from the real `/popular_posts` selection flow (`24h -> 3d -> 7d`) using the latest prod snapshot, downloads fresh poster assets into `assets/posters/`, writes `assets/cherryflash_selection.json` for the mounted render bundle, and can locally reconstruct the final mp4 from Kaggle-exported frames if Kaggle omits the container file; the phone-screen bottom geography label also switched from `Cygre Book` to denser `Cygre Medium` so city copy no longer collapses into an overly narrow read.
- **CherryFlash / Requirements Governance + Live Payload Contract**: aligned the canonical CherryFlash docs with the current requirement set (`24h -> 3d -> 7d` popularity traversal, readiness by `12:30 Europe/Kaliningrad`, testing publish to `@keniggpt`, no default Gemma-heavy-job blocking) and imported the stronger requirement-governance policy into `AGENTS.md`, so feature work now has an explicit `Already present / Needs clarification / Missing` gate before implementation.
- **CherryFlash / MobileFeed Intro Motion Cadence**: restored the `CherryFlash` Kaggle bundle in the main workspace, switched the Kaggle runner to the same one-run dataset pattern used by the working Telegram/Telegraph pipelines (`unique slug + dataset-ready polling + dataset_sources bind + mounted runtime tree`), removed the nested `ro_znanie.zip` payload that Kaggle rejected because of invalid inner names by shipping pre-extracted ASCII `Cygre-*.ttf` files instead, and added a targeted intro timing warp so the previously reported near-duplicate frame pairs (`second 2: 11/12 and 26/27`, `second 3: 26/27`) move distinctly without shifting the handoff frame or the `move_up` strong-beat sync.
- **Scheduler / Guide + VK Incident Guards**: scheduled guide excursions now go through the shared heavy-job guard at the scheduler layer and materialize `ops_run(kind='guide_monitoring', status='skipped')` instead of hanging invisibly behind a stuck heavy job, while `vk_auto_import` now enforces `VK_AUTO_IMPORT_ROW_TIMEOUT_SEC` per inbox row so one bad post cannot block the whole scheduled queue indefinitely.
- **Scheduler / 3D Preview Guard Scope**: scheduled `/3di` no longer participates in the shared heavy-job gate, so unrelated long internal jobs such as month-page sync no longer skip the slot; `/3di` still serializes against itself via the preview-specific lock, and production restores the `17:15` Europe/Kaliningrad fallback slot.
- **Telegram Monitoring / Kaggle Recovery Grace Window**: `tg_monitoring` no longer drops recovery jobs immediately when Kaggle briefly reports `error/failed/cancelled` or when the local poll loop times out; recovery now keeps rechecking the kernel for a configurable grace window (`TG_MONITORING_RECOVERY_TERMINAL_GRACE_MINUTES`, default `360`) so late-written `telegram_results.json` can still be imported after the server already marked the scheduled run as failed.
- **VK Auto Queue / Historical Non-Event Prefilter**: long retrospective VK posts with rolled-forward historical dates in the text no longer bypass the conservative non-event prefilter just because `event_ts_hint` looks future-like; strong historical/info posts now skip before the LLM stage instead of repeatedly consuming queue slots and hitting `drafts_rate_limited`.
- **Post Metrics / Popular Posts Windows**: `/popular_posts` now adds a `7 суток` block, uses the latest available snapshot up to each target bucket (`age_day<=6` / `age_day<=2`) instead of requiring exact mature rows, and explains when `POST_POPULARITY_MAX_AGE_DAY` or `TG_MONITORING_DAYS_BACK` are too low to accumulate full 7-day Telegram data.
- **Post Metrics / Popular Posts Active Events**: `/popular_posts` now keeps only posts linked to current or future events, hides posts whose matched events are already finished, and shows explicit `skip(past_event_only)` diagnostics alongside the median filters.
- **CrumpleVideo / Notebook Helper Embedding**: `kaggle/CrumpleVideo/build_notebook.py` no longer leaves a trailing extra quote when syncing embedded helpers into `crumple_video.ipynb`; CI now validates that the embedded `poster_overlay.py` and `story_publish.py` blocks parse cleanly and match the canonical repo helper files, preventing scheduled Kaggle runs from failing before render with a `SyntaxError`.
- **CrumpleVideo / Short Telegram Cache Filenames**: notebook-side Telegram poster cache paths now use short hash-based filenames instead of raw remote basenames, preventing another `File name too long` failure when a CDN or Telegram URL tail is extremely long.
- **CrumpleVideo / Scheduled Tomorrow Live-Run Guarantee**: `video_tomorrow` now gets a dedicated misfire grace window plus an independent same-day watchdog task, so a live process that silently misses the `16:45` slot can still dispatch the exact scheduled `/v tomorrow` path the same day instead of waiting for a restart; `/healthz` now also fails when APScheduler or the registered `video_tomorrow` job disappears, allowing Fly to recycle a “HTTP alive, cron dead” runtime.
- **CrumpleVideo / Story Fanout + Story-Safe Canvas**: production `/v tomorrow` runs now keep Telegram stories enabled in Fly config, exact scheduled reruns no longer silently lose `story_publish.json`, and `CrumpleVideo` story upload wraps the canonical `1080x1572` render into a padded `1080x1920` story-safe mp4 so Telegram stories stop zooming/cropping the video.
- **CrumpleVideo / Story Publish TTL + Pinned Surface**: production CrumpleVideo stories now derive their Telegram lifetime from the selected event-date span (`12h` for tomorrow-only, `24h` for two or more dates), request `pinned=true` so they land in the channel’s published-stories surface, and keep smoke/image-only story runs out of that pinned list while preserving the existing story-safe `1080x1920` upload path.
- **CrumpleVideo / Kaggle GPU Metadata Guard**: the local-kernel deploy path now force-keeps `enable_gpu=true` for `CrumpleVideo` pushes, so even a stale metadata drift cannot silently send tomorrow-runs back to `Accelerator None`.
- **CrumpleVideo / Render Contract + Schedule**: `CrumpleVideo` now keeps its own production contract without leaking `VideoAfisha` defaults: the dataset/notebook use only `The_xx_-_Intro.mp3` at `1:17`, the Blender + ffmpeg path render and encode at `1080x1572`, Cycles auto-selects GPU when Kaggle exposes one instead of forcing CPU, and the scheduled `/v tomorrow` slot moves to `16:45 Europe/Kaliningrad` to target a publish closer to `19:00`.
- **CrumpleVideo / MobileFeed Intro Motion Sync + Blender Resolution**: the current `Мобильная лента` preview stack now resolves Blender binary discovery dynamically, renders on the canonical `1080 x 1920` story geometry (with same-aspect draft previews), fixes the broken auto-clamped easing helper, removes top-of-frame world leakage by separating camera-visible world color from HDRI lighting, and cuts into the real `video_afisha` late zoom tail instead of snapping back to the tiny centered start state.
- **CrumpleVideo / Scheduled Tomorrow Startup Catch-Up**: `video_tomorrow` now records scheduled dispatches in `ops_run` and performs a same-day startup catch-up after a missed `16:00 Europe/Kaliningrad` slot, so Fly restarts no longer silently drop the automatic `/v tomorrow` run until the next day.
- **CrumpleVideo / Popular Review Backdrop Lighting Artifact**: the single-scene Blender intro refinement now treats the yellow poster backdrop as an unlit image surface instead of a lit paper wall, preventing stray triangular light wedges at the top of the frame while keeping lighting reserved for the 3D card slabs.
- **CrumpleVideo / Popular Review Single-Scene Depth Read**: the Blender single-scene intro refinement now uses restrained perspective framing, explicit shadow planes, overscanned backdrop coverage, richer dark/orange inset materials, and front-most text overlays above inset bars, fixing the previous flat-looking pass where depth barely read and date/title lockups were physically swallowed by the 3D bars.
- **Guide Excursions / Media Album Downlinks**: after publishing guide digest text parts, the bot now edits the first media-album caption and adds readable short links like `Подробнее: Описание` or `Подробнее: Часть 1 · Часть 2` to related digest posts below, so forwarded albums stay connected to the excursion descriptions without tiny one-character tap targets.
- **LLM / Gemma 4 Eval Fixture Hygiene**: corrected the `KALMANIA` benchmark Telegram packet in the Gemma 4 eval flow after a source-poisoning bug pulled a `Лукоморье` post into the first harness run, and documented the corrected rerun plus revised ranking in the canonical Gemma 4 eval log.
- **CrumpleVideo / Story Preflight**: Kaggle story publish now checks story capability before the expensive video render and preserves target-specific Telegram API errors in `story_publish_report.json` and poller notifications, so non-premium or otherwise ineligible sessions fail fast instead of burning render time first.
- **CrumpleVideo / Story Report Serialization**: successful Kaggle story publishes no longer crash while writing `story_publish_report.json` when Telethon includes `datetime` values in the API result payload.
- **CrumpleVideo / Story Video Cover**: video stories now explicitly request `video_timestamp=0`, so the first frame of the rendered CrumpleVideo is used as the preview/cover frame.

### Fixed
- **Telegram event medallions**: restricted ordinary venue-medallion alias matching to event location fields and repaired Afisha posts where description/festival text had added `kant-island` or `simfoniya-vetra` incorrectly.
- **Smart Event Update / Copy-Post Duplicate Guard**: Smart Update now converges same-day reposts with near-identical source text even when ticket URLs differ, and it bridges `doors/start` variants like `сбор гостей 19:00, начало 20:00` so one show no longer spawns parallel `19:00` and `20:00` cards across Telegram/VK copy posts.
- **Video Afisha 2D / MoviePy 2.x Resize Compat**: `video_announce.video_afisha_2d.create_advanced_scene()` now uses `clip.resized(...)` when MoviePy 2.x exposes the renamed API and falls back to `clip.resize(...)` on older builds, and the selection regression suite now imports `SelectionContext` from `video_announce.custom_types` instead of the removed `video_announce.types` alias.
- **CrumpleVideo / Story Target Ordering**: story fanout can now be pinned with explicit `VIDEO_ANNOUNCE_STORY_TARGETS_JSON`, so production order no longer depends on the profile `main` channel and can be fixed to `@kenigevents` first, then `@lovekenig` with a `600s` delay.
- **Guide Excursions / Template Detail Surface**: added `/guide_template <id>` and template detail inline actions so operators can inspect accumulated `GuideTemplate` route facts, hook rollups, locals/tourists/mixed votes, and linked occurrences instead of only seeing flat template titles.
- **Guide Excursions / Lollipop Trails Digest Writer**: added a guide-specific `Lollipop Trails` batch writer for digest cards, where Gemma writes only grounded `title + digest_blurb` from materialized fact packs while card shell fields stay deterministic from stored facts.
- **Guide Excursions / Admin Run Reports**: added Smart Update-style admin observability for guide monitoring via `/guide_runs [hours]`, `/guide_report [ops_run_id]`, and `/guide_log <occurrence_id>`, with `ops_run`-backed source/post/occurrence drilldown and occurrence-level claim provenance.
- **Guide Excursions / Inventory Admin Commands**: added `/guide_events [page]`, `/guide_templates [page]`, and `/guide_recent_changes [hours]` so operators can inspect future guide occurrences, template inventory, and created-vs-updated excursions directly in Telegram, with inline delete actions for occurrences and templates.
- **Guide Excursions / Fact-First Audit**: added a canonical audit + migration report for moving guide excursions from the old regex-heavy/local MVP to a `Kaggle -> fact-first import -> digest` architecture, including the current gap list and phased rollout status.
- **Guide Excursions / Kaggle Runtime + Fact Inspection**: added a guide-specific Kaggle monitor (`kaggle/GuideExcursionsMonitor`) plus `/guide_facts <occurrence_id>` so operators can inspect the materialized fact pack and stored `GuideFactClaim` rows for a concrete excursion before publication.
- **Tools / Claude Code**: added shared Claude Code project configuration with `opus`-only model policy, default `high` effort, project `CLAUDE.md`, and the `Opus` subagent alias for consultation and substantial rework workflows; built-in Claude delegations are denied in shared settings so project-side delegation stays on `Opus`, while especially complex consultations may temporarily raise effort to `max`.
- **Guide Excursions Monitoring**: added a new guide-only monitoring track with seed casebook Telegram sources, separate `guide_*` SQLite tables, `/guide_excursions` operator UI (`scan / preview / publish / sources`), guide-specific digest preview/publication to `@keniggpt`, scheduler hooks, `/general_stats` visibility, and live E2E coverage via `tests/e2e/features/guide_excursions.feature`.
- **Guide Excursions / Dedup Audit**: added `scripts/inspect/audit_guide_excursion_duplicates.py` plus canonical docs for `Route Matchmaker v1` and LLM prompt contracts, based on live duplicate findings like `ruin_keepers/5054` vs `ruin_keepers/5055`.
- **LLM Gateway / Kaggle Gemma Key Probe**: added a private Kaggle notebook `kaggle/GemmaKey2Probe/gemma_key2_probe.ipynb` plus launcher `kaggle/execute_gemma_key2_probe.py` for smoke-testing `GOOGLE_API_KEY2` via the same encrypted split-datasets flow used by Telegram Monitoring and `/3di`; the launcher can load an extra env file, push the kernel, download `output.json`, and avoid printing the secret.
- **Docs / Backlog Event Static Pages**: added a canonical backlog analysis for migrating public event pages from Telegraph to static HTML on a project-owned domain (Yandex S3/Object Storage direction), including research TODO for real event/source data, SEO/GEO requirements, and a linked excursions future-domain/bucket track.
- **Ops / Location Repair**: added `scripts/fix_molodezhny_locations.py` for the targeted prod backfill of youth-center events that were stored with `city='МОЛОДЕЖНЫЙ'`, with optional Telegraph rebuild after the DB fix.
- **Location Reference / Aliases**: added `docs/reference/location-aliases.md` for data-driven venue aliases and typo handling on top of `docs/reference/locations.md`.

### Fixed (continued)
- **CrumpleVideo / Exact Scheduled Same-Day Override**: production now has a date-scoped startup override for the exact `_run_scheduled_video_tomorrow` path via `V_TOMORROW_FORCE_RUN_LOCAL_DATE` + `V_TOMORROW_FORCE_RUN_TOKEN`; with `V_TOMORROW_FORCE_RESET_RENDERING=1` it can first clear a wrong blocking `RENDERING` session, so same-day validation no longer depends on waiting until tomorrow’s slot.
- **CrumpleVideo / Scheduled Tomorrow Canonical Env Guard**: when `ENABLE_V_TOMORROW_SCHEDULED=1` is enabled, the scheduler now resolves timing/timezone/profile only from `V_TOMORROW_*`; legacy `V_TEST_TOMORROW_*` remain backward-compatible only for older env sets that still use the legacy enable flag, so a stale test slot can no longer silently drag production `/v tomorrow` back to the old time.
- **CrumpleVideo / Kaggle Timeout**: raised the default `/v` Kaggle timeout from `150` to `225` minutes, so long renders have enough headroom to finish the mp4 and complete the output-download path instead of timing out just before the final fetch.
- **LLM Gateway / Default Key Scoping**: `GoogleAIClient` now scopes `google_ai_reserve` to the client’s `default_env_var_name` when the caller does not provide explicit `candidate_key_ids`, so generic bot flows like `smart_update`, `event_parse`, and VK auto-import cannot silently reserve guide-only `GOOGLE_API_KEY2` just because its metadata row exists in `google_ai_api_keys`.
- **Guide Excursions / Kaggle Session Boundary Guard**: guide Kaggle monitoring now fails closed unless it uses `TELEGRAM_AUTH_BUNDLE_S22`; silent fallback or manual override to `TELEGRAM_AUTH_BUNDLE_E2E` is blocked unless `GUIDE_MONITORING_ALLOW_NON_S22_AUTH=1` is explicitly set for an аварийный override.
- **Guide Excursions / Fixed KEY2 Server-Side Gateway**: server-side guide Gemma consumers (`enrich`, `dedup`, `digest_writer`) now resolve `candidate_key_ids` from `google_ai_api_keys.env_var_name`, prefer `GOOGLE_API_KEY2` / `GOOGLE_API_KEY_2` as the fixed guide key, and pass that fixed-key choice into `google_ai_reserve` instead of silently reserving the generic `GOOGLE_API_KEY` pool on the bot side.
- **Guide Excursions / Digest Publish TPM Budgeting**: guide digest publication now splits `Lollipop Trails` batches more aggressively and is willing to wait through several explicit provider `retry after ... ms` hints within a bounded window, so live preview/publish is less likely to die right after a heavy scan while still keeping the full fact-first semantic surface.
- **Guide Excursions / Prompt Family Split**: guide Kaggle extraction no longer relies on one oversized universal extraction prompt for announce/status/template posts; the notebook now routes posts through narrower `trail_scout.announce_extract_tier1.v1`, `trail_scout.status_claim_extract.v1`, `trail_scout.template_extract.v1`, and `route_weaver.enrich.v1` passes so TPM mitigation comes from stage decomposition rather than silently dropping semantics.
- **Guide Excursions / Public Line Authoring**: guide digest cards now keep the channel line separate from `Гид`, prefer Gemma-derived `guide_profile.guide_line`, let Gemma normalize human-facing `price/route/audience-region` lines from materialized facts, and stop leaking raw shell text like `500/300 руб взрослые/дети,пенсионеры` into the public digest.
- **Guide Excursions / Booking + Organizer Shells**: guide digest cards now prefer one best booking endpoint with mobile-phone priority for `tel:` contacts, can render `🏢 Организатор` instead of falsely labeling an operator as `Гид`, and the future inventory view shows a separately clickable source-post URL.
- **Guide Excursions / Organizer Brand + Phone Links**: when an operator-like `guide_line` is demoted, digest cards now prefer the grounded organizer brand (`marketing_name` / source title) instead of a verbose operator bio, and lone phone-only booking facts are rendered as clickable `tel:` links even if upstream did not materialize `booking_url`.
- **Guide Excursions / Telegram Phone UX**: phone-only booking lines now render as plain compact numbers like `+79217101161` instead of HTML `tel:` anchors, because Telegram makes the compact number tappable more reliably in digest messages.
- **Guide Excursions / Raw Price Copy Guardrail**: public guide cards now hide slashy source-price copy when Gemma did not produce a clean `price_line`, instead of republishing raw shell text that only looks LLM-authored on narrow fixtures.
- **Guide Excursions / Digest Window Coverage**: the default `new_occurrences` digest horizon is now `45` days instead of `30`, so near-future excursions slightly beyond the monthly cutoff do not disappear from operator preview/publication by default.
- **Guide Excursions / Digest Card Clarity**: guide cards now render explicit `Гид` and `Локация` lines when facts are available, expose regional fit from materialized locals/tourists/mixed classification, suppress junk placeholders like `одна дата`, and normalize bare `t.me/...` booking targets to clean clickable links.
- **Guide Excursions / Public Region-Fit Line**: the regional-audience line is now rendered as a standalone house-line (`🏠 ...`) instead of the awkward `Кому больше:` label, while Gemma is prompted to describe local-vs-tourist fit without duplicating the separate `👥 Кому подойдёт` audience row.
- **Guide Excursions / Public Location Aliases**: guide digest cards now render `🏙 Локация` instead of `🏙 Город` and pass place names through a guide-specific alias table (`docs/reference/guide-place-aliases.md`), so historical names like `Роминта` can surface as a clearer modern public label.
- **Guide Excursions / Card Separation**: guide digest messages now insert a blank line plus a horizontal divider between cards, making long Telegram digests easier to scan.
- **Guide Excursions / Media Diversification**: when several digest cards come from one multi-announce Telegram post, guide media selection now rotates through distinct `media_refs` for that post instead of repeating the same first image across multiple cards.
- **Guide Excursions / Album Media Backfill**: album selection now keeps scanning later digest rows until it fills the available media pack, instead of stopping early when some of the first cards have no usable media.
- **Guide Excursions / Single Source-Post Tap Target**: guide cards now keep the source-post link only on the title and no longer render a duplicate `🔗 Анонс: исходный пост` line in the body.
- **Guide Excursions / Co-Guide Public Identity Resolution**: preview/publish now perform a lightweight public Telegram username resolution for co-guides mentioned in the source prose, allowing plural `👥 Гиды: ...` lines and correcting partial names like `Анна Туз` to the public profile name `Анастасия Туз` when occurrence facts already point to the same person.
- **Guide Excursions / Guide Alias Collapse**: guide preview now also collapses `marketing_name` / username aliases to the canonical public profile name when they refer to the same person (`Amber Fringilla` -> `Юлия Гришанова`), so one guide does not appear as a fake plural pair.
- **Guide Excursions / Lead Emoji From Gemma**: guide digest writer can now return a grounded thematic title emoji (`🐦`, `🏛️`, `🌲`, etc.) so title accents come from Gemma rather than only from deterministic popularity markers.
- **Guide Excursions / Terminology Policy**: guide digest writer now explicitly preserves grounded `прогулка` vs `экскурсия` wording from source titles/facts and prefers neutral nouns like `маршрут` or `выход` when the format is ambiguous, instead of mixing both terms inside one card.
- **Guide Excursions / Audience-Fit Anti-Repeat**: digest writer now rejects blurbs that repeat the separate local-vs-tourist fit line inside `🧭`, so region-fit stays in the dedicated `🏠` row instead of echoing twice in one card.
- **Guide Excursions / Main-Hook Term Guardrail**: occurrence enrichment now asks Gemma to preserve the dominant `прогулка` vs `экскурсия` term already at `main_hook` stage and prefers noun-phrase hooks over generic sentence shells like `Экскурсия раскрывает...`.
- **Guide Excursions / Region-Fit Score Materialization**: server-side region-fit enrichment now normalizes Gemma's occasional compact `0..10` audience scores into percent-style `0..100`, so `locals/tourists/mixed` facts remain visible in admin surfaces and digest shells instead of degrading into near-zero confidence.
- **Guide Excursions / Enrich TPM Retry**: guide occurrence enrichment now keeps smaller default Gemma batches and retries once on explicit provider `retry after ... ms` hints, so the second enrich pass (`audience_region_fit`) is less likely to disappear after a successful `main_hook` call on the same live run.
- **Guide Excursions / Digest Writer TPM Retry**: `Lollipop Trails` digest batch writing now also retries once on explicit provider `retry after ... ms` hints and uses smaller default batches, reducing live preview/publish fallbacks to stale seed blurbs right after a heavy scan.
- **Guide Excursions / Kaggle Source Reconnects**: guide Kaggle monitoring now reconnects the Telethon client between sources when needed and retries Gemma calls on explicit `retry after ... ms`, reducing clean-run partials where later sources disappeared with `Cannot send requests while disconnected` or short TPM spikes.
- **Guide Excursions / Template Rollup Preservation**: rebuilding `GuideTemplate.facts_rollup_json` no longer discards existing template-hint facts like route anchors; occurrence-derived cities/routes/hooks are now merged into the rollup instead of overwriting it.
- **Guide Excursions / Digest Eligibility Guardrail**: guide import/runtime now fail-closed on undated, cancelled, and private occurrences, but fact-rich `limited` announcements with a real future date can be promoted to `digest_eligible=true` so public digests do not silently drop grounded upcoming excursions like `@excursions_profitour/863`.
- **Guide Excursions / LLM Boundary Enforcement**: the emergency local guide parser no longer heuristically materializes semantic rich fields like `duration_text`, `route_summary`, or `group_format`; those facts remain Gemma-owned on the canonical Kaggle extraction path, while deterministic code is limited to structural split, operational extraction, and safety guardrails.
- **Guide Excursions / Fresh Mass Rerun Validation**: a clean 16 March 2026 Kaggle rerun on a fresh guide DB (`run_id=8a01ff760d1e`) validated the current fact-first path across `10` sources with `36` scanned posts, `21` successful Gemma extractions, `10` created occurrences, and a published `7`-card digest after runtime dedup, confirming the flow is not limited to one hardcoded guide/sample.
- **Guide Excursions / Prompt Boundary Cleanup**: guide Kaggle screening now classifies the whole post without seeing pre-split `occurrence_blocks`, `base_region_fit` is requested from Gemma at screen time instead of being left to downstream heuristics, and notebook import no longer silently substitutes `digest_blurb` from `summary_one_liner`.
- **Guide Excursions / Multi-Occurrence Fact Shell**: guide Kaggle extraction now passes explicit `occurrence_blocks` into Gemma, rescues uncovered multi-announce blocks one-by-one, normalizes list-like payload fields to avoid broken outputs like `Н, е, о`, rejects generic out-of-region travel calendars such as `twometerguide/2761`, and materializes richer fact-pack fields (`duration_text`, `route_summary`, `group_format`) that the digest now renders as clean `Кому подойдёт / Формат / Что в маршруте / Продолжительность / Место сбора` lines without placeholder noise.
- **Guide Excursions / Kaggle Recovery Parity**: guide monitoring now registers canonical kernel runs in the shared `kaggle_registry`, recovers completed `guide_monitoring` kernels through the common `kaggle_recovery` scheduler after bot restarts, and re-imports `guide_excursions_results.json` into a fresh `ops_run` instead of silently losing finished Kaggle work.
- **Guide Excursions / Kaggle Polling Resilience**: guide polling now matches Telegram Monitoring more closely by tolerating transient Kaggle API SSL/network errors during status checks and still validating `run_id` on downloaded output before import, reducing false failures and stale-result imports on the canonical kernel.
- **Guide Excursions / Kaggle LLM Gateway Enforcement**: guide Kaggle extraction no longer calls Gemma directly via the raw SDK; the notebook now ships shared `google_ai` code inside the pushed kernel like production Telegram Monitoring, keeps secrets split into the canonical `cipher + key` datasets, uses `GoogleAIClient` with Supabase-backed reserve/finalize flow, routes guide traffic through `GOOGLE_API_KEY2` + `GOOGLE_API_LOCALNAME2`, logs the active gateway/consumer path in Kaggle output, and marks rate-limit/timeout deferrals explicitly instead of silently hanging.
- **Guide Excursions / Kaggle Live Logs**: `GuideExcursionsMonitor` now ships as a notebook kernel entrypoint that delegates to the same Python fact-first runner, aligning guide executions with Telegram Monitoring so Kaggle UI log streaming is easier to observe during live runs.
- **Guide Excursions / Canonical Kaggle Notebook Guard**: guide monitoring now verifies after `kernels_push` that the canonical Kaggle kernel still resolves as a notebook (`kernel_type=notebook`, notebook `code_file`) and fails fast with an actionable error if the slug regresses back to a script kernel, instead of looping on stale output from a non-notebook runtime.
- **Guide Excursions / Embedded Google AI In Notebook**: the generated `GuideExcursionsMonitor` notebook now embeds the shared `google_ai` package into notebook cells instead of relying on sibling kernel files that Kaggle notebook runtimes do not expose, eliminating repeated 120-second repo-bundle waits and the Telethon session corruption they caused during live guide scans.
- **Guide Excursions / Live E2E Window**: Behave manual E2E now caps guide full-scan defaults to a 7-day / 25-post horizon unless explicitly overridden, so live verification stays fast and operator-readable instead of replaying the full 21-day production window.
- **Guide Excursions / Notebook Build Source Of Truth**: guide Kaggle pushes now materialize the notebook directly from `guide_excursions_monitor.py`, so the notebook runtime no longer fails trying to find a sibling script file that Kaggle does not expose at execution time.
- **Guide Excursions / E2E No Hidden Local Fallback**: live behave runs now set `GUIDE_EXCURSIONS_LOCAL_FALLBACK_ENABLED=0`, so a broken Kaggle/Gemma path fails loudly instead of being masked by `transport=local_fallback`.
- **Guide Excursions / LLM Visibility**: guide Kaggle output and admin run reports now surface `llm_ok / llm_deferred / llm_error` counts, so operators can verify how many posts actually reached Gemma and whether limiter deferrals happened during the run.
- **Guide Excursions / Isolated Kaggle Smoke Slug**: manual guide-monitoring runs can now override the pushed kernel slug via `GUIDE_MONITORING_KERNEL_SLUG`, which helps live E2E/smoke runs avoid collisions with an already-running shared guide kernel without changing the canonical production path.
- **Guide Excursions / Semantic Updated-At**: marking guide occurrences as published in a digest no longer mutates `guide_occurrence.updated_at`, so “recently updated” admin/report views reflect source/import changes instead of digest bookkeeping.
- **Guide Excursions / Digest Coverage + Compact Caption**: `new_occurrences` now marks as published only the cards that actually reached the digest and their dedup-cluster siblings, so editorial-suppressed light/full findings can still surface after later enrichment instead of disappearing prematurely; when a media digest fits into a single safe caption (`<=1000` chars), publish/backfill now sends it as one album message without a separate text post.
- **Smart Update / Telegraph Text Escapes**: public event descriptions and Telegraph rendering now unescape leaked JSON-style control sequences (`\n`, `\r`, `\t`, `\"`), so pages no longer show literal backslashes/newline markers inside the narrative body.
- **Smart Update / Implicit-Year Dates**: missing-year dates are now resolved around the source publish date with a recent-past window, preventing bogus next-year imports like March 2027 pages from posts published in March 2026 while still rolling genuinely far-past mentions into the next season.
- **Guide Excursions / Kaggle Gemma JSON Mode**: the guide Kaggle monitor no longer requests unsupported JSON mode from `models/gemma-3-27b-it` in the legacy `google.generativeai` SDK, fixing live `InvalidArgument: JSON mode is not enabled` failures that previously turned guide runs into `partial=true` with zero imported occurrences.
- **Guide Excursions / Live Claim Shapes**: server-side guide import now normalizes live Gemma `fact_claims` payloads that use `fact_type` and `claim_text`, so occurrence-level `GuideFactClaim` rows survive import and `/guide_facts` shows real per-occurrence claims instead of only template/profile hints.
- **Guide Excursions / Gemma Extraction Contract**: guide Kaggle Tier-1 extraction now accepts valid bare-array Gemma JSON for `occurrences`, keeps the prompt on explicit object-wrapper output, and normalizes bare textual fact claims (`fact`) into stored `GuideFactClaim` rows instead of silently dropping them during import.
- **Guide Excursions / Kaggle Prompt Budget**: guide announce extraction now uses a more compact `occurrence_blocks`-first payload and lower output-token budgets, which removed live `llm_deferred_rate_limit:tpm` noise on the full 10-source E2E run while keeping the fact-first Gemma path intact.
- **Guide Excursions / Past Occurrence Guard**: guide imports now skip already finished occurrences in the MVP path instead of storing stale rows that should never become digest candidates.
- **Bot Startup / Recent Imports**: Removed a duplicate `recent_imports_router` registration in `create_app()`, which crashed the production webhook process during startup and made the bot stop responding to commands.
- **Runtime Health / Fly Auto-Recovery**: `/healthz` now validates startup readiness, runtime heartbeat freshness, required background tasks, bot-session openness, and a live SQLite ping instead of returning a blind static `ok`, so Fly can mark “HTTP alive but Telegram/scheduler broken” instances unhealthy and recycle them automatically.
- **Smart Update / Address-Based Venue Rescue**: deterministic shortlist/match now keeps exact-title cross-source candidates together when venue names differ only as short alias vs official long form but the normalized `location_address` matches, preventing live duplicates like the same Gusev museum show imported from Telegram and VK into separate events.
- **VK Auto Queue / Stale Legacy Statuses**: stale `vk_inbox.status='importing'` rows are now requeued to `pending` together with stale `locked` rows, so legacy interrupted imports do not disappear from the modern auto-import scheduler.
- **Telegram Monitoring / Multi-event Poster Fallback**: when a multi-event Telegram post arrives without `posters[]` from upstream, server-side public-page fallback now scrapes the post images from `t.me/s/...`, reuses image-only photos across all split events, and still applies OCR-based filtering when the scraped posters contain readable event text.
- **Add Event Watcher / Stall Guard**: `_watch_add_event_worker()` now updates `_ADD_EVENT_LAST_DEQUEUE_TS` through the intended module-level state instead of crashing with `UnboundLocalError`, so the queue watcher can keep restarting a stalled add-event worker instead of failing its own health check.

### Changed
- **Docs / MobileFeed Final Timing + Quality Contract**: the canonical `Мобильная лента` requirement docs now replace the old `~1.7-1.9s` / `<2.0s` intro target with a clean-render `~3.2-3.4s` target, lock the strongest early music accent to the end of the late `0.9 -> 1.0` zoom tail / start of the upward move, and explicitly reject draft-level phone/ribbon noise for the final pass.
- **CrumpleVideo / MobileFeed Clean Render Path**: the current `intro + scene1` renderer now uses a longer late-tail handoff, higher-quality Cycles settings, denoising/adaptive sampling hooks, stronger contact shadowing, and a dedicated final artifact directory instead of the old short low-budget approval timing.
- **CrumpleVideo / MobileFeed Screen CTA Handoff Contract**: the current `Мобильная лента` preview/approval path no longer carries phone CTA planes through the 3D-to-2D cut; the labels now stay pinned to the phone screen while visible and fade there before the cut, removing the previous cross-cut repositioning jitter.
- **Docs / Popular Review MobileFeed Requirement Gate**: the canonical `popular_review` backlog spec and design brief now record `Мобильная лента` / `MobileFeed Intro` as the active next intro concept, with a strict local shot reference, phone+ribbon scene contract, center-led handoff into `video_afisha`, multi-level CTA architecture, and an explicit requirements-confirmation gate separating confirmed requirements from remaining open decisions.
- **Docs / Popular Review MobileFeed CTA Timing Rule**: the `Мобильная лента` brief now requires at least one CTA layer to carry the real temporal signal of the selected payload (`date / range / period / month-cluster` as appropriate), and phone-asset sourcing is explicitly non-blocking: if a premium mockup is unavailable, the concept proceeds with the best compatible free fallback while preserving the same shot grammar.
- **Docs / Popular Review MobileFeed Confirmed Phone Asset**: the `Мобильная лента` canon now records the user-provided local `iPhone 16 Pro Max` archive (`docs/reference/iphone-16-pro-max.zip`) as the primary implementation asset, so the next pass starts from a confirmed FBX+textures source instead of continuing the open-ended external asset search.
- **CrumpleVideo / MobileFeed On-Screen CTA Routing**: the current `Мобильная лента` draft now treats the phone surface as a real CTA layer, keeping `ПОПУЛЯРНОЕ` above the poster and moving the lower on-screen support to a payload-driven temporal line (`6 • 7 • 8 • 9 • 10 • 12` for the current sparse-April example) instead of a generic count-only footer.
- **CrumpleVideo / MobileFeed Draft Handoff Cleanup**: the low-sample intro preview now pushes the on-screen phone labels off the surface before the final beat, strengthens ribbon clearance above the phone shell/desk by extruding thickness away from collision surfaces, uses a matched hard cut on the late zoom tail instead of a muddy dissolve, and keeps the approval preview running through the first 2D continuation beats.
- **CrumpleVideo / MobileFeed Screen-Locked CTA + Smooth Tonal Tail**: the current intro preview now keeps the on-screen CTA planes locked to the phone screen, delays the upper-label fade so it stays readable deeper into the zoom, and smooths the early 2D white-to-black background transition across the tail instead of stepping abruptly into black.
- **CrumpleVideo / MobileFeed Payload CTA Routing + Cross-Cut Dissolve**: the phone UI layer now uses a payload-shaped CTA stack (`N популярных событий + period` above the poster, city cluster below it), removes the separate 3D-only label exit, and carries those labels through the matched cut so they dissolve during the early 2D tonal handoff instead of disappearing as an unrelated animation.
- **CrumpleVideo / Scheduled Tomorrow Slot**: the canonical automatic `/v` slot is now production-first (`ENABLE_V_TOMORROW_SCHEDULED`) with a default `16:00 Europe/Kaliningrad` start and legacy `V_TEST_TOMORROW_*` compatibility, so a worst-case `225` minute render plus story fanout still fits before the evening audience window and before the `20:10` guide full scan.
- **Scheduler / Morning Heavy Jobs**: moved the default scheduled morning `/3di` slot to `07:15 Europe/Kaliningrad` (`THREEDI_TIMES_LOCAL=07:15,15:15,17:15`) and aligned Fly production cron from the legacy `SOURCE_PARSING_TIME_LOCAL=02:15` / `THREEDI_TIMES_LOCAL=03:15,15:15` to `04:30` / `07:15,15:15`, so nightly `/parse` gets a larger head start and scheduled `/3di` is less likely to skip on the shared heavy-job guard.
- **Guide Excursions Monitoring / Live E2E Coverage**: the canonical `guide_excursions` live scenario now walks the full operator path from `/start` and Kaggle scan to `/guide_report`, `/guide_runs`, `/guide_recent_changes`, `/guide_events`, and `/guide_facts`/`/guide_log` on multiple control excursions before publishing the digest to `@keniggpt`.
- **Guide Excursions Monitoring / E2E LLM Counters**: the live `guide_excursions` scenario now also asserts completion/report LLM counters (`LLM ok/deferred/error`, `llm_ok`, `llm_deferred`) so the Telegram UI run proves actual Gemma activity, not just occurrence import side effects.
- **Guide Excursions Monitoring / Full-Run E2E Timeout**: guide live E2E now treats `Мониторинг экскурсий завершён` as a dedicated long-running Kaggle operation with its own generous timeout envs (`E2E_GUIDE_MONITOR_TIMEOUT_SEC`, `E2E_GUIDE_MONITOR_POLL_SEC`) instead of the generic 5-minute fallback.
- **Guide Excursions Monitoring / Success-Only E2E Completion**: the live guide scenario now waits specifically for `✅ Мониторинг экскурсий завершён` and requires `/guide_report ... status=success`, so `⚠️ ... завершён с ошибками` no longer passes as a false-positive completion.
- **Guide Excursions Monitoring / Publish Order E2E**: the live guide scenario now validates the real Telegram publish order by checking the new media album before the new digest text message, avoiding false negatives when `@keniggpt` receives the album first and the text summary second.
- **Guide Excursions Monitoring / Short Daily Horizon**: guide defaults are now tuned for real daily monitoring (`GUIDE_DAYS_BACK_FULL=5`, `GUIDE_DAYS_BACK_LIGHT=3`), and live E2E uses the same short horizon instead of replaying a week-plus tail by default.
- **Guide Excursions / Bootstrap Horizon**: the first full guide scan on an empty DB now automatically widens post lookback to `GUIDE_DAYS_BACK_BOOTSTRAP=14`, while warmed-up daily/full runs still use the short `GUIDE_DAYS_BACK_FULL=5` window so bootstrap digests do not miss still-relevant older announcement posts.
- **Guide Excursions / Operator Identity Guardrail**: digest rendering now demotes operator-like `guide_line` values back to `🏢 Организатор` for excursion operators and aggregators instead of publishing organization copy under the personal `Гид` label.
- **Guide Excursions Monitoring / Operator UX**: manual `/guide_excursions` scans now surface the detailed run report directly in Telegram after completion, expose quick actions for the latest run/recent runs, and point preview operators to both `/guide_facts <id>` and `/guide_log <id>` for fact-first verification before publish.
- **General Stats / Guide Excursions**: `/general_stats` now shows guide `occurrences_updated`, current `occurrences_future_now`, and `templates_total` in addition to sources/posts/digest counters and guide-monitoring runs.
- **Guide Excursions Monitoring / Runtime Boundary**: guide monitoring now prefers a guide-specific Kaggle/Gemma extraction path, imports fact packs into `GuideProfile / GuideTemplate / GuideOccurrence / GuideFactClaim`, grounds digest/editorial on those fact packs, and keeps the old local Telethon scan only as an explicit emergency fallback.
- **Guide Excursions Monitoring / Live UI & E2E**: manual `/guide_excursions` scans now expose the transport path in Telegram UI (`transport=kaggle` on the canonical path) and previews point operators to `/guide_facts <id>` for fact-level verification before publish.
- **Qtickets / Source Parsing**: parser-backed `/parse` events now send structured site facts (`date`, `time`, `venue`, `ticket status`, `prices`, `url`) into the LLM draft builder before Smart Update, preventing mass downstream failures on sparse Qtickets descriptions while keeping the Qtickets Playwright parser itself unchanged.
- **Guide Excursions Monitoring / Runtime Path**: current MVP runtime now uses a pragmatic local Telethon scan/import path with Bot API publication, keeps guide data out of the regular `event` surfaces, and falls back to Telethon media download when Bot API cannot forward media from public source channels into the digest bundle.
- **Guide Excursions Monitoring / Manual UI & E2E**: manual scan completion now assumes a follow-up action menu for `preview/publish`, while live guide-monitoring E2E explicitly requires that the local bot be the only `getUpdates` consumer on the token; otherwise command replies may come from an external runtime with stale DB state.
- **Guide Excursions Monitoring / Digest Links**: guide digest cards now keep the excursion title linked to the concrete source post, leave the channel line as plain text to avoid adjacent tap-targets, and still render booking links as clickable anchors.
- **Guide Excursions Monitoring / Digest Dedup**: live guide digests now run `Route Matchmaker v1` before render/publish, suppress same-occurrence teaser/update duplicates (including live cases like `ruin_keepers` same-day teaser chains and `alev701` schedule-vs-departure `Восток-2`), and mark suppressed member rows as covered so they do not reappear in the next “new excursions” digest.
- **Docs / Guide Excursions Monitoring**: guide-monitoring backlog docs now explicitly fix the execution boundary as `Kaggle notebook -> server import -> digest publish`, require maximum reuse of the existing Telegram Monitoring stack (`TelegramMonitor` notebook, service/handlers/split-secrets flow), integrate the live `Opus` audit into the canonical design, split the LLM layer into Kaggle `Tier 1` extraction plus server-side `status_bind/enrich/digest_batch`, formalize `title_normalized` / `rescheduled_from_id` / partial transport contracts, tighten digest split rules and media-bridge cleanup, extend the frozen eval pack with harder real-world guide cases, and lock the MVP rule that past occurrences are not stored while deferring booking-click tracking to a later dedicated layer.
- **Telegraph Month Pages / Exhibitions**: months with more than `10` ongoing exhibitions (`MONTH_EXHIBITIONS_PAGE_THRESHOLD`) now publish a dedicated Telegraph page for `Постоянные выставки <месяца>` and link to it from the footer of the main month page; public exhibition lists also display-dedupe existing long-running duplicate rows instead of repeating them verbatim.
- **CrumpleVideo / `/v`**: quick tomorrow flows now stop on a manual preflight instead of auto-starting Kaggle, the test cap is raised to `12` posters, the selection UI shows the active render limit and blocks over-limit launches, and the CrumpleVideo notebook holds each poster slightly longer before transitioning.
- **Preview 3D / Current Month Alignment**: `/3di` missing-only runs for the current month now use the same future-only window as the public month page (`date >= today`), so batch renders stop burning Kaggle time on already finished dates that can no longer appear on the current month Telegraph page.
- **Preview 3D / Kaggle Preflight**: before pushing `payload.json` to Kaggle, `/3di` now probes source `photo_urls`, prunes explicitly dead `4xx` images, and skips events whose surviving image set no longer satisfies the selected mode, instead of discovering those dead inputs only after a full Blender run.
- **Post Metrics / Popular Posts**: `/popular_posts` now hides posts that are linked only to already finished events; the report keeps only events scheduled for today or later, while multi-day events remain visible through `end_date`.
- **VK Auto Queue / Scheduler Cadence**: default scheduled VK auto-import now runs in smaller, more frequent batches (`06:15,10:15,12:00,18:30` Europe/Kaliningrad with `VK_AUTO_IMPORT_LIMIT=15`) so one skipped heavy-job window is less likely to leave a full-day backlog while staying away from the `08:00` daily announcement and late-evening monitoring windows.
- **Smart Update / Telegram Group Authors**: Telegram `group/supergroup` event posts authored by a user account now fall back to the post author as the contact link (`https://t.me/<username>` or `tg://user?id=<id>`) when no explicit ticket/registration link is found and the post does not expose phone/email booking contacts; the same release also restores the intended narrow Stage 04 deterministic rescues for same-post long-run updates, ticket/source-text bridges, `Bar/Бар` venue normalization, and city-noise repost matches.
- **Preview 3D / Month Picker**: `/3di` month selection now queues only events in the chosen month that are still missing `preview_3d_url`; the menu text explicitly marks month mode as missing-only, while full current-month regeneration remains a separate explicit action.
- **Preview 3D / Month Batch Size**: `/3di` month mode now opens a second step with batch-size options (`25`, `50`, `100`, `all`) before starting Kaggle, so heavy months can be rendered in smaller missing-only chunks instead of one oversized run.
- **Post Metrics / Popular Posts**: `/popular_posts` now includes posts that are strictly above the per-source median on `views` or `likes` (not only on both), improving sparse-result windows while keeping the same diagnostic breakdown for `views/likes/оба`.
- **Post Metrics / Popular Posts 7-Day Window**: `/popular_posts` now adds a `7 суток` block, prefers mature `age_day=6` snapshots with fallback to the latest available snapshot up to the target bucket (same fallback model now also used for the `3 суток` block), and explicitly reports when `POST_POPULARITY_MAX_AGE_DAY` / `TG_MONITORING_DAYS_BACK` are too low to accumulate true 7-day Telegram data.
- **Admin Reports / Recent Imports UI**: `/recent_imports` rows now start with `id`, then show a compact status icon (`✅` created, `🔄` updated), and only then the Telegraph-linked title, reducing visual noise in long source reports.
- **General Stats / Telegram Source Shares**: `/general_stats` now shows Telegram `events_created/events_updated` from `tg_monitoring` run logs and adds source-share coverage blocks for `vk` / `telegram` / `/parse` both for events touched in the report window and for the current active future inventory; shares are event-level coverage and may overlap for multisource events.
- **Smart Update / Fair Dates**: Default fallback `end_date = date + 1 month` now applies only to exhibitions; fairs without an explicit closing period stay single-day, preventing false ongoing fairs in `/v` and other date-based selections.
- **CrumpleVideo / `/v`**: Tomorrow-mode selection no longer treats fairs with inferred fallback `end_date` as ongoing multi-day events, and intro date range for confirmed long-running items now clamps to the selected target window instead of leaking the historical start date.

### Fixed
- **Telegram event medallions**: restricted ordinary venue-medallion alias matching to event location fields and repaired Afisha posts where description/festival text had added `kant-island` or `simfoniya-vetra` incorrectly.
- **VK Auto Queue / Crash Recovery + RAM Guard**: startup recovery now increments attempts only for `auto:*` locked rows and translates them to terminal `failed` after `VK_AUTO_IMPORT_RECOVERY_MAX_ATTEMPTS` instead of recycling the same crash-interrupted post forever; the queue also defaults to conservative row-by-row processing (`VK_AUTO_IMPORT_PREFETCH=0`) and caps live VK photo fetches via `VK_AUTO_IMPORT_MAX_PHOTOS=4` to reduce OOM pressure.
- **Media / Upload Diagnostics**: managed poster uploads no longer log successful Yandex/Supabase writes under misleading `CATBOX ...` summary labels; runtime logs now use `poster_upload ...` and `storage_msg=...`, so `storage_primary` is clearly visible as managed storage success instead of a Catbox incident.
- **CherryFlash / Live Runner No-Wait Guard**: `scripts/run_cherryflash_live.py` now rejects `--no-wait` because CherryFlash render startup continues in a background asyncio task after session creation; exiting the runner early created misleading local `RENDERING` sessions without any real visible Kaggle kernel run.
- **Scheduler / VK + Telegram Run Visibility**: scheduled `vk_auto_import` and `tg_monitoring` now create a bootstrap `ops_run` before resolving superadmin or entering the inner runner, reuse that same row inside the real run, and close it as `skipped/error` on bootstrap failures so false APScheduler fires no longer vanish without diagnostics.
- **Telegram Monitoring / Kaggle Recovery Grace Window**: `tg_monitoring` no longer drops recovery jobs immediately when Kaggle briefly reports `error/failed/cancelled` or when the local poll loop times out; recovery now keeps rechecking the kernel for a configurable grace window (`TG_MONITORING_RECOVERY_TERMINAL_GRACE_MINUTES`, default `360`) so late-written `telegram_results.json` can still be imported after the server already marked the scheduled run as failed.
- **VK Auto Queue / Historical Non-Event Prefilter**: long retrospective VK posts with rolled-forward historical dates in the text no longer bypass the conservative non-event prefilter just because `event_ts_hint` looks future-like; strong historical/info posts now skip before the LLM stage instead of repeatedly consuming queue slots and hitting `drafts_rate_limited`.
- **Smart Update / Tretyakov Venue Alias**: shared location-reference aliases now normalize `Третьяковская галерея` to `Филиал Третьяковской галереи, Парадная наб. 3, Калининград`, so VK/TG reposts can merge into existing Tretyakov parser events instead of creating duplicate rows under a shorter venue name.
- **Smart Update / Location Reference**: Smart Update now applies the canonical `docs/reference/locations.md` matcher to incoming `location_name/location_address` after the narrow hardcoded aliases and treats the matched venue city as authoritative, so noisy extractor outputs like `city='МОЛОДЕЖНЫЙ'` collapse back to the real Kaliningrad venue instead of creating a phantom city; the reference list now also includes `Клуб Спутник, Карташева 6, Калининград` and `М/К Сфера, Энгельса 9, Калининград`.
- **Qtickets / Source Parsing**: `source_parsing/qtickets.py` now accepts the current Kaggle `qtickets_events.json` contract (`date_raw`, `parsed_date`, `parsed_time`, `photos`, `ticket_price_min/max`, `ticket_status`) while remaining backward-compatible with the older legacy fields, preventing mass `missing_date` failures during `/parse`.
- **Telegram Monitoring / Location Canonicalization**: Telegram candidate building now normalizes `location_name/location_address/city` through the shared reference layer before Smart Update, so `/daily` no longer stores mixed venue spellings like `Bar Sovetov` vs `Бар Советов`; canonical aliases now also cover `Бар Советов` and typo variants of `Суспирия`.
- **Smart Update / Non-Event Guards**: VK/TG report/recap posts about already finished events now skip as `skipped_non_event:completed_event_report` when the text is in past tense (`приняли участие`, `встреча прошла`, `выразили благодарность`) and lacks concrete invite/registration/ticket signals, preventing Telegraph cards from being created for post-event reports; explicit continuation announcements such as `следующий показ будет ...`, `в следующий раз встречаемся ...`, and `вас вновь ждёт ...` are now exempt from this deterministic guard so hybrid `recap + future event` posts stay in the normal event pipeline.
- **Tools / Event Dedup Cleanup**: `scripts/inspect/dedup_event_duplicates.py` now repoints `vk_inbox.imported_event_id` and rewrites `event.linked_event_ids` during merges, so safe cleanup of legacy duplicate rows does not leave stale internal references after the dropped event is deleted.
- **Telegraph Pages / `/pages_rebuild`**: fixed a runtime `NameError` in the month/weekend rebuild helper path so production rebuilds can execute from the bot/runtime shell without crashing before weekend mapping is prepared.
- **CrumpleVideo / Poster Overlay**: Notebook overlay placement now scans the full poster for low-text zones, keeps fact-only overlays compact, and avoids styling the first line as a large title when the overlay only adds date/location facts.
- **General Stats / Parse Runs**: `/general_stats` now restores `/parse` `events_created/events_updated` from per-source `ops_run.details_json.sources` when older parse runs logged zero metrics, shows `updated=` in `/parse breakdown`, and `/parse` itself now writes run metrics from `stats_by_source` instead of chat-only added/updated lists.
- **Admin Reports**: Added `/recent_imports [hours]` superadmin report for events created or updated from `Telegram`, `VK`, and `/parse` over the last `N` hours (default `24`), with Telegraph-linked titles, dedupe by `event_id`, multi-message pagination, and `/a` routing for natural-language requests about recent source imports.
- **Smart Update / Matching**: Added a narrow `copy_post_ticket_same_day` deterministic rescue plus `city_noise_copy_post_shortlist` expansion for multi-event repost families, so same-date child events can still converge on existing rows when one source injects noisy `city/location_name` but the repost keeps the same ticket link and near-identical source text.
- Added `Smart Update ice-cream` `v2.16.1 iter3` dry-run duel artifacts with stricter anti-expansion guardrails, updated stage profiling, and new consultation synthesis for the `iter3` prompt-contract round.
### Fixed
- **Telegram event medallions**: restricted ordinary venue-medallion alias matching to event location fields and repaired Afisha posts where description/festival text had added `kant-island` or `simfoniya-vetra` incorrectly.
- **Telegram Monitoring / Exhibition Duplicates**: Telegram `default_location` no longer blindly overwrites an explicitly grounded off-site venue from the post text, and Smart Update now has an earlier deterministic `longrun exhibition exact-title` rescue for same-range exhibition reposts / multi-slot posts, preventing the live duplicate patterns seen on the March 2026 prod snapshot.
- **Telegraph Month Pages**: `/pages_rebuild` month splitting now also splits oversized `Постоянные выставки` tails across continuation pages (instead of forcing every exhibition onto the final page), and the splitter can fall back all the way to `no ICS + no details` before publishing.
- **Scheduler / Superadmin Chat Resolution**: scheduled and recovery admin reports now resolve the target chat from the registered superadmin in SQLite first, with `ADMIN_CHAT_ID` kept only as a legacy fallback; this removes the hidden dependency on a separate secret for `vk_auto_import`, `tg_monitoring`, `/parse`, `/3di` recovery, `general_stats`, and related scheduler notifications.
- **General Stats / VK Auto Queue Scheduler Visibility**: scheduled `vk_auto_import` attempts that are skipped before entering the main run (shared heavy-job guard, unresolved superadmin chat, missing bot) now write `ops_run.status='skipped'` with a reason, and `/general_stats` prints `trigger=...` plus skip diagnostics so manual and scheduled VK runs are no longer indistinguishable in the report.
- **Preview 3D / Raw Image Fallbacks**: month/weekend/festival pages in `show_3d_only` contexts no longer substitute `photo_urls[0]` for missing `preview_3d_url`, so `/3di` gaps stay visibly empty instead of silently degrading into ordinary event pictures.
- **Preview 3D / Ops Run Status**: `/3di` `ops_run.status` now reflects partial failures (`partial_success` / `error`) instead of marking every completed Kaggle session as plain `success` even when previews rendered only partially or not at all.
- **Add Event Worker / Runtime Health**: `_watch_add_event_worker` now updates the shared dequeue timestamp via the module-level global during stall recovery, preventing `UnboundLocalError` crashes that could leave `/healthz` red even though the worker restart path was supposed to self-heal.
- **Preview 3D / Kaggle Supabase Runtime Env**: `/3di` now ships both `SUPABASE_KEY` and `SUPABASE_SERVICE_KEY` plus `SUPABASE_BUCKET` and `SUPABASE_MEDIA_BUCKET` into the Kaggle runtime datasets, so preview uploads stay enabled across old/new notebook variants instead of rendering for minutes and then failing with Supabase env mismatch.
- **Runtime Health / Fly Auto-Recovery**: `/healthz` now validates startup readiness, runtime heartbeat freshness, required background tasks, bot-session openness, and a live SQLite ping instead of returning a blind static `ok`, so Fly can mark “HTTP alive but Telegram/scheduler broken” instances unhealthy and recycle them automatically.
- **Smart Update / Address-Based Venue Rescue**: deterministic shortlist/match now keeps exact-title cross-source candidates together when venue names differ only as short alias vs official long form but the normalized `location_address` matches, preventing live duplicates like the same Gusev museum show imported from Telegram and VK into separate events.
- **VK Auto Queue / Stale Legacy Statuses**: stale `vk_inbox.status='importing'` rows are now requeued to `pending` together with stale `locked` rows, so legacy interrupted imports do not disappear from the modern auto-import scheduler.
- **Telegram Monitoring / Multi-event Poster Fallback**: when a multi-event Telegram post arrives without `posters[]` from upstream, server-side public-page fallback now scrapes the post images from `t.me/s/...`, reuses image-only photos across all split events, and still applies OCR-based filtering when the scraped posters contain readable event text.
### Added
- **Smart Update / Gemma Event Copy V2.15.10 Screening Grounding Retune**: Added a focused screening-only harness (`artifacts/codex/experimental_pattern_screening_grounding_retune_v2_15_10_2026_03_08.py`) that splits `screening_card` downstream into sentence-level lead/plot/support steps, adds a Gemma grounding-audit gate for unsupported claims, publishes a canonical report for the two screening cases, and preserves a manual micro-contract follow-up showing that the remaining `2659` support facts can be recovered without world-knowledge drift.
- **Smart Update / Gemma Event Copy V2.15.9 Downstream Assembly Retune**: Added a downstream-only retune harness (`artifacts/codex/experimental_pattern_downstream_assembly_retune_v2_15_9_2026_03_08.py`) that reuses winning extraction outputs from `v2.15.8`, removes `plan_lead` as an LLM step, switches to deterministic routing plus strict `assemble_lead / assemble_body`, incorporates external `Opus` and `Gemini` guidance, and publishes a 6-event report showing where contract-based assembly improves lead discipline and where it still leaks unsupported world knowledge.
- **Smart Update / Gemma Event Copy V2.15.8 Atomic Shape Batch**: Added a new 6-event atomic batch harness (`artifacts/codex/experimental_pattern_atomic_shape_batch_v2_15_8_2026_03_08.py`) over `screening_card`, `party_theme_program`, and `exhibition_context_collection`, saved full per-step prompt/output traces, ran strict `Opus` and `Gemini` consultations for shape/downstream design, and published a canonical batch report that isolates the next bottleneck in `plan_lead -> generate_lead -> generate_body` after extraction starts transferring across multiple shapes.
- **Smart Update / Gemma Event Copy V2.15.7 Atomic Step Tuning**: Added a third atomic single-event tuning harness (`artifacts/codex/experimental_pattern_atomic_step_tuning_v2_15_7_2026_03_08.py`) for contrastive `program_rich` event `2734`, expanded the cycle to pre-generation preparation (`normalize_concept -> normalize_setlist -> normalize_performer -> normalize_stage -> plan_lead -> generate_lead -> generate_body -> repair`), added grounded rescue for dropped setlist/performer/stage facts, and published a canonical report showing local wins across all key steps with full `6/6` semantic slot coverage.
- **Smart Update / Gemma Event Copy V2.15.6 Atomic Step Tuning**: Added a second atomic single-event tuning harness (`artifacts/codex/experimental_pattern_atomic_step_tuning_v2_15_6_2026_03_08.py`) for contrastive event `2687` (`lecture_person`) that splits the Gemma flow into `normalize_cluster -> normalize_theme -> normalize_profiles -> plan_lead -> generate_lead -> generate_body -> repair`, evaluates each request with shape-specific fact-slot metrics, saves per-step prompt/output traces, and publishes a canonical transfer report showing that the atomic approach carries to a different event shape while keeping full slot coverage and removing forbidden lecture boilerplate.
- **Smart Update / Gemma Event Copy V2.15.5 Atomic Step Tuning**: Added an atomic single-event tuning harness (`artifacts/codex/experimental_pattern_atomic_step_tuning_v2_15_5_2026_03_08.py`) for event `2673` that splits the Gemma flow into `normalize_subject -> expand_agenda -> normalize_program -> plan_lead -> generate_lead -> generate_body -> repair`, evaluates each request with local event-core metrics, saves per-step prompt/output traces, and publishes a canonical report showing local wins on the pre-repair steps before any new batch dry-run.
- **Smart Update / Gemma Event Copy V2.15.3 Step Profiling**: Added a single-event step profiler harness (`artifacts/codex/experimental_pattern_step_profile_v2_15_3_2026_03_08.py`) that saves prompt, schema, input state, output, and diagnostics after each LLM call and major deterministic stage; ran it on event `2673` and added both the raw step-profile report and a canonical review localizing the current root cause to the `normalize -> planner -> generation` chain.
- **Smart Update / Gemma Event Copy V2.15.3 Dry-Run**: Added a thirteenth `2.15.x` experimental harness (`artifacts/codex/experimental_pattern_dryrun_v2_15_3_2026_03_08.py`), a docs-only `v2.15.3` prompt-context pack, comparative `baseline / v2.13 / v2.14 / v2.15.2 / v2.15.3` outputs, a compact `baseline vs v2.15.3` text-only comparison report, and a grounded `v2.15.3` review with explicit verdicts against baseline and `v2.15.2`.
- **Smart Update / Gemini V2.15.3 Text Consultation**: Added a self-contained `gemini-3.1-pro-preview` consultation over the real `baseline vs v2.15.3` texts, prompt context, and dry-run diagnostics, preserved the raw external report, and added a canonical review that accepts the strongest prose-quality signals while rejecting overly broad baseline verdicts and hard-ban overreach.
- **Smart Update / Gemma Event Copy V2.15.3 Design Brief**: Added a canonical `2.15.3` brief that narrows the next round to quote/epigraph discipline, deterministic format enforcement, project-case prose cleanup, and stronger planner semantics without changing the `LLM-first` core architecture.
- **Smart Update / Gemma Deep Research Impact**: Added a canonical analysis of the new Gemma deep-research materials, incorporated the later-saved Gemini research as an additional source, extracted only the practically relevant Gemma-specific carries, and folded the useful ones into the `2.15.2` design brief.
- **Smart Update / Opus V2.15.3 Prompt Pack**: Added a strict one-shot `claude-opus-4-6` consultation that produced a full Gemma prompt pack for `normalize_floor`, `shape_and_format_plan`, `generate_description`, and `targeted_repair`; preserved the raw JSON, extracted the prompt pack into a readable report, and added a canonical review that accepts the prompt-repack direction while rejecting literal over-acceptance of inconsistent fields and overly rigid style rules.
- **Smart Update / Gemma Event Copy V2.15.2 Dry-Run**: Added a sixteenth experimental Gemma event-copy harness (`artifacts/codex/experimental_pattern_dryrun_v2_15_2_2026_03_08.py`), a docs-only `v2.15.2` prompt-context pack, comparative `baseline / v2.13 / v2.14 / v2.15.2` outputs, and a grounded `v2.15.2` review that explicitly compares the new round against baseline, `v2.13`, and `v2.14`.
- **Smart Update / Gemini V2.15.2 Text Consultation**: Added a self-contained `gemini-3.1-pro-preview` consultation over the real `v2.15.2` texts, sources, facts, format plans, and prompt context, preserved the raw external report, and added a canonical review that accepts the quote/format blockers while rejecting overly broad deterministic or semantic rewrites.
- **Smart Update / Event Copy Recommendations Master Retrospective**: Added a single canonical knowledge-base document that consolidates the main `Opus` and `Gemini` recommendations across the whole Gemma event-copy cycle, phase by phase, with explicit notes on what later confirmed in dry-runs and what did not.
- **Smart Update / Event Copy V2.15.2 Opus Prompt Profiling**: Added a strict one-shot `claude-opus-4-6` prompt-profiling consultation for the `2.15.2` Gemma architecture, preserved the raw JSON and markdown report, and added a canonical review that accepts dynamic prompt assembly, quote-aware normalization, facts-backed repair, and a smaller structural planner while rejecting a blind removal of the planning layer.
- **Smart Update / Event Copy External Consultation Retrospective**: Added a canonical synthesis of the strongest recurring `Opus` and `Gemini` recommendations across the event-copy cycle, separating stable carries from repeated weak ideas and making them reusable for future `2.15.x` rounds.
- **Smart Update / Gemma Event Copy V2.15.2 Design Brief**: Added a canonical `2.15.2` brief that turns `v2.15` into an atomic Gemma-friendly multi-step prompt architecture (`normalize -> pattern/format plan -> generate -> validate -> narrow repair`) and explicitly separates scalable core steps from optional boosters.
- **Smart Update / Gemini V2.15 Text Consultation**: Added a real `gemini-3.1-pro-preview` consultation over the canonical `v2.15` design brief, preserved the raw external report in `artifacts/codex/reports/`, and added a canonical review that separates useful text-quality guidance from overly rule-heavy architecture advice.
- **Smart Update / Gemma Event Copy V2.15 Design Brief**: Added a canonical `v2.15` design brief that restores a scalable pattern-driven generation layer on top of `full-floor normalization`, keeps baseline wins like epigraphs and structured lists as safe modules, and separates scalable core architecture from optional quality boosters.
- **Smart Update / Gemma Event Copy Retrospective**: Added a canonical retrospective for `baseline -> v2.14` that fixes the stable requirements for event-copy quality, traces the anti-cliche / anti-template work across the whole cycle, and summarizes each architecture by text quality, failure modes, LLM-vs-deterministic balance, and scalability.
- **Smart Update / Gemma Event Copy V2.14 Dry-Run**: Added a fifteenth experimental Gemma event-copy harness (`artifacts/codex/experimental_pattern_dryrun_v2_14_2026_03_08.py`), a docs-only `v2.14` prompt-context pack, a grounded `v2.14` review with explicit verdicts against baseline and `v2.13`, and a full post-run competitive consultation cycle (`Opus -> Gemini`) with synthesis for the next `v2.15` subtraction release.
- **Smart Update / Gemma Event Copy V2.13 Dry-Run**: Added a fourteenth experimental Gemma event-copy harness (`artifacts/codex/experimental_pattern_dryrun_v2_13_2026_03_08.py`), a docs-only `v2.13` prompt-context pack, a grounded `v2.13` review with explicit verdicts against baseline and `v2.12`, and a full post-run competitive consultation cycle (`Opus -> Gemini`) with a new synthesis for the next `v2.14` iteration.
- **Smart Update / Gemma Event Copy V2.12 Dry-Run**: Added a thirteenth experimental Gemma event-copy harness (`artifacts/codex/experimental_pattern_dryrun_v2_12_2026_03_08.py`), a docs-only prompt-context pack for the new `full-floor normalization` architecture, a grounded `v2.12` review with explicit baseline-relative verdict, and a full post-run competitive consultation cycle (`Opus -> Gemini`) with synthesis for the next `v2.13` iteration.
- **Tools / Opus Wait Policy**: Clarified that in strict `Opus` consultations long runtime and silent `claude -p` execution are normal for heavy reasoning/context loads; fallback or retry now requires a preselected timeout policy and explicit process/JSON failure evidence.
- **Tools / Opus Anti-Duplicate Launch**: Clarified the Opus consultation workflow to require one staged brief, one canonical launch, explicit JSON validation before any retry, and self-contained context instead of relying on file-path lists in strict `--tools ""` mode.
- **Tools / Strict Opus Only**: Clarified the default Opus consultation mode for Claude CLI: use full model id `claude-opus-4-6`, disable tools via `--tools ""`, avoid `plan`, and verify that raw JSON `modelUsage` contains only `claude-opus-4-6`.
- **Tools / Opus Prompt Review**: Clarified that for Opus consultations the agent may optionally ask for prompt-quality review and concrete prompt revisions when the task is materially about LLM behavior or text quality, especially for Gemma.
- **Tools / Opus Alias**: Clarified in agent instructions and tool runbooks that `Opus` in user requests is the canonical shorthand for `Claude CLI` with `--model opus`.
- **Tools / Complex Consultation**: Added a canonical `docs/tools/complex-consultation.md` workflow for trigger phrase `комплексная консультация`: first `Opus`, then `Gemini 3.1 Pro` with the Opus report included, followed by agent-side verification and synthesis.
- **Tools / Claude CLI**: Added a canonical `docs/tools/claude-cli.md` runbook for local Claude consultations, `--model opus` headless usage, and verifying the resolved model via JSON `modelUsage`.
- **Tools / Gemini CLI**: Added a canonical `docs/tools/gemini-cli.md` runbook for local Gemini consultations, explicit model selection, and verifying the real responding model via Gemini session logs.
- **Smart Update / Identity Longrun**: Added an offline quality-first identity-resolution benchmark and report for duplicate-vs-merge analysis on a fresh production snapshot, including expanded gold cases, mined control pairs, pairwise Gemma triage, and rollout guidance.
- **Smart Update / Opus Consultation Toolkit**: Added a reproducible dry-run runbook (`docs/operations/smart-update-opus-dryrun.md`) and a bundling helper (`scripts/inspect/prepare_opus_consultation_bundle.py`) to extract source texts from prod snapshots + `telegram_results.json`, package case materials, and hand over verifiable artifacts for external LLM review.
- **Smart Update / Opus Sample Refresh**: Expanded the external-consultation casebook with 10 more production-snapshot cases covering same-source triple duplicates, recurring repertory pages, same-day double shows, generic-ticket false friends, and same-slot false-merge controls; refreshed the ready-to-send casepack/bundle and prompt package around stable `*_latest` artifacts.
- **Smart Update / Stage 04 Consensus Dry-Run**: Added a reproducible Stage 04 consensus dry-run script (`artifacts/codex/stage_04_consensus_dryrun.py`), latest artifacts, and Stage 04 Opus handoff materials to narrow the deterministic preprod candidate with three evidence-based local runs on top of the Stage 03 baseline.
- **Smart Update / Gemma Event Copy V2 Dry-Run**: Added a second experimental Gemma event-copy dry-run harness (`artifacts/codex/experimental_pattern_dryrun_v2_2026_03_07.py`) plus comparative `baseline / v1 / v2` outputs and review for prompt-quality calibration on real events.
- **Smart Update / Gemma Event Copy V2.1 Dry-Run**: Added a third experimental Gemma event-copy dry-run harness (`artifacts/codex/experimental_pattern_dryrun_v2_1_2026_03_07.py`), comparative `baseline / v1 / v2 / v2.1` outputs, a grounded failure review, and a new ready-to-send Opus consultation package for the `v2.1` regressions.
- **Smart Update / Gemma Event Copy V2.2 Dry-Run**: Added a subtractive `v2.2` experimental harness (`artifacts/codex/experimental_pattern_dryrun_v2_2_2026_03_07.py`), comparative `baseline / v1 / v2 / v2.1 / v2.2` outputs, a grounded review, and a new ready-to-send Opus consultation package focused on real text-quality evidence.
- **Smart Update / Gemma Event Copy V2.3 Dry-Run**: Added a fourth experimental Gemma event-copy dry-run harness (`artifacts/codex/experimental_pattern_dryrun_v2_3_2026_03_07.py`), comparative `baseline / v1 / v2 / v2.1 / v2.2 / v2.3` outputs with source texts and intermediate fact layers, a grounded `v2.3` review, and a Gemini-ready consultation package explicitly requesting concrete prompt-level revisions for Gemma.
- **Smart Update / Gemma Event Copy V2.4 Dry-Run**: Added a fifth experimental Gemma event-copy dry-run harness (`artifacts/codex/experimental_pattern_dryrun_v2_4_2026_03_07.py`), comparative `baseline / v1 / v2 / v2.1 / v2.2 / v2.3 / v2.4` outputs, a critical review of the Gemini `v2.3` consultation response, and a grounded `v2.4` review showing where the patch pack improved structure but regressed overall text quality.
- **Smart Update / Gemma Event Copy V2.5 Dry-Run**: Added a sixth experimental Gemma event-copy dry-run harness (`artifacts/codex/experimental_pattern_dryrun_v2_5_2026_03_07.py`), comparative `baseline / v1 / v2 / v2.1 / v2.2 / v2.3 / v2.4 / v2.5` outputs, a grounded `v2.5` review, and a full Gemini consultation package/response/review over the real dry-run evidence set.
- **Smart Update / Gemma Event Copy V2.6 Dry-Run**: Added a seventh experimental Gemma event-copy dry-run harness (`artifacts/codex/experimental_pattern_dryrun_v2_6_2026_03_07.py`), a pre-run Gemini hypothesis consultation/review, comparative `baseline / v1 / v2 / v2.1 / v2.2 / v2.3 / v2.4 / v2.5 / v2.6` outputs, a grounded `v2.6` review, and a full Gemini post-run consultation package/response/review focused on real text-quality evidence.
- **Smart Update / Gemma Event Copy V2.7 Dry-Run**: Added an eighth experimental Gemma event-copy dry-run harness (`artifacts/codex/experimental_pattern_dryrun_v2_7_2026_03_07.py`), a pre-run Gemini hypothesis consultation/review around safe-positive transformations, comparative `baseline / v1 / v2 / v2.1 / v2.2 / v2.3 / v2.4 / v2.5 / v2.6 / v2.7` outputs, a grounded failure review, and a full Gemini post-run failure-consultation package/response/review for the regression round.
- **Smart Update / Gemma Event Copy V2.8 Dry-Run**: Added a ninth experimental Gemma event-copy dry-run harness (`artifacts/codex/experimental_pattern_dryrun_v2_8_2026_03_07.py`), a pre-run Gemini hypothesis consultation/review, comparative `baseline / v1 / v2 / v2.1 / v2.2 / v2.3 / v2.4 / v2.5 / v2.6 / v2.7 / v2.8` outputs, a grounded `v2.8` review, a docs-only prompt context dump for external review, a full Gemini post-run consultation package/response/review, and a narrow Gemini sanitizer follow-up that identified the prompt-facing `Тема:` rewrite as part of the current runtime root cause map.
- **Smart Update / Gemma Event Copy V2.9 Dry-Run**: Added a tenth experimental Gemma event-copy dry-run harness (`artifacts/codex/experimental_pattern_dryrun_v2_9_2026_03_08.py`), a pre-run Gemini hypothesis consultation/review, a docs-only `v2.9` prompt-context pack, comparative `baseline / v1 / v2 / v2.1 / v2.2 / v2.3 / v2.4 / v2.5 / v2.6 / v2.7 / v2.8 / v2.9` outputs, a grounded `v2.9` review, and a full Gemini post-run consultation package/response/review focused on sanitizer bypass, dense fact shaping, and next-step prompt changes for Gemma.
- **Smart Update / Gemma Event Copy V2.10 Dry-Run**: Added an eleventh experimental Gemma event-copy dry-run harness (`artifacts/codex/experimental_pattern_dryrun_v2_10_2026_03_08.py`), a docs-only `v2.10` prompt-context pack, comparative `baseline / v1 / v2 / v2.1 / v2.2 / v2.3 / v2.4 / v2.5 / v2.6 / v2.7 / v2.8 / v2.9 / v2.10` outputs, a grounded `v2.10` review, and a full Gemini post-run consultation package/response/review focused on `list consolidation`, action-oriented hints, presentation-case nominalization, and anti-quote control.
- **Smart Update / Event Copy V2.11 Consultation + Dry-Run**: Added a cross-model `Opus -> Gemini` consultation review for the `v2.11` patch pack, a twelfth experimental Gemma event-copy dry-run harness (`artifacts/codex/experimental_pattern_dryrun_v2_11_2026_03_08.py`), comparative `baseline / v1 / v2 / v2.1 / v2.2 / v2.3 / v2.4 / v2.5 / v2.6 / v2.7 / v2.8 / v2.9 / v2.10 / v2.11` outputs, and a grounded `v2.11` review covering post-merge semantic dedup, anti-quote generation rules, scoped list consolidation, and clause-style nominalization.
- **Smart Update / Event Copy V2.12 Consultation Direction**: Added a new results-focused consultation brief, a strict `claude-opus-4-6` architecture consultation, a Gemini second opinion, and a synthesis report that reframes `v2.12` around shape-routed full-floor LLM normalization, deterministic cleanup, and baseline-relative success criteria instead of another single-pass extraction patch pack.

### Changed
- **Docs / MobileFeed Evergreen CTA Routing**: promoted the daily-mode CTA decision into canon so `popular_review` no longer defaults to month-locked outer headlines; the default stack is now an evergreen external promise (`ВЫБЕРИ СОБЫТИЕ`), inside-phone upper CTA (`ПОПУЛЯРНОЕ`), inside-phone lower count-driven CTA (`N АНОНСОВ`), and a separate payload-driven temporal layer.
- **Docs / MobileFeed Ribbon Mechanics Guardrails**: after preview regression feedback, the canonical `Мобильная лента` brief now explicitly forbids mirrored poster/text orientation, forbids ribbon penetration into the phone or desk, and reframes the material target as dense coated magazine stock with developable bending and limited twist instead of an elastic soft strip.
- **Docs / MobileFeed Intro Handoff + Story-Safe Contract**: tightened the canonical `Мобильная лента` requirements so the current implementation pass stops strictly at the first 2D-ready handoff poster, treats overlapping viewer-facing text as a defect, requires story-safe layout margins for CTA/date/city content, formalizes internal on-screen CTA layering above/below the poster, and upgrades the intro motion target to an easing-driven premium `~1.5s` push-in with credible glossy-paper ribbon behavior against the phone and desk surfaces.
- **Docs / MobileFeed Ribbon Fit Contract**: tightened the `Мобильная лента` canon so the poster ribbon now explicitly forbids poster cropping and visible per-poster borders/gutters, requires equal poster height with native-width preservation and flush edge-to-edge joins, and locks the ribbon scale to the second poster whose width must match the phone screen width at the `video_afisha` handoff zoom target.
- **Docs / Popular Review 3D Intro Direction**: upgraded the `popular_review` intro plan from a tentative next-step note to a confirmed requirement: a short `1.0-1.5s` 3D intro on a fresh Blender branch, rendering only the opening beat and then handing off to the improved legacy `video_afisha.ipynb` scene flow; the design brief now also records the current official Blender baseline (`v4.4.3` latest stable, `4.5 LTS` active LTS on blender.org).
- **Docs / Popular Review CTA Semantics**: refined the intro brief so CTA now targets the viewer's actual decision (`куда пойти / что посмотреть`) instead of “finding a date”, forbids mixed sparse-date notations that can fake a range inside one frame, and recommends comparing CTA copy on the same layout/data before picking the final poster language.
- **Docs / Popular Review CTA + Clean Frame**: refined the `popular_review` intro brief after approval feedback: `V2 Ticket Stack` is deprioritized for the next round, covers should hide service/debug copy and keep only viewer-facing text, CTA is now a first-class design rule (`НАЙДИ СВОЮ ДАТУ` / `N СОБЫТИЙ ВНУТРИ` / `СМОТРИ ПОДБОРКУ`), and the next motion experiment is documented as a short `~1s` 3D typographic pre-roll before the improved legacy `VideoAfisha` scene flow.
- **Docs / Popular Review Intro Boundary**: clarified in the canonical `popular_review` spec/design brief that scene generation remains on legacy `VideoAfisha`, while the new work upgrades intro typography, cover language, and the intro-to-scene handoff; approval mockups are now expected to use fresh prod-snapshot candidate sets from the `/popular_posts` pool instead of stale local snapshots.
- **Guide Excursions / Publish Target Channel**: guide digest manual/scheduled publication is now documented and configured via `GUIDE_DIGEST_TARGET_CHAT`, with project env defaults pointed at `@wheretogo39` instead of hardcoded references to `@keniggpt` in the current runtime path.
- **Reports / Smart Update Duplicate Casebook**: Extended the canonical casebook with a fresh `2026-03-09` production-snapshot investigation of far-future events, including the full `> 9 months` list, the separate `> 6 months` confirmed VK false-create, and the grounded root-cause split between Telegram OCR year-rollover and far-future body-vs-poster date conflicts.
- **Smart Update / Opus + Gemini Master Retrospective**: Extended the master recommendations retrospective with the late `2.15.3` carries from the strict `Opus` prompt-pack round, the Gemini post-run text consultation, and the new step-level profiling findings so the shared knowledge base keeps accumulating recent evidence instead of freezing at `2.15.2`.
- **Smart Update / Opus V2.15.3 Prompt Pack Review**: Clarified explicitly how much of the Gemma research carry `Opus` actually respected, what it implemented well in the prompt pack, and which remaining schema/style inconsistencies still had to be corrected locally before the real `2.15.3` run.
- **Smart Update / Gemma Event Copy V2.15.2 Design Brief**: Clarified the separation between richer editorial pattern vocabulary and the smaller execution pattern set for Gemma, so runtime `2.15.2` can preserve prose variability without overloading the model with an overly abstract pattern taxonomy.
- **Smart Update / Gemma Event Copy V2.15.2 Design Brief**: Added an explicit link to the new master retrospective of `Opus` and `Gemini` recommendations so `2.15.2` implementation can rely on one canonical knowledge base instead of scattered consultation reviews.
- **Smart Update / Gemma Event Copy V2.15.2 Design Brief**: Refined the `2.15.2` brief after strict `Opus` prompt profiling so the pipeline now explicitly targets a `2-3` LLM-call happy path, uses a deterministic / tiny-hybrid `shape_and_format_plan`, adds quote metadata to normalization, shifts toward dynamic generation-prompt assembly, and makes repair facts-backed instead of vibe-based.
- **Smart Update / Event Copy External Consultation Retrospective**: Extended the retrospective with late-stage `2.15.x` prompt-profiling carries, including dynamic prompt assembly, stop-phrase de-duplication, register-over-persona guidance, facts-backed repair, and the distinction between a smaller execution pattern set and a richer editorial pattern vocabulary.
- **Smart Update / Gemma Event Copy V2.15 Design Brief**: Added an explicit top-level text-quality checklist to the canonical `v2.15` brief so future `2.15.x` iterations can validate prose goals against one compact reference list instead of reading them only across expanded subsections.
- **Smart Update / Gemma Event Copy V2.15 Design Brief**: Expanded the canonical `v2.15` brief with a fixed future iteration numbering policy (`2.15 -> 2.15.2 -> 2.15.3`, then `2.16` on major redesign) and a detailed target text-quality profile covering naturalness, professionalism, anti-cliche hygiene, formatting expectations, and scalability constraints.
- **Smart Update / Gemma Event Copy Retrospective**: Expanded the canonical `baseline -> v2.14` retrospective with attributed `Opus` and `Gemini` evaluation signals from existing consultation rounds, explicitly separating external-model judgments from the final local synthesis.

### Fixed
- **Telegram event medallions**: restricted ordinary venue-medallion alias matching to event location fields and repaired Afisha posts where description/festival text had added `kant-island` or `simfoniya-vetra` incorrectly.
- **Guide Excursions / Materialized Digest Media**: guide Kaggle scan now exports per-post media files, server import persists them under `GUIDE_MEDIA_STORE_ROOT`/`guide_monitor_post.media_assets_json`, digest publish sends albums only from those materialized assets, and production Fly runtime keeps `GUIDE_EXCURSIONS_LOCAL_FALLBACK_ENABLED=0`; publish-time `forward -> file_id` / Telethon / web fallbacks are no longer used, and missing media now abort publication instead of silently degrading to text-only.
- **Telegram Monitoring / Recovery + Statuses**: `tg_monitoring` now registers running Kaggle kernels in the shared `kaggle_registry`, `kaggle_recovery` can resume completed kernels after bot restarts and re-import their `telegram_results.json`, and interrupted runs no longer fall through to false `success` with zero metrics; completed empty reports are now marked `empty` instead.
- **3D Preview / Kaggle Runtime Attachments**: Preview3D now follows the same Kaggle split-secrets flow as Telegram Monitoring: separate cipher/key datasets, longer dataset propagation wait, and shared `KaggleClient.push_kernel(...)` handling for `dataset_sources`, so manual/prod `/3di` runs no longer fail at notebook startup when Kaggle attaches runtime datasets slowly.
- **3D Preview / Scheduled `/3di`**: Preview3D Kaggle runs now receive Supabase runtime config and secrets through encrypted split datasets (`config.json` + `secrets.enc`/`fernet.key`) before render/upload, so scheduled night runs no longer finish with `previews_rendered=0` only because `SUPABASE_URL/SUPABASE_KEY` were missing inside Kaggle.
- **VK Auto Import / Multi-Post Duplicates**: Exact duplicate child drafts from one VK multi-poster schedule post now collapse before persistence when `date + explicit time + venue + normalized title` match, and VK persistence derives `post_id/group_id` from `wall-...` URLs so same-post idempotency can converge earlier on retries/near-duplicates.
- **Smart Update / Far-Future Create Guard**: Events more than `9` months ahead now require a minimum grounding score on create (`explicit year`, canonical parser source, specific non-generic ticket flow); Smart Update logs `grounding_score` and `strong_doubt_score`, and contradictory poster OCR or recap/congrats context rejects the create instead of silently allowing a weak far-future card through.
- **General Stats / Telegram Monitoring**: `/general_stats` now shows how many events Telegram monitoring created and updated during the report window, including per-run `events_created/events_updated` in the TG runs block (`events_merged` is rendered as `events_updated`).
- **General Stats / Source Coverage**: `/general_stats` now shows source-share coverage for `vk` / `telegram` / `/parse` both for events touched in the report window and for the current active future inventory; shares are event-level coverage and may overlap for multisource events.
- **Event Parse / Gemma Robustness**: Gemma parse now uses stricter JSON-only instructions (including explicit `[]` for image-only schedule wrappers like “листайте афиши”), and falls back to 4o after an invalid-JSON repair failure instead of stopping immediately with `bad gemma parse response`.
- **Smart Update / Title Grounding**: Create-bundle prompts now explicitly ban invented editorial/ideological titles and interpretive `short_description` framing, while deterministic title grounding requires broader source overlap so partial-token matches no longer approve fabricated titles.
- **VK Parse / Giveaways**: Prize-only giveaway posts (e.g. “разыгрываем билеты на матч/концерт”) no longer create pseudo-events: VK parse now gets an explicit LLM hint to return `[]` for prize-only contests, and Smart Update ignores date/time facts that appear only inside giveaway-mechanics/prize sentences.
- **Smart Update / Merge Quality**: Added a narrower Stage 04 deterministic identity layer before LLM (`same_post_exact_title`, `same_post_longrun_exact_title`, `broken_extraction_address_title`, `specific_ticket_same_slot`, `doors_start_ticket_bridge`, `cross_source_exact_match`) plus blockers for `generic_ticket_false_friend` and multi-event same-source programs; raw ticket-link equality no longer acts as a broad auto-merge shortcut.
- **Smart Update / Matching**: Fixed two live duplicate-quality gaps on top of the Stage 04 layer: exact-title city-noise duplicates can now re-enter the shortlist via a narrow `date + venue + exact title` fallback, and wrong same-family sibling selections are redirected before merge when another shortlisted sibling has the matching title anchors.
- **Daily Announcements (Telegram)**: Prevented repeated `/daily` sends for the same channel/day by adding an in-process scheduler dedup guard (inflight + sent-today cache); persist `last_daily` after partial successful sends; and mark today as handled on `forbidden/chat not found` so the scheduler does not backfill old batches later when channel rights are restored.
- **Daily Announcements**: Location lines now suppress duplicated address/city fragments when `location_name` already embeds them, preventing `/daily` outputs like `..., Мира 9, Калининград, Мира 9, #Калининград`.
- **Location Canonicalization**: Known venues and Telegram `default_location` are now unpacked into structured `location_name/location_address/city` fields instead of storing the full `venue, address, city` string in `location_name`, reducing duplicate-location artefacts at the source.
- **Telegram Monitor / Kaggle Polling**: Reworked dynamic timeout to be source-count driven from production baseline (`~3.64 min/source`) with default `+30%` safety via `TG_MONITORING_TIMEOUT_SAFETY_MULTIPLIER=1.3`, so `/tg` scales with channel count and avoids under-sized limits on long runs.
- **Telegraph Event Pages**: Removed synthetic blank `&#8203;` spacer right before `<ul>/<ol>` list blocks on event/source pages, while preserving other existing paragraph spacings.
- **Deploy**: Excluded local backups, `__pycache__`, `.pytest_cache`, and temp directories from Docker build context to avoid oversized Fly deploy uploads.
- **VK Auto Queue**: Prevented `/vk_auto_import` from being killed by OOM on small machines by making N+1 prefetch lightweight by default; full media/OCR/LLM prefetch is now opt-in via `VK_AUTO_IMPORT_PREFETCH_DRAFTS=1`.
- **Ops Run / VK Inbox**: On app startup, orphaned `ops_run(status=running)` are marked as `crashed` and VK inbox locks are released, so queues recover automatically after restarts/OOM.
- **Media**: Added a guardrail for WEBP/AVIF→JPEG conversion (`ENSURE_JPEG_MAX_PIXELS`, default `20000000`) to skip oversized images instead of risking OOM.
- **Smart Update / Tickets**: Prevented donor compensation amounts (e.g. “компенсация 1063 руб.”) from being treated as ticket prices; blood donation actions are auto-marked free so Telegraph/VK summaries don’t show them as paid.
- **Smart Update / Matching**: Normalized Russian `ё`→`е` in title matching to prevent duplicate events that differ only by that letter.
- **Smart Update / Giveaways**: Ticket-giveaway promos with only deadline/result dates (e.g. “итоги 14.03”) are now skipped as `skipped_giveaway` (`giveaway_no_event`) to avoid pseudo-events.
- **Telegraph / Formatting**: Reformatted viewer-review bullets like `Имя: ...` in review sections into a quote + attribution style (`> «…»` + `> — Имя`) for better readability on Telegraph.
- **Smart Update / Past Events**: Automated imports now skip events that already ended before today (local date) as `skipped_past_event` (`past_event`) to avoid useless event/Telegraph/ICS load.
- **Smart Update / Far-Future Dates**: When creating events more than `SMART_UPDATE_FAR_FUTURE_REVIEW_MONTHS` months ahead, Smart Update checks poster OCR for an explicit conflicting `DD/MM` (or `DD <month>`) date and auto-sets `event.silent=1` on mismatch to prevent public-facing wrong far-future dates.
- **Admin / Delete Event**: Event deletion no longer attempts to delete source VK wall posts; only bot-managed VK posts (`event.vk_source_hash` present) are deleted.
- **VK Auto Queue / Event Parse**: Added a conservative prefilter for obvious long historical/admin non-event VK posts before full `event_parse`; ambiguous or event-like posts still go through the normal LLM parse unchanged, reducing wasted TPM on repeated non-events.
- **General Stats / Festivals Queue**: `/general_stats` now shows current festival queue snapshot (`total/pending/running/done/error`), active backlog (`pending+running`), and active breakdown by source (`vk/tg/url`) in addition to daily inflow.

## [1.12.0] - 2026-03-04
### Highlights
- **Smart Update (feature bundle)**: unified create/merge pipeline for VK/TG/`/parse` with source logs, Telegraph consistency, festival-context routing, and out-of-region filtering safeguards.
- **LLM Rate-Limit Control Framework (feature bundle)**: Supabase limiter + resilient fallback/retry/defer behavior across Smart Update, event parsing, Telegram monitoring, and VK auto queue.
- **Gemma Migration (feature bundle)**: transition to Gemma-first processing for event parsing and Smart Update (4o remains fallback/override where explicitly configured).
- **Telegram Monitoring (feature bundle)**: `/tg` operational flow (source management, trust/festival settings, Kaggle processing, Smart Update import, scheduled runs, and operator-facing reports).
- **VK Auto Queue Import (feature bundle)**: automatic VK inbox processing (`/vk_auto_import` + scheduler), including progress/reporting, prefetch pipeline, cancellation/defer handling, and Smart Update integration.

### Added
- **Locations**: Added `Центр культуры и досуга, Калининградской ш. 4А, Гурьевск` to the canonical venue list in `docs/reference/locations.md`.
- **General Stats**: Added `/general_stats` superadmin command with a 24-hour rolling report window (`[start_utc, end_utc)`) and explicit Kaliningrad period boundaries in the message.
- **General Stats**: Added scheduled daily report job (`ENABLE_GENERAL_STATS`, `GENERAL_STATS_TIME_LOCAL`, `GENERAL_STATS_TZ`) with delivery to both `OPERATOR_CHAT_ID` and `ADMIN_CHAT_ID` when configured.
- **Post Metrics**: Added `/popular_posts` superadmin command to find TG/VK posts that created events and performed above per-channel medians (3-day and 24-hour windows), including source + Telegraph links and `⭐/👍` markers.
- **Admin Action Assistant**: Added `/assist` (alias: `/a`) and menu button `🧠 Описать действие` to map an admin’s natural-language request to an existing bot command via Gemma, show a preview + confirmation, and execute only after approval.
- **Supabase Storage**: Added bucket usage guard helper (`supabase_storage.check_bucket_usage_limit*`) to keep media buckets below a safe limit (default `490MB`, configurable via ENV wrapper).
- **Ops Run Log**: Introduced unified `ops_run` SQLite table (`kind/trigger/chat_id/operator_id/started_at/finished_at/status/metrics_json/details_json`) with indexes for operational run tracking.
- **Festivals Queue**: Added unified `festival_queue` pipeline (`/fest_queue`) with manual processing, status mode (`-i/--info`), source filters (`--source=vk|tg|url`), and scheduler hooks.
- **Ticket Sites Queue**: Added recurring `ticket_site_queue` pipeline (`/ticket_sites_queue`) that auto-enqueues ticket links discovered during Smart Event Update (any source: Telegram/VK/manual) (pyramida.info / домискусств.рф / qtickets) and enriches events via Kaggle parsing + Smart Update.
- **Festivals Metadata**: Added `festival_source/festival_series` support for Telegram and VK sources (including Alembic migration + seed of known festival Telegram channels).
- **Holidays**: Added псевдо‑фестивали «Масленица» (подвижный, `movable:maslenitsa`) и «8 Марта» в `docs/reference/holidays.md`.
- **Geo Region Filter**: Added deterministic Kaliningrad-only guard (allowlist + SQLite cache + Wikidata check + Gemma fallback) for Smart Update imports.
- **Testing**: Added unit tests for `collect_general_stats` on temporary SQLite (`tests/test_general_stats.py`) including half-open window boundary checks.
- **E2E/Smoke**: Added release smoke scenarios (`release_smoke_smart_update`, `release_multisource_control`, `festival_queue`, `smoke_vk_access`) and expanded live-E2E checks.
- **E2E/Smoke**: Added automated smoke check that `/start` → «➕ Добавить событие» creates/updates events via Smart Update (bot source-log + poster fact).
- **Ops Scripts**: Added `scripts/preflight_release_smoke.py`, `scripts/run_bot_dev.sh`, and `scripts/seed_dev_superadmin.py` for local/live validation workflows.
- **Ops Scripts**: Added `scripts/inspect/dedup_event_duplicates.py` to find and merge high-confidence duplicate events in SQLite (creates a backup under `artifacts/db/` before applying).
- **Ops Scripts**: Added `scripts/inspect/audit_media_dedup.py` to audit Supabase media deduplication over the last N hours (DB scan + optional Storage HEAD checks).
- **Telegram Monitor**: `/tg` now shows live Kaggle kernel status (polling) and sends a detailed per-event report with Telegram + Telegraph links.
- **Telegram Monitor**: Source list now includes per-channel stats (last scan/message, counts) and supports delete.
- **Telegram Monitor**: `/tg` → source list now shows per-channel median `views/likes` and days covered within the `POST_POPULARITY_HORIZON_DAYS` window (operator baseline for ⭐/👍).
- **Telegram Sources**: Added canonical Telegram monitoring source catalog (`docs/features/telegram-monitoring/sources.yml`) with trust/defaults/filters + idempotent seeding (`scripts/seed_telegram_sources.py` and `/tg` → «🧩 Синхронизировать источники»).
- **E2E Telegram Sources**: Added UI scenario verifying canonical Telegram sources + pagination (`tests/e2e/features/telegram_sources_seed.feature`).
- **Telegram Monitor (Kaggle)**: Supabase poster uploads use short object keys (configurable prefix `TG_MONITORING_POSTERS_PREFIX`, default `p`) to minimize public URL length.
- **Telegram Monitor (Kaggle)**: Added message-level video export/upload to Supabase (`messages[].videos[]` + `video_status`) with max file size `TG_MONITORING_VIDEO_MAX_MB=10` and a stricter video bucket safe-guard `TG_MONITORING_VIDEO_BUCKET_SAFE_MB=430`.
- **Telegram Monitor (Kaggle)**: Added source-level metadata export in `telegram_results.json` (`schema_version=2`, top-level `sources_meta[]` with `title/about/about_links/meta_hash/fetched_at`) plus best-effort LLM suggestions for `festival_series`/`website_url`.
- **Telegram Monitor UI**: Added `/tg` debug button `♻️ Импорт из JSON` to rerun server import from one of the recent local `telegram_results.json` outputs (default: last 4) without waiting for a new Kaggle run.
- **Telegram Monitor UI (DEV)**: Added `/tg` mode `DEV: Recreate + Reimport` (only when `DEV_MODE=1`) with confirm preview; it deterministically deletes matching telegram events (`event_source.source_url`), clears `joboutbox` for affected `event_id`, clears `telegram_scanned_message` marks for `(source,message_id)` pairs from the selected JSON, then reruns import.

### Changed
- **Telegram Monitor**: Nightly monitoring now performs a bounded recent-rescan pass only for already known Telegram posts that previously yielded events within `TG_MONITORING_DAYS_BACK`, so channels without new messages still refresh `views/likes` for the last few days without re-running OCR/media/LLM extraction on old posts; added explicit `TG_MONITORING_RECENT_RESCAN_ENABLED` and `TG_MONITORING_RECENT_RESCAN_LIMIT` env knobs for that backfill.
- **Post Metrics / Popular Posts**: `/popular_posts` now treats the 3-day window as “posts published in the last ~3 days” and picks the latest available per-post snapshot (`age_day<=2`, preferring `age_day=2`) instead of requiring an exact `age_day=2` row, so quiet Telegram channels no longer produce systematically empty 3-day reports.
- **Smart Update / Gemma Event Copy V2.15.3 Brief**: Expanded the `2.15.3` brief from a narrow delta-only patch note into a full carry-forward document that explicitly preserves the base text-quality goals, architectural invariants, pattern-driven philosophy, and the rule that narrow metrics cannot replace editorial quality.
- **Smart Update / Gemma Event Copy V2.15.3 Brief**: Reframed `2.15.3` from a narrow bugfix round into a full prompt-pack repack for Gemma within the same `LLM-first` architecture, explicitly requiring self-contained/sectioned prompts across normalization, planning, generation, and repair instead of treating the new Gemma research as a few local carry tweaks.
- **Event Parse / Locations**: Unknown venues are no longer canonicalized to a known entry from `docs/reference/locations.md` by generic tokens like `школа`; when the post contains an explicit conflicting address, raw `location_name/location_address/city` are preserved instead of building a hybrid location line.
- **LLM Gateway / Gemma**: Prompt TPM reservation is now more conservative for long Cyrillic/OCR-heavy inputs, reducing cases where Supabase `reserve` passed but Google AI still returned provider-side `429 tpm`.
- **VK Auto Queue**: Removed redundant Telegraph wait from the hot path when inline Telegraph jobs are enabled, and added automatic slow-row stage timing logs for long VK imports.
- **LLM Gateway / Gemma**: Provider-side `429` is now fail-fast in `GoogleAIClient` (no internal multi-minute retry loop); waiting/defer logic remains in higher-level workflows like event parse and VK auto queue.
- **LLM Gateway / Supabase**: `google_ai_mark_sent` and `google_ai_finalize` now retry transient RPC/network failures before giving up, reducing accumulation of stuck `google_ai_requests.status='reserved'`.
- **LLM Gateway / Supabase**: Added stale-reservation recovery SQL (`migrations/003_google_ai_sweep_stale.sql`) and inspect helper `scripts/inspect/sweep_google_ai_stale.py` to safely sweep old `reserved` rows with `sent_at is null`.
- **Run Instrumentation**: Added `ops_run` logging for `vk_auto_import`, `/parse` (manual + scheduled + if-changed skip), `/3di` (manual + scheduler), `festival_queue` (manual + scheduler), and `tg_monitoring` runs, including successful zero-result runs.
- **/3di (Preview3D)**: Preview images are now uploaded to Supabase Storage (`SUPABASE_MEDIA_BUCKET`, prefix `p3d/event/<event_id>.webp`) instead of Catbox; added manual cleanup scripts for test Storage.
- **General Stats**: Daily `/general_stats` now includes per-run durations (`took=...`) for ops-run instrumented jobs.
- **General Stats**: `/general_stats` now shows VK queue state (`vk_queue_added_period`, `vk_queue_parsed_period`, `vk_queue_unresolved_now`) so operators can see daily inflow, processed volume, and current unresolved backlog.
- **Scheduler**: Added optional heavy-job serialization (`SCHED_SERIALIZE_HEAVY_JOBS=1`) to avoid overlapping multi-hour jobs (Telegram monitoring, VK auto-import, `/parse`, `/3di`, etc.).
- **Schema**: Added `festival.updated_at` (with migration/backfill and update trigger) for daily updated-festival metrics.
- **Schema**: Added immutable `geo_city_region_cache.created_at` (with migration/backfill) for first-seen city reporting in general stats.
- **Schema**: Added `telegram_post_metric` and `vk_post_metric` tables to store daily `views/likes` snapshots per post (for popularity analytics).
- **Geo Cache Upsert**: Updated city-region cache writes to preserve `created_at` on conflict updates.
- **Help**: Added `/general_stats` to `HELP_COMMANDS` with `superadmin` access.
- **Event Parse Backend**: `parse_event_via_llm` now defaults to Gemma for VK/TG draft extraction (4o remains optional fallback/override).
- **VK Auto Queue**: Added N/N+1 prefetch pipeline (`VK_AUTO_IMPORT_PREFETCH`) and optional inline post-import jobs (`VK_AUTO_IMPORT_INLINE_JOBS`, `VK_AUTO_IMPORT_INLINE_INCLUDE_ICS`) to speed up and stabilize operator runs.
- **VK Auto Queue**: Unified Smart Update report now can include `views/likes` + multi-level popularity markers (e.g. `⭐⭐` / `👍👍`) for the source post when metrics are available (baseline is per-group and excludes non-event posts).
- **VK Auto Queue**: Auto-import queue picking now runs in strict chronological order (oldest→newest globally, including cross-community rows) to avoid newer event facts being overwritten by older posts processed later.
- **E2E/Smoke**: Release smoke scenario set now includes псевдо‑фестиваль «Масленица» из holidays (VK → Smart Update → фестивальная страница/индекс).
- **Telegram Sources UI**: `/tg` source management now supports `festival_series` editing from inline controls (`🎪 Фестиваль`).
- **Telegram Sources UI**: `/tg` list supports pagination and normalizes added usernames (lowercase, `@`/URL/post-id safe) to avoid duplicates.
- **Telegram Sources UI**: `/tg` list now shows suggested festival series/site from source metadata and provides `✅ Принять подсказку` (applies only when manual `festival_series` is empty).
- **Telegram Monitor**: Import stage now streams per-post progress in `/tg` (Telegram post `X/Y`, Smart Update counters, `event_ids`, illustrations delta, `took_sec`) and sends per-post `Smart Update (детали событий)` right after each post is processed.
- **Telegram Monitor**: Server import now persists message-level videos into `event_media_asset` when a post maps to exactly one imported event; multi-event posts skip video attachment (`skipped:multi_event_message`) and `/tg` shows explicit video media status (`supabase`/`skipped:*`).
- **Smart Update (UI)**: Operator reports now show when items were enqueued into `festival_queue` / `ticket_site_queue` (so missing lines are a quick signal that URL/context extraction needs fixing).
- **Ticket Sites Queue / Smart Update**: Enqueue is now fully centralized in Smart Update for any caller (VK/TG/manual/`/parse`); all detected ticket-site URLs from `source_text`/`source_url`/`ticket_link`/`links_payload` are queued with the current `event_id`, while Telegram Monitoring only forwards hidden links via `candidate.links_payload`.
- **Smart Event Update Text Quality**: Added normalization for jammed inline bullets and minimal heading injection (`### ...`) for long multi-paragraph descriptions.
- **Smart Event Update Text Quality**: Added optional light emoji accents in `event.description` for readability (enabled by default; controlled via `SMART_UPDATE_DESCRIPTION_EMOJI_MODE`).
- **Fact-first Smart Update (Research)**: Refined Gemma-only dryrun pipeline (sources → facts → text) with strict coverage/forbidden checks, plus derived `short_description` and `search_digest`; documented the contract in `docs/features/smart-event-update/fact-first.md`.
- **Smart Event Update**: Public `description` is now generated fact-first (sources → facts → text, variant C+D) strictly from extracted facts, controlled by `SMART_UPDATE_FACT_FIRST` (default: enabled; rollback: set to `0`).
- **Docs (Smoke)**: Release smoke checklist now includes `/general_stats` verification on both test and prod (manual + scheduled delivery checks).
- **Smart Event Update**: Incoming hashtags are stripped from titles/descriptions/source text before saving and Telegraph rendering.
- **Linked Events / Telegraph**: Event pages now show `🗓 Другие даты` in the infoblock for linked occurrences; linked-event groups are recomputed symmetrically across Smart Update, source parsing, and manual edits, and linked pages are refreshed via `telegraph_build`.
- **Telegram Monitor (Kaggle)**: Extraction/ OCR now use message date context and infer missing event years relative to the message date.
- **Docs (Backlog)**: Added design spec for multi-provider movie metadata + cinema showtimes feature, including Kinopoisk Unofficial API notes (`docs/backlog/features/movie-showtimes/README.md`).
- **Smart Update (UI)**: Unified per-event reports are now more compact and actionable: the Telegraph link is embedded into the event title (no duplicated `Telegraph:` line when URL exists), `ICS` is shown as a short link label, the report includes the full source history list, and it shows video counts alongside illustrations.
- **Post Metrics / Popular Posts**: `/popular_posts` now renders created event IDs alongside Telegraph links and always shows explicit sample sizes (posts/sources; metrics vs imported events) plus an “above median” breakdown (views/likes/both) to make sparse-result windows easier to audit.
- **Ops / Rebuild**: `/rebuild_event` now supports `--regen-desc` to regenerate fact-first descriptions from stored facts before enqueuing rebuild jobs.

### Fixed
- **Telegram event medallions**: restricted ordinary venue-medallion alias matching to event location fields and repaired Afisha posts where description/festival text had added `kant-island` or `simfoniya-vetra` incorrectly.
- **Admin Assistant / Coverage**: `/a` allowlist is now synced with the registered slash-command surface (including `/rebuild_event`, `/telegraph_cache_stats`, `/telegraph_cache_sanitize`, `/ik_poster`, `/start`, `/register`, `/assist_cancel`, and stateful `/cancel`), and explicit command-like inputs such as `rebuild_event 123` or `/recent_imports 48` now route deterministically before Gemma fallback.
- **Admin Assistant / Recent Imports Routing**: `/a` now recognizes source-origin list requests like “события из телеграм и вк за сутки” as `/recent_imports` instead of drifting into the calendar-day `/events` date picker; `/help` also exposes `/recent_imports` and `/popular_posts` for better report discoverability.
- **Kaggle Polling / `/tg` + `/v`**: Kaggle-driven runs now confirm notebook metadata is bound to the expected temporary dataset(s) before polling and re-check the binding before consuming terminal output, preventing stale/foreign notebook runs from being mistaken for the current Telegram monitor or video session.
- **Telegraph Pages**: Removed the extra visual blank line between description subheadings (`h3/h4`) and the first text block on event/source Telegraph pages, while keeping normal paragraph spacing intact.
- **Smart Update (fact-first)**: Improved facts-extraction prompt so short program lists (e.g., film lineups) are returned as individual facts and can appear in the generated `description`.
- **VK Auto Queue / SQLite**: Queue state writes (`imported/failed/rejected/pending/skipped`) now retry transient `database is locked` commit failures, so local VK auto-import is less likely to fail after a successful Smart Update.
- **Event Parse Prompt**: `parse_event_via_llm` now loads only the parser-specific `MASTER-PROMPT` block from `docs/llm/prompts.md` instead of unrelated digest/classifier/metadata prompt sections, substantially reducing Gemma TPM usage for VK/TG draft extraction.
- **VK Auto Queue / Event Parse**: Long VK posts now apply an OCR prompt budget before `event_parse`: poster OCR is skipped for already-detailed posts and capped for short posts, reducing oversized Gemma requests that could hit provider-side `429 TPM` in auto queue.
- **VK Auto Queue / Event Parse**: Festival normalisation context is now passed only for sources marked `vk_source.festival_source=1`, avoiding unnecessary prompt bloat for regular VK posts while preserving festival-specific parsing routes.
- **Exhibitions / Telegraph**: Synthetic `end_date = start + 1 month` remains available for listings and merge logic, but Telegraph event infoblocks now hide it until a source confirms the real closing date; inferred fallback also no longer overwrites an already confirmed `end_date`.
- **Telegraph (Infoblock)**: Event pages now show `✅ Пушкинская карта` in the quick-facts infoblock when `pushkin_card=true` (line omitted otherwise).
- **Smart Update (Exhibitions)**: Prevented catastrophic merges of unrelated exhibitions: long-running events are no longer auto-matched solely by venue + date-range overlap when titles are unrelated; Smart Update falls back to LLM match/create (or creates a new event when LLM is disabled).
- **Smart Update (Matching)**: Prevented VK/TG duplicates when `match_or_create` returns `create` due to a weak `candidate.title`: Smart Update now does a deterministic rescue-match via grounded `bundle.title` against the shortlist before creating a new event.
- **Smart Update (Title)**: Generic fallback titles like "`<event_type> — <venue>`" can now be replaced by a grounded proper event name from source text/OCR (prevents meaningless titles like "Концерт — Янтарь холл" when "ЕвроДэнс'90" is present).
- **Post Metrics / Popular Posts**: Fixed `/popular_posts` report rendering in Telegram HTML mode by escaping the debug counter label `skip(&lt;=median)` (prevented `can't parse entities: Unclosed start tag` failures when a section has no items).
- **Telegram Monitoring (UI report links)**: `Smart Update (детали событий)` now renders Telegram source-post links with preview-friendly `?single` in `href` (display text and canonical stored `source_url` remain unchanged).
- **Telegram Monitoring (media fallback)**: Public `t.me/s/...` fallback for posters/full text in single-event posts is no longer gated by `bot is not None`; importer now logs fallback results (`tg_monitor.poster_fallback ... posters=N`) and debug-errors for failed fallback attempts.
- **Telegram Monitoring (media fallback)**: When poster fallback can extract image URLs from public `t.me/s/...` HTML but media upload (`process_media`) fails, importer now keeps direct Telegram CDN image URLs as a hard fallback so events are not imported without illustrations.
- **Telegram Monitoring (linked sources)**: `linked_source_urls` now enrich event media during import: posters are pulled from linked Telegram posts (payload-first, then `t.me/s/...` fallback) and merged into the single-event candidate before Smart Update.
- **Telegram Monitoring (linked sources)**: Linked Telegram posts are now best-effort scanned for text and processed via an extra Smart Update pass so their facts appear in the source log (instead of “без извлечённых фактов”).
- **Smart Update (Fact-first)**: Legacy events with only an old `description` are now backfilled into source facts so fact-first description regeneration preserves pre-existing details.
- **Smart Update (Fact-first)**: Fact-first descriptions now allow Yandex Music playlist links (`music.yandex.ru/users/.../playlists/...`) and keep participant chat mentions while stripping chat URLs; plus scaled description/coverage budgets to reduce truncation and missing facts in Telegraph pages.
- **VK Intake (Locations)**: Fixed venue resolution when a known-but-wrong library is selected while the post contains an explicit address; address now disambiguates to a single known venue, and source logs no longer duplicate address/city when `location_name` is a full canonical line.
- **General Stats**: `/general_stats` now reports `gemma_requests_count` from Supabase `google_ai_requests` (with `google_ai_usage_counters` fallback, and `token_usage` fallback when Google AI tables are unavailable).
- **Scheduler**: Scheduled heavy jobs now skip (with admin-chat notification) when another heavy operation is already running, preventing parallel long imports/monitoring (`/tg`, `/vk_auto_import`, `/parse`, `/3di`). Config: `SCHED_HEAVY_GUARD_MODE`, `SCHED_HEAVY_TRY_TIMEOUT_SEC`.
- **JobOutbox / Telegram Monitor**: Job handlers now have a hard max runtime, preventing a stuck outbox task from freezing `/tg` imports; inline drain is time-bounded via `TG_MONITORING_INLINE_DRAIN_TIMEOUT_SEC`.
- **Smart Update (Posters)**: Poster ordering now prefers images whose OCR matches the event `title/date/time`, preventing unrelated posters from becoming the first Telegraph cover.
- **Telegraph Rendering**: Overlong paragraph-like headings (e.g. `### ...` on one line) are now demoted to normal paragraphs during HTML build, preventing “giant heading” event descriptions.
- **Telegraph Rendering / Smart Update**: Inline/bold `Facts:`/`Факты:` markers are stripped from public descriptions; short `###` headings are preserved more reliably.
- **Telegraph Rendering / Markdown**: Fixed HTML tag balancing so Markdown lists (`- ...`) render as proper `<ul>/<li>` blocks (instead of broken paragraphs with `&#8203;` spacers between items).
- **Smart Event Update**: Orphan `###` headings without a body (e.g. empty `### Подробности` followed by another same-level heading) are now dropped during description normalization, preventing empty sections on Telegraph pages.
- **VK Auto Queue / Smart Update**: Venue status-update posts (closure/eviction/lease deadlines, petitions/fundraising) are now skipped as `skipped_non_event:venue_status_update` to prevent false events.
- **Smart Event Update**: Work-schedule notices (режим/график работы учреждений, включая «праздничные дни» и «расширенный график») are now skipped more reliably as `skipped_non_event:work_schedule` for VK/TG auto-ingest, preventing pseudo-events from timetable updates.
- **Smart Event Update**: Service/package promos (e.g. “Выпускные 2026 … бронирование открыто”) are now skipped as `skipped_non_event:service_promo` when the post has no concrete date/time, preventing pseudo-events from venue advertising.
- **Locations**: Added `Дизайн-резиденция Gumbinnen, Ленина 29, Гусев` to `docs/reference/locations.md` to prevent venue normalization to the wrong city (e.g. “…, Калининград”).
- **Event Parse (Gemma/4o prompt)**: Added an explicit non-event rule for institution working-hours notices (`график/режим/часы работы`, `праздничные/выходные дни`, `санитарный день`, `расширенный график`) so such posts return no events unless they contain an explicit attendable event announcement.
- **VK Intake**: Drafts with a parsed date but no date/time signals in the source are rejected early (prevents “today” hallucinations on non-event VK posts).
- **Topics**: Topic classification cache key no longer relies on `short_description`, improving reuse for multi-day expansions.
- **Telegram Monitor / Smart Update**: For Telegram sources with `default_location`, conflicting extracted cities are now disambiguated via a short LLM check before region filtering (prevents false rejects on context mentions like “(г. Москва)” while still rejecting truly out-of-region posts).
- **Telegram Monitor (Kaggle)**: Poster uploads now default to Supabase (`TG_MONITORING_POSTERS_SUPABASE_MODE=always`) and skip Catbox when Supabase Storage is available, improving Telegraph/Telegram preview stability.
- **Telegram Monitor (Kaggle)**: Poster uploads to Supabase now convert to WebP (no JPEG objects in Storage) to reduce bucket usage and enable cross-env deduplication.
- **Telegram Monitor (Kaggle)**: Video uploads now default to Supabase (`TG_MONITORING_VIDEOS_SUPABASE_MODE=always`), enabling automatic attachment when videos are under size/bucket guards.
- **Telegram Monitor (Server)**: Message videos are now attached even when Smart Update ends with `skipped_nochange` (single-event posts), and `telegraph_build` is re-queued after new video attachment to ensure Telegraph pages reflect video embeds/links.
- **Telegraph Event Pages**: Poster render selection now prefers Supabase URLs by default when both Supabase and Catbox variants exist (override via `TELEGRAPH_PREFER_SUPABASE=0`).
- **Telegraph Event Pages**: Attached Supabase videos (`event_media_asset`) are now rendered on the event page as embedded video previews for direct files (`.mp4/.webm/.mov`), with a link fallback for other URLs.
- **Telegraph Event Pages**: Non-selected poster variants are excluded from tail image rendering, reducing “foreign poster” leaks in multi-poster albums.
- **Telegraph Event Pages**: Image URL reachability probes no longer strip the last remaining illustration on transient failures (prevents “no cover” pages).
- **VK Intake / Smart Update**: `vk_source.default_time` is now treated as a low-priority time fallback: it is saved as `event.time` with `event.time_is_default=1` and does not act as a strict matching anchor, so explicit time from other sources can override it (prevents phantom showtimes and duplicate theatre events).
- **Smart Event Update**: Matching now converges more reliably on existing events during reprocessing (including flows with `check_source_url=False`) by using safe source anchors (`event_source.source_url` / `(source_message_id,source_url)`) and deterministic exact-title anchor matching before LLM, reducing duplicate creation.
- **Fact-first Smart Update**: Tightened `facts_text_clean` filtering to keep anchors/logistics out of narratives (including free-form date/time and venue-marker phrases like `зал/этаж/аудитория`); generation loop is more resilient and includes a last‑mile cleanup for forbidden `посвящ…` phrasing.
- **Fact-first Smart Update**: Description generation now prefers 2–3 informative `###` headings and avoids “micro-sections” (single-sentence blocks), grouping same-type topics into lists when appropriate.
- **Fact-first Smart Update**: Description generation now runs a single coverage-check pass and at most 2 revise passes (bounded to 2–4 Gemma calls) and allows larger `description_budget_chars` for rich fact sets.
- **Fact-first Smart Update**: `facts_before` now includes `duplicate` facts to keep canonical fact sets stable across re-processing the same source URL.
- **VK Auto Queue**: Cancellation notice detection no longer false-positives on phrases like “перенесут вас…”, and cancellation source logging now reuses existing `(event_id, source_url)` rows to avoid unique-constraint failures.
- **Smart Event Update**: Dedup matching now uses a soft city filter (`candidate.city` also matches legacy rows with empty `event.city`) to prevent duplicate creation when the first import missed city and the next source resolves it; LLM match prompts were also tightened for placeholder time (`00:00`/`time_is_default`) and “same event, different title phrasing” cases.
- **Event Parse (Gemma/4o prompt)**: Draft extraction now avoids producing multiple events with identical anchors (same date/time/location) by merging program-item lists (speakers/bands/topics) into a single umbrella event.
- **Database**: `Database.init()` now backfills missing `event_source` rows from legacy `event.source_post_url` / `event.source_vk_post_url` to improve Smart Update idempotency (opt-out: `DB_INIT_SKIP_EVENT_SOURCE_BACKFILL=1`).
- **Source Parsing**: Theatre site upserts now treat empty `time` as a placeholder and can update it when a canonical schedule provides an exact start time.
- **Source Parsing**: `/parse` safeguard enqueue now keeps deferred semantics for navigation rebuilds: fallback `month_pages` and `weekend_pages` jobs are queued with `next_run_at=now+15m` (no immediate Telegraph month/weekend rebuild after batch import).
- **Admin Action Assistant**: Requests about “общая статистика / авторазбор VK+TG / Gemma” now prefer `/general_stats` (instead of `/stats`).
- **Telegram Monitor**: `database is locked` during long SQLite imports now triggers automatic import retries (with operator-visible progress notice) instead of immediate run failure; SQLite PRAGMAs are also applied on every ORM connection to reduce lock contention (`DB_TIMEOUT_SEC` default increased to `30s`).
- **Telegram Monitor**: Poster-bridge (forwarded poster in the next message) is now stricter: it is gated by a short caption + small time delta and attaches posters only when OCR matches the target event (`title/date/time`), preventing unrelated posters from leaking into video-only posts.
- **Telegram Monitor**: When `message.text` looks truncated (ends with `…`/`...`), import can fetch the full post body from public `t.me/s/...` HTML and use it as Smart Update `source_text` to avoid missing performer/support lines.
- **Telegram Monitor**: Single-event posts can now correct extracted date/time from a single clear poster OCR date/time pair when the extracted date is clearly too far in the past vs the message date.
- **Telegram Monitor**: More import-side SQLite commits now retry on `database is locked` (source meta/title updates, force-message cleanup, linked sources, video assets) to reduce flakiness on long runs.
- **Telegram Monitor**: auth bundle selection is now explicit and safe by default (`TELEGRAM_AUTH_BUNDLE_S22` for Kaggle, optional override via `TG_MONITORING_AUTH_BUNDLE_ENV`), and `/tg` now returns an explicit operator hint when Kaggle fails with `AuthKeyDuplicatedError`.
- **E2E**: `behave` now skips malformed `db_prod_snapshot.sqlite` when auto-picking a default `DB_PATH`, falling back to the newest healthy `db_prod_snapshot_*.sqlite` snapshot.
- **E2E**: Live runs now isolate any `*snapshot*.sqlite` DB into a per-run copy (not only `db_prod_snapshot*.sqlite`), keeping E2E repeatable even when using snapshots under `artifacts/`.
- **E2E**: `.env` loader now replaces obviously invalid/placeholder Supabase keys (very short `SUPABASE_KEY`/`SUPABASE_SERVICE_KEY`) with values from repo `.env`, preventing Storage RLS failures in media-related E2E checks.
- **Festivals (Telegraph)**: Festival pages and festivals index now self-heal `PAGE_ACCESS_DENIED` by creating new pages under the current `TELEGRAPH_TOKEN` (useful for DEV/E2E snapshots).
- **Festivals (Telegraph)**: Festival gallery enrichment no longer skips when `festival.photo_url` already exists; it can still populate `festival.photo_urls` from program/event pages to satisfy “cover + images”.
- **Festivals (Telegraph)**: Festival pages now fall back to showing all festival events when there are no upcoming ones (prevents empty festival programs for ongoing/past-only festivals in snapshots).
- **E2E (Telegram Sources)**: Destructive step “очистить список источников Telegram через UI” now requires explicit opt-in and a DB-isolated run; festival queue E2E no longer clears Telegram sources by default.
- **Festivals Queue (UI)**: `/fest_queue` now streams operator-visible progress (including TG queue items via Telegram Monitoring progress messages).
- **Festivals Queue**: Festival queue runner now auto-recovers stale `festival_queue.status=running` items back to `pending` after a timeout (`FESTIVAL_QUEUE_STALE_RUNNING_MINUTES`, default `60`).
- **Festivals Queue (TG)**: When forced Telegram monitoring fails (e.g. transient Kaggle kernel error), queue processing now falls back to `ensure_festival` from queue item metadata (`festival_name`/`source_text`) and still builds festival/index pages instead of failing with `festival page not created`.
- **Smart Update / Festival & Daily snippets**: `short_description` is now generated/refreshed via LLM as one complete 12–16 word sentence (no `...`/`…` tails); list rendering no longer degrades valid snippets into visually broken ellipsis fragments.
- **Media Uploads**: `upload_images()` now uses Supabase Storage when Catbox uploads are disabled (and falls back to Supabase when Catbox uploads fail), improving reliability of event posters/covers.
- **Media Uploads**: `upload_images()` now defaults to `UPLOAD_IMAGES_SUPABASE_MODE=prefer` (Supabase first, Catbox fallback); Telegraph upload fallback was removed (`telegra.ph/upload` deprecated/unavailable).
- **Media Uploads**: Supabase public URLs returned by `upload_images()` now strip the trailing `?` for stable poster dedupe/rendering.
- **Media Uploads**: Supabase poster uploads are now stored as WebP and keyed by a perceptual hash (dHash16) to deduplicate visually identical images across sources and between PROD/TEST (even when resolutions differ).
- **Smart Update Inputs**: `/addevent`, VK auto import and source parsers now map Supabase-hosted poster URLs into `PosterCandidate.supabase_url` (instead of leaking them into `catbox_url` only), improving downstream rendering/cleanup consistency.
- **Telegram Monitor (Kaggle)**: Poster uploads now target `SUPABASE_MEDIA_BUCKET` explicitly (instead of legacy `SUPABASE_BUCKET`) to keep media separated from ICS storage.
- **Cleanup**: Supabase Storage deletions are now persisted in `supabase_delete_queue` and retried on the next cleanup run, preventing orphaned objects when Supabase is temporarily unavailable.
- **Cleanup**: `cleanup_old_events` now avoids deleting Supabase media objects still referenced by other events (dedup-safe) and supports disabling media deletes in shared buckets via `SUPABASE_MEDIA_DELETE_ENABLED=0`.
- **Smart Update**: Manual bot ingests (`source_type=bot`) no longer get blocked by the deterministic region filter when `city` is missing, and keep operator-provided `title` (no LLM renaming).
- **Smart Update**: Matching is now more robust for time/location anchors: `00:00` is treated as a placeholder (unknown) during matching, placeholder times can be filled from matched TG/VK sources, and location matching tolerates punctuation/dash variants (e.g. `Янтарь-холл` vs `Янтарь холл, Ленина 11`), reducing duplicate events.
- **Daily Announcements**: Daily posts now render the short one-liner from `Event.search_digest` (with a safe fallback) instead of the full `Event.description`, preventing long LLM Markdown blocks from flooding `/daily` announcements.
- **Festivals (Telegraph)**: Festival pages now render event summaries from `Event.search_digest` (1 sentence, short digest) instead of full `Event.description`, keeping festival programs readable and consistent with `/daily`.
- **Festivals (Telegraph)**: Festival/event digest rendering now hard-limits visible snippets to `<=16` words (same guardrail for festival cards and `/daily`) to prevent long paragraphs in list-style UIs.
- **Festivals (Telegraph)**: Festival/month/weekend event cards now show date/time and location as explicit `📅`/`📍` lines (same template across pages).
- **Festivals (Telegraph)**: Service markers for the “near festivals” block no longer render as visible `<!-- ... -->` text; pages are updated idempotently using invisible anchor markers.
- **Festivals (Telegraph)**: Fallback rendering in `event_to_nodes` now preserves clickable service links (`подробнее`, `добавить в календарь`) instead of degrading them to plain text when strict `html_to_nodes` parsing fails.
- **Festivals (Telegraph)**: Festival page media now prefers preview-friendly images and excludes Catbox URLs from page cover/gallery; when needed, a safe fallback cover is used so Telegram cached preview remains available.
- **Festivals (Telegraph)**: When a festival has only legacy Catbox illustrations in DB snapshots, the page now keeps a preview-friendly cover fallback and still renders the legacy gallery (instead of becoming cover-only).
- **Festivals (Telegraph)**: Public festival pages no longer render `пост-источник` links; Telegram channel links that duplicate the source-post channel are hidden unless explicitly confirmed in `telegram_source` as a festival source for that series.
- **Festivals (Telegraph)**: Festival pages now render a source counter (`📚 Источников: N`) based on unique festival/event source links used for the assembled page.
- **Festivals Queue**: For `День <...>` sources, queue processing now re-grounds festival name against explicit source wording (quotes/`День рождения ...`) when parser-provided name is not present in source text, reducing false merges between unrelated festival series.
- **Festivals (Telegraph)**: `telegra.ph/file`/`graph.org/file` URLs are no longer treated as preview-friendly targets for festival/index covers (upload endpoint is deprecated); safe fallback now relies on Supabase/public HTTPS sources.
- **Festivals Index (Telegraph)**: When no preview-friendly cover is available, the festivals index auto-generates and hosts a safe cover (Supabase) so Telegram can cache/preview the page reliably.
- **Festivals Index (Telegraph)**: `sync_festivals_index_page` now builds from the same “current + near-upcoming” set as rebuild flow (window `FESTIVALS_UPCOMING_HORIZON_DAYS`, default `120`), so the page no longer fills with distant/archive-like festivals.
- **Festivals Index (Telegraph)**: Supabase public cover URLs are normalized (trailing `?` stripped) for more stable Telegram preview caching behavior.
- **Festivals Index (Telegraph)**: Unsafe stored index covers are now auto-replaced with preview-friendly covers (generated/uploaded fallback or explicit `FESTIVALS_INDEX_FALLBACK_COVER_URL`), and Catbox images are excluded from index-card image rendering to prevent broken Telegram cache/preview.
- **Festivals Index (Telegraph)**: Upcoming ordering now anchors to the nearest not-ended festival event (not stale historic `start_date`), and card images are best-effort rehosted to preview-friendly URLs for missing illustrations.
- **E2E (Festival Queue)**: Fixed Telegraph assertions for `og:image` and festival digest parsing (`<br>`/whitespace regexes), eliminating false failures in live checks.
- **E2E (Festival Queue)**: Festival index link assertion now accepts both absolute (`https://telegra.ph/...`) and relative (`/path`) Telegraph URLs.
- **E2E (Festival Queue Prefilled)**: TG scenario now explicitly re-arms canonical sources to `pending` and runs with `--limit=2` to stay deterministic when extra TG items exist in `festival_queue`.
- **Daily Announcements**: Daily post titles now link to the event Telegraph page (`telegraph_url`/`telegraph_path`) instead of Telegram/VK source links.
- **Telegraph**: Fixed occasional `telegraph_build` failures (`'b' tag closed instead of 'i'`) by balancing mis-nested inline tags produced by the lightweight Markdown renderer before `html_to_nodes`.
- **Telegraph (Telegram preview)**: Added optional Telegram preview warm-up after event page publish (`TELEGRAPH_PREVIEW_WARMUP=1`) to trigger `cached_page`/Instant View generation without bloating operator reports.
- **Telegraph (Telegram preview)**: Added Telegraph cache sanitizer (Kaggle/Telethon): new `/telegraph_cache_stats` and `/telegraph_cache_sanitize` commands + scheduler job to probe/warm `cached_page`/preview `photo`, store results in SQLite (`telegraph_preview_probe`), and enqueue rebuilds for persistently failing pages (skips past pages: ended events / past weekends / past months). Manual `/telegraph_cache_sanitize` now shows a Kaggle kernel status message that updates while polling (like `/tg`).
- **Telegraph (Telegram preview)**: Cache sanitizer event target selection now rotates by last probe time (and prioritizes persistent failures) instead of always probing the earliest upcoming events, so pages outside the first LIMIT window get covered over multiple runs.
- **Smart Update**: Added deterministic merge by `date + explicit time + location + related title` before LLM, reducing duplicates from variant titles like `Гегель` vs `Гегель: философия истории` during parser/VK/TG re-imports.
- **Telegraph (Telegram preview)**: Cache sanitizer now treats `webpage.cached_page` (Instant View) as the primary OK signal; missing `webpage.photo` is reported as a warning and no longer triggers regeneration by itself.
- **Telegraph (Telegram preview)**: Kaggle probe now waits for `cached_page` after preview attachment and best-effort refreshes the WebPage via `messages.getWebPage` before reporting `no_cached_page` (reduces false negatives on slow previews).
- **Telegraph (Telegram preview)**: When a Telegraph page cover is only available as WEBP, the builder best-effort creates a JPEG mirror in Supabase Storage (prefix `SUPABASE_TELEGRAPH_COVER_PREFIX`, default `tgcover`) so Telegram Instant View caching is more reliable for event/month/weekend pages.
- **Telegraph Event Pages**: Tiny avatar-like illustrations are now dropped when a real poster-sized image exists (prevents channel avatars/icons from showing up on event pages).
- **Telegram Monitor**: Multi-day posters (several explicit date/time pairs in OCR for one title) are now expanded into separate events when the extractor collapsed them into one date/time.
- **Telegram Monitor**: Poster-only forwarded follow-ups (text post + next-message poster) are now bridged to attach the poster to the previous imported event (best-effort, tight time/id window).
- **Telegram Monitor**: Missing event times are now additionally inferred from poster OCR when the post text lacks explicit time (reduces “date-only” events with missing ICS).
- **Telegram Monitor**: Message-date year rollover correction now applies only to “~1 year drift” cases to avoid rolling genuine near-past dates into the next year.
- **Telegram Monitor**: Multi-event poster matching now prefers returning no posters (instead of wrong posters) when OCR/title/date/time signals are inconclusive.
- **Telegram Monitor**: Public `t.me/s/...` poster fallback no longer captures channel avatars or neighboring-post images; it extracts only photo media from the target post.
- **Telegram Monitor**: For sources with `default_location`, extracted `city` is now derived from the default location (prevents false `rejected_out_of_region` when the post mentions other cities as context, e.g. “(г. Москва)” in speaker bios).
- **Telegram Monitor**: Per-post `/tg` details now wait briefly for `telegraph_build` to materialize the Telegraph link before rendering the operator report (reduces `Telegraph: ⏳ running` cases).
- **Telegram Monitor**: Per-post `/tg` details now also try a direct Telegraph build fallback when the outbox drain doesn’t produce a link quickly (reduces `Telegraph: ⏳ pending` cases).
- **Telegram Monitor (Kaggle)**: Video uploads now use content-addressed keys (`v/sha256/<first2>/<sha256>.<ext>`) with a Supabase Storage existence check to avoid re-uploading duplicates; a legacy fast-path can reuse an existing `v/tg/<document.id>.<ext>` object without re-downloading.
- **Telegram Monitor**: Import now enforces chronological post processing (`message_date` ascending, old→new) before Smart Update to prevent stale posts from overwriting fresher event data in the same run.
- **Telegram Monitor**: Per-post Smart Update reporting now (best-effort) drains JobOutbox tasks (`ics_publish` + `telegraph_build`) for the touched `event_id` before sending details, so Telegraph/ICS links are up-to-date immediately (and DEV snapshots can recreate Telegraph pages on `PAGE_ACCESS_DENIED`).
- **Telegram Monitor**: Import now ignores new Kaggle messages with `events=[]` (unless forced/previously scanned) to reduce noise and avoid polluting popularity baselines; baselines are computed only from posts known to contain events.
- **Locations**: Address display/normalization now strips `ул.`/`улица` and collapses comma-separated fragments (e.g. `ул. Тельмана, 28` → `Тельмана 28`) for a more compact canonical format.
- **Smart Update**: "Фото дня" rubric posts from VK/TG are now treated as non-event content unless strong event signals are present (time/period/invite/tickets/registration).
- **Telegram Monitor**: Popularity markers ⭐/👍 now compare against per-channel medians by default (works even with fresh metrics: one monitoring run is enough); markers also support multi-level outliers (e.g. `⭐⭐⭐`) and baseline lookups are no longer cached in a way that freezes the sample at zero during the run.
- **Smart Event Update**: Псевдо‑фестивали из `docs/reference/holidays.md` теперь применяются внутри Smart Update (не зависит от источника вызова: VK/TG/ручной ввод).
- **Festivals Queue**: Smart Update now recognizes TelegramMonitor outputs with boolean `festival: true` (or `event_type: festival`) and enqueues them into `festival_queue` using the extracted `title` as the festival name when missing.
- **Telegram Monitor (Kaggle)**: Auth now supports `TELEGRAM_AUTH_BUNDLE_S22` (bundle with device params); `TG_SESSION` remains a fallback.
- **Telegram Monitor (Kaggle)**: Ticket giveaways are no longer auto-skipped; text is kept intact and LLM is instructed to ignore giveaway mechanics while preserving event facts when present.
- **Telegram Monitor (Kaggle)**: Fixed hidden link extraction for text-url entities/buttons: links are now exported at message-level (`messages[].links`) and per-event ticket-link mapping no longer breaks due to offset drift; links are no longer accidentally stored inside `posters[].links`.
- **Telegram Monitor (Kaggle)**: Poster/media download no longer relies on date/time heuristics and also supports rich preview images (`webpage.photo`), reducing “Telegraph page without photos” cases; schedule fast-path extraction is conservative (requires 2+ matched lines) to avoid false titles like `", четверг"`. Default `TG_MONITORING_MEDIA_MAX_PER_SOURCE` increased to `12`.
- **Telegram Monitor (Kaggle)**: Open calls / «конкурсный отбор» / «приём заявок» no longer produce events, and event dates are no longer defaulted to the message publish date unless there is an explicit date anchor or an explicit `end_date` for exhibition/fair context (prevents “no date in post → event created for today”).
- **Telegraph**: Event pages force `preview_3d_url` to be the cover image when available.
- **Telegraph**: Event pages render merged `event.description` (not a single legacy `source_text`) so newly merged facts show up on the page.
- **Smart Event Update**: New-text detection prefers full source text (not only excerpts) and records a more “new-facts” snippet in source logs.
- **Smart Event Update**: Clears `preview_3d_url` when the illustration set changes so `/3di` scheduled runs can regenerate 3D previews.
- **Telegraph**: Event page rebuild commits before Telegraph API edit/create calls to avoid holding long SQLite write locks during network operations (reduces `database is locked` contention under concurrent imports/workers).
- **Smart Event Update**: Telegram short-source descriptions are now kept close to the total source volume (post text + poster OCR): create-bundle prompts include a strict `description_budget_chars`, and Smart Update runs an LLM-only `shrink_desc` pass when the model over-expands short sources; also strips neural clichés like «это создаёт ...».
- **Smart Event Update**: Prevented leaking internal headings like `Facts/Added Facts` / `Факты` into public Telegraph descriptions (also strips paragraph-leading `Facts:` and drops internal `Факты для лога источников` blocks); inline quotes in «...» are now promoted to blockquotes for better Telegraph formatting.
- **Smart Event Update**: Added deterministic skip for open-call/application posts (VK/TG) to avoid creating pseudo-events even if upstream extractors misclassify them.
- **Smart Event Update**: Disabled deterministic promo/giveaway/channel-promo/schedule stripping (LLM-only policy) and stopped filtering posters by OCR relevance (keep all posters; OCR is used for ordering/priority only) to avoid events ending up without images.
- **VK Auto Queue**: Auto-import now skips VK posts that are deleted/unavailable at import time (marks inbox rows as `rejected`) and does not create events from stale `vk_inbox.text` when `wall.getById` fails (marks as `failed`, opt-in fallback via `VK_AUTO_IMPORT_ALLOW_STALE_INBOX_TEXT_ON_FETCH_FAIL=1`).
- **VK Intake**: For standup/comedy sources, VK intake now injects an explicit hint into the LLM parse input to make the format visible in the title (e.g. `Стендап: …`) without deterministic post-parse renames.
- **VK Intake**: Fixed a common VK parse bug where a date token like `21.02` (DD.MM) was misread as a time `21:02` (HH:MM); such false-positive times are now stripped when the source contains no real time.
- **VK Intake**: Program/schedule posts (single umbrella event with a time-based program) no longer create multiple duplicate events for each time slot; the importer collapses them into one event with a `time` range.
- **Smart Update**: Sanitizer now demotes overlong Markdown headings back to normal paragraphs and strips inline `Facts:`/`Факты:` prefixes that leaked into public Telegraph pages.
- **Telegram Monitor / Smart Update**: Prevented duplicate events created from a single Telegram post by (1) de-duplicating extracted `events[]` within the message payload and (2) forcing Smart Update match by the source-post anchor when the same message is imported twice in one run (e.g. linked-post enrichment).
- **Telegram Monitor (Kaggle)**: Export now includes message-level `links` extracted from entities and URL-buttons (e.g. “More info”, “билеты”), and best-effort maps them into per-event `ticket_link` when the URL is hidden behind text.
- **Smart Event Update**: Municipal notices (utility outages / road closures) are now deterministically skipped as `skipped_non_event:utility_outage` / `skipped_non_event:road_closure` (not “events to attend”).
- **Telegraph**: Hardened event page rendering against malformed inline HTML (auto-balances common tags and falls back to plain-text body if `html_to_nodes` fails), preventing Telegraph job failures like `'p' tag closed instead of 'i'`.
- **Smart Event Update**: Added additional deterministic skips for auto-ingest sources: `skipped_non_event:book_review`, `skipped_non_event:too_soon`, `skipped_non_event:online_event`.
- **Telegram Monitor**: Import now keeps posters for multi-event posts when poster OCR is empty so extracted events don't end up without illustrations.
- **Telegram Monitor**: Import skips poster-only “events” without any date/time signals on the poster itself (avoids creating events from artwork titles).
- **Telegram Monitor**: Ticket contact patterns like “Билеты у @username” are now converted into `ticket_link=https://t.me/username` and rendered on Telegraph pages.
- **Telegram Monitor**: Ticket links without scheme (e.g. `clck.ru/...`) are now coerced to `https://...` so they render as clickable links.
- **Telegram Monitor**: Per-post progress UI now marks video-only posts (`Медиа: 🎬 видео (фото=0)`) to explain missing illustrations.
- **Telegram Monitor (Kaggle)**: Fallback to local rate limiting when Supabase RPC is missing (PGRST202), so extraction keeps working in dev/test.
- **Telegram Monitor**: Import now infers missing `location_name`/`ticket_link`/bad titles from the message text and (when available) Kaggle-exported message links (best-effort) and the report breaks down skipped/invalid/rejected/nochange counts to explain “extracted vs created” gaps; operator also receives a per-post list of skipped/partial imports with links and reasons.
- **JobOutbox**: Error statuses now record a non-empty `last_error` even for exceptions with empty `str(exc)` (e.g. timeouts); Telegram monitor reports also show proper JobStatus values (so `error` is not displayed as `jobstatus.error`).
- **Telegram Monitor**: Re-scanned posts (same `message_id`) are no longer reprocessed through Smart Update; they update `views/likes` snapshots only and show up as `Посты только для метрик` (with optional popularity markers ⭐/👍).
- **Telegram Monitor**: Interactive `/tg` imports no longer repeat the full “created/updated events” list in the final report (per-post Smart Update details remain; final report keeps popular/skipped blocks). Override with `TG_MONITORING_FINAL_EVENT_LIST=1`.
- **Telegram Monitor (Kaggle)**: Kaggle status polling now tolerates transient network/SSL errors (e.g. `UNEXPECTED_EOF_WHILE_READING`) and keeps the run alive until `COMPLETE/FAILED` or timeout; UI shows a temporary “network error” phase instead of aborting the run.
- **LLM Gateway**: `google_ai_reserve` now retries transient network/SSL failures (`timeout`/`disconnect`/`EOF`) before switching to local limiter fallback, reducing noisy `reserve_rpc_error_fallback` incidents during long imports.
- **Telegram Monitor**: Kaggle polling timeout now scales with the number of configured Telegram sources to avoid false `timeout` failures on large source lists.
- **DB Maintenance**: Added retention cleanup for `telegram_post_metric`/`vk_post_metric` (default 90 days) to bound DB growth.
- **Telegram Sources UI**: Stores and displays Telegram channel title (from Kaggle/Telethon results) next to `@username` to make source lists and reports more readable.
- **Telegram Monitor**: Import now accepts both `schema_version=1` and `schema_version=2`, prefers `sources_meta[].title`, updates `telegram_source.title` when it changes, and persists source metadata/suggestions (`about/links/hash/fetched_at` + `suggested_*`) without auto-overwriting manual `festival_series`.
- **Telegram Monitor**: Added cross-process global lock for monitoring/import (including DEV `Recreate + Reimport`) to prevent duplicate UI progress spam and reduce SQLite `database is locked` incidents when multiple bot instances run concurrently; progress upserts now tolerate no-op edits and de-duplicate duplicate `done` updates.
- **Smart Update**: Prevented erroneous poster pruning when `poster_scope_hashes` is provided but poster selection is empty (common when OCR matching fails); Telegram monitoring now keeps at least one poster for single-event posts more often, so events don’t lose illustrations unexpectedly.
- **Telegraph**: Infoblock-logistics stripping no longer removes sentence-ending punctuation, fixing “text without dots” on Telegraph event pages after Smart Update.
- **Smart Update / Telegraph**: Removed regex-based infoblock-logistics cutting; when duplicates are detected, cleanup is now done via an LLM editor pass (best-effort), otherwise the original text is preserved.
- **Telegram Monitor**: Single-event posts now keep all attached photos (dedupe by sha256); OCR is used for ordering/prioritization, not for dropping posters.
- **E2E Telegram Monitoring**: Added dedicated feature file and more robust step handling for async bot updates.
- **Docs (Locations)**: Restored canonical `docs/reference/locations.md` (fixes redirect-loop) and updated runtime lookup to use it.
- **Event Parse (Gemma)**: Added retry/wait handling on provider rate limits during draft extraction.
- **Telegraph**: Prevented month navigation footer anchoring from truncating event body text when the description contains Markdown/HTML `<hr>` dividers (now treated as internal body dividers).
- **Telegraph**: Fixed BODY_DIVIDER marker detection in footer anchoring (regression: internal dividers were treated as footer `<hr>`, truncating the main event text on some pages).
- **Telegram Monitor**: “🔥 Популярные посты” block now includes Telegraph links when the post is already associated with one or more events.
- **/log**: Source log now lists extra `event_source` rows that have no extracted facts yet (e.g. linked “more info” Telegram posts), so all attached sources are visible to the operator.
- **Telegraph**: Event pages now render `search_digest` even for short bodies and avoid extra blank spacer paragraphs around internal body dividers (`---`/`<hr>`), so dividers don’t create “пустые строки”.
- **Telegraph**: Event page rebuild now filters/replaces broken Catbox/Supabase image URLs before publishing; this prevents Telegram web preview from missing `cached_page` (Instant View) due to `<img>` 404s.
- **Smart Event Update**: Normalized Telegram bullet markers (`·`/`•` → Markdown list) and added a safety-net that re-attaches short source lists when the rewrite drops them, so Telegraph pages don’t lose factual пункты.
- **Smart Event Update**: Prevented create-time over-compression when sources are rich (including poster OCR): if the initial description is too short, Smart Update performs a second-pass full rewrite so Telegraph pages keep a meaningful main text (VK/TG imports).
- **Smart Event Update**: Create-time fallback no longer publishes full `source_text` verbatim when LLM rewrite/bundle is unavailable; it uses `raw_excerpt`/short digest instead and enforces a stricter non-verbatim guard.
- **Smart Event Update**: Legacy pre-Smart description snapshots no longer enter `facts_before` (prevents service phrases leaking into Telegraph text) but are still preserved as a legacy source baseline (`event.source_texts` / `event_source`).
- **Smart Event Update**: Removed “facts for source log” wording from description prompts and explicitly forbids “facts sections” inside `description`, preventing service-like “Факты …” blocks from leaking into public Telegraph pages.
- **Smart Event Update / Telegraph**: Unescaped backslash-escaped quotes (e.g. `\\\"...\\\"`) in event page body rendering to avoid broken-looking quotation marks on Telegraph pages.
- **Smart Event Update**: Create-time LLM bundle can now return an improved `title` using poster OCR headings (`poster_titles`), preventing generic or overlong titles and preserving key semantic markers (e.g. “Масленица”).
- **/log**: Source log no longer labels the source URL as “Telegraph” when the event Telegraph page has not been built yet (shows Telegraph only when available).
- **Telegraph**: Added a hard safety cap for overlong/broken `event.title` when creating/editing Telegraph pages to prevent stuck `TITLE_TOO_LONG` joboutbox failures.
- **Smart Event Update**: One-day “Акция” posts (“билет действует только на указанную дату/только сегодня/завтра”) no longer get a default 1‑month `end_date` even if misclassified as an exhibition.
- **VK intake**: Stopped defaulting missing draft date/time to “today/00:00” (prevents pseudo-events when the parser returns a non-event notice).
- **Event Parse**: Clarified prompt rules to ignore deadline-based notices (“до <date>”) and skip government-service/courses promo posts as non-events.
- **Cleanup**: Supabase Storage deletion now groups objects per bucket by parsing stored public URLs (supports split buckets and avoids leaking media objects when buckets diverge).
- **VK Auto Queue**: Rate-limited rows are now safely deferred back to `pending` (instead of hard-failing), with explicit `inbox_deferred` accounting.
- **VK Intake**: Improved title grounding (fallback for hallucinated/garbled tokens), recap/year-rollover handling, and rejection of stale past-only recap items.
- **Classification**: Normalized board-game meetup misclassification (`мастер-класс` → `встреча` where appropriate).
- **E2E Runtime**: Fail-fast on bot UI messages like `Результат: ошибка ...`; improved manual-tag handling and DB isolation defaults for live runs.
- **Source Log**: Avoids showing duplicate poster URL facts when `Афиша в источнике` equals `Добавлена афиша`.
- **VK**: VK source-post updates track their own hash (`vk_source_hash`) instead of reusing Telegraph `content_hash`, preventing redundant repost/edit churn.
- **Bot (local/dev)**: Running `python main.py` without `WEBHOOK_URL` now defaults to polling (prevents “bot is silent” runs); added `FORCE_POLLING=1` override.

## [1.11.1] - 2026-01-27
### Changed
- **CrumpleVideo**: Updated test mode configuration to use multiple scenes (Kaliningrad, Chernyakhovsk) and extended date range (2 days) for better verification.
- **Testing**: Improvements in `execute_crumple_test.py` and `crumple_video.ipynb` to support multi-city intro testing.

## [1.11.0] - 2026-01-25
### Added
- **Telegram Monitor**: Full release of the Intelligent Monitoring System.
  - **Standard Pipeline**: Events from Kaggle are now processed via the standard `/addevent` pipeline (GPT-4o + deduplication).
  - **Secure Sessions**: Implemented Fernet-based session splitting (Key/Cipher) for Kaggle isolation.
  - **Inline UI**: New `/tg` command with interactive buttons.
  - **Docs**: Comprehensive walkthrough and setup guide.

## [1.10.6] - 2026-01-25
### Changed
- **Video Announce**: Improved poster overlay text cleaning by stripping emojis from `ocr_text` and `description` to prevent font rendering issues.

## [1.10.5] - 2026-01-25
### Added
- **Video Announce**: Implemented `cross_month` layout for "Compact" intro pattern, allowing distinct date placement when events span across month boundaries.

## [1.10.4] - 2026-01-25
### Changed
- **Video Announce**: Refactored `_filter_events_by_poster_ocr` in selection logic to improve code organization and testability.

## [1.10.3] - 2026-01-24
### Fixed
- **Telegram event medallions**: restricted ordinary venue-medallion alias matching to event location fields and repaired Afisha posts where description/festival text had added `kant-island` or `simfoniya-vetra` incorrectly.
- **3D Preview**: Fixed logic in automatic generation to reliably detect and process events with missing previews ("gaps"), scanning the last 14 days.
- **3D Preview**: Added an extra scheduled run at 17:15 to ensure previews are ready for the 18:00 pinned button update.

## [1.10.2] - 2026-01-24
### Fixed
- **Telegram event medallions**: restricted ordinary venue-medallion alias matching to event location fields and repaired Afisha posts where description/festival text had added `kant-island` or `simfoniya-vetra` incorrectly.
- Filtered out past events during parsing to prevent them from being announced.

## [1.10.1] - 2026-01-24
### Fixed
- **Telegram event medallions**: restricted ordinary venue-medallion alias matching to event location fields and repaired Afisha posts where description/festival text had added `kant-island` or `simfoniya-vetra` incorrectly.
- Fixed `TypeError` in parsing results summary when using date objects (Philharmonia parser).

## [1.10.0] - 2026-01-24
### Added
- **Source Parsing**: Added full support for **Kaliningrad Regional Philharmonia** (`filarmonia39.ru`).
  - Implemented Kaggle parser (`ParsePhilharmonia`) that scans proper 6-month window using direct URL navigation.
  - Integration in `/parse` command and scheduled jobs.
  - Supports automatic ticket status updates (`available` / `unavailable`) and price extraction.
  - Proper date normalization to avoid parsing errors.

### Fixed
- **Telegram event medallions**: restricted ordinary venue-medallion alias matching to event location fields and repaired Afisha posts where description/festival text had added `kant-island` or `simfoniya-vetra` incorrectly.
- **Source Parsing**: Updated `requirements.txt` to include `beautifulsoup4` and `lxml` for local parsing utilities if needed.

## [1.9.13] - 2026-01-24
### Changed
- **CrumpleVideo**: Minor metadata updates in notebook.


## [1.9.12] - 2026-01-24
### Added
- **Video Announce**: Implemented "Poster Overlays" feature. Uses Google Gemma to check if posters are missing Title/Date/Time/Location. Adds an overlay badge to the video if critical info is missing.
- **Dependencies**: Added `google-generativeai`.

## [1.9.11] - 2026-01-24
### Fixed
- **Telegram event medallions**: restricted ordinary venue-medallion alias matching to event location fields and repaired Afisha posts where description/festival text had added `kant-island` or `simfoniya-vetra` incorrectly.
- **Scheduler**: Fixed `_job_wrapper` to accept `**kwargs`, resolving `ValueError` when registering jobs with keyword arguments (like `3di_scheduler` with `chat_id`).

## [1.9.10] - 2026-01-24
### Fixed
- **Telegram event medallions**: restricted ordinary venue-medallion alias matching to event location fields and repaired Afisha posts where description/festival text had added `kant-island` or `simfoniya-vetra` incorrectly.
- **Scheduler**: Added `_register_job` wrapper to prevent scheduler startup crashes if a single job fails to register.
- **Scheduler**: Added explicit "SCHED skipping" logs when optional jobs (source parsing, 3di) are disabled via env.

## [1.9.9] - 2026-01-24
### Fixed
- **Telegram event medallions**: restricted ordinary venue-medallion alias matching to event location fields and repaired Afisha posts where description/festival text had added `kant-island` or `simfoniya-vetra` incorrectly.
- **CrumpleVideo**: Improved FFmpeg robustness with file existence checks, audio merge validation, and mpeg4 fallback.
- **Video Announce**: Enhanced polling reliability with retry logic (3 attempts) and recursive file search in output directory.

## [1.9.8] - 2026-01-23
### Changed
- **CrumpleVideo**: Updated test mode to use 5 scenes (was 1), samples=15, render_pct=84.
- **Video Announce**: Increased Kaggle timeout from 40 to 150 minutes to handle queue delays.
- **Kaggle Assets**: Fixed dataset slug format to `video-afisha-session-{id}` for compatibility.

## [1.9.7] - 2026-01-21
### Changed
- **CrumpleVideo**: Adjusted audio start timestamp to 1:17 (was 1:10) for better intro sync.
- **CrumpleVideo**: Increased `is_test_mode` render quality: samples raised to 18, percentage to 70% for clearer previews.


## [1.9.6] - 2026-01-21
### Fixed
- **Telegram event medallions**: restricted ordinary venue-medallion alias matching to event location fields and repaired Afisha posts where description/festival text had added `kant-island` or `simfoniya-vetra` incorrectly.
- **Video Announce**: Improved random_order fallback and added notebook logging.
- **Tests**: Fixed import error in `test_video_announce_selection.py`.


## [1.9.5] - 2026-01-20
### Added
- **Preview 3D**: Автоматическая генерация 3D-превью (`/3di`) по расписанию (`ENABLE_3DI_SCHEDULED=1`, `THREEDI_TIMES_LOCAL`).
- **Source Parsing**: Поддержка дневного автозапуска (`ENABLE_SOURCE_PARSING_DAY`, `SOURCE_PARSING_DAY_TIME_LOCAL`).
- **Source Parsing**: Защита от холостого парсинга — если сигнатуры страниц театров не изменились, повторный парсинг пропускается.

### Changed
- **Config**: Часовые пояса для шедулеров теперь настраиваются явно (`SOURCE_PARSING_TZ`, `SOURCE_PARSING_DAY_TZ`, `THREEDI_TZ`).
### Added
- **Source Parsing**: Автозапуск парсинга по расписанию (по умолчанию 02:15 KGD). Настройка через `ENABLE_SOURCE_PARSING=1` и `SOURCE_PARSING_TIME_LOCAL`.
- **Source Parsing**: Таймауты для OCR (60 сек) и скачивания изображений.
- **Source Parsing**: Детальная диагностика событий (через `SOURCE_PARSING_DIAG_TITLE`).
- **Source Parsing**: Логи теперь сохраняются в Persistent Volume `/data/parse_debug`.

### Fixed
- **Telegram event medallions**: restricted ordinary venue-medallion alias matching to event location fields and repaired Afisha posts where description/festival text had added `kant-island` or `simfoniya-vetra` incorrectly.
- **Source Parsing**: Улучшена обработка ошибок в боте и на сервере, предотвращены "молчаливые" падения.
- **Source Parsing**: OCR отключен по умолчанию для источника `tretyakov` (`SOURCE_PARSING_DISABLE_OCR_SOURCES`) для стабильности.
- **CrumpleVideo**: Test "Tomorrow" renders now use lower samples and resolution to speed up single-scene previews.
- **CrumpleVideo**: Test-mode intro previews now default to `STICKER_YELLOW` when no explicit pattern is provided.
- **Intro Visuals**: Restored the dark default palette and added a yellow theme via `_YELLOW` patterns.

## [1.9.3] - 2026-01-20
### Fixed
- **Telegram event medallions**: restricted ordinary venue-medallion alias matching to event location fields and repaired Afisha posts where description/festival text had added `kant-island` or `simfoniya-vetra` incorrectly.
- **Source Parsing**: Исправлена нормализация локаций Третьяковки — теперь сохраняется информация о сцене (`Кинозал`/`Атриум`), что позволяет различать события в одном месте в одно время. Ранее события в разных залах ошибочно определялись как дубликаты.
- **Source Parsing**: Добавлен label `🎨 Третьяковка` в отчёты `/parse`.
- **Kaggle Assets**: Preserve existing Kaggle kernel dataset sources while appending new ones, and restore `generate_intro_image` in the CrumpleVideo notebook.
- **CrumpleVideo**: Move `_resolve_image_path` to module scope so the main pipeline can call it safely.
- **CrumpleVideo**: Define `is_last` before building the intro segment to avoid `UnboundLocalError` in production.

## [1.9.2] - 2026-01-20
### Fixed
- **Telegram event medallions**: restricted ordinary venue-medallion alias matching to event location fields and repaired Afisha posts where description/festival text had added `kant-island` or `simfoniya-vetra` incorrectly.
- **Kaggle Assets**: Fixed `ModuleNotFoundError` by moving assets and `pattern_preview.py` to a dedicated Kaggle Dataset (`video-announce-assets`) and mounting it in the kernel.
### Fixed
- **Telegram event medallions**: restricted ordinary venue-medallion alias matching to event location fields and repaired Afisha posts where description/festival text had added `kant-island` or `simfoniya-vetra` incorrectly.
- CrumpleVideo Kaggle kernel now loads `pattern_preview` via the `video-announce-assets` dataset instead of local files.

## [1.9.1] - 2026-01-20
### Fixed
- **Telegram event medallions**: restricted ordinary venue-medallion alias matching to event location fields and repaired Afisha posts where description/festival text had added `kant-island` or `simfoniya-vetra` incorrectly.
- **Kaggle Kernel ID**: Fixed a bug where `kaggle_client.py` was forcing the legacy `video-afisha` kernel ID, preventing `CrumpleVideo` updates.
- **Intro Visuals**: Integrated verified `pattern_preview` logic into the `CrumpleVideo` kernel to ensure correct fonts and alignment in production.
- **Outro Animation**: Disabled physics simulation (crumpling) for the Outro scene, ensuring it remains static/readable.

## [1.9.0] - 2026-01-20

### Added
- **Video Announce**: Automated "Tomorrow" pipeline (`/v` -> `🚀 Запуск Завтра`).
- **Video Announce**: Test mode (`/v` -> `🧪 Тест Завтра`) for single-scene verification.
- **Video Announce**: Randomize event order selection (prioritizing OCR candidates).
- **Video Announce**: Visual improvements for City/Date intro layout.

## [1.8.2] - 2026-01-07

### Fixed
- **Telegram event medallions**: restricted ordinary venue-medallion alias matching to event location fields and repaired Afisha posts where description/festival text had added `kant-island` or `simfoniya-vetra` incorrectly.
- **Channel Navigation Buttons**: Buttons ("Today", "Tomorrow" etc.) are now ONLY added if the post contains `#анонс`, `#анонсКалининград` or `#анонскалининград` hashtags. Fixes EVE-13 where buttons appeared in all channel posts.

## [1.8.1] - 2026-01-05

### Fixed
- **Telegram event medallions**: restricted ordinary venue-medallion alias matching to event location fields and repaired Afisha posts where description/festival text had added `kant-island` or `simfoniya-vetra` incorrectly.
- **Channel Navigation Buttons**: Исправлено получение постов канала — добавлен `channel_post` в `allowed_updates` webhook.
- **Channel Navigation Buttons**: Исправлен доступ к `db` и `bot` в хэндлере — теперь берутся из модуля `main`.
- **Channel Navigation Buttons**: Исправлен фильтр команд — проверка `/` вынесена внутрь хэндлера.

## [1.8.0] - 2026-01-05

### Added
- **Channel Navigation Buttons**: Добавлены inline-кнопки навигации для постов в канале:
  - «📅 Сегодня» — ссылка на текущий месяц
  - «📅 Завтра» — ссылка на специальную страницу завтрашнего дня (33% шанс)
  - «📅 Выходные» — ссылка на ближайшие выходные (33% шанс)
  - «📅 [Месяц]» — ссылка на следующий месяц (33% шанс)
  - Алгоритм `random.choice` для равномерного распределения
  - Модель `TomorrowPage` для кэширования страниц «завтра»
  - Фильтрация рубрик и автоматических постов (не добавляем кнопки)
- **3D Preview on Split Pages**: На страницах месяца с большим количеством событий (>30) теперь отображаются 3D-превью, если они есть (обычные фото скрываются).

### Changed
- Навигация в подвале спец-страниц (`/special`, Tomorrow, Weekend): текущий месяц теперь кликабельный.

## [1.7.8] - 2026-01-04

### Added
- **🏛 Dom Iskusstv Parsing**: Полноценная интеграция парсера Дома искусств с Kaggle:
  - Кнопка "🏛 Дом искусств" в главном меню для ввода ссылки на спецпроект
  - Кнопка "🏛 Извлечь из Дом искусств" в VK review для автоматического парсинга
  - Kaggle notebook `ParseDomIskusstv` для скрейпинга событий с сайта
  - Автоматическое создание Telegraph страниц с билетами, фото и полным описанием
  - BDD E2E тесты для всех сценариев парсинга
- **E2E Testing**: Добавлен фреймворк для E2E BDD тестов (`tests/e2e/`):
  - `HumanUserClient` — обёртка Telethon с имитацией человеческого поведения
  - BDD сценарии на Gherkin с русским синтаксисом
  - Верификация контента Telegraph страниц (проверка наличия 🎟, Билеты, руб.)

### Fixed
- **Telegram event medallions**: restricted ordinary venue-medallion alias matching to event location fields and repaired Afisha posts where description/festival text had added `kant-island` or `simfoniya-vetra` incorrectly.
- **Telegraph PAGE_ACCESS_DENIED Fallback**: При ошибке редактирования Telegraph страницы (PAGE_ACCESS_DENIED) теперь автоматически создаётся новая страница вместо сбоя.
- **Telegraph Rebuild on Event Update**: Вызов `update_event_ticket_status` теперь триггерит перестройку Telegraph страницы, гарантируя актуальность данных о билетах.
- **Dom Iskusstv Updated Events Links**: Ссылки на Telegraph отображаются для обновлённых событий (добавлено отслеживание `updated_event_ids`).
- **Events List Message Length**: Fallback на компактный формат при превышении лимита Telegram (4096 символов).
- **Фестивали**: 3D превью над заголовком события на странице фестиваля.

### Changed
- **Фестивали**: `/festivals_fix_nav` пропускает архивные фестивали без будущих событий.

## [1.7.7] - 2026-01-02

### Added
- **3D Preview**: Добавлена кнопка "🌐 All missing" в меню `/3di` для генерации превью всех будущих событий без preview_3d_url одним нажатием.
- **Фестивали**: Добавлена кнопка "🔄 Обновить события" в меню редактирования фестиваля (`/fest edit`) для обновления списка событий на Telegraph-странице фестиваля.

## [1.7.5] - 2026-01-02

### Changed
- Increased event limit for 3D previews on month pages from 10 to 30.

## [1.7.6] - 2026-01-02

### Fixed
- **Telegram event medallions**: restricted ordinary venue-medallion alias matching to event location fields and repaired Afisha posts where description/festival text had added `kant-island` or `simfoniya-vetra` incorrectly.
- **3D Preview**:
  - **Notebook Cleanup**: Kaggle notebook now performs aggressive cleanup (`rm -rf`) of Blender binary and image directories before completion. This prevents the bot from downloading massive amount of data (hundreds of MBs) and ensures only the result JSON is retrieved, fixing "Result not applied" errors.

## [1.7.4] - 2026-01-02

### Added
- **Telegraph**: Для событий с длинным описанием (>500 символов) теперь отображается краткое описание (`search_digest`) над полным текстом, разделённое горизонтальной линией. Улучшает читаемость страниц событий.

### Fixed
- **Telegram event medallions**: restricted ordinary venue-medallion alias matching to event location fields and repaired Afisha posts where description/festival text had added `kant-island` or `simfoniya-vetra` incorrectly.
- **Tretyakov Parser**: 
  - Исправлена навигация по календарю — теперь парсер корректно находит все даты через стрелку `.week-calendar-next`.
  - Исправлено извлечение времени — парсер теперь прокручивает календарь к нужной дате перед кликом, устраняя ошибки `00:00` для дат на других страницах календаря.
  - Добавлена полная поддержка min/max цен из всех секторов.
  - Добавлена дедупликация событий с объединением фото (исполнитель приоритет над фестивалем).

## [1.7.3] - 2026-01-02

### Added
- **3D Preview**: Added "Only New" button to `/3di` command. Allows generating missing previews for new events without reprocessing existing ones.
- **Pyramida**: Fixed price parsing from ticket widget. Now extracts specific prices (e.g. "500 ₽") and price ranges ("500 - 1000 ₽"), ensuring correct `ticket_status` ("available" instead of "unknown").

## [1.7.2] - 2026-01-02

### Changed
- **3D Preview Aesthetics**:
    - **Soft Shadows**: Increased light source angle to 10° for softer, more realistic shadows.
    - **Cinematic Rotation**: The first card in the stack is now slightly rotated (-3°) for a more dynamic look.

## [1.7.1] - 2026-01-02

### Fixed
- **Telegram event medallions**: restricted ordinary venue-medallion alias matching to event location fields and repaired Afisha posts where description/festival text had added `kant-island` or `simfoniya-vetra` incorrectly.
- **3D Preview**: Fixed argument parsing in `/3di` command to support running from image captions and avoid errors when `message.text` is None (aiogram v3 compatibility).

## [1.7.0] - 2026-01-02

### Added
- **3D Preview**: Added `/3di multy` command mode. Generates previews only for events with 2 or more images, filtering out single-image events.
- **3D Preview**: Improved lighting with a new "Shadow Lift" fill light. This makes cards 2, 3, and 4 readable by softening the hard shadows while maintaining the dramatic texture.

## [1.6.11] - 2026-01-02

### Changed
- **Configuration**: Increased Kaggle polling timeout from 30 minutes to 4 hours to accommodate CPU fallback scenarios.

## [1.6.10] - 2026-01-01

### Fixed
- **Telegram event medallions**: restricted ordinary venue-medallion alias matching to event location fields and repaired Afisha posts where description/festival text had added `kant-island` or `simfoniya-vetra` incorrectly.
- **Source Parsing**: Исправлено формирование `short_description` для событий из `/parse`. Усилен промпт LLM — добавлены подробные правила генерации `short_description` (REQUIRED поле, one-sentence summary с примерами). Убран fallback на `full_description` (многострочный текст), fallback на title используется только в крайнем случае с логированием warning.
- **Special Pages**: Added support for 3D generated previews (`preview_3d_url`) in special pages. If available, the 3D preview is used as the main event image, prioritizing it over regular photos.

## [1.6.9] - 2026-01-01

### Changed
- **3D Preview**: Changed the Blender background color from dark gray to pure Black (#000000) for better integration with both light and dark Telegraph themes.

## [1.6.8] - 2026-01-01

### Refinements
- **3D Preview**:
  - **Cover Logic**: 3D preview is now used as the Telegraph page cover ONLY if the event has 2 or more source photos. If there is only 1 photo, the original is preserved.
  - **Transparency**: Added a dark background to the Blender scene to fix transparency rendering issues in Telegraph.
  - **Composition**: Improved layout for single images (< 3 photos) to use a centered single plane instead of the carousel.

### Refined
- **3D Preview**: Use the preview image as the leading Telegraph photo, add a dark scene background, and simplify layout when fewer than three images are available.

## [1.6.7] - 2026-01-01

### Fixed
- **Telegram event medallions**: restricted ordinary venue-medallion alias matching to event location fields and repaired Afisha posts where description/festival text had added `kant-island` or `simfoniya-vetra` incorrectly.
- **3D Preview**: Fixed critical bug where database session variable shadowed the user session dictionary, causing "AsyncSession object does not support item assignment" error.

## [1.6.6] - 2026-01-01

### Performance
- **3D Preview**:
  - Notebook now cleans up Blender binaries and input files before completion, leaving only `output.json`. This dramatically speeds up the result download (from minutes to seconds) and prevents timeouts.
  - Handler now actively cleans up temporary download directories in `/tmp` to save disk space.

## [1.6.5] - 2026-01-01

### Fixed
- **Telegram event medallions**: restricted ordinary venue-medallion alias matching to event location fields and repaired Afisha posts where description/festival text had added `kant-island` or `simfoniya-vetra` incorrectly.
- **3D Preview**:
  - Increased output download retry limit to 10 attempts (50s total timeout).
  - Implemented automatic Month Page rebuild triggering after 3D preview application.
  - Added detailed final report in Telegram with links to the updated month page and events.

## [1.6.4] - 2026-01-01

### Fixed
- **Telegram event medallions**: restricted ordinary venue-medallion alias matching to event location fields and repaired Afisha posts where description/festival text had added `kant-island` or `simfoniya-vetra` incorrectly.
- **3D Preview**: Added 3 retry attempts for downloading output.json from Kaggle (handles API race conditions).

## [1.6.3] - 2026-01-01

### Fixed
- **Telegram event medallions**: restricted ordinary venue-medallion alias matching to event location fields and repaired Afisha posts where description/festival text had added `kant-island` or `simfoniya-vetra` incorrectly.
- **3D Preview**: Added 15s delay after dataset creation in handler (syncing pattern with video_announce) to ensure dataset availability before kernel start.

## [1.6.2] - 2026-01-01

### Fixed
- **Telegram event medallions**: restricted ordinary venue-medallion alias matching to event location fields and repaired Afisha posts where description/festival text had added `kant-island` or `simfoniya-vetra` incorrectly.
- **3D Preview**: Added 60s retry loop for payload detection in Kaggle notebook to handle dataset mounting latency.

## [1.6.1] - 2026-01-01

### Fixed
- **Telegram event medallions**: restricted ordinary venue-medallion alias matching to event location fields and repaired Afisha posts where description/festival text had added `kant-island` or `simfoniya-vetra` incorrectly.
- **3D Preview**:
  - Fixed payload path detection in Kaggle notebook (now uses `rglob`).
  - Added "fail fast" logic in notebook if payload is missing.
  - Implemented live status updates in Telegram message during polling.
  - Added `asyncio.Lock` to serialize concurrent generation requests.
  - Fixed output directory collisions by using per-session paths.

## [1.6.0] – 2026-01-01

### Added
- **3D Preview Feature**:
  - Added `preview_3d_url` to `Event` model.
  - Created `/3di` command for generating 3D previews using Kaggle.
  - Implemented Kaggle orchestration pipeline (dataset -> kernel -> polling -> db update).
  - Added support for GPU rendering on Kaggle.
  - Integrated 3D previews into Telegraph month pages (displayed as main image).

## [1.5.3] – 2026-01-01
- **Performance**: Оптимизация LLM-вызовов в `/parse` — унифицирована логика `find_existing_event` с `upsert_event`. Теперь существующие события распознаются до вызова LLM, что значительно снижает расход токенов и время обработки.

## [1.5.2] – 2025-12-31
- **Logging**: логируются выбор kernel, путь локального kernel и состав файлов при push в Kaggle.

## [1.5.1] – 2025-12-31
- **Fix**: В импортировании payload и перезапуске последней сессии добавлен шаг выбора kernel перед рендером, чтобы избежать 403.
## [1.5.0] – 2025-12-31
- **Fix**: Исправлена маска MoviePy в Kaggle-ноутбуке `video_afisha.ipynb` — маска остается 2D для корректного blit.
- **Feature**: Добавлена кнопка "📥 Импортировать payload" для запуска рендера видео-анонса из сохранённого `payload.json` без этапа подбора событий.

## [1.4.6] – 2025-12-31
- **Fix**: Исправлена ошибка фильтрации в `/special`: события больше не скрываются, если у него ошибочно указан `end_date` в прошлом (проверяется `max(date, end_date)`).
- **Refinement**: Очистка описаний Музтеатра и Кафедрального собора на продакшене.
- **Fix**: Исправлена дата и метаданные события в Веселовке.
- **Infrastructure**: Введено правило изоляции временных скриптов в папке `scripts/`.

## [1.4.5] – 2025-12-31

### Fixed
- **Telegram event medallions**: restricted ordinary venue-medallion alias matching to event location fields and repaired Afisha posts where description/festival text had added `kant-island` or `simfoniya-vetra` incorrectly.
- **Muzteatr Parser**: Fixed empty descriptions by extracting text from `og:description` meta tags (site structure changed).

## [1.4.4] - 2025-12-31

### Fixed
- **Telegram event medallions**: restricted ordinary venue-medallion alias matching to event location fields and repaired Afisha posts where description/festival text had added `kant-island` or `simfoniya-vetra` incorrectly.
- **Dramteatr Parser**: Fixed DOM traversal issue where date block was missed because it is a sibling of the link wrapper.

## [1.4.3] - 2025-12-31

### Fixed
- **Telegram event medallions**: restricted ordinary venue-medallion alias matching to event location fields and repaired Afisha posts where description/festival text had added `kant-island` or `simfoniya-vetra` incorrectly.
- **Dramteatr Parser**: Fixed date extraction (incomplete dates like "31 ДЕКАБР") using CSS selectors.
- **Parsing**: Improved duplicate detection with fuzzy title matching (Codex).
- **Video Announce**: Filter out "sold_out" events from video digests by default.
- **UI**: Minor adjustment to ticket icon order in summaries.

## [1.4.2] - 2025-12-31

### Changed
- **Source Parsing**: Улучшен алгоритм сопоставления событий (parser.py) — добавлено извлечение стартового времени для более точного поиска дубликатов.
- **Source Parsing**: Добавлено детальное логирование (per-event logging) с метриками (LLM usage, duration).

## [1.4.1] - 2025-12-31

### Fixed
- **Telegram event medallions**: restricted ordinary venue-medallion alias matching to event location fields and repaired Afisha posts where description/festival text had added `kant-island` or `simfoniya-vetra` incorrectly.
- **Source Parsing**: Раскомментированы блоки Драмтеатра и Музтеатра в ноутбуке `ParseTheatres`.

## [1.4.0] - 2025-12-31

### Added
- **Special Pages**: Новая команда `/special` для генерации праздничных Telegraph-страниц. Поддержка произвольного периода (1–14 дней), дедупликация событий с одинаковыми названиями (объединение в блок с несколькими временами), загрузка обложки, автоматическое сокращение периода при превышении лимита Telegraph.
- **Special Pages**: Нормализация названий локаций при генерации страницы (удаление дублей адресов).
- **Special Pages**: Улучшили навигацию — добавлена навигация по месяцам в футере страницы.
- **Source Parsing**: Улучшен Kaggle-ноутбук `ParsePyramida` для более надежного парсинга.

### Fixed
- **Telegram event medallions**: restricted ordinary venue-medallion alias matching to event location fields and repaired Afisha posts where description/festival text had added `kant-island` or `simfoniya-vetra` incorrectly.
- **System**: Исправлен конфликт `sys.modules` при запуске бота, вызывавший ошибку доступа к базе данных (`get_db() -> None`) в динамически загружаемых модулях.
- **Month/Weekend Pages**: Исправлено отсутствие дат и времени на страницах месяцев и выходных в Telegraph. Теперь дата и время отображаются корректно в формате "_31 декабря 19:00, Место, Город_".
## [1.3.7] - 2025-12-31

### Added
- **Telegraph**: Телефонные номера на страницах событий теперь кликабельные (ссылки `tel:`). Поддерживаются форматы: +7, 8, локальные номера.
- **Performance**: Отложенные перестройки страниц (Deferred Rebuilds) — задачи `month_pages` и `weekend_pages` откладываются на 15 минут для оптимизации при массовом добавлении событий.
- **Conditional Images**: На месячных и выходных страницах Telegraph отображаются изображения событий, если на странице менее 10 событий.
- **EVENT_UPDATE_SYNC**: Добавлена поддержка синхронного режима для тестирования отложенных задач.

### Changed
- **/parse limit**: Лимит одновременно добавляемых событий снижен с 10 до 5 для стабильности.
- **/parse rebuild**: Убрана автоматическая пересборка Telegraph страниц после `/parse` — теперь используется стандартная очередь отложенных задач.

### Fixed
- **Telegram event medallions**: restricted ordinary venue-medallion alias matching to event location fields and repaired Afisha posts where description/festival text had added `kant-island` or `simfoniya-vetra` incorrectly.
- **/parse month_pages**: При добавлении событий через `/parse` теперь гарантированно создаются задачи `month_pages` для всех затронутых месяцев for deferred rebuild.
- **Deferred Rebuilds**: Исправлен обход отложенности — `_drain_nav_tasks` больше не создаёт немедленные follow-up задачи если уже есть отложенная задача для event_id. Это предотвращает преждевременную пересборку страниц Telegraph.
- **VK Inbox**: Исправлено отсутствие ссылки на Telegraph страницу в отчёте оператору ("✅ Telegraph — "). Теперь бот ожидает создания страницы перед отправкой ответа (до 10 секунд).
- **Deferred Rebuilds**: Убран синхронный вызов `refresh_month_nav` при обнаружении нового месяца, вызывавший немедленную пересборку всех страниц. Теперь новые месяцы обрабатываются через отложенную очередь.
- **Deferred Rebuilds**: `schedule_event_update_tasks` по умолчанию теперь использует `drain_nav=False`, гарантируя соблюдение 15-минутной задержки перед сборкой.
- **Deferred Rebuilds TTL**: Исправлено преждевременное истечение (expiration) отложенных задач — TTL теперь считается от момента запланированного выполнения (`next_run_at`), а не от момента создания (`updated_at`). Ранее задачи с 15-минутной отложенностью истекали через 10 минут (TTL=600с).
- **Rebuild Notifications**: При автоматической пересборке страниц теперь суперадминам приходит уведомление с перечнем обновлённых месяцев.
- **Navigation Update**: При добавлении события на новый месяц (например, Апрель) теперь обновляются футеры навигации на всех существующих страницах (Январь, Февраль и т.д.).
- **Year Suffix**: Исправлено отображение года в навигации — "2026" добавляется только к Январю или при смене года, а не ко всем месяцам.
- **Spam Removal**: Удалены отладочные сообщения `NAV_WATCHDOG`, которые отправлялись в чат оператора при каждой отложенной задаче.
- **Retry Logic**: При ошибке `CONTENT_TOO_BIG` флаг `show_images` теперь корректно прокидывается в ретрай.
- **Test Stability**: `main_part2.py` теперь безопаснее импортировать напрямую (fallback для `LOCAL_TZ`, `format_day_pretty`).
- **Photo URL Validation**: Добавлена проверка схемы `http` для `photo_urls`.

## [1.3.5] - 2025-12-29

### Fixed
- **Telegram event medallions**: restricted ordinary venue-medallion alias matching to event location fields and repaired Afisha posts where description/festival text had added `kant-island` or `simfoniya-vetra` incorrectly.
- **Pyramida**: Исправлен парсинг дат в формате `DD.MM.YYYY HH:MM` (например `21.03.2026 18:00`). Ранее такие даты не распознавались и события не добавлялись.

## [1.3.4] - 2025-12-29

### Fixed
- **Telegram event medallions**: restricted ordinary venue-medallion alias matching to event location fields and repaired Afisha posts where description/festival text had added `kant-island` or `simfoniya-vetra` incorrectly.
- **Pyramida**: Исправлена ошибка ("missing FSInputFile"), из-за которой не отправлялся JSON файл с результатом парсинга.
- **Pyramida**: Включено OCR для событий, добавляемых через кнопку в VK Review (ранее работало только для `/parse`).

## [1.3.3] - 2025-12-29

### Fixed
- **Telegram event medallions**: restricted ordinary venue-medallion alias matching to event location fields and repaired Afisha posts where description/festival text had added `kant-island` or `simfoniya-vetra` incorrectly.
- **Pyramida**: Добавлено отображение статуса работы Kaggle (Running/Poling) в чате. Теперь пользователь видит прогресс выполнения ноутбука.

## [1.3.2] - 2025-12-29

### Added
- **Source Parsing**: Добавлена поддержка OCR (распознавание текста) для событий из Pyramida и /parse. Теперь афиши скачиваются, распознаются и текст используется для улучшения описания события.

## [1.3.1] - 2025-12-29

### Fixed
- **Telegram event medallions**: restricted ordinary venue-medallion alias matching to event location fields and repaired Afisha posts where description/festival text had added `kant-island` or `simfoniya-vetra` incorrectly.
- **Pyramida**: Исправлен парсинг описания событий (корректный селектор для Playwright/BS4)
- **Pyramida**: Добавлена отправка JSON файла с результатами парсинга в чат
- **Docs**: Уточнено, что OCR для Pyramida не выполняется

## [1.3.0] - 2025-12-29

### Added
- **Pyramida extraction**: Новая кнопка "🔮 Извлечь из Pyramida" в VK review flow для автоматического парсинга событий с pyramida.info. Извлекает ссылки из поста, запускает Kaggle notebook, добавляет события в базу. См. [docs/PYRAMIDA.md](docs/PYRAMIDA.md)
- **Pyramida manual input**: Кнопка "🔮 Pyramida" в меню /start (для супер-админов) для ручного ввода

## [1.2.17] - 2025-12-29



### Added
- **source_parsing**: Новый Kaggle-ноутбук `ParseTheatres` с полем `description`
- **docs**: Документация `/parse` в `docs/pipelines/source-parsing.md`

### Fixed
- **Telegram event medallions**: restricted ordinary venue-medallion alias matching to event location fields and repaired Afisha posts where description/festival text had added `kant-island` or `simfoniya-vetra` incorrectly.
- **source_parsing**: События из `/parse` теперь корректно появляются в ежедневном анонсе — исправлен подсчёт новых vs обновлённых событий
- **source_parsing**: Отчёт теперь показывает 🔄 Обновлено для существующих событий (ранее не отображалось)
- **source_parsing**: Добавлено debug-логирование в `find_existing_event` для диагностики
- **source_parsing**: Прогресс теперь редактирует одно сообщение вместо множества
- **source_parsing**: Поле `description` корректно передаётся в БД из парсера

## [1.2.15] - 2025-12-28

### Fixed
- **Telegram event medallions**: restricted ordinary venue-medallion alias matching to event location fields and repaired Afisha posts where description/festival text had added `kant-island` or `simfoniya-vetra` incorrectly.
- **source_parsing**: Исправлено добавление событий — теперь используется `persist_event_and_pages` вместо несуществующего `persist_event_draft`
- **source_parsing**: Добавлена отправка JSON файлов из Kaggle в ответ на `/parse`
- **source_parsing**: Улучшено логирование создания событий

## [1.2.14] - 2025-12-28

### Added
- Улучшено логирование модуля `source_parsing` для отладки команды `/parse`:
  - Логирование при получении команды и проверке прав
  - Логирование старта и завершения Kaggle-ноутбука
  - Логирование количества полученных событий

## [1.2.13] - 2025-12-28

### Fixed
- **Telegram event medallions**: restricted ordinary venue-medallion alias matching to event location fields and repaired Afisha posts where description/festival text had added `kant-island` or `simfoniya-vetra` incorrectly.
- Улучшен промпт `about_fill_prompt` для видеоанонсов: теперь LLM явно включает title в about когда ocr_title пуст.
- Синхронизированы правила about в `selection_prompt` и `about_fill_prompt`.

## [1.2.1] - 2025-12-27

### Fixed
- **Telegram event medallions**: restricted ordinary venue-medallion alias matching to event location fields and repaired Afisha posts where description/festival text had added `kant-island` or `simfoniya-vetra` incorrectly.
- Исправлено дублирование заголовков выходных дней ("суббота/воскресенье") на месячных Telegraph-страницах при инкрем ентальном обновлении

## [1.2.0] - 2025-12-27
### Fixed
- **Telegram event medallions**: restricted ordinary venue-medallion alias matching to event location fields and repaired Afisha posts where description/festival text had added `kant-island` or `simfoniya-vetra` incorrectly.
- Fixed critical `TypeError` in video announce generation caused by mismatched arguments in `about` text normalization calls across `scenario.py`, `selection.py`, and `finalize.py`.

## [1.1.1] - 2025-12-27
### Fixed
- **Telegram event medallions**: restricted ordinary venue-medallion alias matching to event location fields and repaired Afisha posts where description/festival text had added `kant-island` or `simfoniya-vetra` incorrectly.
- Fixed bug where `search_digest` was not saved to database during event creation via text import.
- Updated `about_fill_prompt` to preserve proper nouns (e.g. "ОДИН ДОМА") in about text.
- Removed anchor prepending logic in `about.py`, making LLM fully responsible for about text generation.
- Updated agent instructions to require explicit user command for production deployment.

<!-- Новые изменения добавляй сюда -->
- Исправлен сбор логов с Kaggle: теперь `poller.py` корректно скачивает логи из вложенных директорий и пакует их в zip-архив, если файлов больше 10.

---

## [1.1.0] – 2025-12-27

### Added

- **Развернуть всех кандидатов**: в UI выбора событий появилась кнопка «+ Все кандидаты», разворачивающая полный список событий в 5-колоночный формат для ручного добавления.
- **Экран сортировки**: кнопка «🔀 Сортировка» открывает экран с выбранными событиями и кнопками ⬆️/⬇️ для изменения порядка показа в видео.
- **Текущие выходные**: если сегодня суббота или воскресенье, в периодах появляются две кнопки — «Эти выходные (дата)» и «Выходные (следующая дата)».

---

## [1.0.0] – 2025-12-27

> **Первый мажорный релиз** — введено семантическое версионирование (SemVer).

### Added

- Исправили падение при запуске: добавили импорт `dataclass` для работы альбомов в видео-анонсах и других обработчиках.
- Видео-анонсы перестали искажать LLM-описания: строки `about` теперь лишь очищаются от лишних пробелов/эмодзи, а усечение и дедупликация слов остаются только для резервного текста.
- Перевели справочник сезонных праздников на локализованный формат дат `DD.MM` и текстовые диапазоны, сохранили столбец `tolerance_days` и обновили парсер импорта под новый формат.
- `/vk_misses` superadmins review fresh Supabase samples: the bot pulls post text, up to ten images, filter reasons, and matched keywords from `vk_misses_sample`, adds «Отклонено верно»/«На доработку» buttons, and records revision notes for the latter in `VK_MISS_REVIEW_FILE` (defaults to `/data/vk_miss_review.md`).
- Добавили `/ik_poster`, вынесли логику в новый модуль `imagekit_poster.py`, подключили зависимости ImageKit и пересылаем результаты в операторский чат.
- Фестивальные редакторы загружают кастомные обложки через кнопку «Добавить иллюстрацию»: фича опирается на Telegram-поток `festimgadd` в `main.py`, бот пересылает туда файлы, автоматически разворачивает обложку в альбомную ориентацию и сохраняет обновления.
- Исправили кросс-базовую совместимость `festival.activities_json`: SQLite снова работает и не падает при чтении поля, закрывая регрессию с крэшем.
- `GROUNDED_ANSWER_MODEL_ID` теперь фиксирован на `gemini-2.5-flash-lite`, чтобы grounded-ответы consistently шли через новую модель.
- Добавили пайплайн видео-анонсов: новые сущности `videoannounce_session` / `videoannounce_item` / `videoannounce_eventhit` хранят статусы, ошибки и историю включений, а watchdog переводит застрявшие рендеры в `FAILED`.
- В `/events` появилась кнопка `🎬` с циклическим счётчиком 0→5: доступна неблокированным модераторам/суперадминам (партнёры правят только свои события) и резервирует включения в ролик; после публикации основного ролика счётчик уменьшается.
- `/v` открывает суперадминское меню профилей с запуском новой сессии, показом пяти последних и перезапуском последней упавшей; пока Kaggle-рендер в статусе `RENDERING`, UI блокируется.
- Kaggle-интеграция для видео: сбор JSON-пейлоада, публикация датасета и kernel, трекинг статусов и `run_kernel_poller`, проверка учётки через `/kaggletest`.
- Готовый ролик и логи уходят в выбранный для профиля тестовый канал (если не задан, используется операторский чат); при наличии выбранного основного канала видео публикуется туда и фиксируется имя файла. События из ролика помечаются `PUBLISHED_MAIN` и тратят одну единицу включения.
- Исправили SQLite-инициализацию видео-анонсов: таблица `videoannounce_session` теперь создаётся с колонками `profile_key`, `test_chat_id` и `main_chat_id`, чтобы меню `/v` не падало на старых базах.
- Расширили SQLite-инициализацию видео-анонсов: добавляем `published_at`, `kaggle_dataset` и `kaggle_kernel_ref`, чтобы селекты `/v` не ломались на старых базах.
- Видео-анонсы показывают интро от LLM после подбора с кнопками для правки, просмотра JSON-файла и запуска Kaggle; пользовательские правки сохраняются в `selection_params`, а JSON отправляется как файл при предпросмотре и перед стартом рендеринга.
- Видео-анонс ранжирования собирает единый JSON-запрос с промптом, инструкциями, кандидатами, `response_format` и `meta` и отправляет его и результат в 4o и операторский чат даже без пользовательской инструкции.

### Video Announce Intro Patterns (2025-12-27)

- **Визуальные паттерны интро**: добавлены три паттерна для интро-экрана видео — `STICKER`, `RISING`, `COMPACT`. Пользователь выбирает паттерн в UI с кнопками и превью перед рендерингом.
- **Генератор превью паттернов**: новый модуль `video_announce/pattern_preview.py` генерирует PNG-превью паттернов на сервере без Kaggle.
- **Города и даты в интро**: `payload_as_json()` извлекает города и диапазон дат из событий и передаёт их в ноутбук для отображения на интро.
- **Шрифт Bebas Neue**: заменён шрифт Oswald на Bebas Neue Bold для Better Cyrillic rendering и соответствия референсному дизайну.
- **Fly-out анимация Sticker**: все текстовые стикеры вылетают с overshoot-эффектом в направлении наклона с задержкой между элементами.
- **Пропорциональные отступы**: вертикальные отступы между элементами интро теперь составляют 15% от высоты контента (как в превью), вместо фиксированных пикселей.
- **Исправлено отображение городов**: notebook теперь копирует `cities`, `date`, `pattern` из payload в `intro_data`, города отображаются в интро.
- **Дайджест в статусе импорта**: VK-импорт показывает поле `search_digest` события в сообщении об успехе.

## v0.3.17 – 2025-10-07

- VK crawler telemetry now exports group metadata, crawl snapshots, and sampled misses to Supabase (`vk_groups`, `vk_crawl_snapshots`, `vk_misses_sample`) with `SUPABASE_EXPORT_ENABLED`, `SUPABASE_RETENTION_DAYS` (default 60 days), and `VK_MISSES_SAMPLE_RATE` governing exports, sampling, and automatic cleanup.
- VK stories now ask whether to collect extra editor instructions and forward the answer plus any guidance to the 4o prompts.
- Добавлен справочник сезонных праздников (`docs/reference/holidays.md`), промпт 4o теперь перечисляет их с алиасами и описаниями, а импорт событий автоматически создаёт и переиспользует соответствующие фестивали.
- Log OpenAI token usage through Supabase inserts (guarded by `BOT_CODE`) and ship the `/usage_test` admin self-test so operators can verify the inserts and share usage snapshots during release comms.
- `/stats` подтягивает сводку токенов напрямую из Supabase (`token_usage_daily`/`token_usage`) и только при ошибке падает обратно на локальный снапшот, чтобы в релизных отчётах отображались свежие значения.

## v0.3.16 – 2025-10-05
- Telegraph event source pages now include a “Быстрые факты” block with date/time, location, and ticket/free status, hiding each line when the underlying data is missing so operators know it’s conditional.
- Системный промпт автоклассификации запрещает выбирать темы `FAMILY` и `KIDS_SCHOOL`, когда у события задан возрастной ценз; см. обновления в `main.py` (`EVENT_TOPIC_SYSTEM_PROMPT`) и документации `docs/llm_topics.md`.
- Уведомления в админ-чат для партнёров теперь включают первую фотографию события и ссылки на Telegraph и исходный VK-пост, чтобы операторы могли оперативно проверить публикацию.
- Fixed VK weekday-based date inference so it anchors on the post’s publish date and skips phone-number fragments like `474-30-04`, preventing false matches in review notes.
- Сокращённые VK-рерайты теперь дополняются тематическими хэштегами из ключевых тем события (например, `#стендап`, `#openair`, `#детям`, `#семье`).
- Тематический классификатор теперь доверяет 4o выбор темы `KRAEVEDENIE_KALININGRAD_OBLAST`, локальные эвристики отключены, а постобработка распределения тем удалена.
- Ограничение на количество тем увеличено до пяти, промпты 4o обновлены под новый лимит и требования к краеведению.
- Восстановили независимую тему `URBANISM`, чтобы классификатор снова различал городские трансформации и не смешивал их с инфраструктурой.
- Month-page splitter final fallback now removes both «Добавить в календарь» and «Подробнее» links, keeping oversized months deployable despite Telegraph size limits and closing the recent operator request.

- Запустили научпоп-дайджест: в `/digest` появилась отдельная кнопка, а кандидаты отбираются по тематике `SCIENCE_POP`, чтобы операторы могли быстро собрать подборку.
- В `/digest` добавили кнопку краеведения, чтобы операторы могли собирать подборки по теме `KRAEVEDENIE_KALININGRAD_OBLAST` без ручной фильтрации.

- Expanded THEATRE_CLASSIC and THEATRE_MODERN criteria to include canonical playwrights and contemporary production formats.
- `/digest` для встреч и клубов теперь подсказывает тону интро по `_MEETUPS_TONE_KEYWORDS`, использует запасной вариант «простота+любопытство» и отдельно просит сделать акцент на живом общении и нетворкинге, если в подборке нет клубов; описание обновлено в `docs/digests.md`.
- Заголовки митапов в `/digest` нормализуются постпроцессингом: если событие открывает выставку, к названию добавляется пояснение «— творческая встреча и открытие выставки», как задокументировано в `docs/digests.md`.

## v0.3.15 – 2025-10-04
- Clarified the 4o parsing prompt and docs for same-day theatre showtimes: posters with one date and multiple start times now yield separate theatre events instead of a single merged entry.
- Added admin digests for нетворкинг, развлечения, маркеты, классический/современный театр, встречи и клубы и кинопоказы; обновлён список синонимов тем и меню /digest.
- Library events without explicit prices now default to free, so operators can spot the change in billing behavior.

## v0.3.14 – 2025-09-23
- Нормализованы HTML-заголовки и абзацы историй перед публикацией.
- Равномерно распределяем inline-изображения в исторических текстах.
- Убрали символное усечение ответов `ask_4o`.
- Очищаем заголовки историй от VK-разметки.

## v0.3.13 – 2025-09-22
- `/exhibitions` теперь выводит будущие выставки без `end_date`, чтобы операторы видели их и могли удалить вручную при необходимости.
- Починили обработку фестивальных обложек: теперь `photo_urls = NULL` не приводит к ошибкам импорта.
- Исправлена обработка обложек фестивалей: отсутствие `photo_urls` больше не приводит к ошибкам.
- Добавили поддержку загрузки обложки лендинга фестивалей через `/weekendimg`: после загрузки страница пересобирается автоматически.
- `/addevent`, форварды и VK-очередь теперь распознают афиши (один проход Catbox+OCR), подмешивают тексты в LLM и показывают расход/остаток токенов.
- Результаты распознавания кешируются и уважают дневной лимит в 10 млн токенов.
- Added `/ocrtest` diagnostic command, чтобы сравнить распознавание афиш между `gpt-4o-mini` и `gpt-4o` с показом использования токенов.
- Clarified the 4o parsing prompt to warn about possible OCR mistakes in poster snippets.
- `/events` автоматически сокращает ссылки на билеты через vk.cc и добавляет строку `Статистика VK`, чтобы операторы могли открыть счётчик переходов.
- VK Intake помещает посты с одной фотографией и пустым текстом в очередь и отмечает их статусом «Ожидает OCR».
- В VK-очереди появились кнопки «Добавить (+ фестиваль)»/«📝🎉 …», а импорт теперь создаёт или обновляет фестиваль даже при отсутствии событий.
- На стартовом экране появилась кнопка «+ Добавить фестиваль»: оператор жмёт её, чтобы открыть ручное создание фестиваля, а при отсутствии распознанного фестиваля LLM-поток останавливает импорт с явным предупреждением.
- Уточнены правила очереди: URGENT с горизонтом 48 ч, окна SOON/LONG завершаются на 14 / 30 дней, FAR использует веса 3 / 2 / 6, джиттер задаётся по источнику, а стрик-брейкер FAR срабатывает после K=5 не-FAR выборов.
- Истории из VK перед публикацией прогоняются через редакторский промпт 4o: бот чинит опечатки, разбивает текст на абзацы и добавляет понятные подзаголовки.
- Month pages retry publishing without «Добавить в календарь» links when Telegraph rejects the split, preventing `/pages_rebuild` from failing on oversized months.
- На исторических страницах автоматически очищаем сторонние VK-ссылки, оставляя только ссылку на исходный пост.
- Импорт списка встреч из VK-очереди создаёт отдельные события для каждой встречи, а не только для первой.
- Список сообществ ВК показывает статусы `Pending | Skipped | Imported | Rejected` и поддерживает пагинацию.
- Ежедневный Telegram-анонс теперь ссылается на Telegraph-страницу для событий из VK-очереди (кроме партнёрских авторов).
- «✂️ Сокращённый рерайт» сохраняет разбивку на абзацы вместо склеивания всего текста в один блок.
- VK source settings now store default ticket-link button text and prompt; ingestion applies the saved link only when a post lacks its own ticket or registration URL, keeping operator-provided links untouched.
- Запустили психологический дайджест: в `/digest` появилась отдельная кнопка, подбор идёт по тематике и автоматически создаётся интро.

- Introduced automatic topic classification with a closed topic list, editor display, and `/backfill_topics` command.
- Classifier/digest topic list now includes the `PSYCHOLOGY`, `THEATRE_CLASSIC`, and `THEATRE_MODERN` categories.
- Refreshed related documentation and tests so deploy notes match the current feature set.

- Fixed VK review queue issue where `vk_review.pick_next` recalculates `event_ts_hint` and auto-rejects posts whose event date
  disappeared or fell into the past (e.g., a 7 September announcement shown on 19 September).
- Карточки отзывов VK теперь показывают совпавшие события Telegraph для распознанной даты и времени.

## v0.3.10 – 2025-09-21
This release ships the updates that were previously listed under “Unreleased.”

- Компактные строки «Добавили в анонс» теперь начинаются с даты в формате `dd.mm`.
- `/events` теперь содержит кнопку быстрого VK-рерайта с индикаторами `✂️`/`✅`, чтобы операторы видели, опубликован ли шортпост.

## v0.3.12 – 2025-09-21
### Added
- Добавили JSON-колонку `aliases` у фестивалей и пробрасываем пары алиасов в промпт 4o, чтобы нормализовать повторяющиеся названия.
- В интерфейсе редактирования фестиваля появилась кнопка «🧩 Склеить с…», запускающая мастер объединения дублей с переносом событий и алиасов.

### Changed
- После объединения фестивалей описание пересобирается на основе актуальных событий и синхронизируется со страницами/постами.
- Промпт 4o для фестивальных описаний требует один абзац до 350 знаков без эмодзи, чтобы операторы придерживались нового стандарта.

## v0.3.11 – 2025-09-20
### Added
- Ввели ручной блок «🌍 Туристам» в Telegram и VK с кнопками «Интересно туристам» и «Не интересно туристам».
- Добавили меню причин и поддержку комментариев.
- Добавили экспорт `/tourist_export` в `.jsonl`.

### Changed
- Обновили справочник факторов: `🎯 Нацелен на туристов`, `🧭 Уникально для региона`, `🎪 Фестиваль / масштаб`, `🌊 Природа / море / лендмарк / замок`, `📸 Фотогенично / есть что постить`, `🍲 Местный колорит / кухня / крафт`, `🚆 Просто добраться`.
- Обновили документацию про TTL: 15 минут для причин и 10 минут для комментария.

### Security
- Доступ к кнопкам туристической метки и `/tourist_export` оставили только неблокированным модераторам и администраторам; авторазметка запрещена до окончания исследования.

## v0.1.0 – Deploy + US-02 + /tz
- Initial Fly.io deployment config.
- Moderator registration queue with approve/reject.
- Global timezone setting via `/tz`.

## v0.1.1 – Logging and 4o request updates
- Added detailed logging for startup and 4o requests.
- Switched default 4o endpoint to OpenAI chat completions.
- Documentation now lists `FOUR_O_URL` secret.

## v0.2.0 – Event listing
- `/events` command lists events by day with inline delete buttons.

## v0.2.1 – Fix 4o date parsing
- Include the current date in LLM requests so events default to the correct year.

## v0.2.2 – Telegraph token helper
- Automatically create a Telegraph account if `TELEGRAPH_TOKEN` is not set and
  save the token to `/data/telegraph_token.txt`.
## v0.3.0 - Edit events and ticket info
- Added ticket price fields and purchase link
- Inline edit via /events
- Duplicate detection improved with 4o

## v0.3.1 - Forwarded posts
- Forwarded messages from moderators trigger event creation
- Events keep `source_post_url` linking to the original announcement

## v0.3.2 - Channel registration
- `/setchannel` registers a forwarded channel for source links
- `/channels` lists admin channels with removal buttons
- Bot tracks admin status via `my_chat_member` updates

## v0.3.3 - Free events and telegraph updates
- Added `is_free` field with inline toggle in the edit menu.
- 4o parsing detects free events; if unclear a button appears to mark the event as free.
- Telegraph pages keep original links and append new text when events are updated.

## v0.3.4 - Calendar files
- Events can upload an ICS file to Supabase during editing.
- Added `ics_url` column and buttons to create or delete the file.
- Use `SUPABASE_BUCKET` to configure the storage bucket (defaults to `events-ics`).
- Calendar files include a link back to the event and are saved as `Event-<id>-dd-mm-yyyy.ics`.
- Telegraph pages show a calendar link under the main image when an ICS file exists.
- Startup no longer fails when setting the webhook times out.

## v0.3.5 - Calendar asset channel
- `/setchannel` lets you mark a channel as the calendar asset source.
- `/channels` shows the asset channel with a disable button.
- Calendar files are posted to this channel and linked from month and weekend pages.
- Forwarded posts from the asset channel show a calendar button.

## v0.3.6 - Telegraph stats

- `/stats` shows view counts for the past month and weekend pages, plus all current and upcoming ones.

- `/stats events` lists stats for event source pages sorted by views.

## v0.3.7 - Large month pages

- Month pages are split in two when the content exceeds ~64&nbsp;kB. The first
  half ends with a link to the continuation page.

## v0.3.8 - Daily announcement tweak

- Daily announcements no longer append a "подробнее" link to the event's
  Telegraph page.

## v0.3.9 - VK daily announcements

- Daily announcements can be posted to a VK group. Set the group with `/vkgroup` and adjust
  times via `/vktime`. Use the `VK_TOKEN` secret for API access.

## v0.3.10 - Festival stats filter and daily management updates

- `/stats` now lists festival statistics only for upcoming festivals or those
  that ended within the last week.
- `/regdailychannels` and `/daily` now show the VK group alongside Telegram channels.
  VK posting times can be changed there and test posts sent.
- Daily announcements include new hashtag lines for Telegram and VK posts.

## v0.3.11 - VK monitoring MVP and formatting tweaks

- Added `/vk` command for manual monitoring of VK communities: add/list/delete groups and review posts from the last three days.
- New `VK_API_VERSION` environment variable to override VK API version.
- VK daily posts show a calendar icon before "АНОНС" and include more spacing between events.
- Date, time and location are italicized if supported.
- Prices include `руб.` and ticket links move to the next line.
- The "подробнее" line now ends with a colon and calendar links appear on their own line as
  "📆 Добавить в календарь: <link>".

## v0.3.12 - VK announcement fixes

- Remove unsupported italic tags and calendar line from VK posts.
- Event titles appear in uppercase and the "подробнее" link follows the
  description.
- A visible separator line now divides events to improve readability.

## v0.3.13 - VK formatting updates

- VK posts use two blank separator lines built with the blank braille symbol.
- Ticket links show a ticket emoji before the URL.
- Date lines start with a calendar emoji and the location line with a location pin.

## v0.3.14 - VK link cleanup

- Removed the "Мероприятия на" prefix from month and weekend links in VK daily posts.

## v0.3.15 - Channel name context

- Forwarded messages include the Telegram channel title in 4o requests so the
  model can infer the venue.
- `parse_event_via_llm` also accepts the legacy `channel_title` argument for
  compatibility.

## v0.3.16 - Festival pages

- Added a `Festival` model and `/fest` command for listing festivals.
- Daily announcements now show festival links.
- Logged festival-related actions including page creation and edits.
- Festival pages automatically include an LLM-generated description and can be
  edited or deleted via `/fest`.

## v0.3.17 - Festival description update

- Festival blurbs use the full text of event announcements and are generated in
  two or three paragraphs via 4o.

## v0.3.18 - Festival contacts

- Festival entries store website, VK and Telegram links.
- `/fest` shows these links and accepts `site:`, `vk:` and `tg:` edits.
- **Edit** now opens a menu to update description or contact links individually.

## v0.3.19 - Festival range fix

- LLM instructions clarified: when festival dates span multiple days but only
  some performances are listed, only those performances become events. The bot
  no longer adds extra dates unless every day is described.

## v0.3.20 - Festival full name

- Festivals now store both short and full names. Telegraph pages and VK posts
  use the full name while events and lists keep the short version.
- `/fest` gained edit options for these fields. Existing records are updated
  automatically with the short name as the default full one.

## v0.3.21 - Partner activity reminder

- Partners receive a weekly reminder at 9 AM if they haven't added events in
  the past seven days.
- The superadmin gets a list of partners who were reminded.

## v0.3.22 - Partner reminder frequency fix

- Partners who haven't added events no longer receive daily reminders; each
  partner is notified at most once a week.

## v0.3.23 - Weekend VK posts

- Creating a weekend Telegraph page now also publishes a simplified weekend
  post to VK and links existing weekend VK posts in chronological order.

## v0.3.24 - Weekend VK source filter

- Weekend VK posts include only events with existing VK source posts and no
  longer attempt to create source posts automatically.

## v0.3.25 - Daily VK title links

- Event titles in VK daily announcements link to their VK posts when available.

## v0.3.26 - Festival day creation

- Announcements describing a festival without individual events now create a
  festival page and offer a button to generate day-by-day events later.
- Existing databases automatically add location fields for festivals.

## v0.3.27 - Festival source text

- Festival descriptions are generated from the full original post text.
- Festival records store the original announcement in a new `source_text` field.

## v0.3.28 - VK user token

- VK posting now uses a user token. Set `VK_USER_TOKEN` with `wall,groups,offline` scopes.
- The group token `VK_TOKEN` is optional and used only as a fallback.

## v0.3.29 - Film screenings

- Added support for `кинопоказ` event type and automatic detection of film screenings.

## v0.3.30 - Festival ticket links

- Festival records support a `ticket_url` and VK/Telegraph festival posts show a ticket icon and link below the location.

## v0.3.31 - Unified publish progress

- Event publication statuses now appear in one updating message with inline status icons.

## v0.3.32 - Festival program links

- Festival records support a `program_url`. Telegraph festival pages now include a "ПРОГРАММА" section with program and site links when provided, and the admin menu allows editing the program link.

## v0.3.33 - Lecture digest improvements

- Caption length for lecture digests now uses visible HTML text to fit up to 9 lines.
- Removed URL shortener functionality and related configuration.
- 4o title normalization returns lecturer names in nominative form with `Имя Фамилия: Название` layout.

## v0.3.34 - VK Intake & Review v1.1

- Added database tables and helpers for VK crawling and review queue.
- Introduced `vk_intake` module with keyword and date detection utilities.

## v0.3.35 - VK repost link storage

- Event records now include an optional `vk_repost_url` to track reposts in the VK afisha.

## v0.3.36 - VK crawl utility

- Introduced `vk_intake.crawl_once` for cursor-based crawling and enqueueing of
  matching posts.
- Dropped the unused VK publish queue in favor of operator-triggered reposts;
  documentation updated.

## v0.3.37 - VK inbox review

- The review flow now reads candidates from the persistent `vk_inbox` table.
- Operators can choose to repost accepted events to the Afisha VK group.
- Removed remaining references to the deprecated publish queue from docs.

## v0.3.38 - VK queue summary

- `/vk_queue` displays current inbox counts and offers a button to start the
  review flow.

## v0.3.39 - VK review UI polish

- Review flow now presents media cards with action buttons and logs rebuilds
  per month.
- Accepted events immediately send Telegraph and ICS links to the admin chat.
- The "🧹 Завершить…" button rebuilds affected months sequentially.
- Operators can repost events to the Afisha VK group via a dedicated button
  storing the final post link.

## v0.3.40 - VK intake improvements

- Incremental crawling with pagination, overlap and optional 14‑day backfill.
- Randomised group order and schedule jitter to reduce API load.
- Keyword detector switched to regex stems with optional `pymorphy3` lemma
  matching via `VK_USE_PYMORPHY`.
- Date and time parser recognises more Russian variants and returns precise
  timestamps for scheduling.

## v0.3.41 - VK group context for 4o

- VK event imports now send the group title to 4o so venues can be inferred from
  `docs/reference/locations.md` when posts omit them.

## v0.3.42 - VK review media
- VK review: поддержаны фото из репостов (copy_history), link-preview, doc-preview; для video берём только превью-картинки, видео не загружаем

## v0.3.43 - Festival landing stats

- `/stats` now shows view counts for the festivals landing page.

## v0.3.44 - VK short posts

- VK review reposts now use safe `wall.post` with photo IDs.
- Added "✂️ Сокращённый рерайт" button that publishes LLM‑compressed text.

## v0.3.45 - VK shortpost preview

- "✂️ Сокращённый рерайт" отправляет черновик в админ-чат с кнопками
  публикации и правки.
- Посты больше не прикрепляют фотографии, только ссылку с превью.

## v0.3.46 - Video announce ranking context

- Ранжирование видеоподбора отправляет в LLM полный текст со страницы
  Telegraph и сохраняет в экспортируемом JSON полный промпт запроса.

- Guide digests: reject incomplete HTTP(S) booking addresses at import and visual selection, using the existing source-post fallback for legacy rows (digest 354).

- Guide excursion extraction: separate guided visits from discussion/photo activities and avoid assigning festival dates to undated subactivities; allow existing enrichment to correct non-excursion seeds.
