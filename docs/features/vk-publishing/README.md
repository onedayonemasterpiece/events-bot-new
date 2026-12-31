# VK Publishing

Каноника для исходящих публикаций в VK: посты отдельных событий после Smart Update, компактный ежедневный анонс и отдельные feature-owned дайджесты.

## Event Posts

- Publication-state reconciliation may treat an exact completed `vk_sync` outbox receipt as worker ownership evidence only when `joboutbox.last_result` exactly matches `event.source_vk_post_url`. It then verifies that same stored post ID through a fresh public `wall.getById` read before marking the existing `event_publication` row `published` with its live URL. Missing, imported or unrelated IDs retain the existing cooldown and title/date matching path; no new post is created by reconciliation.

- Telegram mixed-album photos without OCR remain candidates for the existing visual relevance review, as in wholly photographic albums. Text posters still require their existing OCR match. OCR-only monitor assignments keep their assigned poster first and add no-OCR carrier candidates; photo-only assigned subsets and wholly photographic positional mapping stay unchanged. Confirmed semantic conflicts are rejected downstream; the existing owner-approved unavailable/uncertain visual-review policy is unchanged.

- Automatic outbox publication creates initial announcements only. Existing managed receipts skip locally before API calls; canonical source changes do not rewrite those posts. A new event linked to an already managed peer publishes individually, while wholly unpublished groups retain their combined initial publication. Manual editing remains separate.

- Initial announcements retain their existing scheduling priority. An initial already deferred with `vk_initial_waiting_related` returns to the existing related-only due-order lane, allowing older static/vector work to prepare its strict graph. Due calendar comments keep their existing higher priority; dependencies and publication guards are unchanged.

- Related cards show a multi-day event's known end date with «до», using the existing date tile and an even ink-to-ink gap before weekday/time. Original date ranges remain in the post and comment lists. Graphical medallions are circular. A complete existing short description (or search digest) appears in smaller Cygre Regular only when it fits the text area beside the medallions; it is otherwise omitted, never truncated or regenerated.
- A typed final identity `MATCH` for the selected canonical owner is reused through the merge path; the same candidate is not independently adjudicated again before updating that owner. Other merge paths retain their existing identity gate, and an explicitly distinct occurrence still follows normal creation. This prevents contradictory decisions from creating a second event that later forces an old announcement into a combined-time edit.

- Delayed recommendation comments resolve a changed public post ID using the combined linked-time view only for occurrences sharing the same saved publication URL. Individually published occurrences retain their own header. The saved carousel selection is reused unchanged; the local view does not alter canonical occurrence times or add VK reads.

- Related recommendations keep one occurrence per existing canonical linked programme, in graph order. Fewer than five distinct programmes produce a shorter list; repeat dates are not added to fill slots. Identical titles without canonical links do not establish identity and remain the ingestion/identity path's responsibility. The same saved selection feeds cards and delayed comments.

- Calendar target resolution reuses the linked-time publication view for a shared saved publication URL when VK omits the original postponed ID; an individual receipt uses its own occurrence header. The calendar still describes the individual canonical occurrence. This adds no VK reads or new identity state.

- A second source containing only facts already known to the semantic merge preserves the existing description, short description and search digest. Recording the source or age-evidence provenance does not regenerate public wording. New facts, conflicting facts, actual age/anchor/ticket changes, required schedule cleanup and an initially empty description retain their existing update paths; gallery additions still use the existing media projection.

- При сравнении исходных изображений общая обложка программы и карточка входящего события могут составлять одну галерею: подтверждённая связь с программой и диапазон дат, включающий дату события, не являются смысловым конфликтом. Несовместимые сведения целевого события и материалы другой программы по-прежнему отклоняются. Уточнение инструкции не сбрасывает сохранённые решения и не запускает исторический пересмотр.
- Входящие фотографии обрабатываются до первоначальной подготовки публикаций: `vk_sync` и Telegraph используют существующую зависимость `event_media_review:<event_id>`, а Telegram ждёт Telegraph. Готовая первая CDN-картинка не отменяет незавершённую обработку остальных исходных изображений. Продолжения той же media-задачи также входят в эту зависимость; новый пост создаётся сразу с полной завершённой галереей, а не серией последующих photo edits.
- Приоритет проверки медиа для ожидающего VK-анонса сохраняется до канонической даты окончания события, включая последний день и диапазон дат. Уже начавшаяся выставка не уступает всем будущим событиям только из-за даты начала; завершённые события остаются в прежнем низком приоритете. Предположительная дата окончания не даёт уже начавшемуся однодневному событию приоритет: действует существующее правило актуальности публикации с учётом времени и `end_date_is_inferred`.
- Зависимость media относится только к незавершённому отбору выбранных исходных фотографий (до восьми). Optional role classification связанных событий не скрывает готовую галерею. Когда все кандидаты разрешены и галерея готова, отложенная геометрия изображения не задерживает анонс. Замена зависимостей на пустой список действительно удаляет прежнюю зависимость и возвращает такую задачу к запрошенному времени запуска.
- При ручном изменении отложенного поста `wall.edit` сохраняет его уже известный будущий `publish_date`, полученный тем же чтением поста. Изменение текста или галереи не должно снимать пост с расписания.

- После Smart Update событие получает отдельный VK-пост в событийном сообществе `VK_EVENTS_GROUP_ID`; если переменная не задана, используется исторический `VK_AFISHA_GROUP_ID`. Это относится и к событиям, пришедшим из VK wall: исходный VK-пост не считается заменой редакционного анонса в `klgdevents`.
- В заголовке события `📅` показывает весь подтверждённый диапазон дат (например, `21 сентября — 13 декабря`), включая начавшиеся, но ещё идущие мероприятия. Вычисленный `end_date` сам по себе не расширяет заголовок. Поиск живого managed-поста по старому postponed ID принимает также прежний точный заголовок с одной начальной датой.
- Telegram-анонс того же события живёт в отдельной фиче [Telegram Event Publishing](../tg-publishing/README.md): он не наследует VK plain-text/caps формат и публикуется через отдельный `tg_event_publish` job.
- Планировщик задач (`schedule_event_update_tasks`) запускает `vk_sync` для актуального события, у которого `source_vk_post_url` пуст или указывает на внешнее сообщество. Только когда `source_vk_post_url` уже указывает на пост в `VK_EVENTS_GROUP_ID`, `vk_sync` пропускается — управляемый klgdevents-пост уже существует. Это значит, что актуальное событие, импортированное из VK wall (с внешним `source_vk_post_url`), всё равно получает свой пост в `klgdevents`.
- `vk_sync` не зависит от календарных задач `ics_publish` / `tg_ics_post` и не должен блокироваться их pending/error состоянием. Внутри `JobOutbox` независимые event-pipeline задачи упорядочиваются только явными `depends_on`: календарная кнопка нужна Telegram-посту, но не является prerequisite для VK-публикации.
- Полностью прошедшие события (`end_date` строго раньше сегодняшней локальной даты, либо `date` строго раньше сегодняшней локальной даты, если `end_date` пуст) не получают новый managed `klgdevents` пост. Для однодневных событий с точным временем тот же запрет включается уже в день события после локального start time: импорт в 16:00 не должен создавать VK/TG-анонс события, начавшегося в 15:00. Date-only same-day events остаются publish-eligible, потому что точный старт неизвестен. Guard стоит и при постановке `vk_sync`/`tg_event_publish`, и в самом `job_sync_vk_source_post`, чтобы уже накопленные pending jobs после deploy не дошли до `wall.post`. Ongoing long events с `end_date >= today` остаются publish-eligible.
- Source posts that look like third-party ticket giveaways (`розыгрыш` / `разыгрываем` / `выиграть` + `билет` / `пригласительный`) are fallback content for managed VK/TG event publication only when Smart Update has not produced substantial cleaned non-giveaway event copy. If Smart Update extracted a real event body after removing raffle mechanics, the event still receives the normal managed VK post even when the raw source mentioned a giveaway.
- Если попытка `wall.edit` для управляемого klgdevents-поста отклонена VK как «окно редактирования истекло» (старше `VK_POST_MAX_EDIT_AGE` или `can_edit=0`), редактор пишет предупреждение в лог и тихо завершается. Superadmin-чат больше не получает уведомление: Smart Update не должен зависеть от возможности редактировать произвольно старые VK-посты.
- Hash идемпотентности для управляемого VK-поста включает версию формата поста, `event.title` и body/description: title-only repairs и изменения hashtag/footer policy должны приводить к `wall.edit`, иначе исправленный публичный формат останется только в БД/Telegraph.
- После успешного `wall.post`/`wall.edit` `vk_sync` обязан дожать запись `event.source_vk_post_url` и `event.vk_source_hash` в БД с коротким retry на transient SQLite lock. Внешняя VK-публикация уже произошла, поэтому lock на финальном `commit()` не должен превращаться в повторный `wall.post` и публичный дубль.
- VK weekly/weekend «навигационные» wall-посты выведены из эксплуатации 2026-05-17. `JobTask.week_pages` больше не ставится в очередь нигде в коде; `update_week_pages_for`, `sync_vk_week_post`, `sync_vk_weekend_post` оставлены как no-op стабы для дренажа уже стоящих в `JobOutbox` записей. Перестроение Telegraph weekend-страницы (`sync_weekend_page`) больше не дёргает `wall.post`/`wall.edit`. Помощники `build_week_vk_message`, `build_weekend_vk_message`, `_build_month_vk_nav_lines` и связанные дебаунсы удалены. Навигация в VK ограничивается компактным VK daily.
- Целевое production-сообщество для событийных анонсов: `https://vk.com/klgdevents`.
- Все исходящие community wall-посты через общий `post_to_vk` публикуются с `owner_id=-<group_id>`, `from_group=1`, `signed=0` независимо от actor token (`group` или `user`). Это обязательный contract: VK должен записывать `from_id=-<group_id>`, иначе пост выглядит созданным личным пользователем и теряет нормальный wall/community forward.
- Все новые исходящие community wall-посты через `post_to_vk` ставятся в отложенную публикацию (`publish_date`), а не публикуются сразу. Расчёт идёт по `Europe/Kaliningrad`: минимум через 10 минут от текущего времени и не раньше 06:00, если ближайший слот попадает на ночные часы до 06:00. Дальше бот ищет первый свободный слот с шагом `VK_POSTPONED_MIN_INTERVAL_SECONDS` среди уже отложенных записей сообщества; поздний промо/postponed anchor не должен сдвигать обычные event-посты в хвост дня, если утренние слоты свободны. Это распространяется на daily, событийные посты и poll-посты, которые идут через общий `post_to_vk`; уже опубликованные старые записи не меняются.
- Для отложенных постов VK может вернуть `post_id`, который фактически является `postponed_id`, а реальный `wall.get` item получает другой `id`. `post_to_vk` обязан сразу после успешного `wall.post` резолвить `postponed_id -> id` через `wall.get` user actor (с коротким retry, потому что VK иногда показывает actual item не мгновенно) и сохранять URL с реальным wall id; `vk_sync` также lazy-resolves уже сохранённые stale `postponed_id` URLs перед `wall.edit`. Иначе последующие `wall.getById`/`wall.edit` будут видеть пустой/удалённый пост.
- Пост события поддерживает медиагруппу: все доступные `event.photo_urls` загружаются как `photo-<group_id>_<id>` и прикладываются к `wall.post` в рамках `VK_MAX_ATTACHMENTS`.
- Загрузка каждой картинки через VK upload server делает до трёх попыток с новым `photos.getWallUploadServer` URL. Для WebP/AVIF VK-путь преобразует файл в JPEG quality=95, subsampling=0: в инциденте 24 сентября обычный JPEG от того же исходника возвращал HTTP 200 с пустым `photo`, а этот профиль вернул непустое `photo`. HTML/timeout/JSON failures и пустое поле `photo` от `upload.php` считаются неудачной загрузкой; `photos.saveWallPhoto` с пустым `photo` не вызывается, частичная публичная медиагруппа не создаётся.
- Если VK возвращает captcha (`code=14`) на `photos.getWallUploadServer` / `photos.saveWallPhoto`, `vk_sync` должен fail closed / pause before `wall.post`: нельзя публиковать событийный пост без картинок только потому, что загрузка фото требует ручного captcha step.
- Captcha pause хранится как отдельная marker-scoped когорта JobOutbox, а не
  как безымянный глобальный `paused` до 2036 года. Пока challenge активен,
  новые VK-задачи остаются pending и не молотят cached captcha. После
  `VK_CAPTCHA_AUTO_RECOVERY_SEC` бот делает безопасный user-token `wall.get`;
  при успехе возобновляет только эту когорту с интервалом
  `VK_CAPTCHA_RESUME_SPACING_SEC`. Исторические/manual paused rows не входят в
  восстановление. Внутри когорты сначала идут замороженные текстовые комментарии,
  затем новые анонсы, календарные документы и лишь после них страницы сайта.
  Необратимый `wall.edit` (`edit time expired`, удалённый
  post) завершает только конкретный sync без бесконечного retry и без глобальной
  captcha-паузы. Календарные комментарии при активном cached challenge не
  повторяют публикационное действие и не обновляют cooldown; service-token
  восстановление live ID продолжает работать.
- Для нового managed `klgdevents` поста Telegram-origin события (`source_post_url=t.me/...`, Telegram chat/message fields или `event_source.source_type=telegram`) silent text-only fallback запрещён. Если после `event.photo_urls`, Telegraph fallback и upload попыток нет ни одного `photo...` attachment, `sync_vk_source_post` должен вернуть ошибку `vk_sync_missing_media_for_telegram_event`, а не создавать `wall.post` с `attachments=0`. Emergency override: `VK_REQUIRE_MEDIA_FOR_TG_SOURCE_POSTS=0`.
- Для любого нового managed `klgdevents` поста, если после нормализации `event.photo_urls` есть хотя бы одна картинка для upload, но VK photo upload вернул 0 attachments, `sync_vk_source_post` должен fail closed до `wall.post`. Это предотвращает postponed/text-only посты для VK-origin событий с уже доступной media, например когда canonical managed image не загрузилась в VK.
- Тот же fail-closed boundary распространяется на VK-origin события, у которых
  уже существует не-дубликатный `EventPoster` в статусе `approved` или
  `pending_review`, но `event.photo_urls` пуст из-за сбоя materialization/storage:
  новый `wall.post` блокируется с `vk_sync_missing_materialized_media`. Подлинно
  text-only VK event без poster candidate по-прежнему разрешён.
- Catch-up/edit не может объявить старый text-only managed post исправленным,
  если `photo_urls` уже есть, но повторная VK upload дала ноль attachments:
  `wall.edit` блокируется с `vk_sync_missing_media_for_existing_post`. Для
  конкретного инцидента разрешена отдельная проверенная компенсация исходным
  публичным VK photo attachment с обязательным readback.
- Для любого нового managed `klgdevents` поста, если часть нормализованных картинок загрузилась, а часть нет, `sync_vk_source_post` тоже fail closed до `wall.post` с `vk_sync_partial_media_upload`. Лучше повторить job и сохранить parity с Telegram/Telegraph, чем создать новый отложенный VK-пост с 2/4 фото. Для редактирования уже существующего поста поведение мягче: частичная неудача re-upload сохраняет прежние вложения и не сжимает медиагруппу.
- Если public-mode Afisha Engagement успешно генерирует CTA media из единственной исходной картинки для нового managed `klgdevents` поста, этот CTA-вариант является единственной primary VK-публикацией этого прохода: один `wall.post` с CTA media. `sync_vk_source_post` не должен сначала создавать обычный пост, а затем вторым действием создавать CTA-вариант; при неуспешном CTA preflight он возвращается к обычной публикации. Уже существующий managed VK URL не является fresh-publication boundary и не должен запускать заднее превращение plain-поста в CTA.
- Тот же fail-closed contract обязателен для promo `vk_publication`, но отсутствие картинки у промо не считается успешным решением. Runner сначала делает best-effort Telegraph recovery для пустого `event.photo_urls`; если после recovery/upload нет `photo...` attachments, он пишет `FAILED_NO_MEDIA` audit row с `event_id`, `campaign_id`, `activity_id`, `source_post_url`, `photo_urls_count`, `attachments_count` и action для расследования, затем завершает действие `vk_sync_missing_media_for_telegram_event`, а не создаёт text-only promo wall post. Компенсация должна восстанавливать media исходного промо-события и публиковать replacement с картинкой, а не просто удалять/замещать его нерелевантным событием.
- `event.photo_urls` уже является `approved` projection единого [Smart Update event-media gate](../event-media/README.md). VK publish boundary удаляет только exact URL repeats и не имеет собственного perceptual threshold: raw/pixel exact и подтверждённые visual duplicate/semantic decisions применяются до upload. При отсутствии надёжного ответа декодированные исходники публикуются без выдуманного semantic verdict. Pending/duplicate/rejected/unavailable rows в VK не попадают.
- VK не поддерживает Markdown-заголовки в wall text. Markdown/HTML headings из Smart Update перед публикацией превращаются в plain text: заголовок капсом и пустая строка ниже. Inline `###` markers from older/failed writer output are split at the VK boundary before `wall.post`/`wall.edit`, so raw Markdown markers must not leak into public VK text.
- В конце событийного поста перед редакционным футером добавляется VK hashtag line: базовые `#анонс #анонс39 #кудапойтиКалининград #афишакалининград`, город события, две даты события (`#17мая` и `#17_мая`), компактный городской тег афиши (`#афишасветлогорск`, `#афишагусев` и т.п.), до нескольких ключевых type-тегов из заголовка/body/source (`#лекция`, `#спектакль`, `#показ`, `#концерт`, `#выставка`, `#мастеркласс`, `#экскурсия`, ...), и, если событие привязано к фестивалю, отдельный хештег из canonical `Festival.name` без пробелов/разделителей (например `#80историйоглавном`). Raw `event.festival` используется только как fallback, если canonical `Festival` не найден; падежные формы в событии (`Кантаты`) не должны попадать в публичный hashtag вместо canonical search tag (`#Кантата`).
- Для некоторых известных источников `post_to_vk` предлагает соавторство при создании managed event post: `prodetstvosu`, `konb39`, `oldlunetbaltkosa`, `filarmonia39`. Локальная проверка VK API на postponed `wall.post` показала, что `copyright`, `coauthors` и `coauthor_ids` принимаются, но объект поста не возвращает стабильный явный признак соавторства; поэтому отчёт Smart Update пишет именно `соавторство: @... предложено`. Если VK отвергнет параметры как invalid (`code=100`), публикация повторяется без них, чтобы не блокировать основной VK-пост.
- Для новых managed event posts `sync_vk_source_post` best-effort добавляет безопасную VK location marker-метку из структурного `event.city`; подробнее: [VK location marker](../vk-location-marker/README.md). Если город не подтверждён как Калининградская область, маркер неоднозначен/не найден или VK отвергает `lat`/`long`/`place_id`, публикация продолжается без маркера.
- Бот передаёт фото одной медиагруппой в выбранном режиме VK. Ссылки и видео не добавляются в этот список вложений.
- При редактировании существующего поста частичная неудача re-upload не должна сжимать медиагруппу: если загрузились не все новые фото, редактор сохраняет уже прикреплённые к посту изображения.
- Если у события есть медиаледжер, но все его кандидаты явно отклонены (`rejected`, `duplicate`, `unavailable`), sync существующего VK-поста передаёт пустой список вложений в `wall.edit` и удаляет старую ошибочную картинку. В этом случае fallback со старой Telegraph-страницы запрещён. Временная пустота `photo_urls` при ещё одобренном или ожидающем проверку постере не очищает уже опубликованное медиа.
- **Telegraph fallback для медиагруппы.** Если `event.photo_urls` пуст, но у события есть `telegraph_url`, `sync_vk_source_post` тянет картинки со страницы Telegraph (`extract_telegraph_image_urls`) и публикует их вместо отсутствующих `photo_urls`. Фолбэк срабатывает только когда у управляемого VK-поста ещё нет фото-вложений (`wall.getById` возвращает 0 photo attachments) — это защищает от повторной загрузки тех же файлов на каждом Smart Update sync и от появления дубликатов в фотоальбоме сообщества.
- **Несколько фотографий в обычном анонсе.** После дедупликации порядок берётся из одобренной галереи. При двух и более фото чётный ID события даёт сетку, нечётный — карусель, в том числе при наличии карточек других дат и похожих событий. Исходные фотографии идут перед этими карточками в обоих форматах. При создании передаётся явный `primary_attachments_mode=grid|carousel`. В карусели нижняя полоса первой картинки содержит «листай →» и находится за границей исходного кадра. Копия с полосой вписывается полями в диапазон кадров от 2:3 до 16:9: высокая афиша получает боковые поля, широкая — поля сверху и снизу. Это сохраняет весь исходный кадр, подпись и стрелку при показе карусели. В базе и CDN остаётся оригинал. Один снимок публикуется без полосы. Уже созданные посты ради смены формата не переписываются.
- Обычный `vk_sync` сверяет число фотографий и явно запрошенный формат с опубликованной или отложенной записью. Когда при двух одобренных фото на стене одно либо осталась старая сетка вместо карусели, задание обновляет тот же пост. При сбое замены снимка старая галерея и её хеш сохраняются. Если пост был без фотографий, успешно загруженная часть может появиться сразу. Задание запишет новый хеш после полной загрузки. При совпадении хеша и числа фото обычная синхронизация пропускает загрузку и редактирование, если ВК подтвердил формат или опустил поле формата. Явно прочитанный другой формат по-прежнему требует смены. Команда проверки квитанции только читает точный wall ID и сверяет вложения в порядке, который вернула стена после первого edit. ВК может дать этим копиям новые ID от имени сообщества.
- Перед загрузкой в VK и сравнением изображений готовится отдельная копия с длинной стороной не более 1600 px, JPEG quality=95 и subsampling=0. Канонические исходники и их сохранённые raw/pixel fingerprints не меняются. Для managed CDN исходника загрузчик использует существующий потолок event-media 36,700,160 байт; остальные URL и готовые JPEG сохраняют прежний MAX_DOWNLOAD_SIZE (по умолчанию 5 MiB). Это входной оригинал для локального уменьшения, а не размер отправки в VK. JPEG использует decoder draft; статический WebP при уменьшении обрабатывается во время декодирования через libwebp (`dwebp -resize`, системная зависимость `webp`), сохраняя прозрачность и EXIF-поворот. Остальные форматы проверяются до загрузки raster по потолку 40 MP; стандартная защита Pillow от decompression bombs сохраняется. Для сравнения с моделью длинная сторона ограничена 1200 px. Измеренный WebP 9449×4017 требует около 640 MiB на декодирование, поэтому фотографии подготавливаются последовательно. На production-хосте 1.6 GiB RAM это существенная стоимость, а не повод повышать глобальный `ENSURE_JPEG_MAX_PIXELS`. Прозрачность преобразуется в белый фон.
- Прозрачные участки афиши на загружаемой обложке получают белый фон. Для крупного JPEG декодер сначала уменьшает изображение, надпись добавляется под ним. Одиночная CTA-афиша и правила формата у фестивальных, промо- и других публикаций остаются в их собственных обработчиках.
- Команда для небольшого обновления последних записей и визуальная приёмка — в [записи об инциденте](../../reports/incidents/INC-2026-11-10-vk-event-multiphoto.md).
- **VK-посты отдельных событий и агрегированные VK-посты фестивалей — разные контракты.** Event-level публикация через Smart Update остаётся активной для `VK_EVENTS_GROUP_ID`; whole-festival aggregate posts (`sync_festival_vk_post`) временно выключены по умолчанию и требуют явного `ENABLE_FESTIVAL_VK_POSTS=1` до закрытия `docs/backlog/features/festival-monitoring-debt/README.md`.
- Фото-публикация включена по умолчанию через `VK_PHOTOS_ENABLED_DEFAULT=true`. Команда `/vkphotos` остаётся ручным рубильником и записывает явное значение в БД; явное `0` в БД сильнее дефолта.
- Для загрузки фото/видео нужен пользовательский VK token. Runtime читает `VK_USER_TOKEN`, а локально также принимает fallback `VK_ACCESS_TOKEN4`.
- VK `error_code=9` является actor-level flood signal, а не обычной transient-ошибкой отдельного запроса. Общий VK transport после первого ответа `9` немедленно прекращает внутренние повторы, открывает отдельный circuit для точного credential на `VK_FLOOD_COOLDOWN_SECONDS` (по умолчанию один час) и не блокирует сервисный read-token. Следующие вызовы этого credential до окончания cooldown отклоняются локально без обращения к VK. JobOutbox переносит затронутые задачи к концу cooldown и распределяет их через детерминированный `VK_FLOOD_OUTBOX_JITTER_SECONDS` (по умолчанию 15 минут), не создавая по уведомлению на каждую запись очереди.
- Явные actor/auth отказы (`VK_FALLBACK_CODES`, `method is unavailable with group auth`, `access denied`) также не повторяются тем же credential внутри transport. Внешний actor-loop может перейти к следующему реально отличающемуся токену. Flood-circuit из photo upload обязан пробрасываться в `vk_sync`, а не превращаться в `attachments=0` и последующие VK-вызовы той же задачи.
- GET и POST проверяют cooldown после throttle непосредственно перед HTTP внутри существующего `VK_SEMAPHORE`; ответ `9` отмечается до освобождения semaphore. Уже ожидающий запрос видит flood предыдущего запроса. При `VK_CONCURRENCY > 1` уже отправленные запросы отменить нельзя. Cooldown и jitter сохраняются: внешний flood может задержать комментарий за пределы обычных 3–20 минут.
- Внешние ссылки на билеты/регистрацию продолжают проходить через существующий VK shortener (`utils.getShortLink` / `vk.cc`). Если shortener недоступен, публикация не должна падать: текст сохраняет исходную ссылку.
- Group token сам по себе не годится для upload/edit-flow событийных постов: загрузчик фото и редактор постов в `VK_EVENTS_GROUP_ID` должны использовать user actor, если он доступен, и не тратить ретраи на group-token `code=27`.

## Past-Event Cleanup

- Каноника фичи автоудаления: [`autodeletevkposts.md`](autodeletevkposts.md).
- Дважды в сутки (`vk_post_prune_scheduler`, по умолчанию `02:30,14:30`
  Europe/Kaliningrad) бот удаляет управляемые `klgdevents` посты для событий,
  которые уже в прошлом и не набрали репостов/шерингов в историю
  (`reposts.count == 0`) и комментариев (`comments.count == 0`), чтобы лента не
  рекомендовала прошедшие события.
- Удаляются только посты, чей `Event.source_vk_post_url` указывает на
  `-VK_EVENTS_GROUP_ID`; внешние стены VK-импортов, закреплённые посты и события
  с непустым `reposts.count` или `comments.count` не трогаются. Прошлость
  берётся из БД, поэтому daily, опросы и промо-репосты не сопоставляются и не
  удаляются.
- Джоб входит в общий heavy-ops gate, так что не конкурирует с VK-write/Kaggle
  джобами: при занятом gate проход пропускается с уведомлением `ADMIN_CHAT_ID`.
- Под `VK_POST_PRUNE_LIMIT` кандидаты сортируются от самых свежих прошедших
  событий к старым: исторический хвост missing/protected URL не должен
  блокировать удаление вчерашних/недавних постов, которые VK ещё может
  рекомендовать.

## Compact Daily

- VK daily остаётся отдельным расписанием от Telegram daily:
  - `/vktime today HH:MM` управляет утренним постом `НЕ ПРОПУСТИТЕ СЕГОДНЯ` (дефолт `08:00`);
  - `/vktime added HH:MM` управляет вечерним постом `N ДОБАВИЛИ В АНОНС` (дефолт `20:00`).
- Формат события в VK daily — одна строка, близкая к компактной Telegram-секции `ДОБАВИЛИ В АНОНС`: дата перед названием, затем короткие маркеры, заголовок и ссылка на VK-пост события, если она уже есть.
- Если новых событий больше девяти, VK daily группирует строки по городам так же, как компактная Telegram-секция для большого списка.
- VK daily не добавляет тяжёлую навигацию по дням, выходным и месяцам. Ссылкой для перехода служит VK-пост события; если `vk_repost_url` отсутствует, строка остаётся без ссылки.
- Партнёрские события не получают автоматическую ссылку на сохранённый partner/source post в daily-строке: строка остаётся текстовой, чтобы не уводить трафик в чужой исходник вместо редакционного VK-анонса.

## Feature-Owned Digests

- `CrumpleVideo` owns an additional VK wall-video fanout to
  `https://vk.com/kenigeventsofficial`. It is configured in
  the shared `VIDEO_ANNOUNCE_STORY_TARGETS_JSON` production fanout as
  `vk:kenigeventsofficial:wall` and uses the `crumple_official` caption
  variant: `События на завтра` when selected dates are exactly tomorrow in
  `Europe/Kaliningrad`, otherwise
  `События на <дата или диапазон>`, followed by selected city hashtags and
  date hashtags in the requested underscore-first order.
- Guide excursions VK digest принадлежит фиче [Guide Excursions Monitoring](../guide-excursions-monitoring/README.md), но обязан использовать общий VK wall contract из этого документа.
- Visual excursion schedule cards upload as full-resolution PNG. On 2026-11-04 VK rejected the 1080×1350 JPEG and the 800px retry, accepting only a blurred 320×400 fallback; the identical full-size card succeeded as PNG. The shared bytes uploader sends the MIME type and filename extension matching each attempt's actual format. Telegram/MAX rendering and existing publication receipts stay unchanged.
- Для `https://vk.com/uhtykaliningrad` нужен отдельный target group id/env, независимый от `VK_EVENTS_GROUP_ID` (`klgdevents`) и `/vkgroup` daily-настройки.
- Такие дайджесты публикуются через `post_to_vk`, поэтому по умолчанию попадают в отложку: минимум через 10 минут от текущего времени, с теми же `VK_POSTPONED_*` правилами и community-author contract.
- Feature-owned digest не должен молча наследовать Telegram formatting. Перед вызовом `wall.post` он должен быть plain text, с VK-safe ссылками, без HTML/Markdown и без Telegram-only caption/media mechanics.
- Guide excursions VK digest должен загружать materialized local media assets в VK через user-token photo upload и передавать полученные `photo...` attachments в тот же `wall.post`, что и текст. Silent text-only fallback запрещён, если у issue есть media items.

## Promo VK

- Promo campaign activity `vk_publication` can create additional event posts in
  a configured community when organic Smart Update posts for the same campaign
  target did not reach the rolling 24-hour minimum. It uses the same outgoing
  wall contract as Smart Update event posts: `post_to_vk`, community author,
  postponed queue, and source-style event text.
- The promo VK runner checks every 30 minutes by default. It starts new promo
  VK actions only during the activity's local active window (default
  09:00-21:00 Europe/Kaliningrad) and spreads the daily target into even
  due-slots, so two daily posts are normally attempted around midday and early
  evening rather than as one batch.
- Promo campaign activity `vk_repost` reposts a recent source-community event
  post into a configured target community. The repost caption is the short
  rewrite text only (`build_short_vk_text`), without the title/logistics
  infoblock and without hashtags. Promo-publication URLs are eligible for
  repost only after VK `wall.getById` reports a publish date that is no longer
  in the future; scheduled source posts are not reposted immediately. If VK
  changed the id after postponed publish (`postponed_id -> live id`), the promo
  runner must lazy-resolve both promo exposure URLs and organic
  `event.source_vk_post_url` values before deciding that no source post exists.
  Event reposts must also pass the same future/lead-time guard as Telegram
  reposts: with a known start time, do not repost after the event has started
  or inside the final 4 hours before start unless the activity explicitly lowers
  `min_lead_hours`.
- Promo campaign activity `vk_channel_publish` sends a compact event promo to
  the VK Channel of the `klgdevents` community ("Полюбить Калининград Афиша")
  through the documented VK `messages.send` contract. The activity requires an
  explicit messenger peer id from config or `VK_AFISHA_CHANNEL_PEER_ID(S)`:
  the runner must not guess a Channel recipient from a community screen name.
  The text mirrors the Telegram event-channel shape but strips footer links and
  hashtags: title, date/time/location, short description, one CTA URL. Delivery
  is recorded as `promo_exposure.surface='vk_channel_publish'`,
  `publish_status='VK_CHANNEL_SENT'`, `public_targets_json.type='vk_channel'`.
  If VK rejects a user-token send with `group_id` as `Cannot message as group`,
  the runner retries the configured peer id without `group_id`; it still never
  infers a recipient from the community wall id.
- Promo campaign activity `vk_story` publishes a caption-free image story into
  a configured community from a recent source-community event post. It uploads
  the source wall image/poster without passing the source wall URL as VK
  internal `link_url`, because VK renders wall links as a white post/caption
  card under the image. It treats upload as successful only after
  `stories.save` returns a saved story. It must not render title/date/venue into
  a white text card under the image. `stories.getPhotoUploadServer` is called
  with a user actor; group-token-only story delivery is not valid.
- VK promo evidence is stored in `promo_exposure`: `details_json.target_url`
  for each created post/repost/story and `details_json.source_url` for reposts
  and stories. The `/promo report` output must show those concrete links.
- `vk_repost` must call VK `wall.repost` with a user actor first. VK rejects
  `wall.repost` under group authorization (`code=27`), so group-token-only
  retries are not a valid fallback for promo repost delivery.
- The built-in `80 историй о главном` campaign is configured for
  `https://vk.com/klgdevents` (minimum two festival event posts in the last
  24 hours) plus one repost from `klgdevents` to
  `https://vk.com/kenigeventsofficial` when a source post exists in the same
  window. It also publishes two story cards per day from recent `klgdevents`
  festival event posts into each target community:
  `https://vk.com/klgdevents` and `https://vk.com/kenigeventsofficial`. The
  same built-in campaign has a Telegram companion on `https://t.me/kldevents`:
  two daily `tg_event_publish` slots self-forward an existing channel post for
  the selected event when one exists, otherwise create a new event-flow post,
  and the optional `@kldevents` → `@kenigevents` repost slot amplifies one
  forwardable source post per day.

## Operational Checks

- Keep read-only social-metrics and public wall lookups on `VK_SERVICE_TOKEN`;
  `VK_USER_TOKEN` is the scarce actor for `photos.getWallUploadServer` and
  managed publication. Rotating the user token without separating readers
  repeats `INC-2026-09-24-vk-afisha-publication-recurrence`.
- `vk_source.owner_type` distinguishes community walls (`group`, negative owner id) from personal pages (`user`, positive owner id). Operator-seeded personal sources such as `ivsguide` and `natakkaz` must keep `owner_type='user'` so crawl/review/repost URLs use `wall<user_id>_<post_id>` instead of `wall-<group_id>_<post_id>`.
- Перед production-проверкой убедиться, что заданы `VK_USER_TOKEN` или `VK_ACCESS_TOKEN4`, `VK_EVENTS_GROUP_ID` и целевой `/vkgroup` для daily.
- После VK captcha / замены `VK_USER_TOKEN` проверять не только наличие секрета,
  но и прямой `wall.get filter=postponed` и `photos.getWallUploadServer` для
  `VK_EVENTS_GROUP_ID`: оба должны отвечать без `error_code=14`. Restart больше
  не является штатным способом снятия паузы: runtime обязан сам залогировать
  `vk_captcha auto recovery succeeded`, а marker-scoped jobs — перейти в paced
  pending. Legacy unmarked pause исправляется только адресным incident repair.
- Для события с несколькими картинками проверять не только наличие `vk_repost_url`, но и attachments в самом VK-посте.
- Для daily проверять два независимых слота: утренний `today` и вечерний `added`; отсутствие событий в одном слоте не должно блокировать второй.
- Для нового daily/event smoke проверять через VK API не только URL, но и авторство: `from_id` должен быть `-<group_id>`, а `likes.can_publish` должен быть `1`. Новые smoke-посты ожидаемо появляются в postponed queue; проверять `publish_date`/`date` и удалять из отложки после проверки, если smoke не должен выйти публично.
- Для guide digest smoke в `uhtykaliningrad` дополнительно проверять, что первая строка содержит count + точные даты/диапазон, пост один, `publish_date` стоит минимум на 10 минут вперёд, есть photo attachments, а Telegram registration/source links либо сокращены через `vk.cc`, либо явно залогированы как shortener fallback.
- Runtime-параметры отложки: `VK_POSTPONED_ENABLED` (default `true`), `VK_POSTPONED_TZ` (default `Europe/Kaliningrad`), `VK_POSTPONED_MIN_INTERVAL_SECONDS` (default `600`), `VK_POSTPONED_START_HOUR` (default `6`), `VK_POSTPONED_MAX_ANCHOR_AHEAD_SECONDS` (default `64800`). Последний параметр ограничивает anchors, которые участвуют в поиске свободного postponed-слота: marked `afishaengagement` debug/shadow посты игнорируются отдельно, а обычные anchors дальше заданного горизонта не сдвигают свежую очередь на дни вперёд.
- Для нескольких событий из одного исходного поста/афиши (`event.source_post_url` или внешний `event_source.source_url`) VK postponed reservation добавляет source-specific spacing: минимум `SAME_SOURCE_EVENT_PUBLISH_INTERVAL_HOURS` (default `12`) между managed VK-постами этой афиши, с горизонтом `SAME_SOURCE_EVENT_PUBLISH_SPACING_HORIZON_HOURS` (default `168`). Посты всё равно создаются через общий `post_to_vk` и попадают в VK postponed queue сразу, поэтому стандартная VK-очередь видит эти отложенные anchors и не ставит соседние публикации в занятые слоты.

- For managed event posts, `end_date_is_inferred=True` is not a trusted multi-day publication window. A timed event whose start has passed must not be newly published to VK/Telegram merely because Smart Update guessed a future `end_date`; only explicit source-grounded spans or `date` ranges can bypass the one-day start guard. VK postponed reservation must also refuse a slot at or after that timed start deadline. Date-only events use an exclusive deadline at the next midnight in `LOCAL_TZ`; trusted explicit spans remain publishable through their last day. Inferred end dates cannot extend that deadline. Public Afisha Engagement CTA creation passes the same deadline to `post_to_vk`; shadow scheduling keeps its separate policy. An unusable reserved slot is rejected through the existing guard, without a replacement immediate post or a spacing bypass. A no-URL result does not write the initial publication hash, so a later ordinary initial publication still follows the related-card readiness path.
- Runtime-параметры promo VK: `ENABLE_PROMO_VK_SCHEDULER` (default `true`) и
  `PROMO_VK_INTERVAL_MINUTES` (default `30`).
- Runtime-параметры VK-channel promo: `VK_AFISHA_CHANNEL_PEER_ID` or
  `VK_AFISHA_CHANNEL_PEER_IDS` (comma-separated) must be set explicitly; no
  fallback from `klgdevents` wall/group id is allowed.

## Empty photo-upload responses

When VK returns an empty `photo`/`server`/`hash`, both URL and bytes upload
reuse the existing three fallback representations within the same four total
attempts and pacing. Non-PNG input first tries its prepared dimensions (up to
1600 px) at JPEG quality 90/4:2:0, then those dimensions at 85/4:2:0, then at
most 800 px at 80/4:2:0. Smaller originals are never enlarged. PNG keeps its
existing full-original-size quality 95/4:4:4 first fallback, before the latter
two profiles. There is no 400 px downgrade solely to recover an empty response.
This changes client encoding; it does not establish why VK rejected earlier
uploads, or prove acceptance of the new profiles without ordinary live readback.

## Rejected media reimports

Pending replacement images remain outside the selected public gallery; optional role classification alone does not hide an approved source photo, including linked child events. If the gallery is empty, `vk_sync` clears a prior attachment instead of preserving it or using the Telegraph fallback. A semantic rejection for an immutable hosted image continues to block the same object if a source reimport creates another poster row.


### Неизменяемый старый VK-пост

Если `wall.getById` запрещает редактирование или `wall.edit` возвращает постоянный отказ из-за истёкшего окна, `edit_vk_post` передаёт существующий `VKAPIError` вызывающему коду. Такой отказ не является no-op: `vk_source_hash` и успешная квитанция новой ревизии не записываются. Существующий JobOutbox обработчик завершает только эту задачу как постоянный отказ без автоматического повтора и без общей captcha-паузы. Автоматический новый публичный пост взамен старого не создаётся. `False` остаётся результатом только фактически совпадающего содержимого.

### Calendar comment after public release

Only a newly created managed scheduled announcement enqueues `vk_calendar_comment` in the existing JobOutbox. Its initial due time is the known publication time plus a reproducible random delay of 5–12 minutes, reserving three minutes within the requested 5–15 minute delivery window for existing upload pacing and outbox retries. The consumer uses the same delay for known-publication deferral. At that time one bounded public-ID lookup resolves the new public post; if its actual publication was later, the same outbox row defers to the actual date plus that delay. This is not a periodic wall scan or a catch-up of old posts. Calendar delivery does not edit the announcement. A prolonged external outage can still exceed the window; the existing outbox keeps delivery recoverable.

The configured user uploads the ICS, waits for the upload response and `docs.save`, then creates the comment without `from_group`. Each document API step and the multipart upload are paced by four seconds, matching the qualified live pilot; this is application pacing, not a claimed VK requirement. The saved document is reused after failures, and document-matching recovery accepts previous group comments and user comments. A saved comment receipt performs no further VK calls. Related-event comments retain their separate payload and lifecycle.

Карточки похожих событий используют дату окончания с «до» для многодневных событий, одинаковый небольшой отступ до времени, круглые медальоны одинакового видимого размера и существующее краткое описание шрифтом Cygre Regular, только когда оно помещается целиком. При отказе PNG-загрузки сначала пробуется JPEG полного разрешения, чтобы текстовая карточка не уменьшалась сразу до 800/400 пикселей.

Медальоны не корректируются отдельно в VK: все потребители используют подготовленные круговые ресурсы из organizerMedallions.json. normalize-organizer-medallions.py формирует одинаковые PNG и lossless WebP; сайт использует avatarUrl, VK/Telegram fallbackPngUrl того же ресурса. Исправление полей, формы и видимого диаметра делается в общем asset и сразу относится ко всем потребителям.

Под датой окончания с «до» день недели и время не выводятся: это граница длительного события, а не отдельный сеанс. Обычный сеанс сохраняет день недели и время с общим постоянным отступом.

Исключение для строки под «до» — явно заданный канонический диапазон ежедневных часов работы (`12:00–20:00`), без дня недели. Одиночное время открытия и время по умолчанию не используются. Это следует существующему exhibition-range extraction contract, без нового парсинга описаний или генерации расписания.

Краткое описание на карточке набирается нейтральным secondary text цветом palette.sub; цвет площадки/акцентов не переносится на описание.

### Known public time for related comments

Related-comment jobs retain the publication timestamp already read by their
producer, alongside the frozen carousel selection. If recovery resumes the job
early, the handler returns the existing publication-plus-three-minute minimum
before linked-publication preparation or any VK identity recovery. The producer
keeps its existing random 3–20 minute due time. Legacy payloads without the
timestamp retain their existing behavior; no migration or historical scan runs.

### Просроченная первая публикация и ожидание похожих

`job_sync_vk_source_post` читает текущее событие и применяет существующие проверки прошедшей даты и начала до ожидания related JSON и проверки VK-доступа. Просроченное неопубликованное событие завершает своё outbox-задание без публикации и записи `vk_source_hash`. Будущее событие и подтверждённый продолжающийся многодневный период по-прежнему ждут готового strict anchor; отсутствие рекомендаций в проверенном anchor допустимо. Существующие посты и комментарии этот путь не редактирует.
