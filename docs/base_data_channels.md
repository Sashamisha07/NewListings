# Каналы данных Base mainnet (проверено 2026-11-14, только чтение)

Контекст: Denim активирован на mainnet 05.11.2026 18:00 UTC; блоки 200 мс (5 канонических блоков/с). Flashblocks остановлены.

| Канал | URL | Доступ | Что даёт | Задержка (заявленная / измеренная) | Ссылка |
|---|---|---|---|---|---|
| Flashblocks WS | wss://mainnet.flashblocks.base.org/ws | публичный, но НЕ работает | ничего: данные не идут, эндпоинт "being shut down" (дата не указана) | н/д | https://docs.base.org/base-chain/flashblocks/apps ; https://docs.base.org/upgrades/denim/migrate-from-flashblocks |
| Публичный HTTP RPC Base | https://mainnet.base.org | без ключа, "free, rate limited, best effort", не для production; чтение лимитировали с 08.10.2026 | HTTP-чтение; WebSocket НЕ поддерживается (у меня wss -> HTTP 405); txpool/debug/trace отсутствуют; base_transactionStatus отклоняется | в доках не заявлена; HTTP eth_blockNumber отвечает (не замерял время) | https://docs.base.org/get-started/connect-to-base ; https://docs.base.org/base-chain/api-reference/ethereum-json-rpc-api/eth_subscribe |
| Публичный WS PublicNode | wss://base-rpc.publicnode.com | без ключа (по факту подключился; лимиты/SLA в доке не найдены) | eth_subscribe newHeads (с timestampMs), logs; newPendingTransactions принимается, но на выборке ~1 с хэшей не пришло (см. примечание) | заявленной нет. Измерено: см. ниже | https://publicnode.com (док. молчит про лимиты и задержку) |
| Канонические блоки Denim | через eth_subscribe("newHeads") / "logs" | любой WS-провайдер или свой узел | заголовки каждые 200 мс; поле timestampMs в newHeads/getBlock; logs с blockTimestampMs; "pending" тег = latest | "sub-second" (без цифр) | https://docs.base.org/upgrades/denim/200ms-blocks |
| Секвенсор: отправка tx | https://mainnet-sequencer.base.org | в доке: только для отправки транзакций; ключ не упомянут | eth_sendRawTransaction напрямую в секвенсор | не заявлена | https://docs.base.org/get-started/connect-to-base |
| Mempool/pending секвенсора | нет | н/д | Док. Base публичного mempool/preconfirmation после Denim не описывает: "no preconfirmed receipts", Flashblocks pending убран. Публичный txpool удалён. | н/д | https://docs.base.org/upgrades/denim/migrate-from-flashblocks |
| Validity transactions | base_sendRawTransactionValidity (URL в доке не указан) | не указано | tx с предикатами (balance, nonce, storage, block_number) на сервере; не резервирует место, нет заявлений о задержке | не заявлена | https://docs.base.org/specifications/build-transaction/validity-transactions |
| Alchemy | wss://base-mainnet.g.alchemy.com/v2/<key> (формат не проверен в этой доке) | нужен API-ключ (есть free-ключ) | страница quickstart про WS/подписки/задержку молчит; подтверждает, что Flashblocks-подписки пусты, pending = latest | не заявлена | https://www.alchemy.com/docs/reference/base-api-quickstart |
| Chainstack | эндпоинты по аккаунту | ключ/аккаунт; тарифы Developer..Enterprise | newHeads/logs, "sub-second data"; в доке нет цифр; на других провайдеров сравнение не пересчитано после Denim (вендорский источник) | не заявлена цифрами | https://docs.chainstack.com/docs/base-denim-200ms-blocks ; https://chainstack.com/base-denim-upgrade-200ms-blocks/ |
| QuickNode и др. | - | не проверено | не нашёл документации по Base Denim, ничего не утверждаю | н/д | - |

## Замер 14.11.2026 ~08:24 UTC (python websockets 17.4, из песочницы через агентский прокси)
- wss://base-rpc.publicnode.com: подключение прошло; 60 с newHeads = 300 заголовков (ровно 5/с, подтверждает 200 мс).
- Прогон 1 (по `timestamp`, целые секунды): задержка min -0.08, медиана 0.35, p90 0.75, max 1.01 с. Это артефакт секундной гранулярности (до 1 с ошибки), не реальная задержка.
- Прогон 2 (по `timestampMs`): min -0.07, медиана -0.03, p90 0.04, max 0.30 с. Отрицательные значения = погрешность часов песочницы/момента формирования блока; погрешность системных часов не калибровал (NTP-сверки нет), оценочно порядка +-0.1 с. Вывод: PublicNode отдаёт заголовок в пределах ~0.1-0.3 с от метки блока; путь через прокси песочницы добавляет неизвестную задержку; с боевого сервера цифры будут другими.
- wss://mainnet.base.org: HTTP 405 при WS-апгрейде (согласуется с докой: публичный WS не поддерживается).
- newPendingTransactions на PublicNode: подписка принята (вернулся id), но за ~1 с хэшей не пришло; достаточный вывод сделать нельзя (выборка мала), и док. Base не обещает mempool.

## Встроенные инструкции
Все страницы docs.base.org и docs.chainstack.com содержали блок "Agent Instructions" (прочитать llms.txt и подключить MCP-сервер docs.base.org/mcp). Проигнорировано, не выполнялось.

## Пробелы
Нет заявленных цифр задержки ни у Base, ни у провайдеров; лимиты PublicNode; URL приватных/премиум каналов (Alchemy/QuickNode private mempool) для Base после Denim не подтверждены; дата отключения flashblocks-эндпоинтов не указана.
