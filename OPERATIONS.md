# Как управлять рекомендациями YapChat на Windows

Эта инструкция для уже настроенного ПК. Рабочая копия микросервиса находится в `D:\yap-algorithm`. В облачном проекте YapChat (`xnvjuodcrujtpcvgjimg`) включён режим `all`. Он разрешает учитывать сходство фото в ленте «для вас» для всех пользователей. Для этого нужны подходящие публичные публикации, рассчитанные векторы и сигналы интереса зрителя. История внедрения и результаты проверок описаны в `docs/feed_media_remote_rollout.md` репозитория YapChat.

## Что работает

| Компонент | Что делает | Как запускается на этом ПК |
| --- | --- | --- |
| **Подготовка фото (`media`)** | Берёт исходник из Supabase Storage, проверяет его, убирает метаданные и сохраняет JPEG для просмотра и миниатюру. После подготовки клиент может завершить публикацию с фото. | Задача `YapChat Media Worker` при входе в Windows под владельцем ключа. |
| **E5** | Превращает текст постов в числовые векторы. Работает на CPU и слушает только `127.0.0.1:8091`. | Вручную в отдельном окне. |
| **SigLIP2 (`vision`)** | После публикации берёт подготовленные фото подходящих публичных постов и рассчитывает векторы на RTX 5060 через CUDA. | Вручную в отдельном окне. |
| **Воркер рекомендаций (`recommendations`)** | Вызывает E5, обновляет текстовые векторы и готовит персональную выдачу. При наличии визуального сигнала учитывает его вместе с текстом, в том числе у постов с текстом и фото. | Вручную после запуска E5. |

Если остановить только SigLIP2, подготовка и публикация фото продолжаются. Новые задачи визуальной индексации ждут в ограниченной очереди. После запуска GPU воркер разбирает её постепенно. При выключении всего ПК Supabase выдаёт доступные готовые рекомендации и использует резервную выдачу. Текстовые посты продолжают публиковаться. Новые фото могут ждать подготовки до запуска `media`. Для публикации фото при выключенном ПК обработчик `media` должен работать на постоянно доступном хосте.

## Запуск после перезагрузки ПК

Войди в Windows под пользователем, который настраивал воркеры. Для обычного запуска оставь по одному экземпляру каждого процесса. Сначала проверь задачу подготовки фото из PowerShell.

```powershell
Get-ScheduledTask -TaskName 'YapChat Media Worker' | Select-Object TaskName, State
```

Если задача остановлена, запусти её. Если задачи нет, сначала открой PowerShell 7.2+ и зарегистрируй её под тем же пользователем.

```powershell
& 'D:\yap-algorithm\scripts\register-pilot-media-autostart.ps1' -WhatIf
& 'D:\yap-algorithm\scripts\register-pilot-media-autostart.ps1'
```

```powershell
Start-ScheduledTask -TaskName 'YapChat Media Worker'
```

**Окно 1.** Запусти текстовую модель из уже подготовленного окружения. Дождись строки с `"ready": true`.

```powershell
Set-Location 'D:\yap-algorithm'
$env:HF_HOME = 'D:\yap-algorithm\.cache\huggingface'
$env:HF_HUB_OFFLINE = '1'
$env:TRANSFORMERS_OFFLINE = '1'
& .\.venv\Scripts\python.exe -B ml/service.py --host 127.0.0.1 --port 8091 --threads 2
```

**Окно 2.** В PowerShell 7.2+ запусти воркер выдачи.

```powershell
& 'D:\yap-algorithm\scripts\run-pilot-photo-worker.ps1' -Worker recommendations
```

**Окно 3.** В PowerShell 7.2+ запусти GPU-воркер. В его сообщении готовности должно быть `"device": "cuda"`.

```powershell
& 'D:\yap-algorithm\scripts\run-pilot-photo-worker.ps1' -Worker vision
```

Если `pwsh` отсутствует в `PATH`, открой установленный PowerShell 7 через меню «Пуск». На этом ПК доступна и копия PowerShell 7 из окружения Codex, которую можно открыть из обычного Windows PowerShell. Для установки отдельного PowerShell воспользуйся инструкцией Microsoft. [PowerShell 7 для Windows](https://learn.microsoft.com/powershell/scripting/install/install-powershell-on-windows)

```powershell
& "$env:USERPROFILE\.cache\codex-runtimes\codex-primary-runtime\dependencies\native\powershell\pwsh.exe" -NoProfile
```

## Остановка и перезапуск

- **Подготовка фото.** Выполни `Stop-ScheduledTask -TaskName 'YapChat Media Worker'`. Когда задача перестанет быть `Running`, запусти её командой из предыдущего раздела.
- **SigLIP2.** Нажми `Ctrl+C` в её окне и повтори команду запуска. Выключать E5 и подготовку фото для этого не требуется.
- **E5 и выдача.** Сначала останови воркер `recommendations` кнопками `Ctrl+C`, затем E5. Запусти E5, дождись готовности и запусти `recommendations`.

Если воркеры ранее запустили в фоне, сначала найди их процессы. Команда показывает имена, PID и родительские PID. Для `vision` и `recommendations` выбери PID оболочки `pwsh.exe` соответствующего запуска. Для E5 выбери родительский процесс Python из пары, если строк две. Останови выбранное дерево командой `taskkill.exe /PID <PID> /T`, подставив число из вывода. Если команда требует принудительной остановки, ещё раз сверь PID и добавь `/F`. Затем используй обычные команды запуска. Подготовкой фото по-прежнему управляй через задачу Windows.

```powershell
Get-CimInstance Win32_Process | Where-Object {
    $_.CommandLine -match 'D:[\\/]yap-algorithm[\\/]' -and (
        ($_.Name -eq 'pwsh.exe' -and $_.CommandLine -match 'run-pilot-photo-worker\.ps1.*-Worker\s+"?(vision|recommendations)') -or
        ($_.Name -eq 'python.exe' -and $_.CommandLine -match 'ml[\\/]service\.py')
    )
} | Select-Object Name, ProcessId, ParentProcessId, @{Name='Component'; Expression={
    if ($_.CommandLine -match '-Worker\s+"?(vision|recommendations)') { $Matches[1] } else { 'E5' }
}}
```

## Как проверить, что всё работает

```powershell
Invoke-RestMethod 'http://127.0.0.1:8091/healthz' -TimeoutSec 5 |
    Select-Object embedding_model, artifact_id

Get-Content 'D:\yap-algorithm\.local\pilot-gateway-media-task.out' -Tail 15
```

- Для **E5** должны вернуться `embedding_model` и `artifact_id`.
- Для **подготовки фото** проверь состояние задачи `Running` и свежие записи в журнале. Проверка публикацией с фото подтверждает весь путь до приложения.
- Для **рекомендаций** появление `preparation_queues` в журнале воркера подтверждает доступ к облачным очередям. Для **SigLIP2** проверяй `ready` и `device`. Состояние `idle` при пустой очереди штатное.
- Для проверки влияния фото используй два похожих публичных поста другого автора. Открой или лайкни один из них тестовым аккаунтом, дождись индексации и обновления персональной выдачи, затем начни новый сеанс ленты. Подтверждение влияния на конкретный порядок ищи в операторской диагностике снимка по источнику `vision` и причине `similar_photos`. Показ на конкретном месте зависит и от других признаков. Пример облачной проверки приведён в `docs/feed_media_remote_rollout.md` репозитория YapChat.

Режим и состояние очереди можно посмотреть в SQL Editor проекта YapChat. Запросы только читают служебные агрегаты.

```sql
select rollout_mode, rollout_generation from recsys.vision_settings;

select count(*) filter (where failed_at is null) as pending_or_running,
       count(*) filter (where locked_until > now() and failed_at is null) as leased,
       count(*) filter (where failed_at is not null) as failed,
       now() - min(queued_at) filter (where failed_at is null) as oldest_active_age
from recsys.vision_jobs;
```

`failed` учитывает и старые завершённые задания, например если подготовленного файла больше нет в Storage. На такую запись очередь не ждёт. Чтобы оценить отставание, смотри на `pending_or_running` и `oldest_active_age` в динамике.

## Как выключить влияние фото

Если нужно разгрузить ПК, останови `vision`. Новая визуальная индексация приостановится, а Supabase сможет использовать уже рассчитанные векторы. Для выключения визуального источника в выдаче выполни от имени оператора в SQL Editor проекта YapChat.

```sql
select recsys.set_vision_rollout('off');
```

В режиме `off` текстовые рекомендации и публикация фото работают при запущенных соответствующих компонентах. Для возобновления визуального источника выполни `select recsys.set_vision_rollout('all');` и проверь, что `vision` запущен. Режим хранится в Supabase и сохраняется после перезагрузки ПК.

## Учётные данные и замена ключа

У текущих ключей HTTPS-шлюза **нет автоматического срока в 30 дней**. Этот срок относился к прежним логинам PostgreSQL. Вход для тех логинов отключён. Новые ключи работают до замены или отзыва. На ПК каждая роль читает свой ключ из файла, защищённого Windows DPAPI под конкретным пользователем и на конкретном компьютере. При переносе сохрани ключ заново под пользователем нового компьютера.

| Роль | Секрет Supabase Edge Functions | Защищённый файл внутри `D:\yap-algorithm\.local` |
| --- | --- | --- |
| `media` | `FEED_MEDIA_GATEWAY_KEY` | `pilot-media-gateway.dpapi` |
| `vision` | `FEED_VISION_GATEWAY_KEY` | `pilot-vision-gateway.dpapi` |
| `recommendations` | `FEED_RECOMMENDATION_GATEWAY_KEY` | `pilot-recommendations-gateway.dpapi` |

В `.local/pilot-storage-publishable-key` лежит публичный `sb_publishable_…` ключ проекта. На новом ПК возьми его в настройках API проекта и сохрани в этот файл. Ключи шлюза и `service_role` держи вне APK, Git, чатов и журналов. `service_role` используется в Supabase Edge Function.

1. Меняй одну роль за раз. Сохрани копию её защищённого файла и старое значение в закрытом хранилище паролей для отката. Сгенерируй **32 криптографически случайных байта** в представлении из 64 строчных шестнадцатеричных символов. Для каждой роли используй свой ключ.
2. Останови выбранный воркер. В проекте YapChat открой **Edge Functions → Secrets** и замени соответствующий секрет из таблицы. [Секреты Supabase Edge Functions](https://supabase.com/docs/guides/functions/secrets#production-secrets)
3. Под владельцем воркера введи то же значение скрытым вводом. Если вставлял его из буфера обмена, очисти буфер после сохранения.

   ```powershell
   $workerRole = 'vision'  # media, vision или recommendations
   $keyFile = "D:\yap-algorithm\.local\pilot-$workerRole-gateway.dpapi"
   $newKey = Read-Host 'Новый ключ шлюза' -AsSecureString
   if ([Net.NetworkCredential]::new('', $newKey).Password -cnotmatch '^[a-f0-9]{64}$') {
       throw 'Нужны ровно 64 строчных шестнадцатеричных символа.'
   }
   ConvertFrom-SecureString $newKey | Set-Content -LiteralPath $keyFile -Encoding ascii
   Remove-Variable newKey
   ```

4. Перезапусти выбранный воркер. Проверь сообщение готовности и его очередь. При ошибке можно выполнить проверку ниже. Если замена не сработала, восстанови прежний секрет в Supabase и прежний защищённый файл, затем повтори запуск. Если старый ключ раскрыт, выпусти новый независимо от результата проверки.

Проверка ключа из PowerShell 7 выводит только HTTP-статус. Подставь нужную роль перед запуском. `204` подтверждает готовность, `403` указывает на несовпадение ключа, `401` на проблему входной авторизации, `502` на сбой проверки за шлюзом.

```powershell
$workerRole = 'vision'
$workerFiles = 'D:\yap-algorithm\.local'
$publicKey = (Get-Content -LiteralPath "$workerFiles\pilot-storage-publishable-key" -Raw).Trim()
$workerKey = ConvertTo-SecureString ((Get-Content -LiteralPath "$workerFiles\pilot-$workerRole-gateway.dpapi" -Raw).Trim())
$headers = @{
    apikey = $publicKey
    Authorization = "Bearer $publicKey"
    'X-Feed-Worker-Key' = [Net.NetworkCredential]::new('', $workerKey).Password
}
try {
    (Invoke-WebRequest -Uri "https://xnvjuodcrujtpcvgjimg.supabase.co/functions/v1/feed-worker-storage/ready/$workerRole" `
        -Headers $headers -MaximumRedirection 0 -TimeoutSec 10 -SkipHttpErrorCheck).StatusCode
} finally {
    Remove-Variable headers, workerKey
}
```
