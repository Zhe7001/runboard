# runboard — контракты

Вычитаны из `runboard.py`. Расхождение кода с этим файлом — дефект одного из двух.

## § 1. События прогона

Файл `<RUNBOARD_HOME>/<проект>/<прогон>/events.jsonl`, одна строка JSON на событие,
дописывается целиком одним `write` с `O_APPEND`. Поле `t` — ISO 8601 с поясом.

| `ev` | Поля |
|---|---|
| `run.start` | `project`, `name`, `desc`, `jobs: list[str]`, `pid: int` |
| `job.start` | `job` |
| `job.step` | `job`, `text` (≤ 200 знаков) |
| `job.end` | `job`, `status`, `seconds`, `exit`, `step?` |
| `run.end` | `status`, `seconds` |

```
status (записанный)  = "pass" | "fail" | "stopped"
status (вычисленный) = "wait" | "running" | записанный | "broken"   # broken: нет run.end и нет процесса pid
name                 = [A-Za-z0-9._-]{1,80}, не "." и не ".."          # проект, прогон, задача
run id               = YYYYMMDD-HHMMSS-<4 hex>
```

Вывод задачи — `jobs/<задача>.log`, сырые байты. Строка `##[step] <текст>` задаёт шаг;
без таких строк шаг — последняя непустая строка, не чаще раза в секунду.

## § 2. Хранение и чистка

`RUNBOARD_HOME` = `$RUNBOARD_HOME` или `~/.runboard`. На проект хранится `KEEP = 20`
законченных прогонов (`pass`/`fail`/`stopped`/`broken`); старые удаляются при новом
прогоне и при старте `serve`. Якорь: `runboard.prune`.

## § 3. CLI

```
runboard run [--project P] [--name N] [--desc D] -- <команда>   → код выхода команды (сигнал n → 128+n)
runboard serve [--port 8095]
runboard tasks add [путь=.] [--project P] [--branch develop] [--tasks docs/pipeline/tasks.md]
```

- Проект по умолчанию — имя основного git-репозитория (у worktree тоже), иначе имя папки.
- `desc` по умолчанию — `ветка · короткий хэш`.
- Команде передаются `RUNBOARD_RUN_DIR`, `RUNBOARD_JOB`, `PYTHONUNBUFFERED=1`.
- SIGINT/SIGTERM пересылаются группе процессов команды, прогон — `stopped`.
- Якоря: `runboard.run-start`, `runboard.run-end`, `runboard.run-spawn` (ошибка запуска, exit 127).

## § 4. HTTP API (`serve`, только `127.0.0.1`)

| Метод и путь | Ответ |
|---|---|
| `GET /` | страничка |
| `GET /api/runs?project=` | `{projects: [str], runs: [Run]}`, новые сверху |
| `GET /api/log?project&run&job[&from]` | `{from, to, text}`; без `from` — хвост ≤ 200 строк / 64 КиБ |
| `GET /log/<проект>/<прогон>/<задача>` | лог целиком, `text/plain` |
| `GET /api/tasks/projects` | `{projects: [str]}` |
| `GET /api/tasks?project=` | `{project, source: {branch, path, worktree, mtime}, tasks: [Task]}` |
| `POST /api/runs/<проект>/<прогон>/stop` | `202 {ok}`; SIGTERM процессу `pid` |

Любой запрос с `Host` не `localhost:<port>` / `127.0.0.1:<port>` — `403 host` (защита от DNS-rebinding).

Ошибки — `{"error": код}`: `400 bad_name | bad_offset`, `403 host`, `403 origin` (POST с `Origin`
не `http://localhost:<port>` / `http://127.0.0.1:<port>`), `404 not_found | unknown_project | no_tasks`,
`409 finished`. Все ответы — `Cache-Control: no-store`. Якоря: `runboard.serve`, `runboard.stop`,
`runboard.stop-refused`, `runboard.host-refused`.

## § 5. Реестр проектов

`<RUNBOARD_HOME>/projects.json`, пишется атомарно через `.tmp` + `os.replace`:

```json
{"<проект>": {"root": "/abs/path/to/repo", "branch": "develop", "tasks": "docs/pipeline/tasks.md"}}
```

`run` добавляет проект, только если его там нет; `tasks add` перезаписывает.

## § 6. Формат tasks.md

```
## <раздел>
- [ ] T-12 — заголовок            # [x] — сделано; T-12.1 — подзадача T-12
  Исполнитель: главный цикл        # содержит «владел» → колонка «Ждут вас»
  Зависит от: T-11
  Начато 2026-12-01                # в очереди → карточка «в работе»
  Код 2026-12-03                   # не сделана → «На выкатку»
  Сделано 2026-12-05
  - пункт списка                   # продолжает предыдущее поле
```

Колонка: `[x]` → `done`; иначе «владел» в исполнителе → `you`; иначе есть `Код` → `code`;
иначе `queue`. Источник — worktree, где выгружена `branch`, иначе `git show branch:tasks`.
Якоря: `runboard.tasks-add`, `runboard.tasks-register`.

## § 7. Docker

Контейнеры с метками `runboard.run=<id прогона>` и `runboard.job=<задача>` опрашиваются
`docker ps` раз в 5 с. Нет docker — один `runboard.docker available=no` в лог, дальше молча.
