# runboard — задачи

## Публикация на GitHub

- [ ] T-2 — Выбрать лицензию и добавить LICENSE
  Исполнитель: владелец
  DoD: в корне есть `LICENSE`, в README — раздел «Лицензия».

- [ ] T-3 — Проверять заголовок Host у GET-запросов
  Исполнитель: главный цикл
  Файлы: runboard.py, selftest.py
  Сделать: страничка отдаёт логи и пути к репозиториям любому, кто достучался до порта.
  Сайт в браузере через DNS-rebinding может прочитать `/api/log`. Отвечать `403 host`,
  если `Host` не `localhost:<port>` / `127.0.0.1:<port>`.
  DoD: в selftest запрос с `Host: evil.example` — 403, с `Host: localhost:<port>` — 200.

- [ ] T-4 — Создать репозиторий и залить
  Исполнитель: владелец
  Зависит от: T-2
  DoD: `gh repo view` открывается, в нём только `README.md`, `LICENSE`, `.gitignore`,
  `runboard.py`, `selftest.py`, `docs/pipeline/`.
