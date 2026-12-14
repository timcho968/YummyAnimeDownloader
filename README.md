# YummyAnime Downloader

Скачивание аниме с YummyAnime через плеер Kodik: ссылки, HLS-сегменты и сборка MP4 — целиком на Rust, без Python, Playwright и ffmpeg.

## Скачать

1. Открой **Releases** этого репозитория.
2. Скачай архив под свою ОС:
   - Windows: `yummy-windows-x86_64.zip`
   - Linux: `yummy-linux-x86_64.tar.gz`
3. Распакуй и запусти:
   - Windows: `yummy.exe` (двойной клик)
   - Linux: `chmod +x yummy && ./yummy`
4. Браузер откроется сам на http://127.0.0.1:28473

Файлы сохраняются в папку `downloads` рядом с программой.

> Windows может показать SmartScreen «Windows protected your PC» — это нормально для неподписанного open-source бинарника: «More info» → «Run anyway».

## Как это работает

- **Ссылки Kodik** получаются напрямую через внутренний `POST /ftor` плеера. Браузер и Playwright не нужны.
- **Сегменты** качаются параллельно и складываются в `.parts/<job>/`.
- **MP4** собирается транспортером `transmux` (чистый Rust): TS → progressive MP4 с fast-start.
- **Сеть**: при обрыве задача уходит в ожидание и продолжает с уже скачанных сегментов; протухшие ссылки перерезолвливаются.
- **Состояние** каждой серии — явная машина состояний (`Queued → Resolving → Ready → Downloading → Muxing → Completed`), недопустимые переходы невозможны.

## Собрать из исходников

Нужны Rust (stable) и `trunk` для WASM-фронтенда. На Windows в репозитории есть изолированный тулчейн в `.toolchain/` и `dev.bat`.

### Windows

```bat
build.bat
```

Результат: `dist\yummy-windows-x86_64.zip` (внутри `yummy.exe`, README и LICENSE).

### Linux

```bash
./build.sh
```

Результат: `dist/yummy-linux-x86_64.tar.gz`.

Для разработки на Windows: `dev.bat cargo test`, `dev.bat cargo run -p yummy-server`, `dev.bat trunk serve` (в папке `web`).

## Использование

1. Вставь ссылку на аниме с `yummyani.me` (или `old.yummyani.me`)
2. Выбери озвучку (список отсортирован по просмотрам), качество и серии
3. «Скачать выбранные»

Файлы пишутся в `downloads/<название>/<озвучка>/EP01.mp4`. Папку можно поменять в поле «Папка загрузок» вверху страницы — путь сохраняется в `config.json` рядом с программой. По умолчанию — `downloads` рядом с бинарником.

## Архитектура

```
core/     типы, инварианты, машина состояний (компилируется и в WASM)
server/   порты + адаптеры (Yani, Kodik, HTTP, transmux) + менеджер задач + Axum
web/      Leptos (CSR) + trunk, использует те же типы из core
```

## Ограничения

- Поддерживается только плеер Kodik; остальные серии помечаются в бейдже озвучки как недоступные.
- Нет истории загрузок между запусками, поиска по названию и отмены задач.
- Поддерживаются H.264/AAC HLS-потоки Kodik; экзотические кодеки дают явную ошибку, а не битый файл.

## Лицензия

MIT, см. `LICENSE`.
