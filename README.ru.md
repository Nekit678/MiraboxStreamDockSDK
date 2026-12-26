<div align="center">
  <p><a href="https://github.com/Nekit678/MiraboxStreamDockSDK/blob/main/README.md">English</a> · <strong>Русский</strong></p>
  <img src="https://raw.githubusercontent.com/Nekit678/MiraboxStreamDockSDK/main/docs/assets/logo.svg" width="104" height="104" alt="Логотип MiraBox Stream Dock SDK">
  <h1>MiraBox Stream Dock SDK</h1>
  <p><strong>Типизированный Python SDK для разработки плагинов MiraBox Stream Dock</strong></p>
  <p>
    <a href="https://pypi.org/project/mirabox-stream-dock-sdk/"><img src="https://img.shields.io/pypi/v/mirabox-stream-dock-sdk?style=flat-square&amp;logo=pypi&amp;logoColor=white" alt="Версия на PyPI"></a>
    <a href="https://www.python.org/downloads/"><img src="https://img.shields.io/badge/Python-3.11%2B-3776AB?style=flat-square&amp;logo=python&amp;logoColor=white" alt="Python 3.11+"></a>
    <img src="https://img.shields.io/badge/Stream%20Dock-2.10%2B-087DEA?style=flat-square" alt="MiraBox Stream Dock 2.10+">
    <a href="https://github.com/Nekit678/MiraboxStreamDockSDK/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/Nekit678/MiraboxStreamDockSDK/ci.yml?branch=main&amp;style=flat-square&amp;label=CI&amp;logo=githubactions&amp;logoColor=white" alt="Статус CI"></a>
    <a href="https://github.com/Nekit678/MiraboxStreamDockSDK/blob/main/LICENSE"><img src="https://img.shields.io/pypi/l/mirabox-stream-dock-sdk?style=flat-square" alt="Лицензия MIT"></a>
  </p>
  <p>
    Создавайте переиспользуемые действия для клавиш, сенсорных панелей и энкодеров<br>
    без ручной реализации WebSocket-протокола Stream Dock.
  </p>
  <p>
    <a href="#быстрый-старт">Быстрый старт</a> ·
    <a href="https://pypi.org/project/mirabox-stream-dock-sdk/">PyPI</a> ·
    <a href="#пример-плагина-counter">Пример плагина</a> ·
    <a href="#основа-протокола">Протокол</a> ·
    <a href="docs/REFERENCE.ru.md">Справочник SDK</a> ·
    <a href="#разработка">Разработка</a>
  </p>
</div>

---

## О проекте

`mirabox-stream-dock-sdk` предоставляет протокол, среду выполнения и браузерные
инструменты для создания Python-плагинов MiraBox Stream Dock. SDK проверяет
аргументы запуска и входящие сообщения, создаёт отдельный типизированный
экземпляр действия для каждого элемента управления, распределяет события
жизненного цикла и сериализует команды для приложения Stream Dock.

Изначально SDK разрабатывался в составе плагина для Stream Dock. Позже он был
вынесен в отдельный проект, чтобы использовать протокол и среду выполнения в
разных плагинах, независимо тестировать их и развивать как публичный пакет. SDK
будет и дальше дорабатываться по мере использования в реальных плагинах и
проверки новых особенностей Stream Dock.

> [!IMPORTANT]
> Сейчас проект находится в серии версий `0.x`. Он уже подходит для экспериментов
> и разработки реальных плагинов, но до выпуска `1.0` публичный API может меняться
> между минорными версиями.

> [!NOTE]
> Это неофициальный проект сообщества, не связанный с MiraBox, HotSpot или Elgato
> и не одобренный этими компаниями. Имя callback-функции
> `connectElgatoStreamDeckSocket` сохранено, потому что Stream Dock использует его
> для совместимости с Property Inspector.

## Документация

- [Переход с 0.4.0 на 0.5.0](docs/MIGRATION_0.5.0.ru.md)
- [Установка SDK](#установка) и [сборка первого плагина](#новый-плагин-до-проверенного-bundle)
- [Быстрый старт](#быстрый-старт) · [Действие со счётчиком](#действие-со-счётчиком) · [Синхронные и асинхронные методы](#синхронные-и-асинхронные-методы)
- [Справочник SDK](docs/REFERENCE.ru.md) · [Карта протокола](https://github.com/Nekit678/MiraboxStreamDockSDK/blob/main/docs/PROTOCOL.md)
- [Тест типизированного действия](docs/REFERENCE.ru.md#тестирование-типизированных-действий) · [Изображение кнопки](docs/REFERENCE.ru.md#изображения-кнопок) · [Настройка очередей](docs/REFERENCE.ru.md#настройка-очередей)

## Требования

- Python `3.11+`;
- MiraBox Stream Dock `2.10.179.426` или новее (заявленный минимум);
- `websocket-client>=1.8,<2` (устанавливается автоматически);
- Windows для запуска Stream Dock и упаковки автономного плагина через PyInstaller.

Интеграция SDK со Stream Dock вручную проверена на версии Stream Dock
`3.10.203.0701`.

Разрабатывать сам SDK и запускать его тесты можно в Windows, Linux или WSL.
Финальный `.exe` необходимо собирать в Windows: PyInstaller не является
кросс-компилятором.

## Установка

Для примеров из этой ветки активируйте окружение Python 3.11+ и установите
SDK из корня репозитория. Генератор фиксирует в проекте точную версию SDK.
Выполняйте команды быстрого старта в том же окружении.

```bash
python -m pip install -e .
```

Если нужен последний опубликованный релиз, установите его из PyPI.

```bash
python -m pip install mirabox-stream-dock-sdk
```

## Быстрый старт

### Новый плагин до проверенного bundle

Выберите каталог, в котором ещё нет папки `hello-plugin`. Создайте проект
и запустите тесты. Они имитируют нажатие и сброс кнопки без Stream Dock
и устройства.

```bash
mirabox-sdk init-plugin hello-plugin --uuid com.example.hello --name "Hello"
cd hello-plugin
python -m pip install -e .
python -m unittest discover -s tests -v
```

Генератор создаёт новый каталог с согласованными UUID, манифестом, Property
Inspector, ресурсами и файлами сборки. Измените `src/dock_plugin/bootstrap.py`
и повторите тесты. Действие в шаблоне использует `ApplicationContext` напрямую.

Для сборки плагина продолжите в Windows PowerShell.

```powershell
python -m pip install -e ".[build]"
python -m PyInstaller --clean --noconfirm build.spec
Copy-Item dist\Plugin.exe com.example.hello.sdPlugin\
mirabox-sdk validate-plugin com.example.hello.sdPlugin --registry dock_plugin.bootstrap:ACTION_REGISTRY
```

Скопируйте проверенный `com.example.hello.sdPlugin` в
`%APPDATA%\HotSpot\StreamDock\plugins\`, перезапустите Stream Dock и добавьте
**Examples → Hello**. Валидатор проверяет файлы и UUID реестра.
Для проверки нужен собранный `Plugin.exe`. Валидатор его не запускает.

При запуске из исходников сгенерированный плагин пишет сообщения уровня `INFO`
в stderr, если поток доступен. Собранный `Plugin.exe` всегда использует файл
с ротацией `%USERPROFILE%\.mirabox\com.example.hello\plugin.log`, даже если хост
перенаправляет stderr.
Логгер плагина в пространстве имён `mirabox_sdk.plugins` использует очередь SDK.
В `bootstrap.py` функция `observe_error` подключена через `error_observer` и получает
ошибки протокола и обработчиков событий. О сбоях асинхронного обновления
заголовка сообщает `observe_command`.

### Действие со счётчиком

В этом отдельном примере показана точка входа для счётчика. Каждое нажатие
сохраняет новое значение и обновляет заголовок. Аргументы запуска передаёт
Stream Dock. Проект с файлами сборки приведён в [примере Counter](#пример-плагина-counter).

```python
from __future__ import annotations

import logging
from dataclasses import dataclass
from time import monotonic

from mirabox_sdk import (
    Action,
    ActionRegistry,
    CommandFuture,
    JsonObject,
    KeyDownEvent,
    PluginLaunchArguments,
    StreamDockApplication,
    StreamDockSender,
    WillAppearEvent,
    configure_logging,
    create_stream_dock_application,
    run_plugin_cli,
)

ACTION_UUID = "com.example.counter.increment"
logger = logging.getLogger("mirabox_sdk.examples.counter")


def observe_display(completion: CommandFuture) -> None:
    error = completion.exception(timeout=0)
    if error is not None:
        logger.error("Display command failed; exception_type=%s", type(error).__name__)


@dataclass(frozen=True, slots=True)
class Dependencies:
    stream_dock: StreamDockSender


registry: ActionRegistry[Dependencies] = ActionRegistry()


@registry.register(ACTION_UUID)
class CounterAction(Action[JsonObject, Dependencies]):
    def _count(self) -> int:
        value = self.settings.get("count", 0)
        return value if type(value) is int and value >= 0 else 0

    def _render(self) -> None:
        completion = self.set_title_async(str(self._count()), deadline=monotonic() + 1.0)
        completion.add_done_callback(observe_display)

    def on_will_appear(self, _event: WillAppearEvent) -> None:
        self._render()

    def on_key_down(self, _event: KeyDownEvent) -> None:
        self.set_settings({"count": self._count() + 1}, deadline=monotonic() + 1.0)
        self._render()


def build_application(arguments: PluginLaunchArguments) -> StreamDockApplication:
    return create_stream_dock_application(
        arguments,
        action_factory=registry,
        action_dependencies_factory=lambda ctx: Dependencies(ctx.stream_dock),
    )


if __name__ == "__main__":
    configure_logging()
    try:
        raise SystemExit(run_plugin_cli(build_application))
    finally:
        configure_logging(enabled=False)
```

Для каждой команды задаём отдельный абсолютный дедлайн по часам `monotonic()` —
через секунду с момента вызова. Обработчик ждёт завершения `set_settings()`,
чтобы следующее нажатие учитывало сохранённое значение. При ошибке записи
счётчик остаётся прежним, и обработчик пропускает обновление заголовка.

Точно такой же UUID действия должен быть объявлен в `manifest.json` плагина.
Stream Dock создаёт и удаляет контексты событиями `willAppear` и
`willDisappear`, а среда выполнения управляет соответствующими Python-объектами.

### Синхронные и асинхронные методы

Обработчики `Action` выполняются синхронно. Команда с суффиксом `_async`
возвращает `CommandFuture`. Для проверки результата используйте
`add_done_callback()`. Применить `await` к такому объекту нельзя.

| Вызов | Результат | Что произошло к моменту возврата |
|---|---|---|
| `send()`, `set_title()`, `set_image()` | `None` | Транспорт отправил команду. |
| `send_async()`, `set_title_async()`, `set_image_async()` | `CommandFuture` | Очередь приняла команду. Ошибку отправки можно узнать через future. |
| `get_settings()` / `get_settings_async()` | `None` / `CommandFuture` | Запрос отправлен / принят в очередь. Настройки придут отдельно в `on_did_receive_settings()`. |
| `set_settings()`, `global_settings.update()` | `None` | Команда отправлена, локальные настройки обновлены. |
| `set_settings_async()`, `global_settings.update_async()` | `CommandFuture` | Подготовка и постановка в очередь завершены. Future завершится после локального обновления или отката. |
| `session_readiness.wait(timeout)` | `bool` | `True` означает, что регистрация и первый запрос глобальных настроек отправлены. Наличие данных проверяйте через `global_settings.loaded`. |

Отказ очереди в обоих режимах вызывает исключение сразу. Успешная отправка
не гарантирует, что Stream Dock применил команду. `deadline=monotonic() + 1.0`
ограничивает время команды, а `future.result(timeout=1.0)` — только ожидание
результата. В примере `observe_display` проверяет уже завершённую команду.
В таком обработчике нельзя синхронно отправлять команды или ждать незавершённых.

Для каждого действия и для общих настроек одновременно возможна одна запись.
При пересечении асинхронных записей возникает `ActionSettingsBusyError` или
`GlobalSettingsBusyError`. Для частых нажатий см. [пример группировки изменений](examples/batched_settings/README.md).

## Карта API

Подробное описание API и примеры собраны в [справочнике SDK](docs/REFERENCE.ru.md).

- [Callback-методы действий](docs/REFERENCE.ru.md#callback-методы-действий) · [Типизированные настройки](docs/REFERENCE.ru.md#типизированные-настройки) · [Клиент Property Inspector](docs/REFERENCE.ru.md#клиент-property-inspector)
- [Тестирование плагинов](docs/REFERENCE.ru.md#тестирование-плагинов) · [Сервисы приложения](docs/REFERENCE.ru.md#сервисы-приложения) · [Обработчики Plugin](docs/REFERENCE.ru.md#plugin-callbacks)

### Контракт конкурентности

События одной кнопки обрабатываются последовательно. Обработчики разных
кнопок могут выполняться параллельно, поэтому защищайте общее состояние
от одновременных изменений. Правила работы с очередями и потоками
описаны в справочнике.

- [Очередь входящих событий](docs/REFERENCE.ru.md#очередь-входящих-событий) · [Исходящая шина команд](docs/REFERENCE.ru.md#исходящая-шина-команд) · [Контракт конкурентности](docs/REFERENCE.ru.md#контракт-конкурентности) · [Логирование](docs/REFERENCE.ru.md#логирование)

## Пример плагина Counter

[`examples/counter_plugin`](https://github.com/Nekit678/MiraboxStreamDockSDK/tree/main/examples/counter_plugin)
— это полноценный плагин,
а не отдельный фрагмент кода. В нём есть:

- пакет с зарегистрированным действием-счётчиком;
- Property Inspector с кнопкой сброса счётчика;
- корректный `.sdPlugin`-пакет и манифест;
- SVG-ресурсы и спецификация PyInstaller;
- тесты поведения плагина.

Сборка исполняемого файла в Windows:

```powershell
python -m pip install "pyinstaller>=6,<7"
python -m PyInstaller --clean --noconfirm examples/counter_plugin/build.spec
Copy-Item dist\CounterPlugin.exe `
  examples\counter_plugin\com.example.counter.sdPlugin\
```

Скопируйте каталог `com.example.counter.sdPlugin` в
`%APPDATA%\HotSpot\StreamDock\plugins\` и перезапустите Stream Dock. Команда
запуска из исходников и полный процесс упаковки описаны в
[руководстве примера](https://github.com/Nekit678/MiraboxStreamDockSDK/blob/main/examples/counter_plugin/README.md).

## Возможности

| | Возможность | Что даёт |
|:--:|---|---|
| 🧩 | Типизированный протокол | Dataclass-модели регистрации, команд и событий клавиш, сенсорной панели, энкодеров, устройств, приложений и настроек. |
| 🧭 | Точная валидация | Ошибка в payload содержит имя события и полный путь к некорректному полю JSON. |
| 🎛️ | Среда выполнения действий | Отдельный экземпляр действия для каждого контекста, декларативная регистрация UUID и автоматическая маршрутизация событий. |
| 🔌 | WebSocket-транспорт | Регистрация, разбор сообщений, сериализация команд, журналирование и корректное завершение работы. |
| 🗃️ | Типизированные настройки | Подключаемые кодеки для настроек действий, глобальных настроек и сообщений Property Inspector. |
| 🖥️ | Property Inspector | Версионируемый JavaScript-клиент без зависимостей: состояние соединения, события, настройки и очередь сообщений при запуске. |
| 🧰 | Сервисы плагина | Предсказуемый запуск и остановка фоновых сервисов, принадлежащих плагину. |
| 📦 | Инструменты дистрибуции | CLI для копирования ресурсов, пример PyInstaller, проверка пакета, CI и Trusted Publishing. |
| 🛡️ | Прямая совместимость | Неизвестные корректные события сохраняются как `UnknownStreamDockEvent`, не останавливая плагин. |

## Как это работает

```mermaid
flowchart LR
    App["MiraBox Stream Dock<br>Windows"] <-->|"WebSocket · JSON"| Boundary["Типизированная граница Stream Dock"]
    Boundary --> Runtime["StreamDockRuntime<br>keyed-serial dispatcher"]
    Registry["ActionRegistry<br>UUID → класс Action"] --> Runtime
    Runtime --> Actions["Экземпляры Action<br>по одному на контекст"]
    PI["Property Inspector<br>HTML / JavaScript"] <-->|"настройки и сообщения"| App
    Client["MiraBoxPropertyInspector<br>браузерный клиент"] --> PI
```

Stream Dock запускает упакованный `.exe` плагина и передаёт WebSocket-порт, UUID
плагина, событие регистрации и метаданные приложения. `run_plugin_cli()`
разбирает эти аргументы, а `create_stream_dock_application()` собирает typed
boundary и runtime, регистрирует плагин и направляет входящие события actions.

## Основа протокола

Этот пакет — независимая типизированная Python-реализация WebSocket / JSON API
плагинов, опубликованного MiraBox. Основные первичные источники:

- [официальный репозиторий StreamDock Plugin SDK](https://github.com/MiraboxSpace/StreamDock-Plugin-SDK),
  включая [шаблон для Python](https://github.com/MiraboxSpace/StreamDock-Plugin-SDK/tree/main/SDPythonSDK);
- официальные описания [регистрации](https://sdk.key123.vip/en/guide/registration.html),
  [входящих событий](https://sdk.key123.vip/en/guide/events-received.html) и
  [исходящих событий](https://sdk.key123.vip/en/guide/events-sent.html);
- официальные справочники по [`manifest.json`](https://sdk.key123.vip/en/guide/manifest.html)
  и [Property Inspector](https://sdk.key123.vip/en/guide/property-inspector.html);
- [обзор upstream-шаблонов на DeepWiki](https://deepwiki.com/MiraboxSpace/StreamDock-Plugin-SDK)
  как дополнительный автоматически сформированный источник;
- [Space Platform](https://space.key123.vip/) для публикации готовых плагинов
  Stream Dock.

Локальная
[карта протокола](https://github.com/Nekit678/MiraboxStreamDockSDK/blob/main/docs/PROTOCOL.md)
связывает каждое поддерживаемое
wire-событие и команду с Python-моделью или вспомогательным методом и отдельно
отмечает поведение, проверенное в Stream Dock, но пока отсутствующее в
опубликованном списке событий. Если документация и наблюдаемое поведение
расходятся, реализованное SDK поведение фиксируется тестами.

## Разработка

<details>
<summary>Установка из исходников, проверки CI и бенчмарки</summary>

Для разработки SDK из исходников:

```bash
git clone https://github.com/Nekit678/MiraboxStreamDockSDK.git
cd MiraboxStreamDockSDK
python -m venv .venv
```

<details>
<summary><strong>Windows PowerShell</strong></summary>

```powershell
.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -e ".[dev]"
```

</details>

<details>
<summary><strong>Linux / WSL</strong></summary>

```bash
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -e ".[dev]"
```

</details>

Установите зависимости для разработки и Node.js 22, затем запустите те же
проверки, что и CI:

```bash
node --test tests/property_inspector.test.js
python -m unittest discover -s tests -v
PYTHONPATH=examples/counter_plugin/src \
  python -m unittest discover -s examples/counter_plugin/tests -v
PYTHONPATH=examples/background_service/src \
  python -m unittest discover -s examples/background_service/tests -v
PYTHONPATH=examples/batched_settings/src \
  python -m unittest discover -s examples/batched_settings/tests -v
python -m compileall -q src tests scripts examples
ruff check src tests scripts examples
ruff format --check src tests scripts examples
PYTHONPATH=src python scripts/benchmark_runtime_scheduler.py --check
PYTHONPATH=src python scripts/benchmark_runtime_scheduler.py --callback-delay 0 --check --json
PYTHONPATH=src python -m scripts.benchmark_command_latency --include-async-settings
PYTHONPATH=src python -m scripts.benchmark_settings_copies
PYTHONPATH=src python -m scripts.benchmark_runtime_workload --mode mixed --repeats 3 --check
PYTHONPATH=src python -m scripts.benchmark_runtime_workload --mode soak --soak-seconds 120
python -m mypy
python -m build
python scripts/verify_distribution.py dist
python scripts/verify_wheel_typing.py dist
python -m twine check dist/*
```

Отдельный performance job запускает полную матрицу на Ubuntu 24.04 с
CPython 3.13.11. Артефакт `runtime-scheduler-benchmark` хранит все JSON-результаты,
stderr и общие сведения о revision, runner и зависимостях 90 дней. После ошибки
benchmark остальные замеры продолжаются; артефакты загружаются и при падении job.

| Замер | Сценарии | Файл результатов |
| --- | --- | --- |
| Scheduler gate | Sequential/keyed, 1/4/16/64 контекста, callback с задержкой; coalescing и заблокированный горячий контекст при pending limits 1/4/16/64 | `results.json` |
| Zero-delay scheduler | Та же матрица контекстов с отдельными бюджетами для коротких callbacks | `scheduler-zero-delay.json` |
| Command latency | Sync/async commands и sync/async settings, по восемь batches | `command-latency.json` |
| Копирование settings | Small/wide/nested, четыре операции, по 31 замеру времени | `settings-copies.json` |
| Смешанная нагрузка | Оба scheduler с нулевой/ненулевой задержкой callback, 80% событий горячего контекста, key/settings events и lifecycle/global/unknown barriers; бюджеты throughput/p95/p99 | `mixed-load.json` |
| Прогон памяти | Оба scheduler, по 120 секунд после прогрева, payload-строки 64 B/4 KiB/64 KiB | `memory-soak.json` |

Смешанная нагрузка проверяет FIFO контекстов, исключительность barriers,
подтверждение всех событий и границы очередей по количеству и байтам. Замер
проходит через typed queue/pump/scheduler с синтетическими callbacks; parser,
управление action, commands и I/O устройства не входят в него. Для времени берётся
прогон с медианной длительностью из трёх на каждый сценарий; инварианты должны
выполняться во всех прогонах. Передача работы между потоками может стоить дороже
доступного параллелизма при коротких callbacks и 80% событий одного контекста.
Пороги ограничивают регрессию без требования обязательного выигрыша:

| Нагрузка | Минимум throughput keyed/sequential | Максимум keyed callback-start p95 / p99 |
| --- | --- | --- |
| Без задержки, 1/4/16/64 контекста | 0,15 | 15 мс / не проверяется |
| Mixed 80% hot, без задержки | 0,40 | 75 мс / 100 мс |
| Mixed 80% hot, задержка 0,1 мс | 0,55 | 150 мс / 175 мс |

Оба скрипта включают сравнения в JSON и с `--check` возвращают ошибку при
превышении бюджета. Прежние бюджеты независимых контекстов с задержкой сохранены.
[Сравнение учёта размера](docs/benchmarks/runtime_scheduler_accounting.json)
хранит локальные замеры до/после, использованные для порогов с запасом на шум runner.

Прогон памяти сохраняет runtime между batches и не накапливает историю callback latency.
Каждые пять секунд после drain и сборки мусора снимаются Linux RSS,
retained/peak bytes tracemalloc и освобождённые байты очередей; сохраняются
начальная/конечная точки и прирост памяти. Итоги нагрузки включают отдельно
указанные события прогрева; время точек памяти отсчитывается после прогрева.
Вне Linux RSS равен `null`. Для прироста памяти порога в CI нет; бюджеты времени
scheduler и инварианты нагрузки проверяются.
Синтетические замеры не определяют throughput устройства и не исключают утечки
на более длительном интервале. Для долгого локального прогона увеличьте
`--soak-seconds`.

[Baseline PERF-04](docs/benchmarks/command_latency_baseline.json) содержит
command p95/p99 с медленным sender, занятость workers, задержки input и snapshot
настроек до и после async persistence. Это небольшие синтетические выборки
через реальные очереди, event pump, scheduler и writer с контролируемым sender;
I/O устройства и декодирование входящего JSON не измеряются. Benchmark измеряет
блокировки без зависящего от машины ограничения времени в CI.

[Baseline PERF-05](docs/benchmarks/settings_copies_baseline.json) содержит
задержки работы с настройками, удерживаемую и пиковую память одного вызова,
число копирований из профиля для маленьких, широких и вложенных объектов.
Global snapshot и replay создают одну глубокую копию; стандартный runtime
registry использует изолированные settings context manager, поэтому путь от
парсинга до создания action выполняет два копирования. Переопределённые registry
и декодеры action сохраняют прежний путь. Время, память и профиль измеряются
отдельно; декодирование JSON-текста, I/O устройства и callbacks не входят в
замер. Порог времени для CI не применяется.

Тесты используют имитации соединения и сообщений протокола — запущенный Stream
Dock не требуется. CI проверяет SDK в Linux и Windows на всех поддерживаемых
версиях Python.

Mypy проверяет SDK и все три примера с учётом импортов. CI также проверяет
сгенерированный проект и собирает и валидирует все четыре плагина в Windows.
Проверка типов wheel
устанавливает собранный пакет и закреплённую версию mypy во временное виртуальное
окружение вне репозитория. Она проверяет consumer fixtures, отклоняет неверные
вызовы, защищает от `Any`, сверяет JSON stubs с runtime и разрешает публичные
аннотации типов. Проверка реализации закрытых JSON-контейнеров отложена за
проверяемой границей `json_types.pyi`. Для установки mypy и зависимостей wheel
этой проверке нужен доступ к индексу пакетов.

Улучшения приветствуются. Перед отправкой изменений прочитайте
[CONTRIBUTING.md](https://github.com/Nekit678/MiraboxStreamDockSDK/blob/main/CONTRIBUTING.md),
а при изменении наблюдаемого поведения
протокола укажите версию Stream Dock и добавьте регрессионный тест.

</details>

## Выпуск релизов

Релизы собираются по тегам версий, публикуются на PyPI через Trusted Publishing
и прикрепляются к автоматически созданному GitHub Release. Одноразовая настройка
и полный release-чеклист находятся в
[RELEASING.md](https://github.com/Nekit678/MiraboxStreamDockSDK/blob/main/RELEASING.md).

## Лицензия

Проект распространяется по
[лицензии MIT](https://github.com/Nekit678/MiraboxStreamDockSDK/blob/main/LICENSE).

---

<div align="center">
  Для переиспользуемых Python-плагинов MiraBox Stream Dock.
</div>
