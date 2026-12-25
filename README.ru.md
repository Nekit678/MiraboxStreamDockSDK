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
    <a href="#карта-api">API</a> ·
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

## Содержание

- [Возможности](#возможности)
- [Как это работает](#как-это-работает)
- [Требования](#требования)
- [Установка](#установка)
- [Новый плагин до проверенного bundle](#новый-плагин-до-проверенного-bundle)
- [Быстрый старт](#быстрый-старт)
- [Клиент Property Inspector](#клиент-property-inspector)
- [Пример плагина Counter](#пример-плагина-counter)
- [Основа протокола](#основа-протокола)
- [Карта API](#карта-api)
- [Ошибки и неизвестные события](#ошибки-и-неизвестные-события)
- [Очередь входящих событий](#очередь-входящих-событий)
- [Исходящая шина команд](#исходящая-шина-команд)
- [Контракт конкурентности](#контракт-конкурентности)
- [Логирование](#логирование)
- [Структура проекта](#структура-проекта)
- [Разработка](#разработка)
- [Выпуск релизов](#выпуск-релизов)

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

Установите выпущенный пакет из PyPI:

```bash
python -m pip install mirabox-stream-dock-sdk
```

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

## Новый плагин до проверенного bundle

После установки SDK в активированное окружение Python 3.11+ выполните эту
последовательность в Windows PowerShell. Для ещё не выпущенных изменений сначала
установите текущий checkout командой `python -m pip install -e .` из корня SDK.

```powershell
mirabox-sdk init-plugin hello-plugin --uuid com.example.hello --name "Hello"
cd hello-plugin
python -m pip install -e ".[build]"
python -m unittest discover -s tests -v
python -m PyInstaller --clean --noconfirm build.spec
Copy-Item dist\Plugin.exe com.example.hello.sdPlugin\
mirabox-sdk validate-plugin com.example.hello.sdPlugin --registry dock_plugin.bootstrap:ACTION_REGISTRY
```

Измените `src/dock_plugin/bootstrap.py` и повторите harness test перед сборкой.
Генератор создаёт согласованные UUID плагина и action, manifest, PI client,
ресурсы, метаданные пакета, Windows PyInstaller spec и самостоятельный README.
Минимальный action использует `ApplicationContext` напрямую. Каталог назначения
должен быть новым; существующие файлы и каталоги не перезаписываются.

При запуске сгенерированный плагин включает логирование уровня `INFO` в stderr.
Без консоли `Plugin.exe` пишет в файл с ротацией
`%USERPROFILE%\.mirabox\com.example.hello\plugin.log`.
Логгер плагина в пространстве имён `mirabox_sdk.plugins` использует очередь SDK.
В `bootstrap.py` функция `observe_error` подключена через `error_observer` и получает
ошибки протокола и обработчиков событий. О сбоях асинхронного обновления
заголовка сообщает `observe_command`.

Скопируйте проверенный `com.example.hello.sdPlugin` в
`%APPDATA%\HotSpot\StreamDock\plugins\`, перезапустите Stream Dock и добавьте
**Examples → Hello**. Тесты работают и в Linux/WSL: установите проект через
`python -m pip install -e .` и выполните ту же команду unittest; `.exe` собирайте
в Windows. Исходный bundle не проходит validation до копирования executable.
Validator проверяет файлы и UUID registry, но не запускает бинарник.

Для фоновой работы используйте полный
[пример сервиса](examples/background_service/README.md). Он показывает
`service_factories`, readiness сессии, `stop_signal`, конечные ожидания команд и
`join`, обработку ошибок и `shutdown_outcome`. Оба примера используют актуальный
публичный API без приватных импортов.

## Быстрый старт

Опишите зависимости, общие для экземпляров действий, зарегистрируйте каждый
UUID и верните настроенный `StreamDockApplication` из фабрики приложения:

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

`set_title_async()` возвращает `CommandFuture` без ожидания отправки. Если
очередь отклоняет команду, исключение возникает сразу. Для принятой команды
`observe_display` проверяет готовый результат и записывает в журнал только тип
ошибки. Этот код может выполняться в другом потоке, поэтому он ничего не ждёт
и не обращается к состоянию действия.

Точно такой же UUID действия должен быть объявлен в `manifest.json` плагина.
Stream Dock создаёт и удаляет контексты событиями `willAppear` и
`willDisappear`, а среда выполнения управляет соответствующими Python-объектами.

`ActionRegistry[Dependencies].register()` проверяет, что конструктор действия
принимает тип зависимостей реестра, и сохраняет конкретный тип класса, его методы
и тип настроек. Аннотация результата — публичный протокол
`ActionRegistration[Dependencies]`. Несовместимые контейнеры зависимостей
диагностируются проверкой типов при регистрации действия.

### Callback-методы действий

Переопределяйте только те методы, которые нужны конкретному действию:

| Входное событие или этап | Callback класса `Action` |
|---|---|
| Действие появилось или исчезло | `on_will_appear`, `on_will_disappear` |
| Нажатие или отпускание клавиши | `on_key_down`, `on_key_up` |
| Касание сенсорной панели | `on_touch_tap` |
| Нажатие, отпускание или поворот энкодера | `on_dial_down`, `on_dial_up`, `on_dial_rotate` |
| Изменение настроек или параметров заголовка | `on_did_receive_settings`, `on_title_parameters_did_change` |
| Property Inspector открыт, закрыт или отправил данные | `on_property_inspector_did_appear`, `on_property_inspector_did_disappear`, `on_send_to_plugin` |
| События устройств, приложений и пробуждения | `on_device_did_connect`, `on_device_did_disconnect`, `on_application_did_launch`, `on_application_did_terminate`, `on_system_did_wake_up` |

Вспомогательные методы `Action` покрывают основные исходящие команды:
`set_title()`, `set_image()`, `set_state()`, `set_settings()`, `get_settings()`,
`show_ok()`, `show_alert()`, `open_url()`, `log_message()` и
`send_to_property_inspector()`. Для обновлений отображения также доступны
неблокирующие варианты `set_title_async()`, `set_image_async()` и
`set_state_async()`.

### Типизированные настройки

По умолчанию действия работают с JSON-объектами. Для собственного типа данных
передайте соответствующий `JsonCodec` в `registry.register()`:

```python
from dataclasses import dataclass

from mirabox_sdk import Action, FunctionalJsonCodec, JsonObject


@dataclass(frozen=True, slots=True)
class CounterSettings:
    count: int


def decode_settings(value: JsonObject) -> CounterSettings:
    count = value.get("count", 0)
    if type(count) is not int:
        raise ValueError("count must be an integer")
    return CounterSettings(count)


COUNTER_SETTINGS_CODEC = FunctionalJsonCodec(
    decoder=decode_settings,
    encoder=lambda value: {"count": value.count},
)


@registry.register("com.example.counter.increment", settings_codec=COUNTER_SETTINGS_CODEC)
class CounterAction(Action[CounterSettings, Dependencies]):
    pass
```

Регистрация хранит кодек отдельно для каждой пары UUID и registry и проверяет
типы настроек и зависимостей, в том числе когда пользовательский конструктор
принимает более широкий тип настроек. Декоратор возвращает исходный класс;
registry создаёт внутренний подкласс с указанным кодеком, сохраняя
`isinstance(action, YourAction)`, пользовательские конструкторы и classmethod-декодеры.
Читайте кодек регистрации через `action.settings_codec` или
`action.get_settings_codec()`; исходный класс сохраняет кодек по умолчанию.
Повторное использование класса в другом registry или для другого UUID не меняет
уже созданные экземпляры. Для typed actions нужно передавать `settings_codec`,
даже если он уже задан в классе или его родителе; регистрация без этого
аргумента принимает действия с настройками `JsonObject`. В существующих
typed actions перенесите присваивание кодека в вызов регистрации.

Граница кодека проверяет, что закодированные значения являются корректным JSON.
Ошибки декодирования дополняются именем события и путём к настройкам.

### Глобальные настройки

`application.global_settings` — один runtime-owned фасад, общий для
application и context-aware фабрик зависимостей actions и services.
Используйте `update()`, когда несколько изменений в памяти образуют одну
логическую операцию. Callback работает с изолированным черновиком; исключение
или некорректный итоговый JSON откатывает всё обновление:

```python
from time import monotonic


def append_items(settings: JsonObject) -> None:
    items = settings.get("items")
    if not isinstance(items, list):
        raise ValueError("items must be a list")
    items.extend(values)


application.global_settings.update(append_items, deadline=monotonic() + 1.0)
```

После успешного callback транзакция валидирует весь черновик и сохраняет его
одной командой `setGlobalSettings`. Ошибка callback, валидации или отправки
оставляет прежнее локальное состояние без изменений. `snapshot()` возвращает
изолированную копию, поэтому её мутация не меняет runtime state. Для полной
замены используйте `set()` или `set_typed()`. У фасада нет изменяемого свойства
`settings`; текущее значение читайте через `snapshot()`.

Во время мутации или отправки readers видят последний committed snapshot.
Записи и входящие замены global settings остаются последовательными.
Для callbacks, которые должны вернуться до завершения transport, используйте
`update_async()`, `set_async()` или `set_typed_async()`. Мутация, кодирование и
валидация выполняются в вызывающем потоке; возвращённый `CommandFuture`
завершается после локального commit или rollback. Одновременно выполняется одна
транзакция: конкурирующий async-вызов выбрасывает `GlobalSettingsBusyError`
до запуска mutator или codec. Сохраните отклонённую операцию для повторной попытки
из application service после завершения активной транзакции. Синхронные записи
дожидаются её результата и используют последнее committed состояние.

В [примере плагина с двумя счётчиками](examples/batched_settings/README.md)
нажатия клавиш и энкодера добавляют единицу, а поворот добавляет `ticks` с учётом
знака. Пока идёт запись, плагин суммирует новые изменения отдельно для каждого
локального счётчика и один раз для всех кнопок и энкодеров общего счётчика.
Если при значении 10 не удалось записать +5, накопленные за это время −3
дадут 7. При остановке плагин отбрасывает неотправленные изменения, сообщает
об этом в журнале и пытается отменить команду, если отправка ещё не началась.

```python
import logging
from time import monotonic

from mirabox_sdk import CommandFuture

logger = logging.getLogger(__name__)


def observe_command(completion: CommandFuture) -> None:
    error = completion.exception(timeout=0)
    if error is not None:
        logger.error("Outbound command failed; exception_type=%s", type(error).__name__)


completion = application.global_settings.update_async(append_items, deadline=monotonic() + 1.0)
completion.add_done_callback(observe_command)
```

Ошибки подготовки и принятия очередью передаются непосредственно из async-вызова.
`completion.result(timeout=...)` ограничивает только ожидание вызывающего кода:
принятая транзакция ещё может отправиться и выполнить commit позднее. Истечение
ожидания не отменяет команду и не выполняет rollback. Ошибка transport сохраняет
прежнее локальное состояние; успешная отправка не является подтверждением
сохранения настроек устройством.

## Клиент Property Inspector

Скопируйте JavaScript-клиент из установленного SDK в пакет плагина:

```bash
mirabox-sdk copy-property-inspector \
  com.example.counter.sdPlugin/property-inspector
```

По умолчанию команда не перезаписывает отличающийся файл. При намеренном
обновлении встроенного клиента передайте `--force`.

Подключите клиент до скрипта конкретного действия:

```html
<script src="mirabox-sdk.js"></script>
<script src="counter.js"></script>
```

Stream Dock автоматически вызывает callback-функцию совместимости. Скрипт
действия использует общий клиент через `window.MiraBoxPropertyInspector`:

```javascript
const client = window.MiraBoxPropertyInspector;

client.on("connected", ({ settings }) => {
  console.log("Current settings", settings);
  client.sendToPlugin({ event: "refresh" });
  client.updateSettings({ mode: "toggle" });
});

client.on("didReceiveSettings", ({ payload }) => {
  console.log("Updated settings", payload.settings);
});
```

Клиент предоставляет `on()`, `off()`, `send()`, `sendToPlugin()`,
`setSettings()`, `updateSettings()` и `getSettings()`, а также состояние
соединения и регистрации. Сообщения, отправленные во время подключения
WebSocket, помещаются в очередь до открытия соединения.
Запускайте операции приложения в `connected`: вызовы до callback-функции
подключения от хоста или после начала закрытия сокета выбрасывают `Error`.
Методы отправки возвращают `true` при немедленной отправке и `false` только
при принятии сообщения в очередь. Несериализуемые данные (включая циклы и
`BigInt`) отклоняются исключением до принятия; ошибки немедленного вызова
`WebSocket.send()` передаются вызывающему коду.

Размер кадра ограничен 8 МиБ UTF-8 JSON вместе с envelope. Во время CONNECTING
FIFO принимает не более 1024 сообщений и 16 МиБ байтов. Для открытого сокета
каждая отправка, включая регистрацию и сообщения очереди, проверяет, что
`WebSocket.bufferedAmount` вместе с кадром укладывается в тот же лимит 16 МиБ.
Превышение лимита при немедленной отправке выбрасывает `RangeError` до принятия
и не меняет локальные настройки. Если принятое в очередь сообщение уже не
помещается, оно получает `sendError` без повторной отправки. Принятые сообщения
сохраняют порядок и не заменяются автоматически. `client.queueMetrics`
возвращает лимиты, текущие и пиковые depth/bytes локальной очереди,
`bufferedBytes` активного сокета, `rejectedFull` и `rejectedOversized`.
Flush и close освобождают бюджет локальной очереди; буфер сокета уменьшается
по мере передачи данных браузером. Бюджет wire bytes не измеряет полную память
браузера. Слишком большой входящий кадр вызывает `protocolError` до разбора JSON.

Очередь хранит собственные сериализованные JSON-снимки. Ошибки отложенной
отправки вызывают `sendError` с `{ message, error }` для каждого неотправленного
сообщения, в том числе при закрытии сокета до отправки очереди. Ошибка одного
сообщения не мешает попытке отправить следующие; ошибка регистрации закрывает
сокет без события `connected`. Автоматических повторов отправки нет.

Повторный callback подключения закрывает предыдущий сокет и сообщает через
`sendError` о его неотправленных сообщениях очереди. События старого сокета не
меняют настройки, очередь или события жизненного цикла новой сессии.
Некорректные данные callback оставляют текущее соединение активным.

`settings` возвращает глубокую JSON-копию. Локальные настройки меняются только
при принятии отправки и остаются оптимистичными до обновления через
`didReceiveSettings`; принятие и событие `connected` не подтверждают сохранение
на хосте. Ошибка отложенной отправки не откатывает принятые локальные настройки.
Для согласования состояния обрабатывайте `sendError` и при открытом соединении
запрашивайте актуальный снимок через `getSettings()`.

Перед установкой проверьте собранный пакет:

```bash
mirabox-sdk validate-plugin com.example.counter.sdPlugin \
  --registry counter_plugin.bootstrap:ACTION_REGISTRY
```

Модуль реестра должен импортироваться в текущем Python-окружении и загружать
регистрации всех действий без запуска плагина. `--registry` импортирует этот
модуль и сравнивает наборы UUID в обе стороны. Без этого параметра команда
проверяет синтаксис и дубликаты UUID в manifest и сообщает, что сравнение с
реестром пропущено.

Проверяются обязательные поля manifest и типы известных необязательных полей,
`CodePath` и его платформенные варианты, иконки, изображения состояний,
страницы Property Inspector и их локальные ссылки на скрипты, стили и
изображения. Файлы должны находиться внутри пакета. Ссылки на внутренние
каталоги поддерживаются; каждый конечный каталог обходится один раз, включая
циклические ссылки. Ссылки за пределы пакета считаются ошибкой, их целевые пути
не проверяются. Неразрешимые ссылки и ошибки чтения каталогов возвращаются
как диагностики. Каждая встроенная копия
`mirabox-sdk.js` должна побайтово совпадать с установленным SDK; устаревшую или
изменённую копию обновите через `copy-property-inspector --force`.
Ошибки содержат путь к полю или файлу и возвращают код `1`, успешная проверка —
код `0`. Python-эквивалент:
`validate_plugin(bundle_path, action_uuids=registry.action_uuids)` из
`mirabox_sdk`; результат — кортеж диагностик, пустой при успехе.

Неизвестные поля manifest допускаются. Проверка не запускает исполняемый файл,
не проверяет размеры изображений, удалённые ресурсы, динамические импорты
JavaScript или совместимость со Stream Dock. Проверяйте пакет после сборки:
в исходном пакете Counter намеренно отсутствует `CounterPlugin.exe`.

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
python -m pip install pyinstaller
python -m PyInstaller --clean --noconfirm examples/counter_plugin/build.spec
Copy-Item dist\CounterPlugin.exe `
  examples\counter_plugin\com.example.counter.sdPlugin\
```

Скопируйте каталог `com.example.counter.sdPlugin` в
`%APPDATA%\HotSpot\StreamDock\plugins\` и перезапустите Stream Dock. Команда
запуска из исходников и полный процесс упаковки описаны в
[руководстве примера](https://github.com/Nekit678/MiraboxStreamDockSDK/blob/main/examples/counter_plugin/README.md).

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

## Карта API

| Область | Публичный API |
|---|---|
| Среда выполнения | `StreamDockApplication`, `ApplicationRuntime`, `ApplicationContext`, `ApplicationService`, `SessionReadiness`, `create_stream_dock_application`, `RuntimeDispatcherConfig`, runtime metrics и ports |
| Actions | `Action`, `ActionRegistry`, `StreamDockSender` |
| Запуск и регистрация | `PluginLaunchArguments`, модели регистрации, `parse_plugin_cli_arguments`, `run_plugin_cli` |
| Входящие события | Типизированные immutable-модели и `InboundOverflowPolicy` |
| Исходящие команды | Модели регистрации, настроек, заголовка, изображения, состояния, обратной связи, URL, логов и Property Inspector; `ValidatedWireMessage` |
| Данные приложения | `JsonCodec`, `FunctionalJsonCodec`, `JsonObjectCodec`, `ValidatedJsonObject`, `OwnedJsonPayload`, типизированные функции кодирования и декодирования |
| Ресурсы и пакеты | `copy_property_inspector_client`, `property_inspector_client_bytes`, `validate_plugin`, CLI `mirabox-sdk init-plugin` / copy / validate |
| Разбор протокола | `parse_stream_dock_event`, `parse_registration_info`, типизированные ошибки протокола |
| Логирование | `configure_logging` с управлением консолью, файлом и отключением |

Поддерживаемый публичный интерфейс экспортируется из `mirabox_sdk`. Объекты из
отдельных модулей считаются деталями реализации, если они дополнительно не
экспортированы на верхнем уровне. Тестовые helpers экспортируются отдельно
из `mirabox_sdk.testing`.

Поддерживаемые import paths: `mirabox_sdk` и, для документированного runtime
namespace, `mirabox_sdk.runtime`; для тестов — `mirabox_sdk.testing`.
В несовместимом pre-1.0 релизе `0.5.0` из дистрибутивов удалены неподдерживаемые legacy-модули (`connection`, `inbound`,
`outbound`, `plugin`, `stores`) и временный namespace `mirabox_sdk._next`.

`ApplicationRuntime` — полный контракт, используемый
`StreamDockApplication.runtime`; более узкий `RuntimeLifecycle` намеренно не
подходит для передачи в `StreamDockApplication`. Сборка приложения принимает
`ActionRegistry` или публичный протокол `DependencyAwareActionRegistry`.
Scheduler выбирается через `RuntimeDispatcherConfig`; адаптеры транспорта,
scheduler и конкретная реализация runtime остаются внутренними деталями SDK.

В unreleased API удалены экспорты `ActionFactory`, `HandlerSchedulerFactory`,
`WebSocketConnectorFactory`, `StreamDockRuntime`,
`StreamDockRuntimeLifecycleError` и параметры приложения `connector_factory` /
`scheduler_factory`. Тестовые connectors следует заменить на
`mirabox_sdk.testing.StreamDockHarness`, а для runtime facade использовать
`ApplicationRuntime`. Импорты из `mirabox_sdk._internal` не поддерживаются.

Все типы snapshots метрик, включая `CommandWriterMetrics`, `EventReaderMetrics`,
`InboundEventQueueMetrics`, `OutboundCommandQueueMetrics`, `TransportQueueMetrics`
и `WebSocketConnectorMetrics`, доступны из `mirabox_sdk` и `mirabox_sdk.runtime`.

## Тестирование плагинов

`StreamDockHarness` заменяет socket I/O кадрами в памяти, используя production
registration, settings, codecs, queues и action dispatcher. Он принимает
`inbound_overflow_policy`, `coalesce_dial_rotations` и `coalesce_commands` с тем
же поведением и значениями по умолчанию, что и `create_stream_dock_application()`:
`InboundOverflowPolicy.DROP_NEWEST`, `False` и `False` соответственно.
Используйте эти параметры вместе с `queue_config` для проверки объединения
событий и команд и поведения при переполнении очередей.

Передайте те же launch arguments и factories, что используются в приложении:

```python
import logging
from time import monotonic

from mirabox_sdk import (
    Action,
    ActionRegistry,
    ApplicationContext,
    CommandFuture,
    JsonObject,
    PluginLaunchArguments,
    WillAppearEvent,
)
from mirabox_sdk.testing import StreamDockHarness

registry = ActionRegistry[ApplicationContext]()
logger = logging.getLogger(__name__)


def observe_display(completion: CommandFuture) -> None:
    error = completion.exception(timeout=0)
    if error is not None:
        logger.error("Display command failed; exception_type=%s", type(error).__name__)


@registry.register("com.example.test.action")
class TestAction(Action[JsonObject, ApplicationContext]):
    def on_will_appear(self, event: WillAppearEvent) -> None:
        completion = self.set_title_async("ready", deadline=monotonic() + 1.0)
        completion.add_done_callback(observe_display)


def test_application(arguments: PluginLaunchArguments) -> None:
    with StreamDockHarness(
        arguments,
        action_factory=registry,
        action_dependencies_factory=lambda ctx: ctx,
    ) as harness:
        harness.assert_registration()
        harness.send_event(
            "willAppear",
            action="com.example.test.action",
            context="button",
            device="device",
            payload={
                "settings": {},
                "coordinates": {"column": 0, "row": 0},
                "isInMultiAction": False,
                "controller": "Keypad",
            },
        )
        harness.wait_for_events(1)
    harness.assert_command(
        "setTitle", context="button", payload={"title": "ready", "target": 0}
    )
```

Подтверждение события может прийти до отправки заголовка. Проверяем команду
после выхода из блока `with`, когда обработка очереди отправки завершена.

Вход в контекст запускает приложение, подключает сессию и ожидает registration и
initial global-settings request. Он не ожидает ответа с настройками или фоновой
работы, запущенной в `Plugin.on_ready()`. `wait_for_events(n)` ожидает `n`
подтверждённых событий с начала запуска. Выход из контекста завершает потоки
harness и сообщает об ошибках runtime/services; ошибки plugin callbacks
сохраняют штатную изоляцию runtime.

Для тестов до readiness используйте `start(connect=False)`, `connect()` и
`wait_ready()`. `send_json()` принимает JSON objects или raw text, в том числе
ошибочный вход; `receive()` получает следующее исходящее сообщение, а `messages`
и `frames` сохраняют полную историю. Ожидания и `stop()` имеют конечные timeout;
истечение timeout сообщает о незавершённой работе и не прерывает код callbacks.

Для unit tests actions передайте `FakeStreamDockSender` из `mirabox_sdk.testing`
как `stream_dock` в зависимостях. Его `messages` возвращает isolated wire
snapshots; `send_async()` возвращает завершённый публичный `CommandFuture`,
включая ошибки сериализации. Оба варианта показаны в
[тестах Counter](examples/counter_plugin/tests/test_counter_plugin.py).

## Сервисы приложения

Дополните factory из быстрого старта реализациями `ApplicationService` для
repositories, HTTP-клиентов, фоновых workers и других ресурсов, необходимых
action callbacks:

```python
from dataclasses import dataclass

from mirabox_sdk import (
    ApplicationContext,
    GlobalSettings,
    LogMessageCommand,
    PluginLaunchArguments,
    StreamDockApplication,
    StreamDockSender,
    create_stream_dock_application,
)


class Repository:
    def start(self) -> None:
        ...

    def stop(self) -> None:
        ...


@dataclass(frozen=True, slots=True)
class Dependencies:
    stream_dock: StreamDockSender
    global_settings: GlobalSettings


def build_dependencies(context: ApplicationContext) -> Dependencies:
    return Dependencies(
        stream_dock=context.stream_dock,
        global_settings=context.global_settings,
    )


def build_repository(_context: ApplicationContext) -> Repository:
    return Repository()


def build_application(arguments: PluginLaunchArguments) -> StreamDockApplication:
    return create_stream_dock_application(
        arguments,
        action_factory=registry,
        action_dependencies_factory=build_dependencies,
        service_factories=(build_repository,),
    )
```

`ApplicationContext` immutable и является общим для всех plugin-, dependency- и
service-factory. Он передаёт каждому участнику одни и те же объекты
`stream_dock`, `global_settings`, `session_readiness` и `stop_signal` без mutable wiring и
импортов внутренних модулей.

`action_dependencies_factory` всегда получает `ApplicationContext`, независимо
от имён параметров и аннотаций. Существующую фабрику, принимающую только sender,
оберните как `action_dependencies_factory=lambda ctx: old_factory(ctx.stream_dock)`.
Для миграции доступен `legacy_action_dependencies_factory=old_factory`: он
передаёт только `StreamDockSender` и выдаёт `DeprecationWarning`. Эти два
параметра фабрики взаимоисключающие.

Сервисы запускаются в порядке объявления до подключения WebSocket runtime и
останавливаются в обратном порядке после его завершения. При ошибке startup
останавливаются только успешно запущенные сервисы. Cleanup пытается остановить
каждый запущенный сервис, сохраняя исходную ошибку startup или runtime.
`stop()` по-прежнему можно вызывать из action callback: сервисы освобождаются
на отдельном cleanup worker приложения после освобождения ресурсов runtime.
При таймауте cleanup может продолжиться после возврата из `run()`. Фоновая работа
может проверять `context.stop_signal.requested` или использовать
`context.stop_signal.wait(timeout)` для кооперативного завершения.

`ApplicationService.start()` — только фаза запуска процесса. В ней outbound
writer ещё не работает, поэтому сервис не должен вызывать `StreamDockSender`,
синхронные setters глобальных настроек или блокироваться на
`context.session_readiness.wait()`. Вызовы команд немедленно завершаются
`OutboundCommandBusNotReadyError`. Сервису, которому нужен Stream Dock I/O,
следует запустить собственный worker, дождаться в нём
`context.session_readiness` и отправлять команды только если `wait()` вернул
`True`:

```python
from time import monotonic

from mirabox_sdk import ApplicationContext, LogMessageCommand


def run_session_work(context: ApplicationContext) -> None:
    if context.session_readiness.wait():
        context.stream_dock.send(
            LogMessageCommand("session is ready"), deadline=monotonic() + 1.0
        )
```

Сигнал readiness открывается после подключения транспорта и завершения команд
регистрации и первоначального запроса глобальных настроек. Он не ждёт первого
ответа с настройками: для этого отдельного состояния используйте
`context.global_settings.loaded`. Если инициализация сессии завершается ошибкой
или сессия закрывается до readiness, `wait()` вернёт `False`; свойство `failure`
отличает ошибку инициализации от штатного закрытия.

## Plugin callbacks

Наследуйте `Plugin`, чтобы обрабатывать plugin-wide broadcast-события независимо
от активных actions. Передайте `plugin_factory=MyPlugin` в
`create_stream_dock_application()`, чтобы получить тот же `ApplicationContext`,
что и фабрики зависимостей actions и сервисов:

```python
from time import monotonic

from mirabox_sdk import ApplicationContext, LogMessageCommand, Plugin, SystemDidWakeUpEvent


class MyPlugin(Plugin):
    def __init__(self, context: ApplicationContext) -> None:
        self.context = context

    def on_ready(self) -> None:
        self.context.stream_dock.send(
            LogMessageCommand("session is ready"), deadline=monotonic() + 1.0
        )

    def on_system_did_wake_up(self, event: SystemDidWakeUpEvent) -> None:
        refresh_shared_state()
```

Уже созданный экземпляр по-прежнему принимается как `plugin=existing_plugin`.
`plugin`, `plugin_factory` и устаревший `plugin_hooks` взаимоисключающие.
Фабрика вызывается один раз при сборке приложения, до запуска сервисов и runtime;
она должна вернуть `Plugin` и не должна отправлять команды или ждать readiness.
При ошибке создания boundary закрывается, а исключение передаётся вызывающему коду.

`on_ready()` вызывается один раз после завершения регистрации и первоначального
запроса глобальных настроек, до любых входящих protocol callbacks. В нём можно
отправлять команды и использовать canonical global-settings facade без ожидания
и отдельного сервиса. Первый ответ с настройками этот callback не ожидает.
Возвращайтесь из него быстро, а длительную работу запускайте в собственном worker.
Переопределите `on_stop()`, чтобы подать worker сигнал остановки и дождаться его
завершения: runtime вызывает этот callback один раз после освобождения actions и
до остановки сервисов приложения, в том числе после частичной инициализации с
ошибкой в `on_ready()`. Транспорт к этому моменту уже закрыт. Если сессия не
достигла readiness, оба callback пропускаются. При таймауте ожидания callbacks
освобождение actions, `on_stop()` и остановка сервисов откладываются до завершения
callbacks. Пока работа продолжается, её ресурсы остаются выделенными.

Ошибки session callbacks записываются в log с именем callback и типом исключения,
без текста исключения, и изолируются от protocol delivery и cleanup. Они не
заменяют исходную ошибку runtime. Ошибки `on_stop()` также доступны через
`shutdown_outcome.cleanup_failures`. Routing metrics и dispatch results относятся
только к callbacks входящих protocol events.

Runtime сначала вызывает callback плагина, затем callbacks стабильного snapshot
активных actions. Состояние глобальных настроек обновляется до обоих callbacks,
а каждый получатель получает изолированное событие с настройками. Ошибка protocol callback
плагина записывается в log и отражается в metrics/result policy, но не мешает
доставить событие активным actions. `PluginHooks` остаётся поддержанным для
устаревшего контракта только с `on_unhandled_event()`.

## Ошибки и неизвестные события

| Исключение | Значение |
|---|---|
| `InvalidPluginLaunchArgumentsError` | Stream Dock передал некорректные аргументы исполняемого файла. |
| `InvalidRegistrationInfoError` | JSON с метаданными регистрации содержит неверное поле. |
| `MalformedEventError` / `InvalidFieldError` | Известное событие повреждено; ошибка содержит путь к полю JSON. |
| `UnsupportedEventError` | Неизвестное событие разобрано с `allow_unknown=False`. |
| `JsonCodecDecodeError` | Настройки или сообщения плагина не удалось декодировать. |
| `JsonCodecEncodeError` | Кодек создал значение, которое нельзя отправить как JSON. |
| `OutboundQueueFullError` | Ограниченная очередь исходящих команд заполнена. |
| `OutboundCommandBusNotReadyError` | Команда отправлена до запуска outbound writer. |
| `OutboundCommandBusClosedError` | Команда отправлена после начала shutdown исходящей шины. |

По умолчанию `parse_stream_dock_event()` сохраняет неизвестный, но структурно
корректный конверт как `UnknownStreamDockEvent`. Это позволяет SDK переживать
расширения протокола, сохраняя строгую проверку известных событий. Runtime один
раз передаёт каждое такое событие настроенному объекту `Plugin` или legacy
`PluginHooks`.
Неизвестные конверты не рассылаются action-объектам, потому что их правила
маршрутизации ещё неизвестны.

Protocol parsing metadata и runtime routing metadata хранятся в отдельных
валидируемых внутренних registries. Публичный API выставляет типизированные
модели событий, а не детали реализации registry.

## Очередь входящих событий

Typed boundary разбирает frame вне application callbacks и помещает валидное
событие в bounded queue. Keyed-serial пул workers вызывает callbacks actions:
один action context остаётся строго последовательным, а
разные contexts могут выполняться параллельно. `willAppear`, `willDisappear`,
broadcast- и unknown-события служат эксклюзивными ordering barriers: каждое
ждёт завершения предшествующих context callbacks и завершается до запуска
последующих. При штатном завершении соединения очередь дренируется до возврата
из `StreamDockApplication.run()` и до освобождения actions средой выполнения.

По умолчанию пул содержит четыре worker-а, а очередь вмещает 1024 события.
Lifecycle-, settings-, input-, broadcast-, unknown- и все остальные события,
кроме `dialRotate`, считаются lossless. `dialRotate` явно классифицирован как
coalescable и может быть отброшен при переполнении. Конкурентность workers,
лимит и overflow policy для discardable-событий задаются при создании
приложения:

```python
from mirabox_sdk import (
    InboundOverflowPolicy,
    RuntimeDispatcherConfig,
    StreamDockQueueConfig,
    create_stream_dock_application,
)

application = create_stream_dock_application(
    arguments,
    action_factory=registry,
    action_dependencies_factory=build_dependencies,
    queue_config=StreamDockQueueConfig(
        raw_inbound_limit=512,
        inbound_event_limit=512,
        outbound_command_limit=512,
        raw_outbound_limit=512,
        session_event_limit=16,
    ),
    runtime_config=RuntimeDispatcherConfig(worker_count=4),
    inbound_overflow_policy=InboundOverflowPolicy.DROP_OLDEST,
    coalesce_dial_rotations=True,
)
```

Runtime по умолчанию оставляет избыточные события занятого context в ограниченной
входящей очереди и допускает другие contexts из сегмента до следующего глобального
барьера. При pending limit `P` (`scheduler_pending_limit`, по умолчанию 64) и `W`
workers один context занимает не более `max(1, P // W)` ожидающих и выполняющихся
событий без глобального барьера суммарно. Общий лимит scheduler сохраняется.
Дополнительного буфера нет:
source, pending, выполняющиеся callbacks и передача одного события через pump
удерживают не более `inbound_event_limit + P + W + 1` событий. Другой context,
уже попавший во входящую очередь, может попасть на свободный worker при burst
горячего context. Глобальные барьеры и backpressure до попадания события в
заполненную source queue продолжают действовать.

`DROP_NEWEST` (значение по умолчанию) отбрасывает самое новое допустимое к
потере событие `dialRotate`, а `DROP_OLDEST` — самое старое. Ни одна политика не
может вытеснить lossless-событие. Если очередь целиком состоит из lossless
events, следующее lossless-событие создаёт backpressure для WebSocket reader до
освобождения места dispatcher-ом; входящий rotation вместо этого отбрасывается.
Так лимит памяти остаётся жёстким без рассинхронизации runtime state.

Coalescing rotation-событий включается явно: совместимые ожидающие `dialRotate`
одного context и состояния `pressed` объединяются суммированием `ticks`; другое
событие того же context, а также broadcast или unknown event разрывает
объединение.

`application.metrics()` возвращает immutable snapshots очередей, pumps,
scheduler-а, routing, actions, session и transport.
`RuntimeDispatcherConfig.shutdown_timeout` задаёт общий бюджет ожидания остановки
(по умолчанию пять секунд), общий для boundary, runtime и cleanup сервисов.
Каждая стадия получает минимум своего таймаута и оставшегося бюджета.
`None` отключает общий предел ожидания.

`callback_drain_timeout` ограничивает ожидание scheduler при shutdown.
Прежнее имя `callback_timeout` сохранено с `DeprecationWarning`; одновременно
задавать оба имени нельзя. Эти настройки не контролируют и не прерывают callbacks
при обычной работе. Внешние I/O операции должны иметь собственные таймауты.

Для диагностики заблокированного barrier читайте
`application.metrics().routing.active_callbacks`. Каждый неизменяемый
`ActiveCallbackMetrics` содержит событие, имя callback, context действия
(`None` для обработчика плагина) и текущую длительность `elapsed_seconds`.
Получатели broadcast учитываются отдельно; также измеряются замена настроек,
создание действия и cleanup при rollback appearance. Scheduler предоставляет
`pending_barrier_event_name`, `current_barrier_wait_seconds` и
`peak_barrier_wait_seconds`. Ожидание barrier измеряется от принятия scheduler
до начала dispatch или удаления при shutdown и включает предшествующие
события в очереди. Выполняющийся broadcast виден в метриках текущего handler.
Snapshots доступны во время блокировки и не содержат payload.

`RuntimeDispatcherConfig.slow_callback_threshold` по умолчанию равен одной
секунде; можно задать положительную длительность или `None` для отключения
предупреждений. После завершения медленного handler runtime записывает событие,
метод, context и длительность, включая вызовы с ошибкой. `routing.slow_callbacks`
считает такие завершения, а `routing.peak_callback_seconds` хранит максимальную
длительность завершённого вызова. Предупреждение появляется после завершения;
диагностика не прерывает handler и не пропускает barrier. `callback_timeouts`
по-прежнему относится только к ожиданию при shutdown.

`ApplicationContext.stop_signal` устанавливается до закрытия ресурсов при
локальной остановке, отключении транспорта или fatal failure. Фоновая работа
может проверять `requested` или вызывать `wait(timeout)` для кооперативной отмены.
Python не позволяет безопасно остановить произвольный поток. После таймаута
вызывающий код может получить управление, пока daemon work продолжается.
Освобождение actions, остановка плагина и сервисов выполняются после завершения
callbacks и workers boundary. Медленный cleanup тоже продолжается на собственном
daemon worker; ресурсы, нужные незавершённому cleanup, сохраняются. При выходе
процесса завершение отложенного cleanup не гарантируется.

`application.shutdown_outcome` равен `None` до остановки, затем возвращает
неизменяемый `ShutdownOutcome`. Поля `complete`, `workers_stopped`,
`unfinished_callbacks` и `pending_cleanup` показывают, какая работа ещё выполняется.
`cleanup_failures` содержит `ShutdownFailure(stage, error)` с исходными исключениями;
`timed_out_stages`, `callback_timeouts`, `discarded_events` и `discarded_commands`
сохраняют диагностику остановки. Счётчик событий включает отброшенные события typed
queue и scheduler; счётчик команд — отбрасывания command queue и writer.
Для наблюдения за отложенным cleanup прочитайте новый snapshot; прежние snapshots
не меняются. `successful` требует завершения без ошибок и таймаутов.
Первая fatal failure остаётся основной, а ошибки cleanup добавляются к ней как
exception notes. `SystemExit` и другие неожиданные выходы worker становятся fatal
errors с исходной причиной в `__cause__`; owned event при этом терминализируется
и подтверждается.

Для `run()`/`stop()` сохраняется прежняя политика исключений cleanup; ошибки остановки
сервисов, полученные в пределах бюджета, по-прежнему передаются вызывающему коду,
если основной ошибки нет. `run_plugin_cli()` возвращает `1` при неуспешном shutdown,
в том числе при незавершённых workers или ошибках cleanup.

## Исходящая шина команд

Каждый `StreamDockApplication` владеет одним отдельным outbound writer.
Вызов `send()` помещает типизированную команду в ограниченную FIFO-очередь;
только writer валидирует и сериализует команду, записывает protocol log и
вызывает WebSocket transport. Поэтому конкурентные потоки плагина не могут
перемешать frame-ы. `send()` ждёт результат своей команды, так что ошибки
сериализации и транспорта по-прежнему возвращаются вызывающему коду, а helpers
обновления настроек сохраняют rollback-семантику.

`send_async()` выполняет ту же постановку в очередь, но возвращает
`CommandFuture` до сериализации и WebSocket I/O. Переполнение очереди, попытка
до старта и начало shutdown выбрасываются сразу. Наблюдайте отложенные ошибки через
`future.add_done_callback(observe_command)` или `result()` в фоновой работе
приложения. Completion callback выполняется в завершающем потоке либо сразу
в регистрирующем, если команда уже завершена; callback должен быть коротким.
Синхронная отправка команд (включая `Action.show_ok()` и синхронные записи
настроек) и ожидание незавершённых команд внутри completion callback вызывают
`OutboundCommandReentrancyError`. Синхронная отправка отклоняется до принятия
команды в очередь или изменения настроек. Правило действует и для поздних
callbacks и `FakeStreamDockSender`, чтобы тесты выявляли риск блокировки sender.
Для следующих команд используйте асинхронные методы действия или
`sender.send_async()` с конечным дедлайном. Зарегистрируйте обработчик
завершения и верните управление без ожидания.
Чтение завершённых результатов и проверки с `timeout=0` остаются доступны.
До запуска writer методом `run()` оба метода,
`send()` и `send_async()`, выбрасывают
`OutboundCommandBusNotReadyError` и не ставят команду в очередь. Для частого
обновления отображения `Action.set_image_async()`, `set_title_async()` и
`set_state_async()` не удерживают inbound callback при медленном writer-е.
`Action.set_settings_async()` и global settings поддерживают async persistence
с commit/rollback. Локальные настройки action меняются только после успешной
отправки, до завершения persistence future. Параллельная async-запись настроек
одного action вызывает `ActionSettingsBusyError` до кодирования; синхронные
записи и входящие настройки ждут завершения текущей записи.
Обработку частых событий показывает [пример с двумя счётчиками](examples/batched_settings/README.md).
`Action.set_settings()` остаётся синхронным и принимает deadline. Длительный внешний
I/O выполняйте в application service, задавая клиентам зависимостей конечные
deadlines операций. Timeout ожидания future не задаёт deadline transport.

`future.result(timeout=...)` повторно выбрасывает исходную ошибку команды, в том
числе транспортный `TimeoutError`. Только истечение ожидания вызывает
`TimeoutError("Outbound command did not complete before the timeout")`; команда
при этом не отменяется, и её итоговый результат можно получить следующим вызовом.

Для частого обновления отображения отправляйте команды с конечным deadline
и наблюдайте каждый future, как в сгенерированном плагине:

```python
import logging
from time import monotonic

from mirabox_sdk import Action, ApplicationContext, CommandFuture, JsonObject, KeyDownEvent

logger = logging.getLogger(__name__)


def observe_display(completion: CommandFuture) -> None:
    error = completion.exception(timeout=0)
    if error is not None:
        logger.error("Display command failed; exception_type=%s", type(error).__name__)


class ResponsiveAction(Action[JsonObject, ApplicationContext]):
    def on_key_down(self, event: KeyDownEvent) -> None:
        deadline = monotonic() + 1.0
        self.set_title_async("Pressed", deadline=deadline).add_done_callback(observe_display)
        self.show_ok_async(deadline=deadline).add_done_callback(observe_display)
```

Ошибки принятия очередью передаются из helper в диагностику callback runtime;
observer обрабатывает результат отправки без ожидания. Команды этого callback
поступают в FIFO-порядке, а команды других contexts могут вставляться между ними.
FIFO не делает вторую команду зависимой от успеха первой: для такой зависимости
проверьте ошибку первого future и отправьте продолжение асинхронно из его observer.
Callback или barrier может завершиться раньше своих команд. Observer должен
быстро возвращаться; медленный внешний I/O выносите в сервис. Исполняемый пример
[`examples/background_service`](examples/background_service) показывает readiness,
кооперативную отмену и ограниченные ожидания. Async не ускоряет сам sender.

Передайте `deadline=time.monotonic() + seconds` в `send()` или `send_async()`,
чтобы ограничить принятую команду одним бюджетом на typed queue, сериализацию,
backpressure raw queue, ожидание подключения и WebSocket send. Все синхронные
и async helpers команд action и все методы записи global settings
принимают тот же keyword. `None` сохраняет неограниченное ожидание завершения.
Некорректные timestamps отклоняются сразу. Истечение deadline завершает future
ошибкой `OutboundCommandDeadlineExceededError`, подклассом `TimeoutError`.
Ожидающая команда удаляется из очереди с освобождением ёмкости и не отправляется
позже. Один общий worker deadline-ов обслуживает принятые команды, даже когда
writer заблокирован. Python-код сериализации может продолжиться после истечения
deadline, но его результат отбрасывается. Кодеки и mutation callbacks в вызывающем
потоке выполняются до возврата async persistence helper и не прерываются.
Deadline синхронных настроек также ограничивает ожидание предыдущей транзакции.

```python
from time import monotonic

completion = action.set_settings_async(next_settings, deadline=monotonic() + 0.5)
completion.add_done_callback(observe_command)
```

`future.cancel()` возвращает `True`, только если отменяет команду до начала
transport send. Отмена завершает future с `OutboundCommandCancelledError`,
устанавливает `cancelled()` и сохраняет прежние локальные настройки. После начала
отправки явная отмена возвращает `False`. Истечение deadline во время записи
прерывает сокет и завершает сессию: после частичной WebSocket-записи соединение
нельзя безопасно использовать дальше. Доставка host-у в этот момент неизвестна;
локальные настройки сохраняются, SDK не повторяет команду. Остальные ожидающие
команды получают ошибку отключения. Persistence futures передают отмену принятой
команде. Команды с deadline не объединяются, сохраняя независимые бюджеты.
Отмена любого handle объединённой команды без deadline отменяет общую физическую
команду и завершает отменой все связанные handles.

По умолчанию исходящая очередь вмещает 1024 ожидающие команды. При переполнении
команды не теряются молча: `send()` и `send_async()` выбрасывают
`OutboundQueueFullError`. Размер очереди задаётся вместе с остальными boundary
limits:

```python
from mirabox_sdk import StreamDockQueueConfig, create_stream_dock_application

application = create_stream_dock_application(
    arguments,
    action_factory=registry,
    action_dependencies_factory=build_dependencies,
    queue_config=StreamDockQueueConfig(
        raw_inbound_limit=512,
        inbound_event_limit=512,
        outbound_command_limit=512,
        raw_outbound_limit=512,
        session_event_limit=16,
    ),
    coalesce_commands=True,
)
```

Coalescing включается явно. Совместимые соседние ожидающие команды `setState`,
`setTitle`, `setImage`, `setSettings` или `setGlobalSettings` для одной
семантической цели заменяются самым новым значением. Команда другого типа или
для другой цели служит ordering barrier. Все вызывающие потоки, чьи команды
были объединены, получают результат итоговой записи; каждый связанный
`CommandFuture` завершается с тем же результатом.

По умолчанию каждая raw-очередь ограничена 16 МиБ UTF-8 байтов, отдельный кадр —
8 МиБ. Для изменения используйте положительные целые поля
`StreamDockQueueConfig.max_message_bytes`, `raw_inbound_byte_limit`,
`inbound_event_byte_limit`, `outbound_command_byte_limit` и
`raw_outbound_byte_limit`. Бюджет каждой типизированной очереди также равен
16 МиБ. Он оценивает удерживаемые Python DTO/JSON байты через `sys.getsizeof()`,
включая backing storage copy-on-write, без сериализации в вызывающем потоке.

Превышение ёмкости исходящей типизированной очереди синхронно вызывает
`OutboundQueueFullError`; отказ raw outbound завершает future команды ошибкой.
Элемент, превышающий весь бюджет очереди, отклоняется сразу. Для входящих
событий сохраняется политика backpressure и удаления dial rotations.
Coalescing проверяет бюджет до замены принятого элемента. Метрики очередей
включают `byte_limit`, `current_bytes`, `peak_bytes`, `rejected_oversized`;
извлечение и удаление элемента освобождают его байты.

Pending-очередь keyed scheduler также ограничена 16 МиБ удерживаемых байтов.
При увеличении inbound-бюджета согласуйте
`RuntimeDispatcherConfig.scheduler_pending_byte_limit`. Метрики scheduler
включают `pending_byte_limit`, `current_pending_bytes`, `peak_pending_bytes`,
`rejected_oversized`. Событие, превышающее весь бюджет scheduler, получает
терминальную ошибку; приложение сообщает её как runtime failure.
Последовательный scheduler не имеет pending-буфера событий.

Встроенная typed queue вычисляет размер события до захвата admission lock и
передаёт его через выбор события в keyed scheduler. Размер относится к одной
отправке: повторная отправка измеряет текущий payload, а coalescing пересчитывает
замену под блокировкой очереди. Пользовательские адаптеры без передачи размера
продолжают работать через обычные методы событий.

Бюджеты относятся к содержимому очередей. Общие объекты учитываются отдельно
в разных элементах; bookkeeping очередей и completions, активные workers,
накладные расходы allocator и непрозрачные native allocations не входят в
бюджет, поэтому он не задаёт лимит RSS процесса. Не меняйте переданные DTO до
окончания обработки. WebSocket-библиотека получает целый кадр до проверки SDK;
создание payload и сериализация тоже могут выделять временную память до отказа.

`application.metrics().boundary` возвращает атомарные snapshots исходящей
очереди, writer-а, raw transport и connector-а. До старта writer новые команды
получают `OutboundCommandBusNotReadyError`, после начала shutdown исходящей
шины — `OutboundCommandBusClosedError`; каждая принятая команда получает ровно
один terminal result через канонический `CommandFuture`.

## Контракт конкурентности

Runtime явно распределяет владение между потоками:

| Поверхность | Допустимый вызывающий поток или владелец |
|---|---|
| `configure_logging()` и `StreamDockApplication.run()` / `stop()` | Lifecycle-поток приложения; logging настраивается до `run()`; `stop()` идемпотентен и может вызываться конкурентно |
| WebSocket frame I/O и typed protocol parsing | Transport/codec workers boundary |
| Callback-и protocol events у `Action`, `Plugin` и `PluginHooks` | Keyed workers runtime; callback-и последовательны внутри context и могут пересекаться между contexts, а lifecycle-, broadcast- и unknown-barriers выполняются эксклюзивно |
| `Plugin.on_ready()` | Поток event pump runtime после readiness сессии и до входящих protocol callbacks |
| `Plugin.on_stop()` | Cleanup worker runtime после освобождения actions и до остановки сервисов приложения |
| `StreamDockSender.send()` / `send_async()` и helpers исходящих команд `Action` | Любой поток приложения, service или action callback после запуска outbound writer; перекрывающиеся вызовы поддерживаются |
| `StreamDockApplication.stop()` | Любой поток приложения или action callback; вызовы идемпотентны и могут перекрываться |

Исходящая очередь устанавливает FIFO-порядок при принятии команд. Вызовы без
перекрытия сохраняют порядок вызывающего потока; относительный порядок
одновременных вызовов намеренно не определён. Каждый `send()` ждёт только
результат своей принятой команды (либо итоговой объединённой записи) и получает
свою ошибку сериализации, транспорта, переполнения или shutdown.
`send_async()` возвращается после принятия, а его `CommandFuture` предоставляет
последующий результат.

Публичный JSON использует обычное содержимое `dict`/`list`. `OwnedJsonPayload` —
подкласс `dict` с обычным хранилищем и простыми вложенными контейнерами; базовые
операции `dict.items(payload)` и `list.copy(payload["values"])` видят те же данные,
что и обычный доступ. Конструкторы команд глубоко изолируют входные данные.
`ValidatedJsonObject.isolated_copy()` и `OwnedJsonPayload.isolated_copy()`
возвращают независимые глубокие снимки только из обычных `dict`/`list`.
События для разных получателей глобальных настроек также владеют независимыми
контейнерами. `.copy()` и `copy.copy()` остаются поверхностными; вставка
изменяемого значения сохраняет ссылку внутри объекта, как в обычном Python.

Миграция с COW payload: изменения теперь следуют семантике обычных контейнеров
и проверяются при создании изолированного снимка или подготовке команды к
отправке. На этой границе отклоняются недопустимые значения, нестроковые ключи,
нечисловые и бесконечные float, циклические ссылки. Для немедленной проверки
вызовите `.isolated_copy()`. `to_wire()` возвращает envelope со ссылкой на текущий
payload команды, а `to_validated_wire()` фиксирует независимый проверенный снимок.
Большие публичные снимки теперь требуют полного копирования контейнеров;
COW остаётся внутри SDK.

Проверяемые JSON-объекты ограничены 64 уровнями контейнеров, включая корневой
объект как первый уровень. Каждый словарь или список добавляет уровень;
скаляры глубину не увеличивают. Лимит действует для settings, payload Property
Inspector и проверяемых снимков; routing envelope команды не добавляет уровень
к её собственному payload. Превышение вызывает `ValueError` (либо ошибку кодека
или протокола соответствующей границы) с сообщением
`JSON nesting depth exceeds maximum of 64 containers`.

Frozen-команды только со скалярными полями можно передавать между потоками.
Команды с payload владеют изменяемым `OwnedJsonPayload`: после начала `send()`
или `send_async()` в любом потоке и до завершения команды нельзя изменять ни
команду, ни объекты внутри payload, в том числе через сохранённые ссылки.
Неизменяемые backing snapshots `ValidatedJsonObject` можно последовательно
передавать между потоками, но каждый изменяемый JSON-объект — settings события,
`Action.settings` и `OwnedJsonPayload` — допускает только один обращающийся
или изменяющий поток одновременно. `application.global_settings.snapshot()`
изолирован, а его `update()` сериализует rollback-safe обновления из background
services; не делите живой изменяемый объект между потоками. Отправляющий поток
владеет принятым payload до завершения команды; для независимой работы создайте
отдельную команду.

Shutdown закрывает typed boundary, дренирует принятую inbound work, пока команды
callback-ов ещё могут завершиться, останавливает scheduler и pumps, затем
освобождает все action contexts. Фоновый поток прерывает `run()` вызовом
`application.stop()`.

## Логирование

По умолчанию логирование SDK отключено: сообщения не передаются корневому logger
приложения и файл лога не создаётся. Включите диагностику явно перед вызовом
`run_plugin_cli()`:

```python
from mirabox_sdk import configure_logging

configure_logging(level="INFO")
```

Если файл не указан, включённые логи выводятся в stderr. Для записи UTF-8-лога в
файл передайте путь; отсутствующие родительские каталоги будут созданы
автоматически. По умолчанию файл ротируется при размере 5 MiB и хранит три
резервные копии:

```python
from pathlib import Path

from mirabox_sdk import LoggingOverflowPolicy, configure_logging

configure_logging(
    level="DEBUG",
    log_file=Path.home() / ".mirabox-counter" / "plugin.log",
    max_bytes=5 * 1024 * 1024,
    backup_count=3,
    logging_queue_limit=1024,
    logging_overflow_policy=LoggingOverflowPolicy.DROP_NEWEST,
)
```

Значения `max_bytes` и `backup_count` можно подобрать под плагин. Используйте
`max_bytes=0` только когда неограниченный размер файла выбран намеренно.
`logging_queue_limit` ограничивает число записей, ожидающих обработки
управляемым listener; значение должно быть положительным. `DROP_NEWEST`
сохраняет уже поставленные в очередь записи, а `DROP_OLDEST` оставляет самые
свежие записи того же приоритета.

`include_payload=True` добавляет полное входящее и исходящее сообщение протокола
в записи уровня `DEBUG`. Payload может содержать токены, настройки и другие
секреты, поэтому включайте эту опцию только временно в доверенной среде
разработки. Уберите опцию (по умолчанию она равна `False`), чтобы снова скрывать
payload, не отключая остальные диагностические сообщения.

```python
configure_logging(
    level="DEBUG",
    log_file=Path.home() / ".mirabox-counter" / "plugin.log",
    include_payload=True,
)
```

Повторный вызов сначала дренирует очередь и заменяет handler, ранее созданный
`configure_logging()`, поэтому уровень и назначение можно менять без
дублирования сообщений. Для сброса ожидающих записей и возврата в исходный
бесшумный режим:

```python
configure_logging(enabled=False)
```

На уровне `INFO` записываются состояние соединения и другие операционные
события. Направление, событие и контекст каждого сообщения протокола выводятся
только на уровне `DEBUG`. Payload остаётся скрытым, если только явно не настроено
`include_payload=True`. SDK передаёт записи одному управляемому logging-потоку,
поэтому stream и rotating-file I/O не выполняется в WebSocket reader, inbound
dispatcher, outbound writer или вызывающем service-потоке. Handlers,
установленные приложением вручную, остаются его ответственностью и не входят в
эту гарантию. Управляемая очередь ограничена, а producers никогда не ожидают
destination I/O. При переполнении запись `ERROR` или `CRITICAL` по возможности
вытесняет менее важную запись и обрабатывается раньше накопившихся записей от
`DEBUG` до `WARNING`. Записи низших уровней никогда не вытесняют ожидающие
ошибки; внутри одного класса приоритета применяется настроенная overflow policy.
`dropped_log_records()` возвращает потокобезопасное число записей, отброшенных
всеми управляемыми logging-очередями процесса:

```python
from mirabox_sdk import dropped_log_records

if dropped_log_records():
    # Destination не справляется с настроенным объёмом логов.
    ...
```

Protocol traces записываются после успешного декодирования входящего сообщения
и кодирования исходящего. Исходящая запись подтверждает сериализацию; завершение
отправки отражается в command future. Используется готовый frame без повторной
JSON-сериализации. Повторный `configure_logging()` без `include_payload`
восстанавливает скрытие payload.

Ошибки parser и action/plugin callbacks содержат категорию диагностики, событие,
callback, контекст при его наличии, безопасный путь поля (например,
`$.payload.coordinates`) и расположение кадров стека: файл, строку и функцию.
Текст исключения, исходный код и locals не записываются даже на уровне `DEBUG`.
Произвольные ключи внутри settings или путей пользовательских сообщений
заменяются на `<key>`; ключи схемы протокола и индексы массивов сохраняются.

Для программной обработки ошибок передайте observer в фабрику приложения:

```python
from mirabox_sdk import SdkDiagnostic, create_stream_dock_application

def observe_error(diagnostic: SdkDiagnostic) -> None:
    # Forward selected metadata to your application's diagnostics collector.
    # diagnostic.error is the original exception and may contain secrets.
    ...

application = create_stream_dock_application(
    launch_arguments,
    action_factory=registry,
    action_dependencies_factory=lambda ctx: Dependencies(ctx.stream_dock),
    error_observer=observe_error,
)
```

Observer работает при выключенном логировании и также поддерживается
`StreamDockHarness`. Он вызывается синхронно в потоке, обнаружившем ошибку;
возможны конкурентные вызовы, поэтому обработчик должен быть потокобезопасным
и быстро возвращать управление. Ошибка каждого получателя broadcast сообщается
отдельно. Исключения observer логируются по типу и изолируются, сохраняя доставку
другим actions. Ошибки `Plugin.on_ready()` и `on_stop()` также передаются observer.
Результаты shutdown и ошибки services доступны через `shutdown_outcome`.

## Структура проекта

```text
MiraboxStreamDockSDK/
├── pyproject.toml                     # Метаданные пакета и настройки инструментов
├── src/mirabox_sdk/
│   ├── action.py                      # Базовый класс действия
│   ├── action_registry.py             # Реестр UUID действий
│   ├── completion.py                  # Канонический completion contract команд
│   ├── commands.py                    # Типизированные исходящие команды
│   ├── events.py                      # Модели входящих событий
│   ├── parser.py                      # Строгий разбор сообщений
│   ├── runtime/                       # Стабильный application/runtime API
│   ├── _internal/                     # Приватная реализация boundary/dispatcher
│   ├── logging_config.py              # Изолированная настройка логирования SDK
│   └── property_inspector/            # Ресурс браузерного SDK
├── examples/counter_plugin/           # Полный собираемый плагин
├── examples/background_service/       # Полный пример управляемого фонового worker
├── examples/batched_settings/         # Асинхронная запись настроек двух счётчиков
├── tests/                             # Тесты SDK и release-инструментов
├── scripts/                           # Проверка версий и дистрибутивов
└── .github/workflows/                 # CI и релизы через Trusted Publishing
```

## Разработка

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

Mypy следует по импортам исходников SDK и обоих примеров. CI также проверяет
исходники созданного проекта и собирает/валидирует оба новых bundle в Windows.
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
