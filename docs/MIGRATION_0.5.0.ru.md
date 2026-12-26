# Переход плагина с 0.4.0 на 0.5.0

[English](MIGRATION_0.5.0.md) · [Быстрый старт](../README.ru.md#быстрый-старт) · [Справочник](REFERENCE.ru.md)

Сохраните UUID манифеста, имена событий и схему сохранённого JSON. Сделайте
резервную копию настроек, особенно при изменении кодека. Требования прежние —
Python 3.11+ и `websocket-client>=1.8,<2`. В новом окружении выполните
`python -m pip install mirabox-stream-dock-sdk==0.5.0`. Закрепите эту же
версию в зависимостях плагина.

## Замените код запуска

Оба примера обслуживают одну и ту же кнопку. Запускайте каждый с соответствующей
версией SDK. Аргументы передаёт Stream Dock. Импорт и вызов фабрики
не открывают соединение.

### До перехода · 0.4.0

```python
from dataclasses import dataclass

from mirabox_sdk import (
    Action, ActionRegistry, JsonObject, KeyDownEvent, PluginLaunchArguments,
    StreamDockPlugin, StreamDockSender, WebSocketStreamDockConnection, run_plugin_cli,
)


@dataclass(frozen=True)
class Dependencies:
    stream_dock: StreamDockSender


registry = ActionRegistry[Dependencies]()


@registry.register("com.example.counter.increment")
class Counter(Action[JsonObject, Dependencies]):
    def on_key_down(self, event: KeyDownEvent) -> None:
        self.set_settings({**self.settings, "pressed": True})


def build(args: PluginLaunchArguments) -> StreamDockPlugin[Dependencies]:
    connection = WebSocketStreamDockConnection(args.port)
    return StreamDockPlugin(
        args, stream_dock=connection, action_registry=registry,
        action_dependencies=Dependencies(connection),
    )


if __name__ == "__main__":
    raise SystemExit(run_plugin_cli(build))
```

### После перехода · 0.5.0

```python
from time import monotonic

from mirabox_sdk import (
    Action, ActionRegistry, ApplicationContext, JsonObject, KeyDownEvent,
    PluginLaunchArguments, StreamDockApplication, create_stream_dock_application,
    run_plugin_cli,
)

registry = ActionRegistry[ApplicationContext]()


@registry.register("com.example.counter.increment")
class Counter(Action[JsonObject, ApplicationContext]):
    def on_key_down(self, event: KeyDownEvent) -> None:
        self.set_settings(
            {**self.settings, "pressed": True}, deadline=monotonic() + 1.0
        )


def build(args: PluginLaunchArguments) -> StreamDockApplication:
    return create_stream_dock_application(
        args, action_factory=registry, action_dependencies_factory=lambda ctx: ctx,
    )


if __name__ == "__main__":
    raise SystemExit(run_plugin_cli(build))
```

Декоратор по-прежнему возвращает исходный класс. Импортируйте модули регистрации
при загрузке bootstrap, чтобы валидатор видел все UUID. Используйте
`ApplicationContext` напрямую либо сохраните свой контейнер и передайте
`action_dependencies_factory=lambda ctx: Dependencies(ctx.stream_dock)`.
Все фабрики получают один контекст. С обычным реестром отсутствие фабрики
зависимостей вызывает `TypeError`. Параметр `legacy_action_dependencies_factory`
для фабрики, принимающей только отправителя, объявлен устаревшим.

## Таблица замены API

| Старый API | Новый API | Последствия | Способ миграции |
|---|---|---|---|
| `StreamDockPlugin`, `WebSocketStreamDockConnection` | `create_stream_dock_application`, `StreamDockApplication` | Соединением управляет SDK | Передайте аргументы запуска, реестр и фабрику зависимостей |
| `StreamDockConnection`, `StreamDockListener` | `ctx.stream_dock`, `Plugin`, `Action` | Установка слушателя недоступна | Отправляйте команды через контекст и переопределите обработчики |
| `ActionStore`, `plugin.actions` | Экземплярами управляет SDK | Нельзя заменить индекс экземпляров | Храните состояние в действии, для тестов используйте стенд |
| `GlobalSettingsStore`, словарь `plugin.global_settings` | `GlobalSettings` | Снимок независим | Используйте `snapshot()`, `update()`, `set()` или `set_typed()` |
| `LifecycleService` | `ApplicationService` | Сохранены синхронные `start/stop` | Передайте `services=` или `service_factories=` |
| `EVENT_REGISTRY`, `EventDescriptor`, `EventScope` | `parse_stream_dock_event`, обработчики | Маршрутизация стала внутренней | Обрабатывайте неизвестные события в `Plugin.on_unhandled_event` |
| `InboundQueueMetrics`, `OutboundQueueMetrics` | `InboundEventQueueMetrics`, `OutboundCommandQueueMetrics` | Метрики разделены по этапам | Читайте `app.metrics().boundary.inbound_events` и `.outbound_commands` |
| Модули `connection`, `inbound`, `outbound`, `plugin`, `stores`, `experimental`, `_next` | `mirabox_sdk`, `mirabox_sdk.runtime`, `mirabox_sdk.testing` | Прямые импорты перестали работать | Импортируйте `CommandFuture`, исключения и `InboundOverflowPolicy` из пакета. Удалите экспериментальный переключатель Counter |

## Настройки и порядок команд

- У `Action[JsonObject, ...]` метод `set_settings` по-прежнему заменяет весь объект.
  Копируйте изменяемые вложенные поля. `get_settings()` возвращает `None`.
  Ответ приходит позднее в `on_did_receive_settings`. Для своего типа перенесите
  `settings_codec = codec` из класса в `@registry.register(uuid, settings_codec=codec)`.
  Проверяйте привязку через `registry.create`. Прямой вызов конструктора
  использует кодек исходного класса. Проверяйте `isinstance`, точный класс может
  отличаться. См. [тест кодека](REFERENCE.ru.md#тестирование-типизированных-действий).
- Замените `plugin.update_global_settings(edit)` на
  `app.global_settings.update(edit, deadline=monotonic() + 1)`.
  В `edit` меняйте переданный черновик. Для чтения вместо `plugin.global_settings`
  используйте `app.global_settings.snapshot()`. Первый запрос уходит автоматически.
  Для повторного запроса отправьте `GetGlobalSettingsCommand(args.plugin_uuid)`
  через отправителя контекста с конечным сроком. Дождитесь события с данными.
  Готовность сессии означает, что регистрация и запрос отправлены.
- Синхронный вызов ждёт отправки по транспорту. Запись на стороне хоста остаётся
  неподтверждённой. Задавайте абсолютное время по `monotonic()`. У собственных
  отправителей `send` и `send_async` должны принимать именованный `deadline=None`.
  При отказе очереди исключение возникает сразу. Принятая асинхронная команда
  возвращает `CommandFuture`. Проверяйте `exception(timeout=0)` в коротком
  обработчике завершения. Блокирующий вызов там вызывает
  `OutboundCommandReentrancyError`. До начала передачи доступен `cancel()`.
  Истечение времени ожидания оставляет команду в работе. Истечение срока самой
  команды во время отправки может завершить сеанс.
- Настройки фиксируются после успешной отправки. При ошибке остаётся прежний
  снимок. Повторная асинхронная запись может вызвать `ActionSettingsBusyError`
  или `GlobalSettingsBusyError`. Сохраняйте ещё не отправленные изменения
  в своей очереди или [группируйте их](../examples/batched_settings/README.md).
  Проверяйте JSON перед отправкой. Проверка изменённых контейнеров может
  откладываться до копирования. Допускается до 64 вложенных контейнеров.

## События, сервисы и остановка

Обработчики одного контекста по-прежнему последовательны. Разные кнопки могут
обслуживаться одновременно четырьмя потоками. События жизненного цикла,
широковещательные и неизвестные события образуют общие барьеры. Защитите общее
состояние. Для последовательного режима передайте в `runtime_config`
`RuntimeDispatcherConfig(scheduler_kind=RuntimeSchedulerKind.SEQUENTIAL, worker_count=1)`.
Через `plugin_factory=` создайте наследника `Plugin`. Он получает широковещательные
события до действий. Начинайте работу сессии в `on_ready()`, освобождайте
ресурсы в `on_stop()`.

Готовый сервис передайте через `services=(service,)`, а конструктор, принимающий
контекст, через `service_factories=(HeartbeatService,)`. В `start()` запустите
поток и сразу верните управление. Отправка здесь вызывает
`OutboundCommandBusNotReadyError`. В потоке проверяйте результат
`ctx.session_readiness.wait(timeout=...)` и `ctx.stop_signal.requested`.
При ошибке запуска самостоятельно освободите частично созданные ресурсы.
В `stop()` остановите потоки и дождитесь их завершения.
См. [Heartbeat](../examples/background_service/README.md).

Запускайте приложение один раз. Вместо закрытия сокета вызывайте `app.stop()`.
CLI запрашивает остановку и после ошибок. Сервисы останавливаются в порядке,
обратном запуску, после обработчиков и очистки плагина. При исчерпании общего
времени часть очистки может завершиться позже. Проверяйте
`app.shutdown_outcome` и код выхода CLI. Для нового сеанса создайте приложение заново.

## Проверка до сборки

Добавьте функцию в новый модуль и вызовите с проверенными аргументами запуска.
Она проверяет регистрацию, маршрутизацию, сохранение второго поля настроек
и остановку. Для изолированного теста действия используйте `FakeStreamDockSender`,
для проверки приложения — стенд.

```python
from mirabox_sdk.testing import StreamDockHarness


def check_plugin(args: PluginLaunchArguments) -> None:
    with StreamDockHarness(
        args, action_factory=registry, action_dependencies_factory=lambda ctx: ctx,
    ) as host:
        host.assert_registration()
        key: JsonObject = {
            "action": "com.example.counter.increment", "context": "b", "device": "d"
        }
        data: JsonObject = {
            "coordinates": {"column": 0, "row": 0},
            "isInMultiAction": False, "settings": {"step": 2},
        }
        host.send_event("willAppear", **key, payload={**data, "controller": "Keypad"})
        host.send_event("keyDown", **key, payload=data)
        host.wait_for_events(2)
        host.assert_command("setSettings", context="b", payload={"step": 2, "pressed": True})
```

Сохраните локальные правки и обновите JavaScript командой
`mirabox-sdk copy-property-inspector PATH --force`. Отправляйте после
`connected`. Возврат `false` означает постановку в очередь. До инициализации
и после закрытия вызовы бросают исключение. Обрабатывайте `sendError` и
сверяйте локальные настройки через `getSettings()`. Пересоберите плагин в Windows
и [проверьте готовую папку](../examples/counter_plugin/README.md#validate-before-installing)
с доверенным модулем регистрации перед установкой.
