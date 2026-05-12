"""
Лабораторна робота №2. Функції
"""

from __future__ import annotations

import functools
import inspect
import operator
import random
import sys
import time
from collections import deque
from datetime import datetime
from typing import Any, get_args, get_origin, get_type_hints


OPERATION_MAP = {
    "add": operator.add,
    "sub": operator.sub,
    "mult": operator.mul,
}


def section(title: str) -> None:
    print("\n" + "=" * 80)
    print(title)
    print("=" * 80)


# Частина 1

def smart_compute(operation: str, *args: float, apply_abs: bool = False) -> float | str:
    func = OPERATION_MAP.get(operation)

    if func is None:
        return f"Невідома операція: {operation}"

    if not args:
        return "Потрібно передати хоча б одне число"

    result = functools.reduce(func, args)

    if apply_abs:
        result = abs(result)

    return result


def make_hashable(value: Any) -> Any:
    if isinstance(value, dict):
        return tuple(sorted((make_hashable(k), make_hashable(v)) for k, v in value.items()))
    if isinstance(value, list):
        return tuple(make_hashable(item) for item in value)
    if isinstance(value, set):
        return frozenset(make_hashable(item) for item in value)
    if isinstance(value, tuple):
        return tuple(make_hashable(item) for item in value)
    return value


def cache_result(func):
    cache = {}
    signature = inspect.signature(func)

    @functools.wraps(func)
    def wrapper(*args, **kwargs):
        try:
            bound = signature.bind(*args, **kwargs)
            bound.apply_defaults()
            cache_key = make_hashable(bound.arguments)
        except TypeError as error:
            return f"Помилка аргументів: {error}"

        if cache_key in cache:
            return cache[cache_key]

        print(f"Обчислення для {args}, {kwargs}...")
        result = func(*args, **kwargs)
        cache[cache_key] = result
        return result

    wrapper.cache = cache
    return wrapper


cached_smart_compute = cache_result(smart_compute)


def log_stream_simulator():
    logs = [
        "[INFO] System check",
        "[ERROR] Database connection lost.",
        "[DEBUG] Cache miss",
        " [ERROR] Unauthorized access attempt ",
        "[INFO] User logged in",
        "[DEBUG] Low memory",
    ]

    while True:
        for log in logs:
            yield log


def log_parse(log_stream):
    for log in log_stream:
        clean_log = log.strip()
        if "[ERROR]" in clean_log:
            yield clean_log.replace("[ERROR]", "").strip()


def log_format(clean_stream):
    for message in clean_stream:
        if not message.endswith("."):
            message += "."
        timestamp = datetime.now().strftime("%Y-%m-%d %H:%M")
        yield f"[{timestamp}]: {message}"


def create_message(template: str, *parts: str, author: str = "System", **metadata: Any) -> str:
    message = template.format(*parts)
    metadata_text = "".join(f" ({key}: {value})" for key, value in metadata.items())
    return f"[{author}]: {message}{metadata_text}"


def task_1_1_smart_compute() -> None:
    section('Завдання 1.1 "Універсальний двигун для обчислень"')

    print('smart_compute("add", 2, 3, 5) =', smart_compute("add", 2, 3, 5))
    print('smart_compute("sub", 20, 5, 3) =', smart_compute("sub", 20, 5, 3))
    print('smart_compute("mult", 5, 15, -1, apply_abs=True) =', smart_compute("mult", 5, 15, -1, apply_abs=True))
    print('smart_compute("div", 10, 2) =', smart_compute("div", 10, 2))


def task_1_2_cache() -> None:
    section('Завдання 1.2 "Кешування"')

    print("Перший виклик:")
    print(cached_smart_compute("add", 5, 5))

    print("Другий виклик з такими самими параметрами:")
    print(cached_smart_compute("add", 5, 5))

    print("Виклик з явним apply_abs=False:")
    print(cached_smart_compute("add", 5, 5, apply_abs=False))

    print("Нові параметри:")
    print(cached_smart_compute("mult", 5, 15, -1, apply_abs=True))


def task_1_3_log_pipeline() -> None:
    section('Завдання 1.3 "Конвеєр обробки системних логів"')

    raw_data = log_stream_simulator()
    parsed_data = log_parse(raw_data)
    final_stream = log_format(parsed_data)

    print("--- Starting Log Monitor ---")
    for _ in range(10):
        print(next(final_stream))


def task_1_4_message_builder() -> None:
    section('Завдання 1.4 "Гнучкий конструктор повідомлень"')

    result = create_message(
        "Your order {} is {}.",
        "101",
        "shipped",
        author="Shop",
        date="2026-02-06",
        priority="High",
    )

    print(result)


# Частина 2

def create_sliding_window_limiter(max_calls: int, timeframe: float):
    timestamps = []

    def is_allowed() -> bool:
        now = time.perf_counter()
        timestamps[:] = [item for item in timestamps if now - item <= timeframe]

        if len(timestamps) >= max_calls:
            return False

        timestamps.append(now)
        return True

    def limiter(func=None):
        if func is None:
            return is_allowed()

        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            if not is_allowed():
                print("Ліміт запитів перевищено")
                return None
            return func(*args, **kwargs)

        return wrapper

    return limiter


def retry(times: int = 3):
    def decorator(func):
        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            last_error = None

            for attempt in range(1, times + 1):
                try:
                    print(f"Спроба {attempt}")
                    return func(*args, **kwargs)
                except Exception as error:
                    last_error = error
                    print(f"Помилка: {error}")

            raise last_error

        return wrapper

    return decorator


def data_stream(limit: int):
    for index in range(limit):
        if index % 250 == 0 and index != 0:
            yield -1.0
        else:
            yield round(random.uniform(15.0, 35.0), 2)


def moving_average(stream, window_size: int):
    window = deque(maxlen=window_size)

    for value in stream:
        if value < 0:
            print(f"Попередження: пропущено некоректне значення {value}")
            continue

        window.append(value)

        if len(window) == window_size:
            yield sum(window) / window_size


def anomaly_detector(stream, threshold: float):
    previous = None

    for value in stream:
        if previous is not None and abs(value - previous) > threshold:
            yield value
        previous = value


def format_sql_value(value: Any) -> str:
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    return str(value)


def format_column(column: Any) -> str:
    if isinstance(column, tuple) and len(column) == 2:
        return f"{column[0]} AS {column[1]}"
    return str(column)


def make_query(table: str, *columns: Any, **filters: Any) -> str:
    selected_columns = ", ".join(format_column(column) for column in columns) if columns else "*"
    query = f"SELECT {selected_columns} FROM {table}"

    if filters:
        conditions = []

        for key, value in filters.items():
            if value is None:
                conditions.append(f"{key} IS NULL")
            elif isinstance(value, list):
                values = ", ".join(format_sql_value(item) for item in value)
                conditions.append(f"{key} IN ({values})")
            else:
                conditions.append(f"{key} = {format_sql_value(value)}")

        query += " WHERE " + " AND ".join(conditions)

    return query + "."


def task_2_1_rate_limiter() -> None:
    section('Завдання 2.1 "Rate Limiter with Sliding Window"')

    limiter = create_sliding_window_limiter(max_calls=3, timeframe=1)

    for number in range(5):
        print(f"Запит {number + 1}:", "дозволено" if limiter() else "заблоковано")

    time.sleep(1.1)
    print("Запит після паузи:", "дозволено" if limiter() else "заблоковано")

    api_limiter = create_sliding_window_limiter(max_calls=2, timeframe=1)

    @api_limiter
    def get_data():
        return "Дані отримано"

    print(get_data())
    print(get_data())
    print(get_data())


def task_2_2_retry() -> None:
    section('Завдання 2.2 "Декоратор @retry"')

    random.seed(2)

    @retry(times=5)
    def unstable_request():
        if random.random() < 0.5:
            raise ConnectionError("тимчасова помилка мережі")
        return "Запит виконано успішно"

    print(unstable_request())


def task_2_3_generator_pipeline() -> None:
    section('Завдання 2.3 "Пайплайни проти списків"')

    random.seed(10)

    source = data_stream(1000)
    averages = moving_average(source, window_size=5)
    anomalies = anomaly_detector(averages, threshold=2.5)

    print("Перші знайдені аномалії:")
    for index, value in zip(range(10), anomalies):
        print(index + 1, round(value, 2))

    large_list = [0.0] * 1_000_000
    generator_object = data_stream(1_000_000)

    print("Пам'ять для списку з 1 000 000 елементів:", sys.getsizeof(large_list), "байт")
    print("Пам'ять для генератора:", sys.getsizeof(generator_object), "байт")


def task_2_4_sql_builder() -> None:
    section('Завдання 2.4 "Генератор SQL-запитів"')

    query_1 = make_query(
        "users",
        ("id", "uid"),
        "name",
        status="active",
        role=None,
    )

    query_2 = make_query(
        "orders",
        "id",
        "status",
        id=[1, 2, 3],
        customer="Ivan",
    )

    print(query_1)
    print(query_2)


# Частина 3

class DependencyError(Exception):
    pass


class RelationalDB:
    def __init__(self, url: str):
        self.url = url
        self.id = f"SQL_{int(time.time() * 1000)}"

    def fetch(self) -> str:
        return f"Data from {self.url} (ID: {self.id})"


class CacheService:
    def __init__(self, url: str):
        self.url = url
        self.id = f"REDIS_{int(time.time() * 1000)}"

    def get_cache(self) -> str:
        return f"Cache from {self.url} (ID: {self.id})"


class Logger:
    def log(self, msg: str) -> None:
        print(f"[LOG]: {msg}")


container = {
    dict: {
        "app_name": "FinanceApp",
        "db_url": "postgres://db:5432",
        "cache_url": "redis://localhost:6379",
        "version": "1.0.2",
    },
    Logger: Logger(),
    RelationalDB: lambda: RelationalDB(container[dict]["db_url"]),
    CacheService: lambda: CacheService(container[dict]["cache_url"]),
}


def inject(func):
    signature = inspect.signature(func)
    type_hints = get_type_hints(func)

    @functools.wraps(func)
    def wrapper(*args, **kwargs):
        bound = signature.bind_partial(*args, **kwargs)

        for name, parameter in signature.parameters.items():
            if name in bound.arguments:
                continue

            annotation = type_hints.get(name, parameter.annotation)

            if annotation in container:
                dependency = container[annotation]

                if callable(dependency) and not isinstance(dependency, type):
                    dependency = dependency()
                    container[annotation] = dependency

                bound.arguments[name] = dependency
            elif parameter.default is inspect.Parameter.empty:
                raise DependencyError(f"Немає залежності для параметра '{name}' з типом {annotation}")

        return func(*bound.args, **bound.kwargs)

    return wrapper


@inject
def process_order(db: RelationalDB, log: Logger):
    log.log("Processing order...")
    return db.fetch()


@inject
def print_app_info(config: dict, log: Logger):
    log.log(f"App: {config['app_name']}, Version: {config['version']}")


@inject
def sync_data(db: RelationalDB, cache: CacheService):
    return f"Синхронізація: {db.fetch()} | {cache.get_cache()}"


def smart_call(func, data: dict[str, Any]):
    signature = inspect.signature(func)
    positional_args = []
    keyword_args = {}
    used_keys = set()
    missing_fields = []
    has_var_keyword = False

    for name, parameter in signature.parameters.items():
        kind = parameter.kind

        if kind is inspect.Parameter.VAR_KEYWORD:
            has_var_keyword = True
            continue

        if kind is inspect.Parameter.VAR_POSITIONAL:
            continue

        if name in data:
            value = data[name]
            used_keys.add(name)

            if kind is inspect.Parameter.POSITIONAL_ONLY:
                positional_args.append(value)
            else:
                keyword_args[name] = value
        elif parameter.default is inspect.Parameter.empty:
            missing_fields.append(name)

    if missing_fields:
        raise ValueError(f"Відсутні обов'язкові поля: {missing_fields}")

    if has_var_keyword:
        for key, value in data.items():
            if key not in used_keys:
                keyword_args[key] = value

    return func(*positional_args, **keyword_args)


class ValidationBatchError(Exception):
    pass


def cast_bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value

    if isinstance(value, str):
        normalized = value.strip().lower()
        if normalized in {"true", "1", "yes", "y", "так"}:
            return True
        if normalized in {"false", "0", "no", "n", "ні"}:
            return False

    return bool(value)


def cast_value(value: Any, expected_type: Any, path: str, errors: list[str]) -> Any:
    if expected_type in {inspect.Parameter.empty, Any}:
        return value

    origin = get_origin(expected_type)
    args = get_args(expected_type)

    try:
        if origin is list:
            item_type = args[0] if args else Any
            return [cast_value(item, item_type, f"{path}[{index}]", errors) for index, item in enumerate(value)]

        if origin is set:
            item_type = args[0] if args else Any
            return {cast_value(item, item_type, f"{path}[{index}]", errors) for index, item in enumerate(value)}

        if origin is tuple:
            if len(args) == 2 and args[1] is Ellipsis:
                return tuple(cast_value(item, args[0], f"{path}[{index}]", errors) for index, item in enumerate(value))

            return tuple(
                cast_value(item, args[index] if index < len(args) else Any, f"{path}[{index}]", errors)
                for index, item in enumerate(value)
            )

        if origin is dict:
            key_type, value_type = args if len(args) == 2 else (Any, Any)
            result = {}

            for key, item in value.items():
                new_key = cast_value(key, key_type, f"{path}.key({key})", errors)
                new_value = cast_value(item, value_type, f"{path}[{key}]", errors)
                result[new_key] = new_value

            return result

        if expected_type is bool:
            return cast_bool(value)

        if expected_type in {int, float, str}:
            return expected_type(value)

        return value
    except Exception as error:
        errors.append(f"{path}: не вдалося привести {value!r} до {expected_type} ({error})")
        return value


def auto_cast(func):
    signature = inspect.signature(func)
    type_hints = get_type_hints(func)

    @functools.wraps(func)
    def wrapper(*args, **kwargs):
        bound = signature.bind(*args, **kwargs)
        bound.apply_defaults()
        errors = []

        for name, value in list(bound.arguments.items()):
            expected_type = type_hints.get(name, signature.parameters[name].annotation)
            bound.arguments[name] = cast_value(value, expected_type, name, errors)

        if errors:
            raise ValidationBatchError("\n".join(errors))

        return func(*bound.args, **bound.kwargs)

    return wrapper


@auto_cast
def update_stock(items: list[dict[str, int]], batch_id: int):
    return f"Batch {batch_id} updated: {items}"


def system_config(mode, /, version, *, encrypt=True, **options):
    return {
        "mode": mode,
        "version": version,
        "encrypt": encrypt,
        "options": options,
    }


def calculate_price(price, tax=0.2, discount=0):
    return price * (1 + tax) - discount


def task_3_1_dependency_injection() -> None:
    section('Завдання 3.1 "Dependency Injection"')

    print(process_order())
    print_app_info()
    print(sync_data())

    first_db = container[RelationalDB]
    second_call = process_order()
    second_db = container[RelationalDB]

    print(second_call)
    print("RelationalDB створений один раз:", first_db is second_db)


def task_3_2_smart_api_adapter() -> None:
    section('Завдання 3.2 "Smart API Adapter"')

    tests = [
        (system_config, {"mode": "admin", "version": "2.0", "encrypt": False, "debug": True}),
        (system_config, {"mode": "user", "version": "1.1"}),
        (calculate_price, {"price": 100, "tax": 0.1, "extra_field": "ignore_me"}),
        (calculate_price, {"price": 500}),
        (calculate_price, {"price": 200, "discount": 50}),
    ]

    for func, data in tests:
        print(func.__name__, data, "->", smart_call(func, data))

    try:
        print(smart_call(system_config, {"mode": "guest"}))
    except ValueError as error:
        print("Помилка:", error)


def task_3_3_auto_cast() -> None:
    section('Завдання 3.3 "Recursive Type Caster"')

    print(update_stock(
        items=[{"id": "1", "qty": "10"}, {"id": "2", "qty": "5"}],
        batch_id="100",
    ))

    try:
        print(update_stock(
            items=[{"id": "error", "qty": "10"}],
            batch_id="abc",
        ))
    except ValidationBatchError as error:
        print("ValidationBatchError:")
        print(error)


# Запуск усієї лабораторної

def main() -> None:
    print("Лабораторна робота №2. Функції")

    task_1_1_smart_compute()
    task_1_2_cache()
    task_1_3_log_pipeline()
    task_1_4_message_builder()

    task_2_1_rate_limiter()
    task_2_2_retry()
    task_2_3_generator_pipeline()
    task_2_4_sql_builder()

    task_3_1_dependency_injection()
    task_3_2_smart_api_adapter()
    task_3_3_auto_cast()


if __name__ == "__main__":
    main()
