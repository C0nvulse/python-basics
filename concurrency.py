"""Практикум. Запуск: python concurrency.py 1 4 15 или python concurrency.py all."""
import argparse
import asyncio
import math
import multiprocessing as mp
import random
import threading
import time
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from contextlib import nullcontext
from queue import Queue
from statistics import mean
from time import perf_counter

REPEATS = 3


def compare(methods, check=lambda result: result):
    times = {}
    reference = None
    for name, run in methods.items():
        durations = []
        print("\n", name)
        for _ in range(REPEATS):
            start = perf_counter()
            result = run()
            durations.append(perf_counter() - start)
            value = check(result)
            if reference is None:
                reference = value
            assert value == reference, (name, value, reference)
        times[name] = mean(durations)
    print("Способ                | Среднее, с")
    for name, seconds in times.items():
        print(f"{name:21} | {seconds:.5f}")
    return times


def threads(func, items):
    results = [None] * len(items)

    def save(i, item):
        results[i] = func(item)

    jobs = [threading.Thread(target=save, args=(i, x)) for i, x in enumerate(items)]
    for job in jobs:
        job.start()
    for job in jobs:
        job.join()
    return results


def pool(executor, func, items, size):
    with executor(max_workers=size) as workers:
        return list(workers.map(func, items))


def begin(name, origin):
    start = perf_counter() - origin
    print(name, "начало", round(start, 3))
    return start


def finish(name, origin, start):
    end = perf_counter() - origin
    print(name, "конец", round(end, 3))
    return name, start, end


def pause(name, delay, origin):
    start = begin(name, origin)
    time.sleep(delay)
    return finish(name, origin, start)


async def async_pause(name, delay, origin):
    start = begin(name, origin)
    await asyncio.sleep(delay)
    return finish(name, origin, start)


def diagram(rows):
    print("Задача | Старт | Конец | Интервал")
    for name, a, b in rows:
        print(f"{name:6} | {a:5.2f} | {b:5.2f} | " + " " * round(a*3) + "=" * round((b-a)*3))
    print("Всего, с:", round(max(row[2] for row in rows), 3))
    return [row[0] for row in rows]


def pair(parallel):
    origin = perf_counter()

    def task_a():
        return pause("task_a", 3, origin)

    def task_b():
        return pause("task_b", 5, origin)

    if parallel:
        return threads(lambda func: func(), [task_a, task_b])
    return [task_a(), task_b()]


# 1 и 15. Время ожидания перекрывается: около 5 секунд вместо 8.
async def async_pair(parallel):
    origin = perf_counter()

    async def task_a():
        return await async_pause("task_a", 3, origin)

    async def task_b():
        return await async_pause("task_b", 5, origin)

    if parallel:
        return await asyncio.gather(task_a(), task_b())
    return [await task_a(), await task_b()]


def timing(async_mode=False):
    def run(flag):
        return asyncio.run(async_pair(flag)) if async_mode else pair(flag)

    compare({"По очереди": lambda: run(False), "Вместе": lambda: run(True)}, diagram)
    print("Ожидания перекрываются. Корутины уступают управление на await в одном потоке.")


def downloads():
    ids = range(1, 11)
    lock = threading.Lock()
    active = peak = 0

    def download(i):
        nonlocal active, peak
        with lock:
            active += 1
            peak = max(active, peak)
        name = f"file_{i}"
        start = perf_counter()
        print("Загрузка", name)
        time.sleep(0.1)
        with lock:
            active -= 1
        print("Готово", name)
        return name, perf_counter() - start

    def report(rows):
        nonlocal peak
        print(rows, "Пик:", peak)
        peak = 0
        return [name for name, duration in rows]

    compare({"По очереди": lambda: list(map(download, ids)),
             "Thread": lambda: threads(download, ids),
             "Пул": lambda: pool(ThreadPoolExecutor, download, ids, 3)}, report)
    print("Три рабочих потока обслуживают очередь, ограничивая число открытых соединений.")


def counter_test(protected, delayed):
    counter = 0
    lock = threading.Lock()

    def increment(_):
        nonlocal counter
        for i in range(100_000):
            if protected:
                with lock:
                    counter += 1
            else:
                old = counter
                if delayed and i % 1000 == 0:
                    time.sleep(0.0001)
                counter = old + 1

    threads(increment, range(5))
    print("Ожидалось 500000, получено", counter)
    if protected:
        assert counter == 500_000


def counters(sync=False):
    modes = {"Без защиты": lambda: counter_test(False, False)}
    if sync:
        modes["Lock"] = lambda: counter_test(True, False)
    else:
        modes["С задержкой"] = lambda: counter_test(False, True)
    compare(modes)
    print("Lock защищает чтение, прибавление и запись вместе. Иначе старая копия затирает чужой результат.")


class BankAccount:
    def __init__(self, balance, lock):
        self.balance = balance
        self.lock = lock
        self.log = []

    def change(self, delta):
        with self.lock:
            old = self.balance
            ok = old + delta >= 0
            if ok:
                if isinstance(self.lock, nullcontext):
                    time.sleep(0.005)
                self.balance = old + delta
            self.log.append((delta, ok, self.balance))
            print(delta, "успех" if ok else "отказ", self.balance)
            return ok

    def withdraw(self, amount):
        return self.change(-amount)

    def deposit(self, amount):
        return self.change(amount)

    def get_balance(self):
        with self.lock:
            return self.balance

    def withdraw_with_report(self, amount):
        with self.lock:
            before = self.balance
            ok = self.withdraw(amount)
            print("До:", before, "Снятие:", amount, "Успех:", ok, "После:", self.get_balance())


def bank(mixed=False):
    amounts = [500]*5 + [-700]*10 + [-300]*5 if mixed else [-1000]*20
    for safe in (False, True):
        account = BankAccount(10000, threading.Lock() if safe else nullcontext())
        results = threads(lambda x: account.deposit(x) if x > 0 else account.withdraw(-x), amounts)
        expected = 10000 + sum(x for x, ok, _ in account.log if ok)
        print("Lock:", safe, "Начало: 10000, успех:", sum(results), "отказ:", results.count(False),
              "остаток:", account.balance, "по журналу:", expected)
        if safe:
            assert len(account.log) == 20 and all(b >= 0 for _, _, b in account.log)
            assert account.balance == expected == (4000 if mixed else 0)


def nested():
    account = BankAccount(10000, threading.RLock())
    account.withdraw_with_report(1000)
    assert account.balance == 9000
    account.lock = threading.Lock()
    # Ограничиваем ожидание, чтобы показать зависание и продолжить практикум.
    job = threading.Thread(target=account.withdraw_with_report, args=(1000,), daemon=True)
    job.start()
    job.join(0.2)
    print("Поток заблокирован:", job.is_alive(), "Только RLock допускает повторный захват владельцем.")


def conveyor():
    orders = Queue()

    def produce(i):
        for j in range(5):
            orders.put((5*i+j, "Книга", j+1))

    def consume(i):
        done = []
        while True:
            order = orders.get()
            try:
                if order is None:
                    return done
                time.sleep(0.02)
                print("Обработчик", i, order)
                done.append(order[0])
            finally:
                orders.task_done()

    with ThreadPoolExecutor(3) as workers:
        consumers = [workers.submit(consume, i) for i in range(3)]
        threads(produce, range(2))
        for _ in consumers:
            orders.put(None)
        orders.join()
        assert sorted(x for job in consumers for x in job.result()) == list(range(10))
    print("Queue синхронизирует выдачу заказов, join ждёт всех task_done.")


def send_result(func, item, i, output):
    try:
        output.put((i, func(item)))
    except Exception as error:
        output.put((i, error))


def processes(func, items):
    output = mp.Queue()
    jobs = [mp.Process(target=send_result, args=(func, x, i, output)) for i, x in enumerate(items)]
    for job in jobs:
        job.start()
    results = [None] * len(jobs)
    for _ in jobs:
        i, result = output.get(timeout=60)
        results[i] = result
    for job in jobs:
        job.join()
    output.close()
    for result in results:
        if isinstance(result, Exception):
            raise result
    return results


def calculate(number):
    return sum(i*i for i in range(1, number+1))


def process_chunk(data):
    return min(data), max(data), sum(data)


def calculate_factorial(number):
    return math.factorial(number)


def simulate(city):
    infected, population = city
    # За шаг заражается доля оставшихся здоровых, пропорциональная доле заражённых.
    for _ in range(1000):
        infected += 0.005 * infected * (1 - infected/population)
    return round(infected)


def compute(n):
    if n == 9:
        func, items = calculate, range(500000, 900000, 100000)
    elif n == 10:
        data = random.choices(range(256), k=10_000_000)
        items = [data[i:i+2500000] for i in range(0, len(data), 2500000)]
        func = process_chunk
    elif n == 11:
        func, items = calculate_factorial, range(100, 120)
    else:
        func = simulate
        items = [(i+1, 10000+i) for i in range(400)]

    def report(rows):
        if n == 10:
            low, high, sums = zip(*rows)
            total = min(low), max(high), sum(sums)
            print("Минимум, максимум, сумма:", total)
            assert total == expected
        else:
            print("Количество:", len(rows), "Результаты:", rows[:4] if n == 12 else rows)
        return rows

    if n == 10:
        expected = process_chunk(data)
    for size in ([4, 400] if n == 12 else [len(items)]):
        batch = items[:size]
        modes = {"По очереди": lambda: list(map(func, batch))}
        if n != 12:
            modes["Process"] = lambda: processes(func, batch)
        if n in (11, 12):
            modes["Пул"] = lambda: pool(ProcessPoolExecutor, func, batch, 4)
        try:
            times = compare(modes, report)
        except (ValueError, OverflowError, RuntimeError) as error:
            print("Ошибка вычисления:", error)
            raise
        for key in list(times)[1:]:
            print(key, "ускорение:", round(times["По очереди"]/times[key], 3))
    print("Запуск процессов и копирование данных требуют времени. Пул повторно использует работников.")


def exchange(channel, replies):
    data = random.sample(range(1000), 100)
    if replies is None:
        channel.send(data)
        answer = channel.recv()
        channel.close()
    else:
        channel.put(data)
        answer = replies.get()
    print("Сумма, среднее, минимум, максимум:", answer)
    assert answer == (sum(data), mean(data), min(data), max(data))


def statistics_worker(channel, replies):
    data = channel.recv() if replies is None else channel.get()
    result = sum(data), sum(data)/len(data), min(data), max(data)
    if replies is None:
        channel.send(result)
        channel.close()
    else:
        replies.put(result)


def communication():
    for pipe in (True, False):
        print("Pipe" if pipe else "Queue")
        a, b = mp.Pipe() if pipe else (mp.Queue(), mp.Queue())
        jobs = [mp.Process(target=exchange, args=(a, None if pipe else b)),
                mp.Process(target=statistics_worker, args=(b, None) if pipe else (a, b))]
        for job in jobs:
            job.start()
        a.close()
        b.close()
        for job in jobs:
            job.join()
            assert job.exitcode == 0
    print("Pipe связывает два конца напрямую. Для запросов и ответов нужны две отдельные очереди.")


def debit(balance, safe, output):
    count = 0
    for _ in range(100):
        with balance.get_lock() if safe else nullcontext():
            old = balance.value
            if old >= 100:
                if not safe:
                    time.sleep(0.001)
                balance.value = old - 100
                count += 1
    output.put(count)


def shared_bank():
    for safe in (False, True):
        balance = mp.Value("i", 100000, lock=safe)
        output = mp.Queue()
        jobs = [mp.Process(target=debit, args=(balance, safe, output)) for _ in range(10)]
        for job in jobs:
            job.start()
        count = sum(output.get(timeout=30) for _ in jobs)
        for job in jobs:
            job.join()
        output.close()
        print("Защита:", safe, "успех:", count, "отказ:", 1000-count,
              "баланс:", balance.value, "ожидалось:", 100000-count*100)
        if safe:
            assert count == 1000 and balance.value == 0
    print("Без защиты несколько процессов могут списать деньги с одной и той же копии остатка.")


def orders(limited):
    delays = [random.randint(1, 4) for _ in range(15 if limited else 10)]

    async def run(limit):
        semaphore = asyncio.Semaphore(limit or 1)
        active = 0

        async def process_order(order_id):
            nonlocal active
            async with semaphore:
                active += 1
                print("Начат", order_id, "активно", active)
                assert active <= (limit or 1)
                await asyncio.sleep(delays[order_id])
                active -= 1
                print("Завершён", order_id)
                return order_id, "готов"

        ids = range(len(delays))
        if limit:
            rows = await asyncio.gather(*(process_order(i) for i in ids))
        else:
            rows = [await process_order(i) for i in ids]
        print(rows)
        assert rows == [(i, "готов") for i in ids]
        return rows

    limits = [1, 3, 5, 15] if limited else [0, 10]
    compare({str(k or "По очереди"): lambda k=k: asyncio.run(run(k)) for k in limits})
    print("Семафор ограничивает число активных заказов. Короткий заказ может закончиться раньше предыдущего.")


async def sources():
    semaphore = asyncio.Semaphore(4)

    async def fetch_data(source_id):
        async with semaphore:
            print("Запрос", source_id)
            await asyncio.sleep(random.randint(1, 5))
            if random.random() < 0.25:
                raise ConnectionError(source_id)
            return source_id, f"Данные {source_id}"

    start = perf_counter()
    rows = await asyncio.gather(*(fetch_data(i) for i in range(10)), return_exceptions=True)
    failed = []
    for i, row in enumerate(rows):
        if isinstance(row, ConnectionError):
            failed.append(i)
        elif isinstance(row, Exception):
            raise row
        else:
            assert row[0] == i
            print(row)
    print("Ошибки:", failed, "секунд:", perf_counter()-start)


async def cancellation():
    async def worker(number):
        print(number, "выполняется")
        try:
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            print(number, "отменена")
            raise
        print(number, "завершена")

    jobs = []
    for i in range(5):
        jobs.append(asyncio.create_task(worker(i)))
        print(i, "создана")
    await asyncio.sleep(3)
    for job in jobs[:2]:
        job.cancel()
    results = await asyncio.gather(*jobs, return_exceptions=True)
    assert all(job.cancelled() for job in jobs[:2]) and results[2:] == [None]*3
    print("cancel запрашивает отмену. В точке ожидания возникает CancelledError.")


async def blocking(block):
    origin = perf_counter()
    async def run(name):
        if block:
            return pause(name, 3, origin)
        return await async_pause(name, 3, origin)

    async def worker_a():
        return await run("A")

    async def worker_b():
        return await run("B")

    return await asyncio.gather(worker_a(), worker_b())


def io_test():
    def run(mode):
        origin = perf_counter()
        ids = range(10)

        def request(i):
            return pause(i, 2, origin)

        async def gather():
            return await asyncio.gather(*(async_pause(i, 2, origin) for i in ids))

        if mode == "Thread":
            return threads(request, ids)
        if mode == "ThreadPoolExecutor":
            return pool(ThreadPoolExecutor, request, ids, 10)
        if mode == "asyncio":
            return asyncio.run(gather())
        return list(map(request, ids))

    compare({m: lambda m=m: run(m) for m in ("По очереди", "Thread", "ThreadPoolExecutor", "asyncio")}, diagram)
    print("Для зависимых шагов удобен обычный цикл, для блокирующего ввода — потоки, "
          "для ограничения их числа — пул, для множества неблокирующих запросов — asyncio.")


def cpu_test():
    numbers = range(2000000, 2400000, 100000)

    async def compute_one(x):
        return calculate(x)

    async def gather():
        return await asyncio.gather(*(compute_one(x) for x in numbers))

    def verify(rows):
        print(rows)
        assert rows == [x*(x+1)*(2*x+1)//6 for x in numbers]
        return rows

    compare({"По очереди": lambda: list(map(calculate, numbers)),
             "Thread": lambda: threads(calculate, numbers),
             "Process": lambda: processes(calculate, numbers),
             "asyncio": lambda: asyncio.run(gather())}, verify)
    print("Процессы могут считать на разных ядрах. В CPython с GIL потоки ограничены, "
          "а asyncio без точек ожидания выполняет расчёты по очереди.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("tasks", nargs="+", choices=["all"] + list(map(str, range(1, 23))))
    parser.add_argument("--repeat", type=int, default=3)
    args = parser.parse_args()
    global REPEATS
    REPEATS = max(1, args.repeat)
    selected = range(1, 23) if "all" in args.tasks else map(int, args.tasks)
    for n in selected:
        print("\nЗадача", n)
        if 9 <= n <= 12:
            compute(n)
        elif n == 20:
            compare({"time.sleep": lambda: asyncio.run(blocking(True)),
                     "asyncio.sleep": lambda: asyncio.run(blocking(False))}, diagram)
            print("time.sleep блокирует поток цикла событий, asyncio.sleep даёт работать другим задачам.")
        else:
            tasks = {
                1: timing, 2: downloads, 3: counters, 4: lambda: counters(True),
                5: bank, 6: lambda: bank(True), 7: nested, 8: conveyor,
                13: communication, 14: shared_bank, 15: lambda: timing(True),
                16: lambda: orders(False), 17: lambda: orders(True),
                18: lambda: asyncio.run(sources()), 19: lambda: asyncio.run(cancellation()),
                21: io_test, 22: cpu_test,
            }
            tasks[n]()


if __name__ == "__main__":
    main()
