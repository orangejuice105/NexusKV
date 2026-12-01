#!/usr/bin/env python3
"""使用标准库压测 RESP2：每项 requests 为所有客户端合计的操作数。"""

import argparse
import random
import socket
import sys
import threading
import time


def encode(*args):
    # 长度始终按字节计算，允许值包含任意二进制数据。
    return (b"*%d\r\n" % len(args) +
            b"".join(b"$%d\r\n" % len(arg) + arg + b"\r\n" for arg in args))


def read_response(stream):
    # 缓冲流保留粘包余量；正文按长度读取，绝不按换行拆分二进制值。
    line = stream.readline()
    if not line.endswith(b"\r\n"):
        raise RuntimeError("连接关闭或 RESP 响应头不完整")
    kind, payload = line[:1], line[1:-2]
    if kind == b"+":
        return payload
    if kind == b"-":
        raise RuntimeError(payload.decode("utf-8", errors="replace"))
    if kind == b":":
        return int(payload)
    if kind in (b"$", b"*"):
        length = int(payload)
        if length == -1:
            return None
        if length < 0:
            raise RuntimeError("非法 RESP 长度")
        if kind == b"*":
            return [read_response(stream) for _ in range(length)]
        body = stream.read(length + 2)
        if len(body) != length + 2 or not body.endswith(b"\r\n"):
            raise RuntimeError("RESP 正文不完整")
        return body[:-2]
    raise RuntimeError("未知 RESP 响应类型")


def connect(args):
    connection = socket.create_connection((args.host, args.port), timeout=30)
    try:
        connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    except OSError:
        connection.close()
        raise
    return connection


def percentile(ordered, percent):
    # 线性插值也适用于仅有一个操作的小规模试跑。
    position = (len(ordered) - 1) * percent / 100
    lower = int(position)
    upper = min(lower + 1, len(ordered) - 1)
    return ordered[lower] + (ordered[upper] - ordered[lower]) * (position - lower)


def benchmark(args, name, keys, value):
    if name == "GET":
        # 热点预填充不计入压测请求数，保证任意请求规模都能完整命中。
        with connect(args) as connection, connection.makefile("rb") as stream:
            for key in keys:
                connection.sendall(encode(b"SET", key, value))
                if read_response(stream) != b"OK":
                    raise RuntimeError("热点预填充失败")
    if name == "PING":
        commands, expected = [encode(b"PING")], b"PONG"
    elif name == "SET":
        commands, expected = [encode(b"SET", key, value) for key in keys], b"OK"
    else:
        commands, expected = [encode(b"GET", key) for key in keys], value

    samples = [[] for _ in range(args.clients)]
    errors = [None] * args.clients
    finished = [0.0] * args.clients
    started = [0.0]

    def mark_start():
        started[0] = time.perf_counter()

    # 屏障动作在全部连接和请求计划准备完毕后启动计时。
    gate = threading.Barrier(args.clients + 1, action=mark_start)

    def worker(client_id):
        try:
            count = args.requests // args.clients + (client_id < args.requests % args.clients)
            rng = random.Random(args.seed + client_id)
            plan = [rng.choice(commands) for _ in range(count)]
            with connect(args) as connection, connection.makefile("rb") as stream:
                gate.wait(timeout=30)
                for offset in range(0, count, args.pipeline):
                    batch = b"".join(plan[offset:offset + args.pipeline])
                    batch_size = min(args.pipeline, count - offset)
                    before = time.perf_counter()
                    connection.sendall(batch)
                    for _ in range(batch_size):
                        response = read_response(stream)
                        completed = time.perf_counter()
                        if response != expected:
                            raise RuntimeError("响应与预期值不一致")
                        samples[client_id].append((completed - before) * 1000)
                finished[client_id] = time.perf_counter()
        except Exception as error:
            errors[client_id] = str(error) or type(error).__name__
            gate.abort()

    threads = [threading.Thread(target=worker, args=(index,))
               for index in range(args.clients)]
    running = []
    released = False
    try:
        for thread in threads:
            thread.start()
            running.append(thread)
        try:
            gate.wait(timeout=30)
            released = True
        except threading.BrokenBarrierError:
            pass
    finally:
        # 创建线程失败时也释放已经进入屏障的线程，并回收全部已启动线程。
        if not released:
            gate.abort()
        for thread in running:
            thread.join()
    elapsed = max(finished) - started[0]
    failures = [error for error in errors if error is not None]
    if failures:
        raise RuntimeError("%s 压测失败: %s" % (name, failures[0]))
    ordered = sorted(sample for client in samples for sample in client)
    if len(ordered) != args.requests:
        raise RuntimeError("完成操作数不符合 requests")
    latency = [percentile(ordered, percent) for percent in (50, 95, 99)]
    print("| %s | %d | %d | %d | %.2f | %.0f | %.3f | %.3f | %.3f |" %
          (name, args.clients, args.pipeline, len(ordered), elapsed * 1000,
           len(ordered) / elapsed, *latency), flush=True)


def positive(text):
    value = int(text)
    if value <= 0:
        raise argparse.ArgumentTypeError("必须为正整数")
    return value


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=positive, default=6379)
    parser.add_argument("--clients", type=positive, default=8)
    parser.add_argument("--requests", type=positive, default=20000,
                        help="每项压测的总操作数，按客户端均分")
    parser.add_argument("--pipeline", type=positive, default=1,
                        help="每批发送命令数，可分别设为 1 和 16 对比")
    parser.add_argument("--seed", type=int, default=1096)
    parser.add_argument("--value-size", type=int, default=128)
    args = parser.parse_args()
    if args.port > 65535 or args.value_size < 0:
        parser.error("port 必须在 1..65535，value-size 必须非负")
    rng = random.Random(args.seed)
    value = bytes(rng.randrange(256) for _ in range(args.value_size))
    keys = [("nexuskv:resp_bench:%d:hot:%d" % (args.seed, index)).encode("ascii")
            for index in range(64)]
    print("# RESP2 TCP 压测（seed=%d，value-size=%d）\n" % (args.seed, args.value_size))
    print("延迟从批次发送前计至各条响应收齐；连接及热点预填充不计时。\n")
    print("| command | clients | pipeline | ops | ms | QPS | P50 ms | P95 ms | P99 ms |")
    print("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
    try:
        for name in ("PING", "SET", "GET"):
            benchmark(args, name, keys, value)
    except (OSError, RuntimeError, ValueError) as error:
        print("压测失败: %s" % error, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
