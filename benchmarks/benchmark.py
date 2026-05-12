#!/usr/bin/env python3
"""
2PC Benchmark Runner
Uses asyncio.open_connection to send JSON Lines directly to coordinator/participants.
Outputs results to benchmarks/results.csv.
"""

import asyncio
import json
import time
import csv
import statistics
import subprocess
import signal
import os
import sys
import random
import shutil

COORD_HOST = "localhost"
COORD_PORT = 9000
BASE_PARTICIPANT_PORT = 10001
DATA_DIR = "bench_data"
PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RESULTS_CSV = os.path.join(os.path.dirname(os.path.abspath(__file__)), "results.csv")


async def send_message(host: str, port: int, msg: dict, timeout: float = 10.0) -> dict | None:
    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(host, port), timeout=timeout
        )
        data = json.dumps(msg) + "\n"
        writer.write(data.encode())
        await writer.drain()
        response_line = await asyncio.wait_for(reader.readline(), timeout=timeout)
        writer.close()
        await writer.wait_closed()
        return json.loads(response_line.decode())
    except Exception:
        return None


async def send_transfer(from_acc: str, to_acc: str, amount: int,
                        commissions: list[str] | None = None,
                        commission_amount: int = 1) -> tuple[dict | None, float]:
    start = time.monotonic()
    msg = {
        "type": "CLIENT_TRANSFER",
        "from": from_acc,
        "to": to_acc,
        "amount": amount,
    }
    if commissions:
        msg["commissions"] = commissions
        msg["commissionAmount"] = commission_amount
    result = await send_message(COORD_HOST, COORD_PORT, msg)
    elapsed_ms = (time.monotonic() - start) * 1000
    return result, elapsed_ms


async def send_direct_credit(port: int, account: str, amount: int) -> tuple[dict | None, float]:
    start = time.monotonic()
    result = await send_message("localhost", port, {
        "type": "DIRECT_CREDIT",
        "account": account,
        "amount": amount,
    })
    elapsed_ms = (time.monotonic() - start) * 1000
    return result, elapsed_ms


async def set_balance(account: str, amount: int):
    await send_message(COORD_HOST, COORD_PORT, {
        "type": "CLIENT_SET_BALANCE",
        "account": account,
        "amount": amount,
    })


def compute_stats(latencies: list[float]) -> dict:
    if not latencies:
        return {"avgMs": 0, "p50Ms": 0, "p95Ms": 0, "p99Ms": 0}
    latencies.sort()
    n = len(latencies)
    return {
        "avgMs": round(statistics.mean(latencies), 2),
        "p50Ms": round(latencies[n // 2], 2),
        "p95Ms": round(latencies[int(n * 0.95)], 2),
        "p99Ms": round(latencies[min(int(n * 0.99), n - 1)], 2),
    }


def start_cluster(shard_count: int) -> list[subprocess.Popen]:
    shutil.rmtree(os.path.join(PROJECT_DIR, DATA_DIR), ignore_errors=True)
    procs = []
    shard_names = [f"shard{chr(65 + i)}" for i in range(shard_count)]

    for i, name in enumerate(shard_names):
        port = BASE_PARTICIPANT_PORT + i
        p = subprocess.Popen(
            ["./gradlew", "runParticipant",
             f"--args=--id {name} --port {port} --data-dir {DATA_DIR} --coordinator localhost:{COORD_PORT}",
             "--console=plain", "-q"],
            cwd=PROJECT_DIR,
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            preexec_fn=os.setsid,
        )
        procs.append(p)

    time.sleep(6 + shard_count)

    shards_arg = ",".join(f"{shard_names[i]}:localhost:{BASE_PARTICIPANT_PORT + i}" for i in range(shard_count))
    p = subprocess.Popen(
        ["./gradlew", "runCoordinator",
         f"--args=--port {COORD_PORT} --data-dir {DATA_DIR} --shards {shards_arg}",
         "--console=plain", "-q"],
        cwd=PROJECT_DIR,
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        preexec_fn=os.setsid,
    )
    procs.append(p)
    time.sleep(5)
    return procs


def stop_cluster(procs: list[subprocess.Popen]):
    for p in procs:
        try:
            os.killpg(os.getpgid(p.pid), signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            pass
    time.sleep(2)


async def run_transfers(total_tx: int, concurrency: int, sender_pool: list[str],
                        receiver_pool: list[str], amount: int) -> dict:
    sem = asyncio.Semaphore(concurrency)
    latencies = []
    commits = 0
    aborts = 0

    async def do_transfer():
        nonlocal commits, aborts
        async with sem:
            sender = random.choice(sender_pool)
            receiver = random.choice(receiver_pool)
            if sender == receiver:
                receiver = receiver_pool[(receiver_pool.index(receiver) + 1) % len(receiver_pool)]
            result, ms = await send_transfer(sender, receiver, amount)
            latencies.append(ms)
            if result and result.get("decision") == "COMMIT":
                commits += 1
            else:
                aborts += 1

    start = time.monotonic()
    tasks = [asyncio.create_task(do_transfer()) for _ in range(total_tx)]
    await asyncio.gather(*tasks)
    total_time = time.monotonic() - start

    stats = compute_stats(latencies)
    throughput = commits / total_time if total_time > 0 else 0
    commit_ratio = commits / total_tx if total_tx > 0 else 0
    abort_ratio = aborts / total_tx if total_tx > 0 else 0

    return {
        "throughputTxPerSec": round(throughput, 2),
        **stats,
        "commitRatio": round(commit_ratio, 4),
        "abortRatio": round(abort_ratio, 4),
    }


async def part_a(writer):
    """Scaling: transactions involving 2, 3, 5 shards (on a 5-shard cluster)."""
    print("\n=== Part A: Scaling by participants per transaction ===")
    shard_count = 5
    procs = start_cluster(shard_count)
    try:
        shard_names = [f"shard{chr(65 + i)}" for i in range(shard_count)]
        all_accounts = [f"acc{i}" for i in range(shard_count * 10)]
        commission_accs = [f"comm{i}" for i in range(shard_count * 5)]
        for acc in all_accounts + commission_accs:
            await set_balance(acc, 1_000_000)
        await asyncio.sleep(1)

        for n_shards in [2, 3, 5]:
            n_commissions = n_shards - 2  # 2 shards = base transfer, extras = commissions

            sem = asyncio.Semaphore(8)
            latencies = []
            commits = 0
            aborts = 0

            async def do_transfer():
                nonlocal commits, aborts
                async with sem:
                    sender = random.choice(all_accounts)
                    receiver = random.choice(all_accounts)
                    comms = random.sample(commission_accs, n_commissions) if n_commissions > 0 else None
                    result, ms = await send_transfer(sender, receiver, 10,
                                                     commissions=comms, commission_amount=1)
                    latencies.append(ms)
                    if result and result.get("decision") == "COMMIT":
                        commits += 1
                    else:
                        aborts += 1

            start = time.monotonic()
            tasks = [asyncio.create_task(do_transfer()) for _ in range(2000)]
            await asyncio.gather(*tasks)
            total_time = time.monotonic() - start

            stats = compute_stats(latencies)
            throughput = commits / total_time if total_time > 0 else 0
            commit_ratio = commits / 2000
            abort_ratio = aborts / 2000

            row = {"part": "A", "scenario": f"participants={n_shards}",
                   "shardCount": shard_count, "threads": 8, "totalTx": 2000,
                   "throughputTxPerSec": round(throughput, 2), **stats,
                   "commitRatio": round(commit_ratio, 4),
                   "abortRatio": round(abort_ratio, 4),
                   "extraMetric": f"participantsPerTx={n_shards}"}
            writer.writerow(row)
            print(f"  participants={n_shards}: throughput={round(throughput, 2)} tx/s, "
                  f"p95={stats['p95Ms']}ms, commitRatio={round(commit_ratio, 4)}")
    finally:
        stop_cluster(procs)


async def part_b(writer):
    """Abort rate vs balance distribution."""
    print("\n=== Part B: Abort rate vs balance ===")
    for initial_balance in [1000, 100, 50]:
        procs = start_cluster(3)
        try:
            senders = [f"sender{i}" for i in range(20)]
            receivers = [f"receiver{i}" for i in range(20)]
            for s in senders:
                await set_balance(s, initial_balance)
            for r in receivers:
                await set_balance(r, 0)
            await asyncio.sleep(1)

            result = await run_transfers(
                total_tx=2000, concurrency=8,
                sender_pool=senders, receiver_pool=receivers, amount=100
            )
            row = {"part": "B", "scenario": f"balance={initial_balance}",
                   "shardCount": 3, "threads": 8, "totalTx": 2000,
                   **result, "extraMetric": f"initialBalance={initial_balance}"}
            writer.writerow(row)
            print(f"  balance={initial_balance}: abortRatio={result['abortRatio']}, "
                  f"throughput={result['throughputTxPerSec']} tx/s")
        finally:
            stop_cluster(procs)


async def part_c(writer):
    """Contention on hot account."""
    print("\n=== Part C: Contention (hot account) ===")
    for pool_size in [50, 5, 1]:
        procs = start_cluster(3)
        try:
            senders = [f"hot{i}" for i in range(pool_size)]
            receivers = [f"recv{i}" for i in range(50)]
            for s in senders:
                await set_balance(s, 1000)
            for r in receivers:
                await set_balance(r, 0)
            await asyncio.sleep(1)

            result = await run_transfers(
                total_tx=2000, concurrency=16,
                sender_pool=senders, receiver_pool=receivers, amount=100
            )
            row = {"part": "C", "scenario": f"senderPool={pool_size}",
                   "shardCount": 3, "threads": 16, "totalTx": 2000,
                   **result, "extraMetric": f"senderPoolSize={pool_size}"}
            writer.writerow(row)
            print(f"  senderPool={pool_size}: abortRatio={result['abortRatio']}, "
                  f"throughput={result['throughputTxPerSec']} tx/s, p95={result['p95Ms']}ms")
        finally:
            stop_cluster(procs)


async def part_d(writer):
    """2PC overhead vs local operation."""
    print("\n=== Part D: 2PC overhead vs local ===")
    procs = start_cluster(2)
    try:
        accounts = [f"dacc{i}" for i in range(10)]
        for acc in accounts:
            await set_balance(acc, 1_000_000)
        await asyncio.sleep(1)

        # 2PC transfers
        tpc_latencies = []
        sem = asyncio.Semaphore(8)

        async def do_2pc():
            async with sem:
                _, ms = await send_transfer(random.choice(accounts), random.choice(accounts), 1)
                tpc_latencies.append(ms)

        tasks = [asyncio.create_task(do_2pc()) for _ in range(500)]
        await asyncio.gather(*tasks)

        # Direct local operations
        local_latencies = []

        async def do_local():
            async with sem:
                _, ms = await send_direct_credit(BASE_PARTICIPANT_PORT, random.choice(accounts), 1_000_000)
                local_latencies.append(ms)

        tasks = [asyncio.create_task(do_local()) for _ in range(500)]
        await asyncio.gather(*tasks)

        tpc_stats = compute_stats(tpc_latencies)
        local_stats = compute_stats(local_latencies)

        writer.writerow({"part": "D", "scenario": "2PC", "shardCount": 2, "threads": 8,
                         "totalTx": 500, **tpc_stats,
                         "throughputTxPerSec": "", "commitRatio": "", "abortRatio": "",
                         "extraMetric": "2PC"})
        writer.writerow({"part": "D", "scenario": "local", "shardCount": 1, "threads": 8,
                         "totalTx": 500, **local_stats,
                         "throughputTxPerSec": "", "commitRatio": "", "abortRatio": "",
                         "extraMetric": "local"})

        print(f"  2PC:   avg={tpc_stats['avgMs']}ms, p95={tpc_stats['p95Ms']}ms")
        print(f"  Local: avg={local_stats['avgMs']}ms, p95={local_stats['p95Ms']}ms")
    finally:
        stop_cluster(procs)


async def part_e(writer):
    """Recovery time vs WAL size."""
    print("\n=== Part E: Recovery time vs WAL size ===")
    for n_tx in [100, 10000]:
        procs = start_cluster(3)
        try:
            accounts = [f"eacc{i}" for i in range(30)]
            for acc in accounts:
                await set_balance(acc, 100_000_000)
            await asyncio.sleep(1)

            sem = asyncio.Semaphore(16)

            async def do_tx():
                async with sem:
                    await send_transfer(random.choice(accounts), random.choice(accounts), 1)

            tasks = [asyncio.create_task(do_tx()) for _ in range(n_tx)]
            await asyncio.gather(*tasks)
            await asyncio.sleep(1)

            for p in procs:
                try:
                    os.killpg(os.getpgid(p.pid), signal.SIGKILL)
                except (ProcessLookupError, PermissionError):
                    pass
            time.sleep(2)

            # Restart participant A alone (no coordinator needed for replay measurement)
            p = subprocess.Popen(
                ["./gradlew", "runParticipant",
                 f"--args=--id shardA --port {BASE_PARTICIPANT_PORT} --data-dir {DATA_DIR} --coordinator localhost:{COORD_PORT}",
                 "--console=plain", "-q"],
                cwd=PROJECT_DIR,
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                preexec_fn=os.setsid,
            )

            # Parse walReplayMs from participant's own timing output
            replay_ms = 0.0
            for raw_line in p.stdout:
                line = raw_line.decode()
                if "walReplayMs=" in line:
                    replay_ms = float(line.split("walReplayMs=")[1].strip())
                if "Participant started" in line:
                    break

            try:
                os.killpg(os.getpgid(p.pid), signal.SIGKILL)
            except (ProcessLookupError, PermissionError):
                pass

            writer.writerow({"part": "E", "scenario": f"N={n_tx}",
                             "shardCount": 3, "threads": 16, "totalTx": n_tx,
                             "throughputTxPerSec": "", "avgMs": "", "p50Ms": "",
                             "p95Ms": "", "p99Ms": "", "commitRatio": "", "abortRatio": "",
                             "extraMetric": f"walReplayMs={replay_ms}"})
            print(f"  N={n_tx}: walReplayMs={replay_ms}")
        finally:
            stop_cluster(procs)


async def main():
    fieldnames = ["part", "scenario", "shardCount", "threads", "totalTx",
                  "throughputTxPerSec", "avgMs", "p50Ms", "p95Ms", "p99Ms",
                  "commitRatio", "abortRatio", "extraMetric"]

    with open(RESULTS_CSV, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()

        await part_a(writer)
        f.flush()
        await part_b(writer)
        f.flush()
        await part_c(writer)
        f.flush()
        await part_d(writer)
        f.flush()
        await part_e(writer)
        f.flush()

    print(f"\nResults written to {RESULTS_CSV}")


if __name__ == "__main__":
    asyncio.run(main())
