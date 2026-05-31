#!/usr/bin/env python3
import asyncio
import aiohttp
import time
import json
import statistics
from collections import defaultdict

SCHEDULER_URL = 'http://localhost:8080'
CONCURRENT_REQUESTS = 50
TOTAL_REQUESTS = 200
TEST_URL = 'https://httpbin.org/delay/1'


class StressTester:
    def __init__(self):
        self.results = []
        self.errors = defaultdict(int)
        self.lock = asyncio.Lock()
        self.success_count = 0
        self.fail_count = 0

    async def make_request(self, session, request_id):
        start_time = time.time()
        try:
            payload = {
                'url': TEST_URL,
                'method': 'GET',
                'timeout': 30
            }

            async with session.post(
                f'{SCHEDULER_URL}/proxy',
                json=payload,
                timeout=aiohttp.ClientTimeout(total=60)
            ) as response:
                data = await response.json()
                elapsed = time.time() - start_time

                if response.status == 200 and 'error' not in data:
                    async with self.lock:
                        self.success_count += 1
                        self.results.append(elapsed)
                    print(f"[OK] #{request_id} - {elapsed:.2f}s - node: {data.get('node_id', 'N/A')}")
                else:
                    error_msg = data.get('error', f'HTTP {response.status}')
                    async with self.lock:
                        self.fail_count += 1
                        self.errors[error_msg] += 1
                    print(f"[FAIL] #{request_id} - {elapsed:.2f}s - {error_msg}")

        except Exception as e:
            elapsed = time.time() - start_time
            error_msg = str(e)[:50]
            async with self.lock:
                self.fail_count += 1
                self.errors[error_msg] += 1
            print(f"[EXCEPTION] #{request_id} - {elapsed:.2f}s - {error_msg}")

    async def run(self):
        print(f"=== 压力测试开始 ===")
        print(f"并发数: {CONCURRENT_REQUESTS}")
        print(f"总请求: {TOTAL_REQUESTS}")
        print(f"目标URL: {TEST_URL}")
        print()

        connector = aiohttp.TCPConnector(limit=100, force_close=False)
        async with aiohttp.ClientSession(connector=connector) as session:
            semaphore = asyncio.Semaphore(CONCURRENT_REQUESTS)

            async def bounded_request(request_id):
                async with semaphore:
                    await self.make_request(session, request_id)

            start_time = time.time()
            tasks = [bounded_request(i) for i in range(TOTAL_REQUESTS)]
            await asyncio.gather(*tasks)
            total_time = time.time() - start_time

        self.print_report(total_time)

    def print_report(self, total_time):
        print()
        print("=" * 50)
        print("=== 压力测试报告 ===")
        print()
        print(f"总耗时: {total_time:.2f}秒")
        print(f"总请求: {TOTAL_REQUESTS}")
        print(f"成功: {self.success_count}")
        print(f"失败: {self.fail_count}")
        print(f"成功率: {(self.success_count / TOTAL_REQUESTS * 100):.1f}%")
        print(f"吞吐量: {(TOTAL_REQUESTS / total_time):.2f} req/s")
        print()

        if self.results:
            print("响应时间统计:")
            print(f"  平均: {statistics.mean(self.results):.2f}s")
            print(f"  中位数: {statistics.median(self.results):.2f}s")
            print(f"  最快: {min(self.results):.2f}s")
            print(f"  最慢: {max(self.results):.2f}s")
            if len(self.results) > 1:
                print(f"  标准差: {statistics.stdev(self.results):.2f}s")
            print()

        if self.errors:
            print("错误统计:")
            for error, count in sorted(self.errors.items(), key=lambda x: -x[1]):
                print(f"  {error}: {count}次")


async def check_health():
    print("检查系统健康状态...")
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f'{SCHEDULER_URL}/health', timeout=5) as resp:
                data = await resp.json()
                print(f"调度中心状态: {data.get('status', 'unknown')}")
                print(f"可用节点: {data.get('available_nodes', 0)}")
                print(f"队列大小: {data.get('queue_size', 0)}")
                return data.get('status') == 'ok'
    except Exception as e:
        print(f"健康检查失败: {e}")
        return False


async def main():
    if not await check_health():
        print()
        print("错误: 调度中心未运行或无可用节点")
        print("请按以下顺序启动服务:")
        print("  1. ./go-scheduler/run.sh")
        print("  2. ./python-gateway/run.sh")
        print("  3. ./node-client/run.sh (在手机上)")
        return

    print()

    tester = StressTester()
    await tester.run()


if __name__ == '__main__':
    asyncio.run(main())
