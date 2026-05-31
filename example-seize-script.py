#!/usr/bin/env python3
import requests
import json
import time
import random

SCHEDULER_URL = 'http://localhost:8080'
MAX_RETRIES = 3
RETRY_DELAY = 2


def send_proxy_request(url, method='GET', headers=None, body=None, refresh_ip=False, timeout=60):
    for attempt in range(MAX_RETRIES):
        try:
            payload = {
                'url': url,
                'method': method,
                'headers': headers or {},
                'body': body or '',
                'refresh_ip': refresh_ip,
                'timeout': timeout
            }

            response = requests.post(
                f'{SCHEDULER_URL}/proxy',
                json=payload,
                timeout=timeout + 10
            )

            if response.status_code == 429:
                print(f"速率限制触发，等待 {RETRY_DELAY}s...")
                time.sleep(RETRY_DELAY)
                continue

            if response.status_code == 503:
                print(f"服务不可用，等待 {RETRY_DELAY}s...")
                time.sleep(RETRY_DELAY)
                continue

            result = response.json()

            if 'error' in result:
                print(f"请求错误 (尝试 {attempt + 1}/{MAX_RETRIES}): {result['error']}")
                if attempt < MAX_RETRIES - 1:
                    time.sleep(RETRY_DELAY * (attempt + 1))
                    continue
                return None

            return result

        except requests.Timeout:
            print(f"超时 (尝试 {attempt + 1}/{MAX_RETRIES})")
            if attempt < MAX_RETRIES - 1:
                time.sleep(RETRY_DELAY)
                continue
            return None
        except Exception as e:
            print(f"异常 (尝试 {attempt + 1}/{MAX_RETRIES}): {e}")
            if attempt < MAX_RETRIES - 1:
                time.sleep(RETRY_DELAY)
                continue
            return None

    return None


def get_available_nodes():
    try:
        response = requests.get(f'{SCHEDULER_URL}/nodes', timeout=5)
        data = response.json()
        nodes = data.get('nodes', [])
        return nodes
    except Exception as e:
        print(f"获取节点列表失败: {e}")
        return []


def check_system_health():
    try:
        response = requests.get(f'{SCHEDULER_URL}/health', timeout=5)
        data = response.json()
        print(f"系统状态: {data.get('status', 'unknown')}")
        print(f"可用节点: {data.get('available_nodes', 0)}")
        print(f"队列大小: {data.get('queue_size', 0)}")
        return data.get('status') == 'ok'
    except Exception as e:
        print(f"健康检查失败: {e}")
        return False


def parallel_seize_requests(url_list, max_concurrent=5):
    import concurrent.futures

    results = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=max_concurrent) as executor:
        futures = {
            executor.submit(
                send_proxy_request,
                url=url,
                method='GET',
                refresh_ip=(i == 0),
                timeout=30
            ): (i, url)
            for i, url in enumerate(url_list)
        }

        for future in concurrent.futures.as_completed(futures):
            idx, url = futures[future]
            try:
                result = future.result()
                if result:
                    results.append((idx, result))
                    print(f"请求 #{idx} 成功: {result['node_id']}")
                else:
                    print(f"请求 #{idx} 失败")
            except Exception as e:
                print(f"请求 #{idx} 异常: {e}")

    return sorted(results, key=lambda x: x[0])


def seize_appointment():
    print("=" * 60)
    print("=== 分布式手机代理群 - 抢号脚本示例 ===")
    print("=" * 60)

    if not check_system_health():
        print("\n系统未就绪，请确保所有服务已启动:")
        print("  1. ./go-scheduler/run.sh")
        print("  2. ./python-gateway/run.sh")
        print("  3. ./node-client/run.sh (在手机上)")
        return

    print("\n1. 检查可用节点:")
    nodes = get_available_nodes()
    print(f"  已注册节点: {len(nodes)}")
    for node in nodes:
        print(f"    - {node['id']}: {node['status']} (任务: {node['task_count']}, 失败: {node.get('fail_count', 0)})")

    print("\n2. 测试单个请求（刷新IP）:")
    result = send_proxy_request(
        url='https://httpbin.org/ip',
        method='GET',
        refresh_ip=True
    )
    if result:
        print(f"  节点: {result['node_id']}")
        print(f"  状态码: {result['status_code']}")
        print(f"  当前IP: {json.loads(result['body'])['origin']}")
    else:
        print("  请求失败")

    print("\n3. 提交抢号表单:")
    booking_data = {
        'date': '2024-01-15',
        'time': '09:00',
        'user_id': '12345',
        'captcha': 'abc123'
    }

    result = send_proxy_request(
        url='https://httpbin.org/post',
        method='POST',
        headers={'Content-Type': 'application/json'},
        body=json.dumps(booking_data),
        refresh_ip=False
    )

    if result:
        body = json.loads(result['body'])
        print(f"  节点: {result['node_id']}")
        print(f"  状态码: {result['status_code']}")
        print(f"  提交数据: {body.get('data', 'N/A')}")
    else:
        print("  提交失败")

    print("\n4. 并发抢号测试:")
    test_urls = [
        'https://httpbin.org/get?request=1',
        'https://httpbin.org/get?request=2',
        'https://httpbin.org/get?request=3',
        'https://httpbin.org/get?request=4',
        'https://httpbin.org/get?request=5',
    ]

    results = parallel_seize_requests(test_urls, max_concurrent=3)
    print(f"  成功请求: {len(results)}/{len(test_urls)}")

    print("\n5. 最后检查并刷新IP:")
    result = send_proxy_request(
        url='https://httpbin.org/ip',
        method='GET',
        refresh_ip=True
    )
    if result:
        print(f"  新IP: {json.loads(result['body'])['origin']}")

    print("\n" + "=" * 60)
    print("=== 执行完成 ===")
    print("=" * 60)

    print("\n提示:")
    print("  - 运行 ./stress-test.py 进行并发压力测试")
    print("  - 访问 http://localhost:8080/nodes 查看节点状态")
    print("  - 访问 http://localhost:5000/stats 查看网关统计")


if __name__ == '__main__':
    seize_appointment()
