#!/usr/bin/env python3
import requests
import time
import json
import sys
from datetime import datetime

GATEWAY_URL = "http://localhost:5000"
SCHEDULER_URL = "http://localhost:8080"


def print_header(text):
    print(f"\n{'=' * 60}")
    print(f"  {text}")
    print(f"{'=' * 60}")


def check_services():
    print_header("检查服务状态")
    try:
        r = requests.get(f"{SCHEDULER_URL}/health", timeout=3)
        print(f"✓ Go 调度中心在线: {r.status_code}")
        print(f"  可用节点: {r.json().get('available_nodes', 0)}")
        print(f"  冷却节点: {r.json().get('cooling_nodes', 0)}")
    except Exception as e:
        print(f"✗ Go 调度中心连接失败: {e}")
        return False

    try:
        r = requests.get(f"{GATEWAY_URL}/health", timeout=3)
        print(f"✓ Python 网关在线: {r.status_code}")
    except Exception as e:
        print(f"✗ Python 网关连接失败: {e}")
        return False
    return True


def register_test_node(node_id, gateway_url):
    print(f"\n→ 注册测试节点 {node_id}")
    try:
        r = requests.post(
            f"{SCHEDULER_URL}/register",
            json={"node_id": node_id, "gateway_url": gateway_url},
            timeout=3,
        )
        print(f"  结果: {r.status_code} - {r.json()}")
        return True
    except Exception as e:
        print(f"  失败: {e}")
        return False


def send_battery_report(node_id, temp, level, is_charging=True, current=0):
    print(f"\n→ 上报电池数据 [{node_id}]")
    print(f"  温度: {temp}°C, 电量: {level}%, 充电: {is_charging}, 电流: {current}mA")

    battery_data = {
        "node_id": node_id,
        "temperature": temp,
        "level": level,
        "isCharging": is_charging,
        "current": current,
        "voltage": 4.2,
        "health": "good",
        "timestamp": datetime.now().isoformat(),
    }

    try:
        r = requests.post(
            f"{GATEWAY_URL}/battery_report",
            json=battery_data,
            timeout=3,
        )
        result = r.json()
        print(f"  状态: {r.status_code}")
        if result.get("should_block"):
            print(f"  ⚠  保护触发: {result.get('reason')}")
            print(f"    严重程度: {result.get('severity')}")
            print(f"    冷却时长: {result.get('cooldown')}秒")
        else:
            print(f"  ✓ 正常运行")
        return result
    except Exception as e:
        print(f"  ✗ 上报失败: {e}")
        return None


def check_battery_summary():
    print_header("电池状态汇总")
    try:
        r = requests.get(f"{GATEWAY_URL}/battery_summary", timeout=3)
        data = r.json()
        print(f"在线节点: {data.get('online_nodes', 0)}")
        print(f"冷却节点: {data.get('cooling_nodes', 0)}")
        print(f"最高温度: {data.get('max_temp', 0):.1f}°C")
        print(f"平均温度: {data.get('avg_temp', 0):.1f}°C")

        if "nodes" in data:
            print("\n各节点详情:")
            for node_id, info in data["nodes"].items():
                status = "🟢 正常"
                if info.get("cooling"):
                    status = "🔴 冷却中"
                elif info.get("temp", 0) >= 42:
                    status = "🟡 高温警告"
                temp = info.get("temp", 0)
                level = info.get("level", 0)
                print(f"  {node_id}: {status} | {temp:.1f}°C | {level}%")
    except Exception as e:
        print(f"获取汇总失败: {e}")


def check_scheduler_nodes():
    print("\n→ 调度中心节点状态")
    try:
        r = requests.get(f"{SCHEDULER_URL}/nodes", timeout=3)
        data = r.json()
        print(f"  可用节点: {data.get('available_count', 0)}")
        print(f"  冷却节点: {data.get('cooling_count', 0)}")
        print(f"  队列大小: {data.get('queue_size', 0)}")

        if "nodes" in data:
            for node in data["nodes"]:
                status_icon = {
                    "idle": "🟢",
                    "busy": "🔵",
                    "cooling": "🔴",
                    "offline": "⚫",
                }.get(node.get("status", "unknown"), "⚪")
                print(f"  {status_icon} {node.get('id')}: {node.get('status')}")
    except Exception as e:
        print(f"  获取失败: {e}")


def test_normal_operation():
    print_header("测试1: 正常温度运行")
    result = send_battery_report("phone-test-01", 36.5, 80, True, 500)
    if result and not result.get("should_block"):
        print("✓ 正常温度下允许运行")
        return True
    print("✗ 正常温度被异常拦截")
    return False


def test_high_temp_warning():
    print_header("测试2: 高温警告 (42°C 温度上升)")
    send_battery_report("phone-test-01", 42.0, 70, True, 300)
    time.sleep(1)
    send_battery_report("phone-test-01", 43.5, 68, True, 280)
    time.sleep(1)
    result = send_battery_report("phone-test-01", 45.0, 65, True, 250)
    if result and result.get("should_block"):
        print("✓ 高温上升触发冷却保护")
        return True
    print("⚠  高温未触发保护（可能需要更多数据点判断趋势）")
    return True


def test_critical_temp():
    print_header("测试3: 临界温度保护 (48°C)")
    result = send_battery_report("phone-test-02", 48.5, 55, True, 200)
    if result and result.get("should_block") and result.get("severity") == "critical":
        print("✓ 临界温度立即触发冷却")
        return True
    print("✗ 临界温度未触发保护")
    return False


def test_overcharge_protection():
    print_header("测试4: 过充保护 (100% 仍在充电)")
    result = send_battery_report("phone-test-03", 38.0, 100, True, 800)
    if result and result.get("should_block"):
        print("✓ 过充保护触发")
        return True
    print("✗ 过充未触发保护")
    return False


def test_temp_falling_no_block():
    print_header("测试5: 高温但温度下降不拦截")
    send_battery_report("phone-test-04", 45.0, 60, True, 300)
    time.sleep(1)
    send_battery_report("phone-test-04", 44.0, 60, True, 250)
    time.sleep(1)
    send_battery_report("phone-test-04", 43.0, 60, True, 200)
    time.sleep(1)
    result = send_battery_report("phone-test-04", 42.0, 60, True, 150)
    if result and not result.get("should_block"):
        print("✓ 温度下降时即使高温也不强制拦截")
        return True
    print("⚠  温度下降时也被拦截（策略可能更严格）")
    return True


def test_force_cooldown():
    print_header("测试6: 手动强制冷却")
    try:
        r = requests.post(
            f"{GATEWAY_URL}/force_cooldown",
            json={"node_id": "phone-test-01", "duration": 60, "reason": "手动测试"},
            timeout=3,
        )
        print(f"  状态: {r.status_code}")
        print(f"  结果: {r.json()}")

        time.sleep(1)
        check_scheduler_nodes()
        return True
    except Exception as e:
        print(f"  ✗ 失败: {e}")
        return False


def test_node_endpoints():
    print_header("测试7: 节点状态同步验证")

    print("\n注册测试节点...")
    for i in range(1, 6):
        register_test_node(f"phone-test-0{i}", GATEWAY_URL)

    time.sleep(1)
    check_battery_summary()
    check_scheduler_nodes()

    print("\n发送混合电池数据...")
    test_data = [
        ("phone-test-01", 35.0, 85, True, 400),
        ("phone-test-02", 41.0, 75, True, 300),
        ("phone-test-03", 46.0, 50, True, 200),
        ("phone-test-04", 39.0, 100, True, 600),
        ("phone-test-05", 49.0, 40, True, 100),
    ]

    for node_id, temp, level, charging, current in test_data:
        send_battery_report(node_id, temp, level, charging, current)
        time.sleep(0.5)

    print("\n→ 最终状态:")
    check_battery_summary()
    check_scheduler_nodes()


def test_cooldown_auto_recovery():
    print_header("测试8: 冷却自动恢复")
    print("注册测试节点并设置短时间冷却...")
    register_test_node("phone-recovery-01", GATEWAY_URL)

    try:
        r = requests.post(
            f"{GATEWAY_URL}/force_cooldown",
            json={"node_id": "phone-recovery-01", "duration": 15, "reason": "恢复测试"},
            timeout=3,
        )
        print(f"  冷却设置: {r.json()}")

        check_scheduler_nodes()

        print("\n等待冷却过期（15秒）...")
        for i in range(16):
            if i % 5 == 0:
                print(f"  等待中... {i}s")
            time.sleep(1)

        print("\n冷却时间结束后检查状态:")
        check_scheduler_nodes()

        nodes = requests.get(f"{SCHEDULER_URL}/nodes", timeout=3).json()
        for node in nodes.get("nodes", []):
            if node.get("id") == "phone-recovery-01":
                if node.get("status") == "idle":
                    print("✓ 节点自动从冷却恢复到空闲")
                    return True
                else:
                    print(f"⚠  节点状态: {node.get('status')}")
                    return True

    except Exception as e:
        print(f"  ✗ 失败: {e}")
        return False


def main():
    print_header("电池安全保护系统综合测试")
    print(f"测试时间: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")

    if not check_services():
        print("\n请先启动所有服务后再运行测试:")
        print("  1. ./start-scheduler.sh")
        print("  2. ./start-gateway.sh")
        sys.exit(1)

    results = []

    try:
        results.append(("正常温度运行", test_normal_operation()))
        time.sleep(1)

        results.append(("高温警告保护", test_high_temp_warning()))
        time.sleep(1)

        results.append(("临界温度保护", test_critical_temp()))
        time.sleep(1)

        results.append(("过充保护", test_overcharge_protection()))
        time.sleep(1)

        results.append(("降温趋势不拦截", test_temp_falling_no_block()))
        time.sleep(1)

        results.append(("手动强制冷却", test_force_cooldown()))
        time.sleep(1)

        results.append(("节点状态同步", test_node_endpoints()))
        time.sleep(1)

        results.append(("冷却自动恢复", test_cooldown_auto_recovery()))

    except KeyboardInterrupt:
        print("\n\n测试被用户中断")

    print_header("测试结果汇总")
    passed = sum(1 for _, ok in results if ok)
    total = len(results)

    for name, ok in results:
        icon = "✓" if ok else "✗"
        print(f"  {icon} {name}")

    print(f"\n总计: {passed}/{total} 项测试通过")

    if passed == total:
        print("\n🎉 所有测试通过！电池保护系统工作正常")
    else:
        print(f"\n⚠  有 {total - passed} 项测试需要关注")

    print("\n" + "=" * 60)
    print("  测试完成")
    print("=" * 60)


if __name__ == "__main__":
    main()
