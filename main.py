#!/usr/bin/env python3
"""
infra-lab 统一演示入口

用法:
  python main.py                                    # 默认演示 redis 组件
  python main.py --component redis                  # Redis 全部演示
  python main.py --component elasticsearch          # Elasticsearch 全部演示
  python main.py --component kafka --mode basic     # Kafka 基础用法
  python main.py --component mongodb --mode advanced
  python main.py --component postgresql --mode ha
  python main.py --list                             # 列出所有可用组件和模式

可用组件: redis, elasticsearch, kafka, mongodb, postgresql, mysql, rabbitmq, rocketmq
可用模式: basic, advanced, ha, all（all 依次运行 basic + advanced + ha）
"""
import sys
import os
import argparse

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

# ---------------------------------------------------------------------------
# 组件统一调度
# ---------------------------------------------------------------------------

COMPONENTS = {
    "redis": "Redis",
    "elasticsearch": "Elasticsearch",
    "kafka": "Kafka",
    "mongodb": "MongoDB",
    "postgresql": "PostgreSQL",
    "mysql": "MySQL",
    "rabbitmq": "RabbitMQ",
    "rocketmq": "RocketMQ",
}

MODES = ["basic", "advanced", "ha", "all"]


def _print_result(result: dict):
    """统一打印组件 demo 函数的返回结果"""
    if not isinstance(result, dict):
        print(result)
        return
    for step in result.get("steps", []):
        print(f"  {step}")
    if result.get("error"):
        print(f"\n✗ 错误: {result['error']}")
    latency = result.get("latency_ms")
    if latency is not None:
        print(f"\n  总耗时: {latency} ms")


def run_component_demo(component: str, mode: str = "all"):
    """动态调用指定组件的 demo 函数"""
    import importlib

    display_name = COMPONENTS.get(component, component)

    print(f"\n{'=' * 60}")
    print(f"{display_name} 演示")
    print(f"{'=' * 60}\n")

    try:
        mod = importlib.import_module(f"src.{component}")
    except ImportError as e:
        print(f"✗ 无法加载模块 src.{component}: {e}")
        return

    if mode in ("basic", "all"):
        demo_fn = getattr(mod, "run_basic_demo", None)
        if demo_fn:
            print(f"--- {display_name} 基础用法 ---")
            result = demo_fn()
            _print_result(result)
        else:
            print(f"  （未找到 run_basic_demo）")

    if mode in ("advanced", "all"):
        demo_fn = getattr(mod, "run_advanced_demo", None)
        if demo_fn:
            print(f"\n--- {display_name} 特色/进阶用法 ---")
            result = demo_fn()
            _print_result(result)
        else:
            print(f"  （未找到 run_advanced_demo）")

    if mode in ("ha", "all"):
        demo_fn = getattr(mod, "run_ha_demo", None)
        if demo_fn:
            print(f"\n--- {display_name} 高可用演示 ---")
            result = demo_fn()
            _print_result(result)
        else:
            print(f"  （未找到 run_ha_demo）")


# ---------------------------------------------------------------------------
# CLI 入口
# ---------------------------------------------------------------------------

def print_available():
    print("\n可用组件:")
    for key, name in COMPONENTS.items():
        docker_hint = f"docker/{key}/"
        print(f"  {key:<15} {name}  （需先启动: {docker_hint}docker-compose.yml）")
    print("\n可用模式:")
    print("  basic      基础用法演示")
    print("  advanced   特色/进阶用法演示")
    print("  ha         高可用演示")
    print("  all        依次运行 basic + advanced + ha（默认）")
    print("\n示例:")
    print("  python main.py                                   # Redis 全部演示")
    print("  python main.py --component elasticsearch         # ES 全部演示")
    print("  python main.py --component kafka --mode basic    # Kafka 基础演示")
    print("  python main.py --component mongodb --mode ha     # MongoDB 高可用演示")
    print()


def main():
    parser = argparse.ArgumentParser(
        description="infra-lab 统一演示入口",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="运行 --list 查看所有可用组件和示例命令",
    )
    parser.add_argument(
        "--component",
        default="redis",
        choices=list(COMPONENTS.keys()),
        metavar="COMPONENT",
        help=f"要演示的组件，可选: {', '.join(COMPONENTS.keys())}（默认: redis）",
    )
    parser.add_argument(
        "--mode",
        default="all",
        choices=MODES,
        help="演示模式: basic / advanced / ha / all（默认: all）",
    )
    parser.add_argument(
        "--list",
        action="store_true",
        help="列出所有可用组件和模式",
    )
    args = parser.parse_args()

    if args.list:
        print_available()
        return

    try:
        run_component_demo(args.component, args.mode)

        print("=" * 60)
        print(f"✓ {COMPONENTS[args.component]} 演示完成！")
        print("=" * 60)

    except ConnectionError as e:
        _handle_connection_error(args.component, e)
    except Exception as e:
        print(f"\n✗ 错误: {e}")
        import traceback
        traceback.print_exc()
        _handle_connection_error(args.component, e)


def _handle_connection_error(component: str, e: Exception):
    print(f"\n请确保 {COMPONENTS.get(component, component)} 服务已启动：")
    if component == "redis":
        print("  cd docker/redis && docker-compose up -d")
        print("  或确认 config/redis_config.yaml 配置正确")
    else:
        print(f"  cd docker/{component} && docker-compose up -d")
        print(f"  或确认 config/{component}_config.yaml 配置正确")
    print("\n安装依赖：")
    print("  pip install -r requirements.txt")


if __name__ == "__main__":
    main()
