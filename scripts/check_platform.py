"""Contrôle de la plateforme : services Docker, HDFS, Spark et Kafka.

Écrit output/reports/platform_check.json. Prérequis : docker compose up -d (depuis infra/).
Usage : python scripts/check_platform.py [--spark-pi]
"""
import argparse
import json
import os
import re
import subprocess
import sys
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
COMPOSE = ["docker", "compose", "-f", str(ROOT / "infra" / "docker-compose.yml")]
SPARK_UI = f"http://localhost:{os.environ.get('SPARK_UI_PORT', '8080')}"
TOPIC = "bank-transactions"
SERVICES = ["kafka", "namenode", "datanode-1", "datanode-2", "spark-master", "spark-worker-1", "spark-worker-2"]


def compose(*args: str, timeout: int = 180) -> str:
    result = subprocess.run(COMPOSE + list(args), capture_output=True, text=True, timeout=timeout,
                            encoding="utf-8", errors="replace")
    return (result.stdout or "") + (result.stderr or "")


def check_services() -> dict:
    running = set()
    for line in compose("ps", "--format", "json").splitlines():
        if line.strip().startswith("{"):
            container = json.loads(line)
            if container.get("State") == "running":
                running.add(container.get("Service"))
    return {"expected": SERVICES, "running": sorted(running & set(SERVICES)), "ok": set(SERVICES) <= running}


def check_hdfs(wait_seconds: int = 90) -> dict:
    live = 0
    for _ in range(wait_seconds // 5):
        match = re.search(r"Live datanodes \((\d+)\)", compose("exec", "-T", "namenode", "hdfs", "dfsadmin", "-report"))
        live = int(match.group(1)) if match else 0
        if live >= 2:
            break
        time.sleep(5)
    replication = compose("exec", "-T", "namenode", "hdfs", "getconf", "-confKey", "dfs.replication").split()[-1]
    compose("exec", "-T", "namenode", "sh", "-c",
            "hdfs dfs -mkdir -p /fraudstream/tests && echo 'test FraudStream' > /tmp/check.txt && "
            "hdfs dfs -put -f /tmp/check.txt /fraudstream/tests/check.txt")
    fsck = compose("exec", "-T", "namenode", "hdfs", "fsck", "/fraudstream/tests/check.txt", "-files", "-blocks",
                   "-locations")
    replicas = re.search(r"Live_repl=(\d+)", fsck)
    replicas = int(replicas.group(1)) if replicas else 0
    healthy = "is HEALTHY" in fsck
    return {"live_datanodes": live, "dfs_replication": replication, "test_file_replicas": replicas,
            "healthy": healthy, "ok": live == 2 and replication == "2" and replicas == 2 and healthy}


def check_spark(run_pi: bool) -> dict:
    with urllib.request.urlopen(f"{SPARK_UI}/json/", timeout=15) as response:
        state = json.load(response)
    alive = [w for w in state.get("workers", []) if w.get("state") == "ALIVE"]
    result = {"workers_alive": len(alive), "cores": state.get("cores"), "memory_mb": state.get("memory"),
              "master_url": state.get("url")}
    ok = len(alive) == 2
    if run_pi:
        output = compose("exec", "-T", "spark-master", "/opt/spark/bin/spark-submit", "--master",
                         "spark://spark-master:7077", "--total-executor-cores", "2",
                         "/opt/spark/examples/src/main/python/pi.py", "50", timeout=600)
        pi = re.search(r"Pi is roughly ([0-9.]+)", output)
        result["pi"] = pi.group(1) if pi else None
        ok = ok and bool(pi)
    result["ok"] = ok
    return result


def check_kafka() -> dict:
    description = compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server",
                          "kafka:19092", "--describe", "--topic", TOPIC)
    partitions = len(re.findall(r"Partition: \d+", description))
    produced = subprocess.run([sys.executable, str(ROOT / "ingestion" / "producer.py"), "--limit", "10"],
                              capture_output=True, text=True).returncode == 0
    consumed = compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-console-consumer.sh", "--bootstrap-server",
                       "kafka:19092", "--topic", TOPIC, "--from-beginning", "--max-messages", "1",
                       "--timeout-ms", "30000")
    sample = next((line for line in consumed.splitlines() if line.startswith("{")), None)
    return {"topic": TOPIC, "partitions": partitions, "produced": produced,
            "sample": json.loads(sample) if sample else None,
            "ok": partitions == 3 and produced and sample is not None}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--spark-pi", action="store_true", help="exécute aussi l'exemple SparkPi sur le cluster")
    args = parser.parse_args()

    report = {"generated_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds")}
    checks = (("services", check_services), ("hdfs", check_hdfs),
              ("spark", lambda: check_spark(args.spark_pi)), ("kafka", check_kafka))
    for name, check in checks:
        try:
            report[name] = check()
        except Exception as exc:
            report[name] = {"ok": False, "error": str(exc)}
        print(f"[{'OK' if report[name]['ok'] else 'ÉCHEC'}] {name}")
    report["all_ok"] = all(report[name]["ok"] for name, _ in checks)

    out = ROOT / "output" / "reports" / "platform_check.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"Rapport écrit dans {out.relative_to(ROOT)}")
    return 0 if report["all_ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
