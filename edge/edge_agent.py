#!/usr/bin/env python3
"""Edge agent: tells the cloud what this robot streams, starts kafka_sink with
the Kafka settings the cloud sends back and keeps sending heartbeats."""
import json
import os
import re
import signal
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request

import yaml
import rclpy
from rclpy.node import Node
from rclpy.signals import SignalHandlerOptions
from ament_index_python.packages import get_package_prefix, PackageNotFoundError
from lifecycle_msgs.msg import Transition
from lifecycle_msgs.srv import ChangeState

ROBOT_ID = os.environ.get("ROBOT_ID", "")
CLOUD_URL = os.environ.get("CLOUD_URL", "http://localhost:8000/ksqldb/edge").rstrip("/")
NAMESPACE = os.environ.get("ROBOT_NAMESPACE", "").rstrip("/")   # e.g. /leader, empty = all topics
# what this robot sends: "all" or a comma separated list of topics
STREAM_TOPICS = os.environ.get("STREAM_TOPICS", "all").strip()
DISCOVERY_S = float(os.environ.get("DISCOVERY_S", "20"))
HEARTBEAT_RETRY_S = 5
PARAMS_FILE = "/tmp/kafka_sink_edge.yaml"
# one name per robot, robots in one ROS domain would otherwise share the lifecycle services
SINK_NODE = "kafka_sink_" + re.sub(r"[^A-Za-z0-9_]", "_", ROBOT_ID)
IGNORED = {"/rosout", "/parameter_events"}
IGNORED_PREFIXES = ("/kafka_sink",)   # lifecycle topics of the sinks


def log(msg):
    print(f"[edge] {msg}", flush=True)


def post(path, body):
    req = urllib.request.Request(
        CLOUD_URL + path,
        data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            return resp.status, json.loads(resp.read() or b"{}")
    except urllib.error.HTTPError as e:
        return e.code, None
    except (urllib.error.URLError, OSError, ValueError):
        return 0, None


def current_topics(node):
    topics = {}
    for name, types in node.get_topic_names_and_types():
        if name in IGNORED or name.startswith(IGNORED_PREFIXES) or not types:
            continue
        if NAMESPACE and not name.startswith(NAMESPACE + "/"):
            continue
        # sink subscriptions keep topics in the graph, only count real publishers
        if node.count_publishers(name) == 0:
            continue
        topics[name] = types[0]
    return topics


def discover(node, stop):
    """Wait until the topic list stops changing and has the topics we want to send"""
    asked = set() if STREAM_TOPICS.lower() == "all" else {t.strip() for t in STREAM_TOPICS.split(",") if t.strip()}
    last, stable = None, 0
    deadline = time.time() + DISCOVERY_S
    while time.time() < deadline and not stop.is_set():
        topics = current_topics(node)
        stable = stable + 1 if topics and topics == last else 0
        # publishers can show up seconds apart on a busy machine
        if stable >= 3 and asked.issubset(topics):
            break
        last = topics
        stop.wait(1.0)
    return last or {}


def installed(msg_type):
    """kafka_sink can only subscribe to types whose package is in this image"""
    try:
        get_package_prefix(msg_type.split("/")[0])
        return True
    except (PackageNotFoundError, ValueError):
        return False


def to_stream(topics):
    if STREAM_TOPICS.lower() == "all":
        wanted = sorted(topics)
    else:
        wanted = [t.strip() for t in STREAM_TOPICS.split(",") if t.strip()]
        missing = [t for t in wanted if t not in topics]
        if missing:
            log(f"not published (yet), skipped: {missing}")
        wanted = [t for t in wanted if t in topics]
    # one type the sink can't load stops the whole sink, so those stay out
    unknown = [t for t in wanted if not installed(topics[t])]
    if unknown:
        log(f"message type not in this image, not streamed: {[f'{t} ({topics[t]})' for t in unknown]}")
    return [t for t in wanted if t not in unknown]


def register(topics, stop):
    stream = to_stream(topics)
    body = {
        "robot_id": ROBOT_ID,
        "topics": [{"name": n, "type": t} for n, t in sorted(topics.items())],
        "stream": stream,
    }
    delay = 2
    while not stop.is_set():
        code, cfg = post("/register", body)
        if code == 200 and cfg:
            if cfg.get("skipped"):
                log(f"cloud left out invalid topic names or types: {cfg['skipped']}")
            # the robot decides, never stream more than we asked for
            cfg["subscriptions"] = [s for s in cfg["subscriptions"] if s["topic_name"] in stream]
            log(f"registered {len(topics)} topics, streaming {len(cfg['subscriptions'])}: "
                f"{[s['topic_name'] for s in cfg['subscriptions']]}")
            return cfg
        if code == 422:
            sys.exit(f"[edge] cloud rejected robot_id '{ROBOT_ID}'")
        log(f"register failed ({code or 'no connection'}), retry in {delay}s")
        stop.wait(delay)
        delay = min(delay * 2, 30)
    return None


class Sink:
    """kafka_sink as a child process, configured and activated over lifecycle"""

    def __init__(self, node):
        self.node = node
        self.proc = None
        self.applied = None
        self.exe = os.path.join(get_package_prefix("kafka_sink"), "lib", "kafka_sink", "kafka_sink_node_exe")

    def alive(self):
        return self.proc is not None and self.proc.poll() is None

    def apply(self, cfg):
        key = json.dumps([cfg["kafka"], cfg["subscriptions"]], sort_keys=True)
        if key == self.applied and (self.alive() or not cfg["subscriptions"]):
            return
        self.stop()
        self.applied = key
        if not cfg["subscriptions"]:
            log("nothing to stream, sink not started")
            return
        self._write_params(cfg)
        self.proc = subprocess.Popen(
            [self.exe, "--ros-args", "-r", f"__node:={SINK_NODE}", "--params-file", PARAMS_FILE])
        if self._transition(Transition.TRANSITION_CONFIGURE) and self._transition(Transition.TRANSITION_ACTIVATE):
            log(f"kafka_sink active -> {cfg['kafka']['bootstrap_servers']}")
        else:
            log(f"kafka_sink did not activate, retry in {HEARTBEAT_RETRY_S}s")
            self.applied = None

    def failed(self, cfg):
        return bool(cfg["subscriptions"]) and self.applied is None

    def stop(self):
        if self.alive():
            self.proc.terminate()
            try:
                self.proc.wait(10)
            except subprocess.TimeoutExpired:
                self.proc.kill()
        self.proc = None

    def _write_params(self, cfg):
        k = cfg["kafka"]
        params = {"/**": {"ros__parameters": {
            "subscriptions_yaml": yaml.safe_dump(cfg["subscriptions"], sort_keys=False),
            "kafka.bootstrap_servers": k["bootstrap_servers"],
            "kafka.client_id": f"kafka_sink_{ROBOT_ID}",
            "kafka.topic_prefix": k["topic_prefix"],
            "kafka.topic_mapping_mode": "prefix_ros_topic",
            "kafka.message_key": k["message_key"],
            "kafka.payload_format": k["payload_format"],
            "kafka.acks": str(k["acks"]),
            "kafka.linger_ms": int(k["linger_ms"]),
            "kafka.strict_startup": False,
            "kafka.drop_when_full": True,
            "metrics.enabled": False,
        }}}
        with open(PARAMS_FILE, "w") as f:
            yaml.safe_dump(params, f, sort_keys=False)

    def _transition(self, transition_id):
        client = self.node.create_client(ChangeState, f"/{SINK_NODE}/change_state")
        try:
            if not client.wait_for_service(timeout_sec=30):
                return False
            req = ChangeState.Request()
            req.transition.id = transition_id
            future = client.call_async(req)
            rclpy.spin_until_future_complete(self.node, future, timeout_sec=10)
            return future.result() is not None and future.result().success
        finally:
            self.node.destroy_client(client)


def main():
    if not ROBOT_ID:
        sys.exit("[edge] ROBOT_ID is required")

    # our own handlers, rclpy's would tear the context down before bye is sent
    rclpy.init(signal_handler_options=SignalHandlerOptions.NO)
    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())

    node = Node("edge_agent_" + re.sub(r"[^A-Za-z0-9_]", "_", ROBOT_ID))
    sink = Sink(node)
    log(f"robot={ROBOT_ID} cloud={CLOUD_URL} namespace={NAMESPACE or '(all)'} stream={STREAM_TOPICS}")

    try:
        topics = discover(node, stop)
        log(f"found {len(topics)} topics")
        cfg = register(topics, stop)
        if cfg is None:
            return
        sink.apply(cfg)

        # a sink that did not come up (lost lifecycle reply on a busy machine) is tried again soon
        period = HEARTBEAT_RETRY_S if sink.failed(cfg) else cfg["heartbeat_period_s"]
        while not stop.wait(period):
            now = current_topics(node)
            code, _ = post("/heartbeat", {"robot_id": ROBOT_ID})
            period = cfg["heartbeat_period_s"]

            if code == 404 or (now and now != topics):
                log("cloud lost us" if code == 404 else "topic list changed")
                topics = now or topics
                cfg = register(topics, stop) or cfg
            elif code != 200:
                log(f"heartbeat failed ({code or 'no connection'})")
                # retry soon, a whole period after a miss can cross offline_after_s
                period = min(HEARTBEAT_RETRY_S, period)

            if not sink.alive() and cfg["subscriptions"]:
                log("kafka_sink not running, starting it again")
                sink.applied = None
            sink.apply(cfg)
            if sink.failed(cfg):
                period = min(HEARTBEAT_RETRY_S, period)
    finally:
        code, _ = post("/bye", {"robot_id": ROBOT_ID})
        log(f"bye sent ({code or 'no connection'})")
        sink.stop()
        node.destroy_node()
        if rclpy.ok():
            rclpy.shutdown()


if __name__ == "__main__":
    main()
