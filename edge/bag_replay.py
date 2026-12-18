#!/usr/bin/env python3
"""Plays one robot's topics from a rosbag2 bag in real time with header stamps
set to now, so the dispatcher sees it like a live robot. Loops forever."""
import os
import time

import rclpy
import rosbag2_py
from rclpy.node import Node
from rclpy.serialization import deserialize_message
from rosidl_runtime_py.utilities import get_message

BAG_PATH = os.environ.get("BAG_PATH", "/bags/rorbots_follower_leader_parcelle_1MONT_ros2")
NAMESPACE = os.environ.get("ROBOT_NAMESPACE", "/leader").rstrip("/")
SKIP = {t.strip() for t in os.environ.get("REPLAY_SKIP", "").split(",") if t.strip()}
RATE = float(os.environ.get("REPLAY_RATE", "1.0"))


def open_reader(topics=None):
    reader = rosbag2_py.SequentialReader()
    reader.open(rosbag2_py.StorageOptions(uri=BAG_PATH, storage_id=""),
                rosbag2_py.ConverterOptions("", ""))
    if topics:
        reader.set_filter(rosbag2_py.StorageFilter(topics=topics))
    return reader


def main():
    rclpy.init()
    node = Node("bag_replay")
    log = node.get_logger()

    classes, pubs = {}, {}
    for meta in open_reader().get_all_topics_and_types():
        if not meta.name.startswith(NAMESPACE + "/") or meta.name in SKIP:
            continue
        try:
            classes[meta.name] = get_message(meta.type)
        except Exception:
            log.warn(f"skipping {meta.name}: {meta.type} not installed")
            continue
        pubs[meta.name] = node.create_publisher(classes[meta.name], meta.name, 10)

    if not pubs:
        raise SystemExit(f"no playable topics under {NAMESPACE} in {BAG_PATH}")
    log.info(f"replaying {len(pubs)} topics under {NAMESPACE}: {sorted(pubs)}")

    try:
        while rclpy.ok():
            reader = open_reader(list(pubs))
            t0_bag, t0_wall = None, time.monotonic()
            while rclpy.ok() and reader.has_next():
                topic, data, t_bag = reader.read_next()
                if t0_bag is None:
                    t0_bag = t_bag
                wait = (t_bag - t0_bag) / 1e9 / RATE - (time.monotonic() - t0_wall)
                if wait > 0:
                    time.sleep(wait)
                msg = deserialize_message(data, classes[topic])
                stamp = getattr(getattr(msg, "header", None), "stamp", None)
                if stamp is not None:
                    now = time.time_ns()
                    stamp.sec, stamp.nanosec = now // 1_000_000_000, now % 1_000_000_000
                pubs[topic].publish(msg)
            log.info("end of bag, starting over")
    except KeyboardInterrupt:
        pass
    finally:
        node.destroy_node()
        rclpy.shutdown()


if __name__ == "__main__":
    main()
