#!/usr/bin/env bash
# BAG_PATH set = simulated robot (replay in the background), unset = real robot
set -e

# shared memory between DDS processes of different users doesn't work, the robot's
# nodes usually don't run as this image's user (ros, uid 10001)
if [ "${DDS_UDP_ONLY:-0}" = "1" ]; then
    export FASTRTPS_DEFAULT_PROFILES_FILE=/edge/fastdds_udp.xml
fi

if [ -n "${BAG_PATH:-}" ]; then
    python3 /edge/bag_replay.py &
fi

exec python3 /edge/edge_agent.py
