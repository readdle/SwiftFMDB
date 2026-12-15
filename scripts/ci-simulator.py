#!/usr/bin/env python3
"""Create this CI job's simulator and print its UDID, or delete the job's simulators.

The device must be unpaired: a watch app installed on a paired watch whose
companion phone holds no counterpart iOS app is deleted again by the app-sync
conduit, seconds after launch and in the middle of the test.

The device type comes from the newest available runtime — each runtime lists the
types it supports — so no model and no OS version is pinned here.
"""

import argparse
import json
import re
import subprocess
import sys


def simctl_json(*args):
    return json.loads(subprocess.check_output(["xcrun", "simctl", *args, "-j"]))


def version_key(version):
    return tuple(int(part) for part in re.findall(r"\d+", version))


def newest_runtime(platform):
    runtimes = [runtime for runtime in simctl_json("list", "runtimes")["runtimes"]
                if runtime["platform"] == platform and runtime.get("isAvailable")]
    if not runtimes:
        sys.exit(f"No available {platform} runtime")
    return max(runtimes, key=lambda runtime: version_key(runtime["version"]))


def device_type_for(runtime, family):
    # The runtime lists its supported types newest-first, so the first match is
    # the current flagship for that OS.
    for device_type in runtime.get("supportedDeviceTypes", []):
        if device_type["productFamily"] == family:
            return device_type
    sys.exit(f"{runtime['name']} supports no {family} device type")


def delete_devices(prefix):
    """Delete every simulator this workflow owns, including ones a killed job left."""
    for devices in simctl_json("list", "devices")["devices"].values():
        for device in devices:
            if device["name"].startswith(prefix):
                print(f"🗑  {device['name']} · {device['udid']}", file=sys.stderr)
                subprocess.run(["xcrun", "simctl", "delete", device["udid"]], check=False)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--platform", help="iOS | watchOS")
    parser.add_argument("--family", help="iPhone | Apple Watch")
    parser.add_argument("--name", help="name for the new device, must start with --prefix")
    parser.add_argument("--prefix", default="ci-", help="names this workflow owns (default: ci-)")
    parser.add_argument("--delete", action="store_true", help="delete and exit, creating nothing")
    args = parser.parse_args()

    delete_devices(args.prefix)
    if args.delete:
        return

    if not (args.platform and args.family and args.name):
        parser.error("--platform, --family and --name are required unless --delete is given")
    if not args.name.startswith(args.prefix):
        parser.error(f"--name must start with {args.prefix!r} to be deleted again")

    runtime = newest_runtime(args.platform)
    device_type = device_type_for(runtime, args.family)
    udid = subprocess.check_output(
        ["xcrun", "simctl", "create", args.name, device_type["identifier"], runtime["identifier"]],
        text=True,
    ).strip()

    print(f"🟢 {args.name}: {device_type['name']} · {runtime['name']} · {udid}", file=sys.stderr)
    print(udid)


if __name__ == "__main__":
    main()
