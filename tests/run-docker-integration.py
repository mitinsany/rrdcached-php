#!/usr/bin/env python3
"""Test an older PHP image against an isolated current daemon image.

The rrdtool persistence check runs in the daemon container, so the worker only
needs PHP/PHPUnit, not the daemon's shared libraries. No production ports or data
are used. Build the daemon image with tests/docker/Dockerfile first.
"""
import argparse
import pathlib
import shutil
import subprocess
import tempfile
import time


def run(*args, **kwargs):
    return subprocess.run(args, check=True, text=True, **kwargs)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--php-image", required=True)
    parser.add_argument("--daemon-image", required=True)
    parser.add_argument("--phpunit", type=pathlib.Path, required=True)
    parser.add_argument("--project-root", type=pathlib.Path,
                        default=pathlib.Path(__file__).resolve().parent.parent)
    args = parser.parse_args()
    phpunit = args.phpunit.resolve(strict=True)
    root = args.project_root.resolve(strict=True)
    directory = pathlib.Path(tempfile.mkdtemp(prefix="rrdcached-docker-"))
    container = None
    try:
        container = run(
            "docker", "run", "--rm", "-d", "-v", str(directory) + ":/rrd",
            "--entrypoint", "rrdcached", args.daemon_image, "-g", "-b", "/rrd",
            "-B", "-l", "unix:/rrd/daemon.sock", "-l", "127.0.0.1:42217",
            "-p", "/rrd/daemon.pid", stdout=subprocess.PIPE,
        ).stdout.strip()
        deadline = time.monotonic() + 10
        while subprocess.run(
            ["docker", "exec", container, "test", "-S", "/rrd/daemon.sock"],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        ).returncode:
            if time.monotonic() >= deadline:
                run("docker", "logs", container)
                raise RuntimeError("Daemon did not become ready")
            time.sleep(0.01)
        for endpoint in ("tcp://127.0.0.1:42217", "unix:///rrd/daemon.sock"):
            print("Testing " + args.php_image + " / " + endpoint, flush=True)
            run(
                "docker", "run", "--rm", "--network", "container:" + container,
                "-v", str(root) + ":/app", "-v", str(directory) + ":/rrd",
                "-v", str(phpunit) + ":/phpunit.phar:ro", "-w", "/app",
                "-e", "RRDCACHED_TEST_ENDPOINT=" + endpoint,
                "-e", "RRDCACHED_TEST_DIR=/rrd", "-e", "RRDCACHED_TEST_EXTERNAL_RRDTOOL=1",
                args.php_image, "php", "/phpunit.phar", "--testsuite", "Integration",
            )
            files = list(directory.glob("roundtrip-*.rrd"))
            if not files:
                raise RuntimeError("Integration tests produced no round-trip RRD files")
            for file in files:
                value = run("docker", "exec", container, "rrdtool", "last", "/rrd/" + file.name,
                            stdout=subprocess.PIPE).stdout.strip()
                if value != "1699999920":
                    raise AssertionError("Persisted timestamp: " + value)
            print("Verified persisted RRD timestamps using daemon-container rrdtool", flush=True)
    finally:
        if container:
            subprocess.run(["docker", "rm", "-f", container], check=False, stdout=subprocess.DEVNULL)
        shutil.rmtree(directory)


if __name__ == "__main__":
    main()
