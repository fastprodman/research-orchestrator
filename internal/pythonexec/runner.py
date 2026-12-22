"""Container-side bounded collector. The research script itself is untrusted."""

import base64
import importlib.metadata
import json
import os
import platform
import re
import signal
import stat
import subprocess
import sys
import threading

LOG_LIMIT = 65536
FILE_LIMIT = 128
NAME = re.compile(r"[a-z0-9][a-z0-9_-]{0,56}\.(?:py|txt|json|csv|md|png|jpg|pdf|parquet|bin)\Z")


def encoded(data):
    return base64.b64encode(data).decode("ascii")


class Log:
    def __init__(self):
        self.data = bytearray()
        self.truncated = False

    def consume(self, pipe):
        try:
            while True:
                chunk = pipe.read(8192)
                if not chunk:
                    break
                remaining = LOG_LIMIT - len(self.data)
                self.data.extend(chunk[:remaining])
                self.truncated |= len(chunk) > remaining
        finally:
            pipe.close()


def collect(max_bytes):
    files = []
    remaining = max_bytes
    error = ""
    descriptor = os.open("/output", os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        names = []
        with os.scandir(descriptor) as entries:
            for entry in entries:
                if len(names) >= FILE_LIMIT:
                    raise ValueError("too many output files")
                if not NAME.fullmatch(entry.name) or not entry.is_file(follow_symlinks=False):
                    raise ValueError("unsafe output name or nonregular output")
                names.append(entry.name)
        for name in sorted(names):
            fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=descriptor)
            with os.fdopen(fd, "rb") as file:
                info = os.fstat(file.fileno())
                if not stat.S_ISREG(info.st_mode) or info.st_size > remaining:
                    raise ValueError("output exceeds configured bounds")
                data = file.read(remaining + 1)
                if len(data) > remaining:
                    raise ValueError("output exceeds configured bounds")
                remaining -= len(data)
                files.append({"name": name, "data": encoded(data)})
    except (OSError, ValueError):
        error = "output collection rejected an unsafe file or size"
    finally:
        os.close(descriptor)
    return files, error


def package_versions():
    # Bounded metadata from the operator-approved image, independent of the
    # research script's process and writable working directory.
    result = []
    for package in importlib.metadata.distributions():
        name, version = package.metadata.get("Name", ""), package.version or ""
        if len(result) >= 4096 or len(name) > 256 or len(version) > 256:
            raise ValueError("package metadata exceeds collector bounds")
        result.append({"name": name, "version": version})
    return sorted(result, key=lambda p: (p["name"], p["version"]))


def main():
    max_bytes = int(sys.argv[1])
    stdout, stderr = Log(), Log()
    output = {
        "exit_code": -1,
        "stdout": "",
        "stderr": "",
        "stdout_truncated": False,
        "stderr_truncated": False,
        "files": [],
        "error": "",
        "python_version": platform.python_version(),
        "packages": [],
    }
    try:
        output["packages"] = package_versions()
        process = subprocess.Popen(
            [sys.executable, "-I", "-B", "/input/script.py"],
            cwd="/output", stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            start_new_session=True,
        )
        threads = [threading.Thread(target=log.consume, args=(pipe,), daemon=True)
                   for log, pipe in ((stdout, process.stdout), (stderr, process.stderr))]
        for thread in threads:
            thread.start()
        output["exit_code"] = process.wait()
        try:
            # Stop descendants still in the research process group; any
            # other descendants disappear when Docker stops this container.
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        for thread in threads:
            thread.join(1)
        if any(thread.is_alive() for thread in threads):
            output["error"] = "research descendants retained a log stream"
        else:
            output["files"], output["error"] = collect(max_bytes)
    except (OSError, ValueError):
        output["error"] = "Python collector could not complete execution"
    output["stdout"], output["stderr"] = encoded(stdout.data), encoded(stderr.data)
    output["stdout_truncated"], output["stderr_truncated"] = stdout.truncated, stderr.truncated
    print(json.dumps(output, separators=(",", ":")), flush=True)


if __name__ == "__main__":
    main()
