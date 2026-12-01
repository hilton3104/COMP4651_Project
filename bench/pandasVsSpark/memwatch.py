import os
import threading
import time

import psutil


def vm_hwm_mb(pid):
    """Peak RSS of a process from /proc (Linux/EC2); None on macOS."""
    try:
        with open(f"/proc/{pid}/status", encoding="utf-8") as fh:
            for line in fh:
                if line.startswith("VmHWM:"):
                    return round(int(line.split()[1]) / 1024, 1)
    except OSError:
        return None
    return None


def find_jvm_pid():
    me = psutil.Process(os.getpid())
    for child in me.children(recursive=True):
        try:
            if "java" in child.name().lower():
                return child.pid
        except psutil.Error:
            continue
    return None


class PeakRSS:
    def __init__(self, pid=None, interval=0.1):
        self.pid = pid or os.getpid()
        self.interval = interval
        self.peak = 0.0
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._loop, daemon=True)

    def _loop(self):
        try:
            proc = psutil.Process(self.pid)
        except psutil.Error:
            return
        while not self._stop.is_set():
            try:
                self.peak = max(self.peak, proc.memory_info().rss / 2**20)
            except psutil.Error:
                break
            time.sleep(self.interval)

    def start(self):
        self._thread.start()
        return self

    def stop(self):
        self._stop.set()
        self._thread.join(timeout=2)
        exact = vm_hwm_mb(self.pid)
        if exact is not None:
            self.peak = max(self.peak, exact)
        return round(self.peak, 1)
