import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pipeline_bench import main

if __name__ == "__main__":
    raise SystemExit(main("bench/clean_timed.py", "clean"))
