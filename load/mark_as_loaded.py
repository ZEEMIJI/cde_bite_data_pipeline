
import sys
from pathlib import Path

# the extractors folder holds state.py, so add it to the import path
sys.path.insert(0, str(Path(__file__).parent.parent / "extractors"))

from state import mark_all_as_loaded  # noqa: E402

if __name__ == "__main__":
    mark_all_as_loaded()
    print("fingerprints marked as loaded")
