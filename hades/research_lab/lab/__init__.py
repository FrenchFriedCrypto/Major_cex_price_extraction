"""Independent, local Hades Research Lab."""
from pathlib import Path
import sys

# The independent Lab launcher starts with research_lab/ on the import path.
HADES_ROOT = Path(__file__).resolve().parents[2]
if str(HADES_ROOT) not in sys.path:
    sys.path.insert(0, str(HADES_ROOT))
