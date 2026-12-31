"""Portfolio adapter bindings. Producer calculations load only inside the worker."""

from types import MappingProxyType

from core.combined_twap_identity import APPS as COMBINED_APPS
from core.intraday_apps import INTRADAY_APPS
from core.study_catalog import EXACT_ID_STUDIES
from .combined_twap import CombinedTwap
from .crash_twap import CrashTwap
from .exact_study import ExactStudy
from .intraday import Intraday
from .low_volatility import LowVolatility
from .spikescope import SpikeScope

ADAPTERS = MappingProxyType(
    {
        "spikescope": SpikeScope("spikescope"),
        "low-volatility": LowVolatility("low-volatility"),
        "crash-twap": CrashTwap("crash-twap"),
        **{app: Intraday(app) for app in INTRADAY_APPS},
        **{app: CombinedTwap(app) for app in COMBINED_APPS},
        **{app: ExactStudy(app) for app in EXACT_ID_STUDIES},
    }
)
