from collections.abc import Callable

import duckdb as db
from nudb_config import settings

from nudb_use.datasets.microdata_variables.derive_variables import (
    _get_generator_derived_event_variable,
)
from nudb_use.datasets.microdata_variables.derive_variables import (
    _get_generator_derived_person_variable,
)
from nudb_use.datasets.microdata_variables.first_class_variables import (
    _get_generator_first_class_variable,
)
from nudb_use.datasets.microdata_variables.utd_foreldres_utdnivaa import (
    _get_generator_utd_foreldres_utdnivaa_variable,
)
from nudb_use.datasets.microdata_variables.utd_hoeyeste import UTD_HOEYESTE_EVENT_ID
from nudb_use.datasets.microdata_variables.utd_hoeyeste import (
    _get_generator_utd_hoeyeste_variable,
)
from nudb_use.datasets.utils import _EVENT_DATASETS


def _derived_generators() -> dict[str, Callable[[str, db.DuckDBPyConnection], None]]:
    generators = {}
    for name, metadata in settings.variables.items():
        if not metadata.derived_from or metadata.unit == "utdatert":
            continue
        relevant = metadata.derived_relevant_datasets or []
        events = [dataset for dataset in _EVENT_DATASETS if dataset in relevant]
        if events:
            generators[name] = _get_generator_derived_event_variable(name, events)
        elif metadata.derived_join_keys == ["snr"] and "utd_person" in relevant:
            generators[name] = _get_generator_derived_person_variable(name)
    return generators


def _microdata_generators() -> dict[str, Callable[[str, db.DuckDBPyConnection], None]]:
    # Later categories take precedence. Shared event columns have one public
    # definition, linked back to highest education via utd_hendelse_id.
    generators = _derived_generators()
    for name in settings.datasets.utd_foreldres_utdnivaa.variables or []:
        generators[name] = _get_generator_utd_foreldres_utdnivaa_variable(name)
    for name in ("mor_fnr", "far_fnr"):
        generators[name] = _get_generator_utd_foreldres_utdnivaa_variable(name)
    for name in [
        *(settings.datasets.utd_hoeyeste.variables or []),
        UTD_HOEYESTE_EVENT_ID,
    ]:
        generators[name] = _get_generator_utd_hoeyeste_variable(name)
    for dataset in _EVENT_DATASETS:
        for name in settings.datasets[dataset].variables or []:
            generators[name] = _get_generator_first_class_variable(name)
    generators["utd_record_type"] = _get_generator_first_class_variable(
        "utd_record_type"
    )
    # Exclude pers_ variables because NUDB does not own them.
    return {
        name: generator
        for name, generator in generators.items()
        if name not in {"utd_hendelse_id", "nudb_dataset_id"}
        and not name.startswith("pers_")
        and "snr" not in name.split("_")
    }
