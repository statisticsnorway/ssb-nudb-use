"""Select MicroData sources and distinguish public measures from internal inputs."""

from nudb_config import settings

from nudb_use.datasets.utils import _EVENT_DATASETS

MICRODATA_PREFIX = "_microdata_"
BU_EVENT_ID = "utd_hendelse_id_utd_hoeyeste"
EVENT_COLUMNS = {
    col for name in _EVENT_DATASETS for col in settings.datasets[name].variables or []
}
# Shared columns keep their event source. BU takes precedence over parental education.
BU_COLUMNS = (set(settings.datasets.utd_hoeyeste.variables or []) - EVENT_COLUMNS) | {
    BU_EVENT_ID
}


def _current_fnr_mapping(snrkat: str) -> str:
    return (
        f"(SELECT DISTINCT snr, fnr_naa AS fnr FROM {snrkat} WHERE fnr_naa IS NOT NULL)"
    )


def _microdata_dates(start: str = "NULL", stop: str = "NULL") -> str:
    return f"""
        COALESCE(strftime(CAST({start} AS DATE), '%Y-%m-%d'), '') AS utd_hendelse_dato_start,
        COALESCE(strftime(CAST({stop} AS DATE), '%Y-%m-%d'), '') AS utd_hendelse_dato_slutt
    """


def _nonmissing_measure(column: str) -> str:
    # DuckDB keeps floating-point NaN distinct from NULL. Text "NaN" is a value.
    return f"""{column} IS NOT NULL AND CASE
        WHEN typeof({column}) IN ('FLOAT', 'DOUBLE')
        THEN NOT isnan(TRY_CAST({column} AS DOUBLE))
        ELSE TRUE END"""


def _deliverable(name: str) -> bool:
    # NUDB does not own pers_ variables. Keep SNR and provenance internal.
    return not (
        name.startswith("pers_")
        or "snr" in name.split("_")
        or name in {"nudb_dataset_id", "utd_hendelse_id"}
    )


PARENT_COLUMNS = (
    set(settings.datasets.utd_foreldres_utdnivaa.variables or []) - EVENT_COLUMNS
)
EDUCATION_COLUMNS = {
    name
    for name in BU_COLUMNS | PARENT_COLUMNS | {"mor_fnr", "far_fnr"}
    if _deliverable(name)
}


def _is_person_derive(name: str) -> bool:
    metadata = settings.variables[name]
    return (
        name not in EDUCATION_COLUMNS
        and _deliverable(name)
        and metadata.derived_join_keys == ["snr"]
        and "utd_person" in (metadata.derived_relevant_datasets or [])
    )


def _event_variable_name(name: str) -> str:
    # Recursive derivations still need event-level inputs, even when the
    # public measure is person-level or the input is excluded from delivery.
    metadata = settings.variables[name]
    relevant = metadata.derived_relevant_datasets or []
    if (
        _deliverable(name)
        and name not in EDUCATION_COLUMNS
        and (
            name in EVENT_COLUMNS
            or set(_EVENT_DATASETS).intersection(relevant)
            or _is_person_derive(name)
        )
    ):
        return MICRODATA_PREFIX + name
    return "_event_input_" + name
