from typing import Any

from nudb_use.datasets.microdata_variables.derive_variables import DERIVE_VARIABLES
from nudb_use.datasets.microdata_variables.selection import EDUCATION_COLUMNS
from nudb_use.datasets.microdata_variables.selection import MICRODATA_PREFIX
from nudb_use.datasets.microdata_variables.selection import _is_person_derive
from nudb_use.datasets.microdata_variables.selection import _nonmissing_measure
from nudb_use.datasets.nudb_data import NudbData
from nudb_use.datasets.nudb_database import show_nudb_datasets
from nudb_use.datasets.utils import _EVENT_DATASETS


def show_available_microdata_variables() -> list[str]:
    """Get available Microdata variables.

    Returns:
        list[str]: A list with variable names.
    """
    datasets = show_nudb_datasets(show_private=True)

    return [
        dataset.removeprefix(MICRODATA_PREFIX)
        for dataset in datasets
        if dataset.startswith(MICRODATA_PREFIX)
    ]


class MicroData(NudbData):
    """Lazy representation of a Microdata variable as an NUDB dataset.

    The fnr measure and person identifiers use the current FNR from snrkat.
    Highest education uses FNR and periods starting on 1 October. The
    measure utd_hendelse_id_utd_hoeyeste links each period to its event.
    Parental education uses the child's FNR and a common snapshot date.
    FIXED person derivations have one value per current FNR. Conflicting
    values raise ValueError. START and STOP use YYYY-MM-DD strings.
    Missing dates, including both dates for FIXED measures, are empty strings.
    Rows with a null or floating-point NaN measure are omitted. Zero,
    False and empty strings are retained.
    Use df() or sql() for the filtered result. Querying the DuckDB alias
    directly can include missing measures retained for downstream derivations.

    Args:
        name: Name of the microdata variable.
        attach_using_init: Whether to attach the dataset during initialization.
        *args: Unnamed arguments passed on to the dataset generator.
        **kwargs: Named arguments passed on to the dataset generator.

    Raises:
        ValueError: If the variable name isn't recognized or a source has missing event IDs.
    """

    def __init__(
        self, name: str, attach_using_init: bool = True, *args: Any, **kwargs: Any
    ) -> None:

        available = show_available_microdata_variables()

        if name not in available:
            raise ValueError(
                f"Unrecognized Microdata Variable!\nAvailable variables:\n\t{available}"
            )

        if attach_using_init and name not in EDUCATION_COLUMNS:
            for source in _EVENT_DATASETS:
                dataset = NudbData(source)
                missing = dataset.execute(
                    f"SELECT 1 FROM {dataset.alias} WHERE utd_hendelse_id IS NULL LIMIT 1"
                ).fetchone()
                if missing is not None:
                    raise ValueError(
                        f"MicroData requires non-null utd_hendelse_id values. "
                        f"Dataset '{source}' contains NULL event IDs."
                    )

        microdata_name = MICRODATA_PREFIX + name
        super().__init__(microdata_name, attach_using_init, *args, **kwargs)

    def _query_source(self) -> str:
        # Recursive derives read the event table directly. Filter before any
        # user-supplied projection, join or WHERE clause on the public measure.
        name = self.name.removeprefix(MICRODATA_PREFIX)
        if (
            name in DERIVE_VARIABLES
            and name not in EDUCATION_COLUMNS
            and not _is_person_derive(name)
        ):
            source = f"(SELECT * FROM {self.alias} WHERE {_nonmissing_measure(name)})"
            return source if self._as else f"{source} AS {self.alias}"
        return self.alias
