from typing import Any

from nudb_use.datasets.nudb_data import NudbData
from nudb_use.datasets.nudb_database import MICRODATA_PREFIX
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

    Event datasets use ``utd_hendelse_id``; ``MicroData("fnr")`` maps events to
    ``snrkat.fnr_naa``, falling back to reported FNR. Derives with join keys
    ``["snr"]`` use FNR as their identifier; without explicit join keys,
    depending only on SNR also selects FNR. These allow reported-FNR fallback
    only when their dependencies have no join/dataset metadata and the
    derive preserves input event rows. Otherwise they keep mapped FNRs only
    and log a warning.

    For person-level DATETIME measures named ``*fullfoert_dato`` or
    ``*registrert*_dato``, start and stop equal the measure date. Other
    measures retain their existing observation dates.

    Rows with a null measure are omitted; empty strings, zero, and False are
    retained.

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
                f"Unrecognized Microdata Variable: {name}!\nAvailable variables:\n\t{available}"
            )

        if attach_using_init:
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
