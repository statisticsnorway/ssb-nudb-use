from typing import Any

from nudb_use.datasets.nudb_data import NudbData
from nudb_use.datasets.nudb_database import MICRODATA_PREFIX
from nudb_use.datasets.nudb_database import show_nudb_datasets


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

    Each dataset has an identifier, a measure, utd_hendelse_dato_start and
    utd_hendelse_dato_slutt. Missing measures are omitted. FIXED measures
    have two empty DATE columns.

    * Event source columns are FIXED on utd_hendelse_id. The fnr measure
      prefers snrkat.fnr_naa and falls back to the reported FNR.
    * Variables starting with pers_ are excluded from MicroData.
    * Event derivations are FIXED on utd_hendelse_id and include only
      igang, avslutta or eksamen sources listed in derived_relevant_datasets.
    * Highest education is EVENT on current FNR from 1 October until
      the day before the next observation per SNR. Missing measures leave
      gaps. The last observation has an open end. The measure
      utd_hendelse_id_utd_hoyeste links each period to the source event
      via its utd_hendelse_id.
    * Parental education is STATUS on the child's FNR on 1 October of the
      latest education year. mor_fnr and far_fnr use current parent FNRs.
    * Other derivations are FIXED on current FNR when configured as
      relevant for utd_person with snr as their sole join key.

    Examples:
        >>> data = MicroData("vg_foerste_fullfoert_dato")  # doctest: +SKIP
        >>> data.to_csv("completion.csv")  # doctest: +SKIP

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

        microdata_name = MICRODATA_PREFIX + name
        super().__init__(microdata_name, attach_using_init, *args, **kwargs)

    def to_csv(self, path_or_buf: Any = None, **kwargs: Any) -> str | None:
        """Export CSV with a nudb_ prefix on the measure and no index by default.

        Args:
            path_or_buf: Destination file or buffer. Omit to return CSV text.
            **kwargs: Additional pandas DataFrame.to_csv arguments.

        Returns:
            str | None: CSV text if no destination is supplied, otherwise None.
        """
        variable = self.name.removeprefix(MICRODATA_PREFIX)
        kwargs.setdefault("index", False)
        data = self.df().rename(columns={variable: f"nudb_{variable}"})
        result: str | None = data.to_csv(path_or_buf, **kwargs)
        return result
