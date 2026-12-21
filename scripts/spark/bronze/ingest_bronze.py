"""CLI entrypoint for Bronze layer ingestion jobs."""

import argparse

from bronze.evn import main as ingest_evn
from bronze.hydro import main as ingest_hydro
from bronze.nsmo_load import main as ingest_nsmo_load
from bronze.nsmo_power import main as ingest_nsmo_power
from bronze.open_meteo import main as ingest_open_meteo

INGESTIONS = {
    "evn": ingest_evn,
    "evn_hydro": ingest_hydro,
    "open_meteo": ingest_open_meteo,
    "nsmo_load": ingest_nsmo_load,
    "nsmo_power": ingest_nsmo_power,
}


def _clean_date_arg(value: str | None) -> str | None:
    return None if value in (None, "", "None") else value


def main() -> None:
    """Execute the bronze ingestion pipeline for a specific dataset."""
    parser = argparse.ArgumentParser()
    parser.add_argument("dataset", choices=INGESTIONS)
    parser.add_argument("--run-mode", choices=["incremental", "backfill"], default="incremental")
    parser.add_argument("--start-date", default=None)
    parser.add_argument("--end-date", default=None)
    args = parser.parse_args()

    INGESTIONS[args.dataset](
        run_mode=args.run_mode,
        start_date=_clean_date_arg(args.start_date),
        end_date=_clean_date_arg(args.end_date),
    )


if __name__ == "__main__":
    main()
