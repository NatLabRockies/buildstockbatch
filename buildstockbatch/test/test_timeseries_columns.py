"""Tests for the write-time timeseries column transforms in base.cleanup_sim_dir."""

import datetime as dt
import json
import pathlib

import pandas as pd
import pytest

from fsspec.implementations.local import LocalFileSystem

from buildstockbatch import postprocessing
from buildstockbatch.base import BuildStockBatchBase, keep_timeseries_column

SCENARIO = "LRMER_MidCase_15 - Northern Grid West"


@pytest.mark.parametrize(
    "col",
    [
        # Scenario-level Net is the one emissions variant kept per Cambium scenario
        f"Emissions: CO2e: {SCENARIO}: Net",
        # Non-electric fuel totals are the only source of out.emissions.<fuel>.total
        "Emissions: CO2e: Fuel: Propane: Total",
        "Emissions: CO2e: Fuel: Natural Gas: Total",
        # Conditioned space and the two setpoints
        "Temperature: Conditioned Space",
        "Temperature: Heating Setpoint",
        "Temperature: Cooling Setpoint",
        "Relative Humidity: Conditioned Space",
        "Humidity Ratio: Conditioned Space",
        # Everything that is not a zone or an emission
        "End Use: Natural Gas: Range/Oven",
        "Fuel Use: Electricity: Total",
        "Weather: Drybulb Temperature",
        "Load: Heating: Delivered",
        "Schedules: ceiling_fan",
        "Component Load: Heating: Walls",
        "timestamp",
    ],
)
def test_kept(col):
    assert keep_timeseries_column(col) is True


@pytest.mark.parametrize(
    "col",
    [
        # The three redundant variants of every Cambium scenario
        f"Emissions: CO2e: {SCENARIO}: Total",
        f"Emissions: CO2e: {SCENARIO}: Electricity: Net",
        f"Emissions: CO2e: {SCENARIO}: Electricity: Total",
        # The Fuel scenario's own scenario-level Total
        "Emissions: CO2e: Fuel: Total",
        # Zone conditions for anything but the conditioned space
        "Temperature: Garage",
        "Dewpoint Temperature: Garage",
        "Operative Temperature: Garage",
        "Radiant Temperature: Garage",
        "Humidity Ratio: Garage",
        "Relative Humidity: Garage",
        "Temperature: Unvented Attic",
    ],
)
def test_dropped(col):
    assert keep_timeseries_column(col) is False


def test_sixty_cambium_columns_become_fifteen():
    """The measured case: 15 scenarios x 4 variants -> 15 columns."""
    scenarios = [f"AER_MidCase_Avg_{i} - Northern Grid West" for i in range(15)]
    cols = [
        f"Emissions: CO2e: {s}: {v}"
        for s in scenarios
        for v in ("Net", "Total", "Electricity: Net", "Electricity: Total")
    ]
    assert len(cols) == 60
    assert sum(keep_timeseries_column(c) for c in cols) == 15


def _telescope_timestamp(time_col, timeutc_col):
    """The expression this replaces, from telescope/resstock.py, for an exactness check."""
    timestep = time_col.diff().iloc[1]
    sim_year = time_col.iloc[0].year
    return ((timeutc_col - dt.timedelta(hours=5) - timestep).map(lambda x: x.replace(year=sim_year)) + timestep).astype(
        "datetime64[s]"
    )


def _vectorised_timestamp(time_col, timeutc_col):
    """The replacement, as cleanup_sim_dir builds it."""
    timestep = time_col.diff().iloc[1]
    sim_year = time_col.iloc[0].year
    start = timeutc_col - pd.Timedelta(hours=5) - timestep
    behind = start.dt.year < sim_year
    if behind.any():
        start = start.mask(behind, start + pd.DateOffset(years=1))
    ahead = start.dt.year > sim_year
    if ahead.any():
        start = start.mask(ahead, start - pd.DateOffset(years=1))
    return (start + timestep).astype("datetime64[s]")


# Converting to EST moves the series off the simulation year in whichever direction the
# building's own offset dictates, so both have to round-trip. utc_offset 7 is Mountain (the
# series runs 2 h ahead of local, trailing intervals wrap to January), 4 is Atlantic (1 h
# behind, leading intervals wrap to December), 5 is Eastern (no shift at all).
@pytest.mark.parametrize("utc_offset", [7, 5, 4, 8])
@pytest.mark.parametrize("year", [2018, 2012])  # 2012 is a leap year
@pytest.mark.parametrize("freq", ["15min", "60min"])
def test_timestamp_matches_the_expression_it_replaces(year, freq, utc_offset):
    periods = (366 if year % 4 == 0 else 365) * 24 * (4 if freq == "15min" else 1)
    step = pd.Timedelta(freq)
    local = pd.Series(pd.date_range(f"{year}-01-01", periods=periods, freq=freq) + step).astype("datetime64[s]")
    utc = (local + pd.Timedelta(hours=utc_offset)).astype("datetime64[s]")

    expected = _telescope_timestamp(local, utc)
    actual = _vectorised_timestamp(local, utc)
    pd.testing.assert_series_equal(actual, expected, check_names=False)

    # Whatever the building's offset, the rotation covers exactly the canonical published range:
    # end-of-interval stamps from Jan 1 + one step, so the last is midnight of Jan 1 next year.
    # This is the set telescope's own expected_timestamps check asserts. Compare sorted, because
    # the rotation deliberately leaves the series out of order -- the wrapped rows move to the
    # other end -- and transform_partition sorts by (bldg_id, timestamp) afterwards.
    canonical = pd.Series(pd.date_range(f"{year}-01-01", periods=periods, freq=freq) + step).astype("datetime64[s]")
    pd.testing.assert_series_equal(actual.sort_values().reset_index(drop=True), canonical, check_names=False)


def test_the_wrap_is_actually_exercised_in_both_directions():
    step = pd.Timedelta("15min")
    local = pd.Series(pd.date_range("2018-01-01", periods=35040, freq="15min") + step).astype("datetime64[s]")
    west = (local + pd.Timedelta(hours=7)).astype("datetime64[s]") - pd.Timedelta(hours=5) - step
    east = (local + pd.Timedelta(hours=4)).astype("datetime64[s]") - pd.Timedelta(hours=5) - step
    assert west.iloc[-1].year == 2019, "Mountain building should spill past the end of the year"
    assert east.iloc[0].year == 2017, "Atlantic building should spill before the start of the year"


def test_the_column_superset_is_folded_from_the_per_job_lists(tmp_path):
    """The raw files are ragged, so the consumer needs the union of every job's columns."""
    fs = LocalFileSystem(auto_mkdir=True)
    ts_dir = tmp_path.as_posix()
    # A home with a garage and PV, and one with neither: different columns, same timestamp
    postprocessing.write_timeseries_columns(
        fs, ts_dir, 1, ["timestamp", "End Use: Electricity: PV: kWh", "End Use: Electricity: Cooling: kWh"]
    )
    postprocessing.write_timeseries_columns(
        fs, ts_dir, 2, ["timestamp", "End Use: Electricity: Cooling: kWh", "Temperature: Garage: F"]
    )

    superset = postprocessing.combine_timeseries_columns(fs, ts_dir)

    # timestamp leads, as it does in the files; the rest are sorted, so the order does not
    # depend on which job reported a column first
    assert superset == [
        "timestamp",
        "End Use: Electricity: Cooling: kWh",
        "End Use: Electricity: PV: kWh",
        "Temperature: Garage: F",
    ]
    with open(tmp_path / postprocessing.TIMESERIES_COLUMNS_FILE) as f:
        assert json.load(f) == superset


def test_folding_no_column_lists_is_an_error(tmp_path):
    """Silently publishing an empty superset would reindex every building to nothing."""
    with pytest.raises(ValueError, match="No per-job timeseries column lists"):
        postprocessing.combine_timeseries_columns(LocalFileSystem(auto_mkdir=True), tmp_path.as_posix())


def _write_timeseries_csv(tmp_path, building_id):
    sim_dir = tmp_path / "up00" / f"bldg{building_id:07d}"
    (sim_dir / "run").mkdir(parents=True)
    csv_path = sim_dir / "run" / "results_timeseries.csv"
    times = pd.date_range("2018-01-01 00:15", periods=4, freq="15min")
    rows = pd.DataFrame(
        {
            "Time": times,
            "TimeDST": times,
            "TimeUTC": times + dt.timedelta(hours=5),
            "End Use: Electricity: Cooling": [1.0, 2.0, 3.0, 4.0],
        }
    )
    units = pd.DataFrame([{"Time": "", "TimeDST": "", "TimeUTC": "", "End Use: Electricity: Cooling": "kWh"}])
    pd.concat([units, rows.astype(str)]).to_csv(csv_path, index=False)
    return sim_dir, csv_path


def test_cleanup_sim_dir_removes_the_csv_it_converted(tmp_path):
    """The parquet holds everything the CSV did, and the CSV is the biggest thing a simulation leaves.

    Keeping it costs 42 MB of text per simulation on the cluster filesystem -- 86% of one job's
    tarball in the raw_ts_test_1k run -- for data already in a 7.6 MB parquet.
    """
    sim_dir, csv_path = _write_timeseries_csv(tmp_path, 7)

    ts_dir = (tmp_path / "out").as_posix()
    columns = BuildStockBatchBase.cleanup_sim_dir(
        sim_dir.as_posix(), LocalFileSystem(auto_mkdir=True), ts_dir, 0, 7, key_buckets=0
    )

    assert "End Use: Electricity: Cooling: kWh" in columns
    written = pathlib.Path(ts_dir) / "up00" / "bldg0000007.parquet"
    assert written.is_file()
    assert pd.read_parquet(written).shape == (4, 2)
    assert not csv_path.exists()


def test_cleanup_sim_dir_keeps_the_csv_when_asked(tmp_path):
    """The local runner keeps it: ResStock's CI reads the raw CSV, which has columns the parquet drops."""
    sim_dir, csv_path = _write_timeseries_csv(tmp_path, 9)

    ts_dir = (tmp_path / "out").as_posix()
    BuildStockBatchBase.cleanup_sim_dir(
        sim_dir.as_posix(), LocalFileSystem(auto_mkdir=True), ts_dir, 0, 9, keep_timeseries_csv=True
    )

    assert (pathlib.Path(ts_dir) / "up00" / "bldg0000009.parquet").is_file()
    assert csv_path.is_file()


def test_cleanup_sim_dir_keeps_a_csv_it_could_not_convert(tmp_path):
    """A simulation with no timeseries has nothing to delete and nothing to write."""
    sim_dir = tmp_path / "up00" / "bldg0000008"
    (sim_dir / "run").mkdir(parents=True)

    columns = BuildStockBatchBase.cleanup_sim_dir(
        sim_dir.as_posix(), LocalFileSystem(auto_mkdir=True), (tmp_path / "out").as_posix(), 0, 8, key_buckets=0
    )

    assert columns is None
