"""Columns with no row in lookup_datasets.csv are dropped from the output (#206).

The first test checks Whisp's own bands and lookup rows match (one Earth Engine call, all national datasets
included). The second checks each national function's prefix (nbr_, nci_ ...) matches its row's ISO2_code, since
the image and the lookup are filtered by country separately. The third checks a user's extra columns that get
dropped are named in a warning.
"""

import logging
import re

import pandas as pd

import openforis_whisp.datasets as datasets
from openforis_whisp import reformat
from openforis_whisp.risk import lookup_gee_datasets_df as lookup


def test_every_band_has_a_lookup_row_and_every_row_a_band():
    codes = lookup["ISO2_code"].dropna().str.lower().unique().tolist()
    image = datasets.combine_datasets(national_codes=codes, include_context_bands=False)
    bands = set(image.bandNames().getInfo())
    names = set(lookup["name"])
    rows = set(lookup.loc[lookup["theme"] != "context_and_metadata", "name"])
    assert not bands - names, f"bands with no lookup row: {sorted(bands - names)}"
    assert not rows - bands, f"lookup rows with no band: {sorted(rows - bands)}"


def test_national_function_prefix_matches_iso2_code():
    mismatches = []
    for name, func, iso2 in lookup[
        ["name", "corresponding_variable", "ISO2_code"]
    ].itertuples(index=False):
        prefix = re.match(r"n([a-z]{2})_", str(func))
        code = "" if pd.isna(iso2) else str(iso2).lower()
        if (prefix.group(1) if prefix else "") != code:
            mismatches.append((name, func, iso2))
    assert not mismatches, f"function prefix and ISO2_code differ: {mismatches}"


def test_dropped_columns_are_named_in_a_warning():
    records = []
    handler = logging.Handler()
    handler.emit = records.append
    # The whisp logger, so it shows even when concurrent or sequential runs set the reformat logger to ERROR
    reformat_logger = logging.getLogger("openforis_whisp.reformat")
    old_level = reformat_logger.level
    reformat_logger.setLevel(logging.ERROR)
    logging.getLogger("whisp").addHandler(handler)
    df = pd.DataFrame({"Area": [1.0], "mine_a": [0.3], "mine_b": [0.4]})
    try:
        for custom_bands, left_out in [
            (None, ["mine_a", "mine_b"]),
            (["mine_a"], ["mine_b"]),
            (["mine_a", "mine_b"], []),
        ]:
            records.clear()
            reformat.validate_dataframe_using_lookups_flexible(
                df, custom_bands=custom_bands
            )
            warned = [
                r.getMessage()
                for r in records
                if "left out of the results" in r.getMessage()
            ]
            assert warned == (
                [reformat._LEFT_OUT_MSG.format(left_out)] if left_out else []
            )
    finally:
        logging.getLogger("whisp").removeHandler(handler)
        reformat_logger.setLevel(old_level)
