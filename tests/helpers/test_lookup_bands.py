"""Every band the dataset functions make has a row in lookup_datasets.csv, and every dataset row has a band.

A band with no row is dropped from the output without a message (#206). One Earth Engine call, all national
datasets included.
"""

import openforis_whisp.datasets as datasets
from openforis_whisp.risk import lookup_gee_datasets_df as lookup


def test_every_band_has_a_lookup_row_and_every_row_a_band():
    codes = lookup["ISO2_code"].dropna().str.lower().unique().tolist()
    image = datasets.combine_datasets(national_codes=codes, include_context_bands=False)
    bands = set(image.bandNames().getInfo())
    names = set(lookup["name"])
    rows = set(lookup.loc[lookup["theme"] != "context_and_metadata", "name"])
    assert not bands - names, f"bands with no lookup row: {sorted(bands - names)}"
    assert not rows - bands, f"lookup rows with no band: {sorted(rows - bands)}"
