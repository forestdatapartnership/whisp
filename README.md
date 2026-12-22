  whisp
  =====
  [![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
  [![Data Protection Policy](https://img.shields.io/badge/Data_Protection_and_Privacy-FAO-lightblue.svg)](https://www.fao.org/contact-us/data-protection-and-privacy/en/)
  [![DOI](https://img.shields.io/badge/DOI-10.4060%2Fcd0957en-brightgreen.svg)](https://doi.org/10.4060/cd0957en)
  [![Whisp App uses version](https://img.shields.io/badge/dynamic/json?url=https%3A%2F%2Fwhisp.openforis.org%2Fapi%2Fconfig&query=%24.openforisWhispVersion&label=Whisp%20App%20uses%20version&color=blue)](https://whisp.openforis.org/api/config)
  [![Newest published version](https://img.shields.io/pypi/v/openforis-whisp?include_prereleases&label=newest%20published%20version)](https://pypi.org/project/openforis-whisp/)
  [![Development version on GitHub](https://img.shields.io/badge/dynamic/toml?url=https%3A%2F%2Fraw.githubusercontent.com%2Fforestdatapartnership%2Fwhisp%2Fmain%2Fpyproject.toml&query=%24.tool.poetry.version&label=development%20version%20on%20GitHub&color=orange)](https://github.com/forestdatapartnership/whisp)


  ![Whisp_OpenForis_Banner_Github](https://github.com/user-attachments/assets/84f002fe-1848-46a1-814d-3949c22728cb)

  > **Does this page match the Whisp App?** <a name="whisp_version"></a> On GitHub, this page describes the development version of Whisp, which can be newer than the version the Whisp App and its programming interface (API) use. So the decision trees below may show rules the App does not apply yet. The App and API report the version they use at [whisp.openforis.org/api/config](https://whisp.openforis.org/api/config) (the number after `openforisWhispVersion`). It is normally the newest published version, but not always. Each published version has its own page on [PyPI](https://pypi.org/project/openforis-whisp/#history): read the one with that number for the rules the App applies.
  >
  > Developers: to match or build on a published version, use its [tag](https://github.com/forestdatapartnership/whisp/tags) or, from 3.0.0a25, its `release/v<version>` branch, whose notebooks install that version.

  ## Convergence of Evidence <a name="whisp_coe"></a>
  ***Whisp*** stands for "***Wh****at* ***is*** *in that* ***p****lot*"?

  Numerous publicly available Earth Observation maps provide data on tree cover, land use, and forest disturbances. However, these maps often differ from one another because they use various definitions and classification systems. As a result, no single map can provide a complete picture of any specific area. To address this issue, the [Forest Data Partnership (FDaP)](https://www.forestdatapartnership.org) and the [AIM4Forests Programme](https://www.fao.org/in-action/aim4forests/en/) advocate for the **Convergence of Evidence** approach.

  The Forest Data Partnership promotes this approach for forest and commodities monitoring, assuming that
  - no single source of geospatial data can tell the whole story around any given plot of land;
  - all the existing, published and available datasets contribute to telling that story.
  <br><br>


  ## Contents
  - [Whisp pathways](#whisp_pathways)
  - [Whisp datasets](#whisp_datasets)
  - [Whisp notebooks](#whisp_notebooks)
  - [Add data layers](#whisp_add_data)
  - [Contribute to the code](#whisp_contribute)
  - [Code of conduct](#whisp_conduct)
  - [Feedback](#whisp_feedback)

  <br>

  ## Whisp pathways <a name="whisp_pathways"></a>
  ***Whisp*** can currently be used directly or implemented in your own code through three different pathways:


  1. The [Whisp App](https://whisp.openforis.org/) has a simple interface for submitting plots, and its [API](https://whisp.openforis.org/api/docs) lets other software do the same. It handles up to 10,000 geometries per job ([current limits](https://whisp.openforis.org/api/config)) and needs no [Google Earth Engine](https://earthengine.google.com/) account, though the API can run on your own if you have one. API use is governed by the [Terms of Service](https://www.openforis.org/whisp-terms/). The code for the App and API is in a separate repository, [whisp-app](https://github.com/forestdatapartnership/whisp-app).

  2. [Whisp in Earthmap](https://whisp.earthmap.org/?aoi=WHISP&boundary=plot1&layers=%7B%22CocoaETH%22%3A%7B%22opacity%22%3A1%7D%2C%22JRCForestMask%22%3A%7B%22opacity%22%3A1%7D%2C%22planet_rgb%22%3A%7B%22opacity%22%3A1%2C%22date%22%3A%222020-12%22%7D%7D&map=%7B%22center%22%3A%7B%22lat%22%3A7%2C%22lng%22%3A4%7D%2C%22zoom%22%3A3%2C%22mapType%22%3A%22satellite%22%7D&statisticsOpen=true) supports the visualization of geometries on actual maps with the possibility to toggle different relevant map products around tree cover, commodities and deforestation. It is practical for demonstration purposes and spot checks of single geometries but not recommended for larger datasets.

  3. The [Whisp python package](https://pypi.org/project/openforis-whisp/) is the code in this repository. It runs the analysis behind the Whisp App and API, described below, and can be used directly for datasets of any size, especially those with more than 10,000 geometries, or for [adding your own data layers](#whisp_add_data). The [Colab Notebook](https://github.com/forestdatapartnership/whisp/blob/main/notebooks/Colab_whisp_geojson_to_csv.ipynb) shows an example with a geojson input, and [Whisp notebooks](#whisp_notebooks) has further options.

  Other tools build on Whisp, such as the [QGIS plugin](https://plugins.qgis.org/plugins/whisp_plugin/), the [Open Foris Ground](https://www.openforis.org/ground/) mobile app and [dashboard templates](https://github.com/forestdatapartnership/whisp-dashboards); see the [Open Foris Whisp page](https://www.openforis.org/solutions/whisp/) for the full set.

  To prepare or check plot files before running Whisp (for example converting spreadsheets, KML or shapefiles to GeoJSON, fixing geometries or removing duplicates), free browser tools such as [GeoRoots](https://georoots.eu/) can help.

  Whisp is open source under the MIT License, which allows commercial use. Data layers come from third-party providers with their own terms (see the [layers description](https://github.com/forestdatapartnership/whisp/blob/main/layers_description.md)).


  ## Whisp datasets <a name="whisp_datasets"></a>
  ***Whisp***  implements the convergence of evidence approach by providing a transparent and public processing flow. For each plot it answers the questions below from groups of datasets (the full current [list of datasets used in Whisp is here](https://github.com/forestdatapartnership/whisp/blob/main/layers_description.md)); each answer is an indicator column in the output.

  ### Whisp risk assessment <a name="whisp_risk"></a>

  The core of Whisp is the statistics table. The decision trees below are included as examples of how to read it to estimate deforestation risk, and you are free to build your own. If the table holds the information you need, this can be done in a spreadsheet such as Excel or with simple code; the python package also lets you [add your own data](#whisp_add_data). Further options for this in the Whisp App and API are planned for 2027.

  For all commodities:

  1) Was there tree cover in 2020? (`Ind_01_treecover`)
  2) Were there commodities or other agricultural uses in 2020? (`Ind_02_commodities`)
  3) Were there disturbances (degradation or deforestation) until 2020-12-31? (`Ind_03_disturbance_before_2020`, perennial crops only)
  4) Were there disturbances from 2021-01-01 onward? (`Ind_04_disturbance_after_2020`)

  And for timber (wood), comparing 2020 with each map's latest year (2024 or 2025 at present):

  5) Was there primary forest in 2020? (`Ind_05_primary_2020`)
  6) Was there naturally regenerating forest in 2020? (`Ind_06_nat_reg_forest_2020`)
  7) Was there planted forest in 2020? (`Ind_14_planted_forest_2020`)
  8) Was there plantation forest in 2020? (`Ind_16_plantation_forest_2020`)
  9) Was there other land in 2020, e.g. built-up, water or mines? (`Ind_12_other_land_2020`)
  10) Was there cropland in 2020? (`Ind_15_cropland_2020`)
  11) Did agriculture expand after 2020? (`Ind_10_agri_after_2020`)
  12) Was primary or naturally regenerating forest converted into plantation forest after 2020? (`Ind_17_plantation_forest_gain_after_2020`)
  13) Did the plot become other land (e.g. built-up or water; in Brazil also mining) after 2020? (`Ind_13_other_land_gain_after_2020`)

  The output also keeps four older columns, `Ind_07_planted_plantations_2020`, `Ind_08_planted_plantations_after_2020`, `Ind_09_treecover_after_2020` and `Ind_11_logging_concession_before_2020` for existing users; these are not used by any decision tree.

  A question is answered "yes" for a plot when any one of its datasets covers more than a set share of the plot area. The default is 10%.

  A "yes" reports what the maps show, and maps can be wrong. Question 1 uses only the forest maps among the tree cover datasets, and these can still take tree crops or agroforestry for forest, which is why questions 2 and 3 follow.

  Five indicators have a higher default of 50%, since a "yes" to these leads to a low risk outcome: `Ind_02_commodities`, `Ind_03_disturbance_before_2020`, `Ind_12_other_land_2020`, `Ind_13_other_land_gain_after_2020` and `Ind_15_cropland_2020`.

  For point locations any non-zero value counts. To change a threshold in python, use the `ind_N_pcent_threshold` arguments of `whisp_risk` (N is the number in the indicator name, e.g. `ind_2_pcent_threshold`).

  Whisp outputs multiple statistical columns with disaggregated data from the input datasets, followed by aggregated indicator columns, and the final risk assessment columns.
    All output columns from Whisp are described in the [result fields reference](https://whisp.openforis.org/docs/reference/result-fields).

  Occasionally a dataset can't be read from Earth Engine (an asset has moved or gone empty). Rather than failing the whole run, Whisp skips it and records its name in the `whisp_processing_metadata` column, under `unavailable_datasets`. If a skipped dataset is one the risk assessment uses, `whisp_risk` warns and also lists it under `risk_inputs_unavailable` in the same column, meaning the risk columns were worked out without that dataset.

The **relevant risk assessment column depends on the commodity** in question:

<table>
  <tr>
    <th>Commodity</th>
    <th>Risk Assessment Column</th>
    <th>Description</th>
  </tr>
  <tr>
    <td>Coffee</td>
    <td rowspan="4"><code>risk_pcrop</code></td>
    <td rowspan="4">Perennial crop deforestation risk</td>
  </tr>
  <tr><td>Cocoa</td></tr>
  <tr><td>Rubber</td></tr>
  <tr><td>Oil palm</td></tr>
  <tr>
    <td>Soy</td>
    <td><code>risk_acrop</code></td>
    <td>Annual crop deforestation risk</td>
  </tr>
  <tr>
    <td>Cattle</td>
    <td><code>risk_cattle</code></td>
    <td>Cattle-driven deforestation risk (coming soon)</td>
  </tr>
  <tr>
    <td>Timber</td>
    <td><code>risk_timber</code></td>
    <td>Timber deforestation and degradation risk</td>
  </tr>
</table>

Each risk column holds one of the values `low`, `high` or `more_info_needed` (shown as "Low", "High" and "More info needed" in the Whisp App).

  **Note:** each box on the left of a diagram is one indicator and names its main datasets; the [layers description](https://github.com/forestdatapartnership/whisp/blob/main/layers_description.md) lists them all.

  *The decision tree for **Perennial Crops**:*

  > On GitHub, this diagram shows the development version and may include rules the Whisp App does not apply yet. The App and API currently use version ![version the Whisp App uses](https://img.shields.io/badge/dynamic/json?url=https%3A%2F%2Fwhisp.openforis.org%2Fapi%2Fconfig&query=%24.openforisWhispVersion&label=version&color=blue). See [does this page match the Whisp App?](#whisp_version)

  [![Perennial crop decision tree](https://raw.githubusercontent.com/forestdatapartnership/whisp/main/docs/images/decision_tree_perennial_crops_2026_12_17.png)](https://raw.githubusercontent.com/forestdatapartnership/whisp/main/docs/images/decision_tree_perennial_crops_2026_12_17.png)

  For perennial crops, Whisp assesses a deforestation risk for a plot of land based on the datasets for questions 1–4 on the presence of tree cover, agricultural use, and disturbances before and after 2020. The end-of-2020 date is used as the cutoff for regulatory frameworks such as the EU Deforestation Regulation (EUDR).

  If no tree cover dataset indicates any tree cover for a plot by the end of 2020, **Whisp will categorize the deforestation risk as low.**

  If one or more tree cover datasets indicate tree cover on a plot by the end of 2020, but a commodity dataset indicates agricultural use by the end of 2020, **Whisp will categorize the deforestation risk as low.**

  If one or more tree cover datasets indicate tree cover on a plot by the end of 2020, no commodity datasets indicate agricultural use, but a disturbance dataset indicates disturbances before the end of 2020, **Whisp will categorize the deforestation risk as <u>low</u>.** This approach accounts for the characteristics of some perennial crops, which can be established under significant canopy cover (e.g. coffee, cocoa); disturbances prior to 2020 are interpreted as potential evidence of crop establishment before the end of 2020, and thus not considered high risk. The exception is where a disturbance after 2020-12-31 is also reported: a plot disturbed on both sides of the cut-off date may have regrown and been cleared again, so the **Whisp output will be "More info needed".**

  Now, if the datasets for questions 1–3 indicate that there was tree cover, but no agriculture and no disturbances before or by the end of 2020, the decision tree checks whether degradation or deforestation have been reported in a disturbance dataset after 2020-12-31. If they have, **Whisp will categorize the deforestation risk as <u>high</u>.** <br>
  However, under the same circumstances but with <u>no</u> disturbances reported after 2020-12-31 there is insufficient evidence and the **Whisp output will be "More info needed".** Such can be the case for, e.g., cocoa or coffee grown under the shade of tree cover or agroforestry.


  *The decision tree for **Annual Crops**:*

  > On GitHub, this diagram shows the development version and may include rules the Whisp App does not apply yet. The App and API currently use version ![version the Whisp App uses](https://img.shields.io/badge/dynamic/json?url=https%3A%2F%2Fwhisp.openforis.org%2Fapi%2Fconfig&query=%24.openforisWhispVersion&label=version&color=blue). See [does this page match the Whisp App?](#whisp_version)

  [![Annual crop decision tree](https://raw.githubusercontent.com/forestdatapartnership/whisp/main/docs/images/decision_tree_annual_crops_2026_12_21.png)](https://raw.githubusercontent.com/forestdatapartnership/whisp/main/docs/images/decision_tree_annual_crops_2026_12_21.png)

  For annual crops, Whisp applies the same decision tree without question 3: disturbances before 2020-12-31 are not considered, since annual crops are not typically established under significant canopy cover. A plot with tree cover and no commodity in 2020 therefore goes straight to the disturbances after 2020-12-31: if any are reported, **Whisp will categorize the deforestation risk as high**; if none, the **Whisp output will be "More info needed"**.

  *The decision tree for **Timber** (click the image for full size):*

  > On GitHub, this diagram shows the development version and may include rules the Whisp App does not apply yet. The App and API currently use version ![version the Whisp App uses](https://img.shields.io/badge/dynamic/json?url=https%3A%2F%2Fwhisp.openforis.org%2Fapi%2Fconfig&query=%24.openforisWhispVersion&label=version&color=blue). See [does this page match the Whisp App?](#whisp_version)

  [![Timber decision tree](https://raw.githubusercontent.com/forestdatapartnership/whisp/main/docs/images/decision_tree_timber_2026_12_17.png)](https://raw.githubusercontent.com/forestdatapartnership/whisp/main/docs/images/decision_tree_timber_2026_12_17.png)

  For timber, Whisp also assesses **degradation risk**: primary or naturally regenerating forest converted into plantation forest (tree crops such as oil palm and rubber count as agriculture, not plantation forest). The first question, "Tree cover in 2020?", is the same as for crops (`Ind_01_treecover`); only plots where it says yes (the forest maps show forest in 2020) get the forest type questions. Each change after 2020 is measured within one dataset.

  - Not forest in 2020: other land or agriculture in 2020 gives **low**; otherwise **more info needed**.
  - Forest in 2020 and agriculture after 2020: **high** (deforestation). The exception is a plot with plantation forest in 2020, which gives **more info needed**: plantation forest is cut and replanted as normal practice (a timber harvest), and the maps can read the bare ground as cropland or pasture until the new trees grow. This applies wherever plantation forest covers more than 10% of the plot, also next to another forest type.
  - Forest in 2020 and no agriculture after 2020: the forest type in 2020 decides. A plot mapped as two types takes the first in this order:
    - Primary forest: converted into plantation forest gives **high** (degradation); became other land gives **low**; disturbance after 2020 gives **more info needed**; otherwise **low**.
    - Naturally regenerating or planted forest: converted into plantation forest gives **high**; otherwise **low**.
    - Plantation forest: **low**.
    - No forest type mapped: **more info needed**.

  The decision trees are defined in [risk.py](https://github.com/forestdatapartnership/whisp/blob/main/src/openforis_whisp/risk.py) (`DECISION_TREES`; the timber one is `TIMBER_ROOT_TREE`). `openforis_whisp.decision_tree_recipe()` returns each one as data (the questions, the columns each uses, the end points, and each indicator's default threshold and datasets), for anyone rebuilding or displaying a decision tree.

  The decision trees will change over time as data and methods improve, and indicator and risk columns may change too: new columns are added alongside the old ones, which are kept for a while and flagged as deprecated before they are removed. The [release notes](https://github.com/forestdatapartnership/whisp/releases) list what changed in each version.



  ## Run Whisp python package from a notebook <a name="whisp_notebooks"></a>

  For most users we suggest using the Whisp App to process their plot data. But for some, using the python package directly will fit their workflow.

  An example of the package functionality can be seen in this [Colab Notebook](https://github.com/forestdatapartnership/whisp/blob/main/notebooks/Colab_whisp_geojson_to_csv.ipynb)

  For running locally on your machine (or in Sepal), see: [whisp_geojson_to_csv.ipynb](https://github.com/forestdatapartnership/whisp/blob/main/notebooks/whisp_geojson_to_csv.ipynb) or if datasets are very large (e.g., >100,000 features), you could also try [whisp_ee_asset_to_drive.ipynb](https://github.com/forestdatapartnership/whisp/blob/main/notebooks/whisp_ee_asset_to_drive.ipynb).

  ### Requirements for running the package <a name="whisp_requirements"></a>

  - A Google Earth Engine (GEE) account.
  - A registered cloud GEE project (see [Earth Engine access](https://developers.google.com/earth-engine/guides/access)).
  - Some experience in Python or a similar language.


  ### Python package installation

  The Whisp package is on [PyPI](https://pypi.org/project/openforis-whisp/) (changes in the [release notes](https://github.com/forestdatapartnership/whisp/releases)). Install it with:

  ```
  pip install --pre openforis-whisp
  ```

  To install a given version: `pip install openforis-whisp==3.0.0a25`. Results can still differ from an earlier run, as some datasets are updated over time.

  More info on Whisp can be found [here](https://openknowledge.fao.org/items/e9284dc7-4b19-4f9c-b3e1-e6c142585865)



## How to add data layers to Whisp <a name="whisp_add_data"></a>

There are two main approaches:

1) Request that a layer be incorporated into the core Whisp inputs, or

2) Add your own data directly to complement the core datasets.

### Requesting a layer addition

If you think a particular dataset has wide applicability for Whisp users, you can request it be added to the main Whisp repository by logging it as an issue in GitHub [here](https://github.com/forestdatapartnership/whisp/issues/).

Before submitting a request, consider the following:

- Is the resolution high enough for plot-level analysis? (e.g., 30m or 10m resolution)

- Is there an indication of data quality? (e.g., accuracy assessment detailed in a scientific publication)

- Is there relevant metadata available?

### Adding your own data directly

The python notebooks allow the user to add custom data layers. You can edit the Prepare inputs section to do this in the [Colab Notebook](https://github.com/forestdatapartnership/whisp/blob/main/notebooks/Colab_whisp_geojson_to_csv.ipynb).
To add your own data directly you will need some coding experience as well as familiarity with Google Earth Engine.


## Contributing <a name="whisp_contribute"></a>

Contributions are welcome!
- Fork the repo and open pull requests against `main`; release branches stay as released.
- For anything beyond a small fix (a typo, a broken link, a clear bug), consider opening an issue first. A short exchange can save time on both sides, even with AI.
- For adding new datasets to the codebase and for project-specific coding standards see [AGENTS.md](AGENTS.md)

### Developer setup <a name="whisp_dev_setup"></a>

You need a Google Earth Engine account and a registered cloud project (see [requirements](#whisp_requirements)). Then:

```
git clone https://github.com/forestdatapartnership/whisp.git
cd whisp
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -e .
pip install pytest pre-commit
cp .env.template .env            # then set PROJECT to your Earth Engine cloud project
earthengine authenticate         # one-off browser sign-in
pre-commit install
pytest
```

Notes:
- `.env` is gitignored. Keep any keys or project names there or in environment variables, never in tracked files or notebook outputs.
- The tests run real Earth Engine computations on a small fixture (about 50 plots), so they need the credentials and project above and take around a minute. The same tests run as a pre-commit hook on every commit.
- If you want the tests to sign you out of Earth Engine afterwards (so every run starts with a fresh browser sign-in and no credentials stay on disk), set `WHISP_CLEAR_EE_CREDS=1` in `.env`. Off by default.
- Formatting is done by the pinned `black` pre-commit hook; let it reformat your files rather than running a different `black` version by hand.

## Code of Conduct <a name="whisp_conduct"></a>

**Purpose**
We are dedicated to maintaining a safe and respectful environment for all users. Harassment or abusive behavior will not be tolerated. <br>

**Scope**
This Code applies to all interactions on the repository and on the app.

**Expectations** <br>
*- Respect others:* Treat all contributors and users with courtesy and kindness. <br>
*- Constructive communication:* Engage respectfully, even in disagreements. <br>
*- Protect privacy:* Do not share personal information without consent.

**Prohibited Conduct** <br>
*- Harassment:* Unwanted or abusive communication, stalking, threats, or bullying.<br>
*- Discrimination:* Any form of hate speech or exclusion based on race, gender, orientation, or other identities.<br>
*- Inappropriate Content:* Posting offensive, harmful, or explicit material.

**Reporting** <br>
Users can report violations of this Code of Conduct confidentially by contacting the Open Foris team at
[open-foris@fao.org](mailto:open-foris@fao.org).


## Feedback <a name="whisp_feedback"></a>
- For issues or feature requests [open a GitHub issue](https://github.com/forestdatapartnership/whisp/issues).
- For general questions, feedback or support, see the [Whisp FAQs](https://www.openforis.org/whisp-faqs/), ask on the [Open Foris forum](https://openforis.support/tags/whisp/) or email [open-foris@fao.org](mailto:open-foris@fao.org).
