.. _basin3dplugins:

Data Sources Plugins
********************************

  | :ref:`USGS Daily and Continuous Water Data <usgs_plugin>`
  | :ref:`EPA Water Quality eXchange (WQX) <epa_plugin>`
  | :ref:`ESS-DIVE Hydrologic Monitoring Reporting Format (RF) <essdive_plugin>`
  | :ref:`Atmospheric Radiation Measurement (ARM) <arm_plugin>`
  | :ref:`AmeriFlux FLUXNET <ameriflux_plugin>`

.. _usgs_plugin:

USGS Daily and Continuous Values
-----------------------------------
`USGS Water Data <https://api.waterdata.usgs.gov/>`_ via the `USGS Water Data APIs <https://api.waterdata.usgs.gov/ogcapi/v0/>`_.

**Data Usage** https://waterdata.usgs.gov/citation/


Section 1: Data Source Configuration
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
USGS Water Data APIs are rate limited. It is recommended to obtain a free API Key (see details `here <https://api.waterdata.usgs.gov/docs/ogcapi/keys/>`_).
See Section 2 below for configuring your personal API Key for use with BASIN-3D.

Data are publicly available and accessed via the following USGS Water Data APIs (see `documentation <https://api.waterdata.usgs.gov/ogcapi/v0/openapi?f=html>`_ for details):
  | hydrologic-unit-codes (HUC)
  | monitoring-locations
  | time-series-metadata
  | daily
  | continuous

The USGS Water Data APIs also utilize pagination for requests with large results. BASIN-3D default configuration should handle most requests. If you receive error messages, you can configure a custom request page limit. See Section 2 below.


Section 2: Using the USGS plugin in BASIN-3D
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

1. Install basin3d using the instructions in the :doc:`/getting_started`.

2. (Recommended) Configure your personal USGS API Key by setting it as an environmental variable. If you have already launched python (in step one), quit it.

.. code-block::

    $ export USGS_API_KEY=<replace_with_your_key>
    $ python

3. Import the USGS plugin:

>>> from basin3d.plugins import usgs

4. Register the plugin (and any other you have imported):

>>> from basin3d import synthesis
>>> synthesizer = synthesis.register()

5. Find the available monitoring feature IDs (aka location identifiers). Note: Monitoring feature IDs can be specified as monitoring_features in data requests.

   The following USGS HUC codes are mapped to the indicated BASIN-3D :class:`basin3d.core.schema.enum.FeatureTypeEnum` vocabulary.

   =============== === =====================
   USGS HUC code       BASIN-3D Feature Type
   --------------- --- ---------------------
   2-digit         >>  REGION
   --------------- --- ---------------------
   4-digit         >>  SUBREGION
   --------------- --- ---------------------
   6-digit         >>  BASIN
   --------------- --- ---------------------
   8-digit         >>  SUBBASIN
   =============== === =====================

   See Section 3: Locations Considerations below for additional details.

Option 1: Specify a `USGS HUC <https://water.usgs.gov/themes/hydrologic-units/>`_ 2, 4, 6, 8-digit code in the parent_feature argument and the desired feature_type. Prefix the HUC identifier with "USGS-". For example, to find the USGS station locations in the USGS huc 14020001:

.. code-block::

    >>> monitoring_features = synthesizer.monitoring_features(parent_feature=['USGS-14020001'], feature_type='POINT')
    >>> for monitoring_feature in monitoring_features:
    >>>     print(f'{monitoring_feature.id} --- {monitoring_feature.name}')
    USGS-09106800 --- TAYLOR RIVER ABOVE TRAIL CREEK NR TAYLOR PARK, CO
    USGS-09107000 --- TAYLOR RIVER AT TAYLOR PARK, CO.
    USGS-09107500 --- TEXAS CREEK AT TAYLOR PARK, CO
    ...

Option 2: Specify one or more USGS HUC codes, prefixed by "USGS-", and / or sets of bounding box coordinates (WGS84: western longitude, southern latitude, eastern longitude, northern latitude) in the monitoring_feature argument, and the feature_type.

.. code-block::

    >>> monitoring_features = synthesizer.monitoring_features(monitoring_feature=['USGS-13010000', 'USGS-385508107021201', (-106.7, 38.9, -106.5, 39.0)], feature_type='POINT')
    >>> for monitoring_feature in monitoring_features:
    >>>     print(f'{monitoring_feature.id} --- {monitoring_feature.name}')
    USGS-13010000 --- SNAKE RIVER AT S BOUNDARY OF YELLOWSTONE NATL PARK
    USGS-385508107021201 --- SLATE RIVER ABV O-B-J CREEK (SR2) NR CRESTED BUTTE
    USGS-09106800 --- TAYLOR RIVER ABOVE TRAIL CREEK NR TAYLOR PARK, CO

Option 3: Specify a feature_type. For example, to find the USGS REGIONs (2-digit huc codes):

*Note: this option does not support POINT feature type.*

.. code-block::

    >>> monitoring_features = synthesizer.monitoring_features(feature_type='REGION')
    >>> for monitoring_feature in monitoring_features:
    >>>     print(f'{monitoring_feature.id} --- {monitoring_feature.name}')
    USGS-01 --- New England: Nope; Nope
    USGS-02 --- Mid Atlantic: Nope; Nope
    USGS-03 --- South Atlantic-Gulf
    ...

6. Request time series data. Query argument aggregation_duration supports "NONE" (Continuous) or "DAY" (Daily). USGS monitoring location, huc names, or bounding boxes can be specified. See Section 4 below for full vocabulary mapping details.

*Note: Only region, subregion, and basin HUC names are supported in the BASIN-3D monitoring_feature query parameter.*

.. code-block::

    >>> measurement_timeseries_tvp_observations = synthesizer.measurement_timeseries_tvp_observations(monitoring_feature=['USGS-09110990', 'USGS-09107500'],observed_property=['RDC','WT'],start_date='2019-10-01',end_date='2019-10-30',aggregation_duration='DAY')
    >>> for m in measurement_timeseries_tvp_observations:
    ...    result_length = len(m.result.value)
    ...    print(f"{m.feature_of_interest.id} --- {m.observed_property.get_basin3d_vocab()} --- time series length: {result_length}")
    feature_of_interest: USGS-09107500 --- observed_property: RDC --- time series length: 0
    feature_of_interest: USGS-09110990 --- observed_property: RDC --- time series length: 30
    WARNING * basin3d.core.synthesis USGS.MeasurementTimeseriesTVPObservation - 09107500 had no valid data values for 00060 that match the query.

7. Synthesized data should be cited following the USGS data use policies. See **Data Usage** above.

8. (Optional) Configure a custom request page limit (positive integer). The default is 10 and only applies to the monitoring-locations, time-series-metadata, and hydrologic-unit-code APIs. Quit python if you have launched it already.

.. code-block::

    $ export USGS_PAGE_REQUEST_LIMIT=<custom_request_page_limit>
    $ python


Section 3: Usage Notes
^^^^^^^^^^^^^^^^^^^^^^
.. warning::
  **BASIN-3D capabilities that cannot be supported or are limited for the USGS Water Data include:**

    | - Only unit conversions are performed for BASIN-3D observed property River Discharge (RDC) mapped to USGS ParameterCd 00060 and 00061. Otherwise, USGS units are reported in the :class:`basin3d.core.models.MeasurementTimeseriesTVPObservation` unit_of_measurement attribute and may not match the specified BASIN-3D vocabulary unit.
    |
    | - Only continuous and daily time aggregations are currently supported. Daily aggregations are supplied by the data source, not aggregated by BASIN-3D.
    |
    | - USGS Daily and Continuous Water Data may contain provisional data.
    |
    | - Some USGS Daily and Continuous Water Data data are reported in Daylight Savings Time and others in Standard Time. The timestamp is reported in UTC.

Data Considerations
"""""""""""""""""""
  * BASIN-3D supports data acquisition by USGS monitoring location code (BASIN-3D FeatureType POINT) specified in the monitoring_feature parameter, as well as the 2-, 4-, 6-digit HUC codes (BASIN-3D FeatureType REGION, SUBREGION, BASIN). See examples above.
  * Data acquisition by HUC codes can take significant time and may time out.
  * Continuous Values (BASIN-3D aggregation_duration=NONE) responses can also be large and may time out.
  * USGS Daily and Continuous Values Service may contain provisional data. The USGS plugin supports filtering by result quality. See mapping in Section 4 below.
  * The BASIN-3D Sampling Medium attribute is deduced from the USGS parameter code description.

Location Considerations
"""""""""""""""""""""""
  * To acquire information about USGS monitoring locations, the BASIN-3D feature type POINT must be specified.
  * If a feature type is not specified, only HUC are considered (REGION, SUBREGION, BASIN, SUBBASIN).
  * If a HUC is specified as a parent feature, all HUCs within the specified parent HUC will be returned unless a BASIN-3D feature type is specified.
  * The USGS monitoring location site type, if available, is reported in the BASIN-3D monitoring feature description.

Section 4: Data Source Info
^^^^^^^^^^^^^^^^^^^^^^^^^^^
**User Guide** https://waterservices.usgs.gov/docs/

**Vocabulary definitions**
  Vocabulary definitions are found on the following resources:

    | parameter codes - https://api.waterdata.usgs.gov/ogcapi/v0/collections/parameter-codes/items
    | statistic codes - https://api.waterdata.usgs.gov/ogcapi/v0/collections/statistic-codes/items

  Daily Value and Continuous Data Approval Status Code (approval_status)

  =============  ===========  ===========================================================================
  BASIN-3D Code  USGS Code    USGS Description
  =============  ===========  ===========================================================================
  VALIDATED      Approved     Approved for publication -- Processing and review completed.
  UNVALIDATED    Provisional  Provisional data subject to revision.
  =============  ===========  ===========================================================================

**Vocabulary Mapping File** `usgs_mapping.csv <https://github.com/BASIN-3D/basin3d/blob/main/basin3d/plugins/usgs_mapping.csv>`_

**Citation** https://waterdata.usgs.gov/citation/

.. _epa_plugin:

EPA Water Quality eXchange (WQX)
--------------------------------
Water quality data submitted to the `Environmental Protection Agency <https://www.epa.gov/waterdata/water-quality-data>`_
from federal, state and tribal agencies, watershed organizations and other groups.

These data are acquired from the National Water Quality Monitoring Council `Water Quality Portal <https://www.waterqualitydata.us/>`_,
specifying the provider STORET.

**Data Usage** See citation information at `WQP User Guide <https://www.waterqualitydata.us/portal_userguide/>`_. Requests to the WQP web services are logged in BASIN-3D. See :doc:`/quick_guide`.

Section 1: Data Source Configuration
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
1. You may configure BASIN-3D to source the beta version 3.0 of the Water Quality Portal Web Services API. As of this release, version 2.2 is the official version and is the default. To change to version 3.0:

    $ export EPA_WQP_API_VERSION=3.0

2. You may also configure an http request timeout limit for the GeoService WFS Web Service API which is the primary source for location information. If that service is unavailable within the time out limit, BASIN-3D will attempt to acquire the location information via the WQP Web Service "Station" option. The default value is 5 seconds. To set a custom time out limit in seconds:

    $ export EPA_GEOSERVER_WFS_TIMEOUT_LIMIT=1

Data are publicly available and accessed via the `Water Quality Portal Web Services <https://www.waterqualitydata.us/webservices_documentation/>`_.
Please follow data usage guidelines at `User Guide <https://www.waterqualitydata.us/portal_userguide/>`_ .
For more information on version 3.0, see https://waterdata.usgs.gov/blog/wqx3/.


Section 2: Using the EPA plugin in BASIN-3D
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

1. Install basin3d using the instructions in the :doc:`/getting_started`.

2. Import the EPA WQX plugin:

>>> from basin3d.plugins import epa

3. Register the plugin (and any other you have imported):

>>> from basin3d import synthesis
>>> synthesizer = synthesis.register()

4. Find the available monitoring feature IDs (aka location identifiers). Note: These monitoring feature IDs are required parameters for BASIN-3D data requests.

Option 1: Specify a `USGS HUC <https://water.usgs.gov/GIS/huc.html>`_ 2, 4, 6, 8, 10, or 12-digit code in the parent_feature argument. Prefix the HUC identifier with "EPA-".
The BASIN-3D USGS plugin can be used to find USGS HUC information and identifiers. For example, to find the EPA locations in the USGS huc 14020001:

.. code-block::

    >>> monitoring_features = synthesizer.monitoring_features(parent_feature=['EPA-14020001'])
    >>> for monitoring_feature in monitoring_features:
    >>>     print(f'{monitoring_feature.id} --- {monitoring_feature.name}')
    EPA-21COL001-000058 --- TAYLOR RIVER AT ALMONT
    EPA-21COL001-000078 --- EAST RIVER AT CONFL. WITH TAYLOR
    EPA-21COL001-000150 --- SLATE RIVER ABOVE COAL CREEK
    ...

Option 2: Specify one or more EPA Site IDs, prefixed by "EPA-", in the monitoring_feature argument:

.. code-block::

    >>> monitoring_features = synthesizer.monitoring_features(monitoring_feature=['EPA-CORIVWCH_WQX-176', 'EPA-11NPSWRD_WQX-BLCA_09128000'])
    >>> for monitoring_feature in monitoring_features:
    >>>     print(f'{monitoring_feature.id} --- {monitoring_feature.name}')
    EPA-11NPSWRD_WQX-BLCA_09128000 --- GUNNISON RIVER BELOW GUNNISON TUNNEL, CO
    EPA-CORIVWCH_WQX-176 --- Uncompahgre -  Confluence Park


5. Request time series data. Query argument aggregation_duration supports "NONE" or "DAY". See Section 4 below for full vocabulary mapping details. See Section 3: Data Considerations below for details on how data below detection limits are handled.

.. code-block::

    >>> measurement_timeseries_tvp_observations = synthesizer.measurement_timeseries_tvp_observations(monitoring_feature=['EPA-CCWC-COAL-26', 'EPA-CCWC-MM-29 WASH #3'], observed_property=['As', 'WT', 'DO'], start_date='2010-01-01', end_date='2011-01-01', aggregation_duration='NONE')
    >>> for m in measurement_timeseries_tvp_observations:
    ...     for r in m.result.value:
    ...         print(f"feature_of_interest:'{m.feature_of_interest}' observed_property:{m.observed_property} timestamp:{r.timestamp} value:{r.value} {m.unit_of_measurement}" )
    ...
    Could not parse expected numerical measurement value <0.500
    Could not parse expected numerical measurement value <2.50
    Could not parse expected numerical measurement value <0.500
    Could not parse expected numerical measurement value <0.500
    feature_of_interest:'EPA-CCWC-COAL-26' observed_property:As timestamp:2010-08-17T11:30:00-07:00 value:14.4 ug/L
    feature_of_interest:'EPA-CCWC-COAL-26' observed_property:As timestamp:2010-10-12T14:27:00-07:00 value:14.0 ug/L
    feature_of_interest:'EPA-CCWC-COAL-26' observed_property:As timestamp:2010-10-12T14:27:00-07:00 value:9.44 ug/L
    feature_of_interest:'EPA-CCWC-COAL-26' observed_property:As timestamp:2010-05-18T16:21:00-07:00 value:3.38 ug/L
    feature_of_interest:'EPA-CCWC-COAL-26' observed_property:As timestamp:2010-10-12T14:27:00-07:00 value:9.73 ug/L
    feature_of_interest:'EPA-CCWC-COAL-26' observed_property:As timestamp:2010-04-20T13:43:00-07:00 value:4.19 ug/L
    feature_of_interest:'EPA-CCWC-COAL-26' observed_property:As timestamp:2010-10-12T14:27:00-07:00 value:11.7 ug/L
    feature_of_interest:'EPA-CCWC-COAL-26' observed_property:As timestamp:2010-08-17T11:30:00-07:00 value:14.3 ug/L
    feature_of_interest:'EPA-CCWC-COAL-26' observed_property:As timestamp:2010-05-18T16:21:00-07:00 value:3.98 ug/L
    feature_of_interest:'EPA-CCWC-COAL-26' observed_property:As timestamp:2010-08-17T11:30:00-07:00 value:15.1 ug/L
    feature_of_interest:'EPA-CCWC-COAL-26' observed_property:WT timestamp:2010-04-20T13:43:00-07:00 value:0.8 deg C
    feature_of_interest:'EPA-CCWC-MM-29 WASH #3' observed_property:WT timestamp:2010-04-20T15:00:00-07:00 value:1.52 deg C
    feature_of_interest:'EPA-CCWC-MM-29 WASH #3' observed_property:DO timestamp:2010-04-20T15:00:00-07:00 value:14.28 mg/L
    feature_of_interest:'EPA-CCWC-COAL-26' observed_property:DO timestamp:2010-04-20T13:43:00-07:00 value:10.78 mg/L
    Could not parse expected numerical measurement value <0.500
    Could not parse expected numerical measurement value <2.50
    Could not parse expected numerical measurement value <0.500
    Could not parse expected numerical measurement value <0.500


6. Synthesized data should be cited following the Water Quality Portal data use policies. See **Data Usage** above.


Section 3: Usage Notes
^^^^^^^^^^^^^^^^^^^^^^
.. warning::
  **BASIN-3D capabilities that cannot be supported or are limited for the EPA WQX data source include:**

    | - No unit conversions are performed for data values. Each :class:`basin3d.core.models.MeasurementTimeseriesTVPObservation` object will have consistent units for its data values. The EPA WQX units are reported in the :class:`basin3d.core.models.MeasurementTimeseriesTVPObservation` unit_of_measurement attribute and may not match the specified BASIN-3D vocabulary unit. Note: Unit conversions are performed for any depth / height information from "ft", "cm", or "in" to meters.
    |
    | - Timestamps are reported in both Standard and Daylight Savings time. When supplied, the utc_offset is reported in the :class:`basin3d.core.models.TimeValuePair` timestamp attribute following the ISO format. Because the utc_offset changes during the year, no value is reported in the :class:`basin3d.core.models.MeasurementTimeseriesTVPObservation` utc_offset attribute.
    |
    | - Only instantaneous and daily time aggregations are currently supported. Daily aggregations are supplied by the data source, not aggregated by BASIN-3D. All data with no EPA WQX Field "ResultTimeBasisText" reported are considered instantaneous. See Section 4 for details on EPA WQX Fields.

Data Considerations
"""""""""""""""""""
  * Supported data are `Sample Results (Physical/Chemical) <https://www.waterqualitydata.us/portal_userguide/#table-7-sample-results-physicalchemical-result-retrieval-metadata>`_ data categorization.
  * Data are not continuous time series; however they are reported as such. Thus, it is possible that replicate observations may be reported at the same timestamp. This may complicate combination with continuous time series data.
  * Data values below detection limits are indicated in EPA WQX using the less than symbol "<". These values are not supported by BASIN-3D. See the :class:`basin3d.core.schema.query.SynthesisMessage` in the :class:`basin3d.core.schema.query.SynthesisResponse` messages attribute.
  * Both start and end timestamps may be provided by EPA WQX. Only the start timestamp information is mapped to the BASIN-3D objects.
  * Additional metadata not supported by BASIN-3D like analysis temperature and sample fraction are reported in the :class:`basin3d.core.models.MeasurementTimeseriesTVPObservation` id attribute.

Location Considerations
"""""""""""""""""""""""
  * All locations are considered POINT locations.
  * Height and depth references do not seem to be standardized and are not consistently reported. When it is, it is not captured in the BASIN-3D objects.
  * EPA location identifiers may be acquired using USGS HUC codes in the :class:`basin3d.core.schema.query.QueryMonitoringFeature` parent_feature attribute. See example above.
  * Selecting locations by bounding box coordinates is not yet enabled.


Section 4: Data Source Info
^^^^^^^^^^^^^^^^^^^^^^^^^^^
**User Guide** https://www.waterqualitydata.us/portal_userguide/

**Vocabulary definitions** https://www.epa.gov/waterdata/storage-and-retrieval-and-water-quality-exchange-domain-services-and-downloads

  ============================  =======================
  EPA WQX Field                 BASIN-3D Attribute
  ============================  =======================
  CharacteristicName            OBSERVED_PROPERTY
  ----------------------------  -----------------------
  ActivityMedia                 SAMPLING_MEDIUM
  ----------------------------  -----------------------
  StatisticBase                 STATISTIC
  ----------------------------  -----------------------
  ResultStatus                  RESULT_QUALITY
  ----------------------------  -----------------------
  ResultValueType (Estimate)    RESULT_QUALITY
  ----------------------------  -----------------------
  ResultTimeBasis               AGGREGATION_DURATION
  ============================  =======================

**Vocabulary Mapping File** `epa_mapping.csv <https://github.com/BASIN-3D/basin3d/blob/main/basin3d/plugins/epa_mapping.csv>`_

**Citation** Water Quality Portal. Washington (DC): National Water Quality Monitoring Council, United States Geological Survey (USGS), Environmental Protection Agency (EPA); 2021. https://doi.org/10.5066/P9QRKUVJ.

.. _essdive_plugin:

ESS-DIVE Hydrologic Monitoring Reporting Format (RF) Plugin
-----------------------------------------------------------
The `Environmental System Science Data Infrastructure for a Virtual Ecosystem (ESS-DIVE) <https://ess-dive.lbl.gov/>`_ is a data repository for Earth and environmental sciences research supported by the US Department of Energy.

The ESS-DIVE plugin supports datasets formatted using the `ESS-DIVE Community Hydrologic Monitoring Reporting Format <https://github.com/ess-dive-workspace/essdive-hydrologic-monitoring>`_.

Desired datasets must be downloaded to your local machine. Use the `ESS-DIVE data portal <https://data.ess-dive.lbl.gov/data>`_ to discover and download datasets of interest. Additionally, any dataset that follows the reporting format can be synthesized with the plugin.

Data usage should follow the `ESS-DIVE Data Use and Citation policies <https://ess-dive.lbl.gov/data-use-and-citation>`_.
We recommend that DOI information be acquired for data citation while users are acquiring the datasets for local configuration. Future versions of the ESS-DIVE plugin aim to provide the DOI automatically with query results.

Section 1: Data Source Configuration
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
1. Each dataset must have its own directory within a single, top-level directory. Each dataset must have files organized into 2 subdirectories called "data" and "locations".

  |    -- Top-level directory
  |       -- Dataset 1 directory
  |          -- data
  |          -- locations
  |       -- Dataset 2 directory
  |          -- data
  |          -- locations
  |       ...


2. Each dataset directory must use the following naming convention::

    <location_grouping_code>-<dataset_name>-pid-<essdive_dataset_pid>

  where,

   - *location_grouping_code* is a user-defined short, unique code for datasets that a share location naming schema. For example, ESS-DIVE projects may define a common set of location identifiers that project researchers use in their separate measurement collections.
     An example *location_group_code* is WFSFA for the Watershed Function-SFA project. If you don't have information to determine datasets that share the same location naming schema, we recommend using a different code of your choice for each dataset.
   - *dataset_name* is a user-defined human-readable name of the dataset that will be included in the BASIN-3D metadata. Use underscores to separate words. Users may choose to use the dataset title and/or a shortened versions of it.
   - *essdive_dataset_pid* is the ESS-DIVE persistent identifier (pid) for the dataset. It can be found on the ESS-DIVE dataset webpage in the header above the list of files in the dataset (see screenshot in example below).

  Do not use hyphens in the *location_grouping_code* or *dataset_name*.

  An example dataset directory name: ``SPS21-Spatial_Study_2021_River_Corridor_Watershed_Biogeochemistry_SFA-pid-ess-dive-af2abbeb5ffb423-20230509T155621313`` for the dataset
  `Spatial Study 2021: Sensor-Based Time Series of Surface Water Temperature, Specific Conductance, Total Dissolved Solids, Turbidity, pH, and Dissolved Oxygen from across Multiple Watersheds in the Yakima River Basin, Washington, USA <https://data.ess-dive.lbl.gov/view/doi:10.15485/1892052>`_,
  where,

    - ``SPS21`` is the *location_grouping_code*.
    - ``Spatial_Study_2021_River_Corridor_Watershed_Biogeochemistry_SFA`` is the *dataset_name*; Note: no hyphens used.
    - ``ess-dive-af2abbeb5ffb423-20230509T155621313`` is the *essdive_dataset_pid*. See screenshot below for pid location on a dataset's ESS-DIVE webpage.

    .. image:: _static/images/ess-dive_pid_example.png
      :align: center


  The same *location_grouping_code* should be used for datasets if they share the same location naming schema, i.e., the same location identifiers / names.
  For example, Watershed Function-SFA has a standardized locations list that all researchers use to identify the locations where measurements are being made.
  If 2 observation types are taken at the same WFSFA location and submitted to ESS-DIVE in separate datasets, both of those datasets should use the same *location_grouping_code* so that the BASIN-3D location identifiers are the same.

  See Section 3 below for more information on how location identification, including *location_grouping_code*, is used in the BASIN-3D monitoring feature objects.

3. The locations subdirectory in each dataset can contain only 2 files. One **must** be the Installation Methods file, described in
   the `reporting format instructions <https://github.com/ess-dive-workspace/essdive-hydrologic-monitoring/blob/main/HydroRF_Instructions.md>`_.
   The other can be a supplementary locations information file that uses
   the `Hydrologic Monitoring Reporting Format defined terms <https://github.com/ess-dive-workspace/essdive-hydrologic-monitoring/blob/main/HydroRF_Term_Guide.md>`_.

4. All data files should be put in the data subdirectory. Data files must follow the `reporting format instructions <https://github.com/ess-dive-workspace/essdive-hydrologic-monitoring/blob/main/HydroRF_Instructions.md>`_ or they will not be synthesized. Hierarchical structures are not supported.

5. The top-level directory path must be configured as an environmental variable in the environment where you are running basin3d::

    $ export ESSDIVE_DATASETS_PATH=<top_level_directory_path>


Section 2: Using the ESSDIVE plugin in BASIN-3D
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
*Note: Only dataset files that follow the ESS-DIVE Hydrological Monitoring Reporting Format are supported by BASIN-3D in the ESSDIVE plugin.*

1. Install basin3d using the instructions in the :doc:`Getting Started Guide </getting_started>`.

2. Configure datasets as described above. Including specifying the top-level directory path as an environmental variable.

3. Import the ESS-DIVE plugin::

    >>> from basin3d.plugins import essdive

4. Register the plugin (and any other you have imported)::

    >>> synthesizer = synthesis.register()

5. Find the available monitoring feature IDs (aka location identifiers). Note: BASIN-3D data requests must have monitoring features listed by ID::

    >>> monitoring_features = synthesizer.monitoring_features(datasource='ESSDIVE')
    >>> for monitoring_feature in monitoring_features:
    >>>     print(f'{monitoring_feature.id} --- {monitoring_feature.name}')

6. Request time series data (arguments in the example below, including monitoring_feature IDs, are for illustration only)::

    >>> measurement_timeseries_tvp_observations = synthesizer.measurement_timeseries_tvp_observations(monitoring_feature=['ESSDIVE-LOCGRP1-Site1'], observed_property=['PH', 'WT'], start_date='2022-01-01', aggregation_duration='NONE')
    >>> for mvp in measurement_timeseries_tvp_observations:
    >>>    print(f'{mvp.feature_of_interest.id} --- {mvp.observed_property}'

7. Synthesized data should be cited following the ESS-DIVE data usage policy.

Section 3: Usage Notes
^^^^^^^^^^^^^^^^^^^^^^

.. warning::
  **BASIN-3D capabilities that cannot be supported or are limited for the ESS-DIVE Hydrological Monitoring RF include:**

    | - All locations are considered POINT for the feature_type Monitoring Feature attribute.

    | - All data are considered instantaneous. The RF does not describe standard reporting of temporal aggregation and statistics.

    | - Monitoring Feature parent_feature attribute is not supported because the reporting format does not support it.

    | - Monitoring Feature observed_properties attribute is not supported.

    | - When using the synthesizer.monitoring_feature() method, locations are not resolved by depth. If available in the metadata, depths will be listed in the description field of the monitoring feature object. Depths are be resolved for data requests, i.e., for synthesizer.measurement_timeseries_tvp_observations() method, separate time series objects with distinct location information are generated.

General considerations
""""""""""""""""""""""

  * The plugin will extract only information that strictly follows the defined portions of the Hydrologic Monitoring Reporting Format. Datasets and individual files that do not match the format are not snythesized. The plugin may skip a dataset wholly or partial.
  * For example, the plugin does not support custom vocabularies defined in a data dictionary. It cannot extract location information referenced in another ESS-DIVE dataset listed in the file-level metadata and/or data dictionary.
  * The plugin supports csv files that can be ingested with Python pandas package. Large files may not be readable as chunking is not enabled in this first version.
  * Location latitude and longitude must be present in the dataset for a particular time series to be synthesized.
  * The plugin assumes that the reporting format is applied uniformly within a dataset. It assesses an initial data file and discards any data files there after that do not follow the same reporting format application.

Data considerations
"""""""""""""""""""

  * Only `vocabulary defined by the reporting format <https://github.com/ess-dive-workspace/essdive-hydrologic-monitoring/blob/main/HydroRF_RecommendedVocabulary.md>`_ is supported.
  * The reporting format allows variables to have a single suffix (e.g., pH_1) to indicate the sensor when multiple sensors measuring the same property are employed. The plugin supports any defined variable vocabulary with a single suffix separated by an underscore. Note: the plugin does not validate the suffix as a valid sensor ID.
  * The reporting format defined terms Sensor_Depth and Sensor_Elevation are assumed to vary in time and are not supported at this time. Depth and Elevation terms are considered fixed and included in a time series location metadata.
  * The reporting format implies that complete time series are contained in a single file for a given variable. The plugin follows this assumption and does not piece together a complete time series (i.e., time periods) separated into multiple files.

Location considerations
"""""""""""""""""""""""

  * If Site_ID is not provided, an location ID is created using the lat / long coordinates. The lat / long ID is used as a monitoring feature ID in a data query.
  * BASIN-3D monitoring feature identifiers are constructed as follows: ESSDIVE-<location_grouping_code>-<dataset_location_id>, where the *dataset_location_identifier* is either the provided Site_ID or the constructed lat / long ID. *location_grouping_code* is described in Section 1.
  * Sensor_ID is not considered a unique location identifier. Different lat, long, depth/elevation values must be used to distinguish separate locations. If multiple sensors are deployed as replicates at the same location, their data will be returned in separate time series objects with the same location information.
  * The plugin does not validate consistency of Site_ID and lat / long coordinates. The reporting format allows for location information to be specified repeatedly in multiple places within the various files. Only one location per Site_ID is generated. All others with the same Site_ID that encountered afterward are ignored.
  * Selecting locations by bounding box coordinates is not supported.

Section 4: Data Source Info
^^^^^^^^^^^^^^^^^^^^^^^^^^^
**User Guide** https://github.com/ess-dive-workspace/essdive-hydrologic-monitoring/ See the Instructions documentation.

**Vocabulary definitions**
https://github.com/ess-dive-workspace/essdive-hydrologic-monitoring/blob/main/HydroRF_RecommendedVocabulary.md
https://github.com/ess-dive-workspace/essdive-hydrologic-monitoring/blob/main/HydroRF_Term_Guide.md

**Vocabulary Mapping File** `essdive_mapping.csv <https://github.com/BASIN-3D/basin3d/blob/main/basin3d/plugins/essdive_mapping.csv>`_

**Citation** Goldman A E ; Ren H ; Torgeson J ; Zhou H (2021): ESS-DIVE Reporting Format for Hydrologic Monitoring Data and Metadata. Environmental Systems Science Data Infrastructure for a Virtual Ecosystem (ESS-DIVE). doi:10.15485/1822940

.. _arm_plugin:

Atmospheric Radiation Measurement (ARM)
----------------------------------------
The `Atmospheric Radiation Measurement (ARM) <https://www.arm.gov/>`_ user facility provides atmospheric observations from research sites and facilities.

The ARM plugin uses ARM ``met.b1`` data-product metadata to provide BASIN-3D point monitoring features and retrieves minute-resolution NetCDF time series through the ARM ``armlive`` services.

**Data Usage** https://www.arm.gov/working-with-arm/acknowledging-arm/doi-guidance-for-datastreams


Section 1: Data Source Configuration
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
1. Install basin3d with the ARM dependencies. (See :doc:`/getting_started` for additional information):

.. code-block:: console

    $ pip install "basin3d[arm]"

2. Configure ARM credentials as environment variables before starting Python. See https://www.arm.gov/user-program for how to get an ARM user account. Get your token at https://adc.arm.gov/armlive/

.. code-block:: console

    $ export ARM_USER_NAME=<replace_with_your_arm_user_name>
    $ export ARM_USER_TOKEN=<replace_with_your_arm_user_token>

3. Configure the local storage for temporary Zarr stores. The directory must already exist and be writable. If this variable is not set, BASIN-3D uses the current working directory. It is also recommended to configure the BASIN-3D database to use local file storage as well.

.. code-block:: console

    $ export BASIN3D_LOCAL_TEMP_DIR=<existing_writable_directory>
    $ export BASIN3D_USE_FILE_DB=yes


Section 2: Using the ARM plugin in BASIN-3D
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

1. Start python::

    $ python

2. Import the ARM plugin::

    >>> from basin3d.plugins import arm

3. Register the plugin (and any other plugins you have imported)::

    >>> from basin3d import synthesis
    >>> synthesizer = synthesis.register()

4. Find ARM monitoring features. ARM supports ``POINT`` features. Monitoring feature identifiers use the ``ARM-<site>-<facility>`` form. To list all available ARM monitoring features::

    >>> monitoring_features = synthesizer.monitoring_features(datasource='ARM', feature_type='POINT')
    >>> for monitoring_feature in monitoring_features:
    ...     print(f'{monitoring_feature.id} --- {monitoring_feature.name}')

   To request named features, provide one or more ARM identifiers in ``monitoring_feature``::

      >>> monitoring_features = synthesizer.monitoring_features(
      ...     datasource='ARM', monitoring_feature=['ARM-GUC-M1'], feature_type='POINT')

   To request features by a WGS84 bounding box, use western longitude, southern latitude, eastern longitude, and northern latitude::

      >>> monitoring_features = synthesizer.monitoring_features(
      ...     datasource='ARM', monitoring_feature=[(<west>, <south>, <east>, <north>)], feature_type='POINT')

5. Request ARM measurement timeseries. ARM ``met.b1`` observations support ``MINUTE`` aggregation. Observed-property values must use the BASIN-3D vocabulary mapped in ``arm_mapping.csv``::

    >>> observations = synthesizer.measurement_timeseries_tvp_observations(
    ...     monitoring_feature=['ARM-<site>-<facility>'],
    ...     observed_property=['AT', 'W_SPD'],
    ...     start_date='<YYYY-MM-DD>',
    ...     end_date='<YYYY-MM-DD>',
    ...     aggregation_duration='MINUTE')
    >>> for observation in observations:
    ...     print(observation.feature_of_interest.id, observation.observed_property)

   ``result_quality`` may be supplied to filter values using matching ARM ``qc_`` variables when those variables are available.

6. Synthesized ARM observations include citation information supplied by ARM metadata. Follow the official ARM data-use policy when citing results::

   >>> print(observations.synthesis_response.citations)


Section 3: Usage Notes
^^^^^^^^^^^^^^^^^^^^^^

.. warning::
  **BASIN-3D capabilities that cannot be supported or are limited for the ARM data source include:**

    | - Only ``POINT`` monitoring features are supported.
    |
    | - ARM ``met.b1`` data are minute-resolution observations; ``MINUTE`` is the supported ``aggregation_duration``.
    |
    | - Measurement queries must specify ARM monitoring feature identifiers or bounding boxes.
    |
    | - Result-quality filtering uses ARM ``qc_`` variables when available. If a requested variable has no corresponding QC variable, the data are returned without QC filtering and a synthesis message is recorded.
    |
    | - Known ARM-to-BASIN-3D unit conversions are applied from the plugin lookup. If a unit mismatch is not known, the ARM native unit is returned and a warning is recorded.
    |
    | - ARM data are downloaded as NetCDF files and combined in a temporary Zarr store. The per-request store is removed after processing; the configured parent directory is preserved.

Data Considerations
""""""""""""""""""""
  * ARM monitoring feature metadata is acquired from the ARM metadata service.
  * Measurement files are selected through the ARM ``armlive/query`` service and downloaded through the ARM ``armlive/mod`` service.
  * Available observed properties and their BASIN-3D mappings are listed in the ARM vocabulary mapping file below.
  * Large queries may take significant time and storage to process.

Location Considerations
"""""""""""""""""""""""""""""
  * ARM monitoring features are represented as point locations.
  * Named monitoring feature selection and bounding-box selection can be combined without duplication.
  * Named monitoring features have format ARM-{site identifier}-{facility identifier}, e.g., ARM-SGP-E12

Section 4: Data Source Info
^^^^^^^^^^^^^^^^^^^^^^^^^^^
**Metadata Service** https://metadata-api.svcs.arm.gov/docs

**ARM Data Services** ``armlive/query`` selects data-product files and ``armlive/mod`` retrieves NetCDF data.

**Vocabulary Mapping File** `arm_mapping.csv <https://github.com/BASIN-3D/basin3d/blob/main/basin3d/plugins/arm_mapping.csv>`_

**User Guide** TODO: add the official ARM met b1 instrument information.

**Vocabulary definitions** ARM ``met.b1`` variables are described at the `ARM Data & Metadata API Services ~/variables <https://metadata-api.svcs.arm.gov/variables?data_product=met&data_level=b1&page_from=0&page_size=100>`_ endpoint.

**Citation** https://www.arm.gov/working-with-arm/acknowledging-arm/doi-guidance-for-datastreams


.. _ameriflux_plugin:

AmeriFlux FLUXNET
-----------------
The AmeriFlux FLUXNET data product is continuous flux/met data generated by researchers in the `AmeriFlux network <https://ameriflux.lbl.gov/>`_. Site metadata are exposed as BASIN-3D point monitoring features, and FLUXNET ZIP archives are processed into BASIN-3D measurement timeseries.

**Data Usage** AmeriFlux FLUXNET data are available under the `AmeriFlux CC-BY 4.0 data use policy <https://ameriflux.lbl.gov/data/data-policy/#data-use>`_.


Section 1: Data Source Configuration
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
1. Install basin3d with the AmeriFlux dependencies (See :doc:`/getting_started` for additional information):

.. code-block:: console

    $ pip install "basin3d[ameriflux]"

2. Configure the required AmeriFlux user identity before starting Python:

.. code-block:: console

    $ export AMF_USER_NAME=<replace_with_your_ameriflux_user_name>
    $ export AMF_USER_EMAIL=<replace_with_your_ameriflux_email>

3. Configure the optional data-use settings to provide to AmeriFlux. The implementation accepts the intended-use values ``synthesis``, ``model``, ``remote_sensing``, ``other_research``, ``education``, and ``other``.

.. code-block:: console

    $ export AMF_DATA_INTENDED_USE=<intended_use>
    $ export AMF_DATA_USE_DESCRIPTION=<description_of_intended_use>

4. Configure the local storage for temporary Zarr stores. The directory must already exist and be writable. If this variable is not set, BASIN-3D uses the current working directory. It is also recommended to configure the BASIN-3D database to use local file storage as well.

.. code-block:: console

    $ export BASIN3D_LOCAL_TEMP_DIR=<existing_writable_directory>
    $ export BASIN3D_USE_FILE_DB=yes

Visit https://ameriflux.lbl.gov/ to create an AmeriFlux account.


Section 2: Using the AmeriFlux plugin in BASIN-3D
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

1. Start python and import the AmeriFlux plugin::

    $ python
    >>> from basin3d.plugins import ameriflux

2. Register the plugin (and any other plugins you have imported)::

    >>> from basin3d import synthesis
    >>> synthesizer = synthesis.register()

3. Find AmeriFlux monitoring features. AmeriFlux sites are represented as ``POINT`` features with AMF-prefixed identifiers, e.g., AMF-US-UMB. To list available sites::

    >>> monitoring_features = synthesizer.monitoring_features(datasource='AMF', feature_type='POINT')
    >>> for monitoring_feature in monitoring_features:
    ...     print(f'{monitoring_feature.id} --- {monitoring_feature.name}')

   To request named sites, provide one or more AMF identifiers in ``monitoring_feature``::

      >>> monitoring_features = synthesizer.monitoring_features(
      ...     datasource='AMF', monitoring_feature=['AMF-<site_id>'], feature_type='POINT')

   To request sites by a WGS84 bounding box, use western longitude, southern latitude, eastern longitude, and northern latitude::

      >>> monitoring_features = synthesizer.monitoring_features(
      ...     datasource='AMF', monitoring_feature=[(<west>, <south>, <east>, <north>)],
      ...     feature_type='POINT')

4. Request AmeriFlux FLUXNET measurements. Use a source aggregation duration (HOUR, DAY, MONTH, YEAR) supported by the query for FLUXNET file resolutions (HH, DD, MM, YY)::

    >>> observations = synthesizer.measurement_timeseries_tvp_observations(
    ...     monitoring_feature=['AMF-<site_id>'],
    ...     observed_property=['<ameriflux_variable>'],
    ...     start_date='<YYYY-MM-DD>',
    ...     end_date='<YYYY-MM-DD>',
    ...     aggregation_duration='<aggregation_duration>')
    >>> for observation in observations:
    ...     print(observation.feature_of_interest.id, observation.observed_property)

   ``result_quality`` may be supplied when the selected FLUXNET resolution includes a matching QC variable.

5. AmeriFlux citation information is added to the synthesis response when it is returned by the FLUXNET citation service. See more details at `AmeriFlux CC-BY 4.0 data use policy <https://ameriflux.lbl.gov/data/data-policy/#data-use>`_.::

    >>> print(observations.synthesis_response.citations)


Section 3: Usage Notes
^^^^^^^^^^^^^^^^^^^^^^

.. warning::
  **BASIN-3D capabilities that cannot be supported or are limited for the AmeriFlux FLUXNET data product include:**

    | - AmeriFlux sites are represented as ``POINT`` monitoring features. Only sites with published AmeriFlux FLUXNET data product are available in BASIN-3D.
    |
    | - Parent-feature filtering is not supported.
    |
    | - Named-site and bounding-box selectors can be combined without duplicated results.
    |
    | - Quality filtering is applied when the selected data resolution has a corresponding QC variable. If QC data are unavailable, values are returned without QC filtering and a synthesis message is recorded.
    |
    | - Known unit conversions are applied. For unknown unit mismatches, the AmeriFlux unit is returned and a warning is recorded.
    |
    | - Temporary downloaded ZIP files and per-request Zarr stores are removed after processing.

Data Considerations
"""""""""""""""""""""
  * Only HH (HOUR), DD (DAY), and MM (MONTH) temporal frequencies are supported.
  * Site metadata are acquired from the AmeriFlux ``site_info_display/AmeriFlux`` endpoint.
  * FLUXNET download URLs and checksums are acquired from the AmeriFlux ``data_download`` endpoint using the configured AmeriFlux credentials.
  * Downloaded ZIP archives are verified before their BIFVARINFO, BIF, and FLUXMET CSV members are processed.


Location Considerations
"""""""""""""""""""""""""""""
  * AmeriFlux monitoring feature identifiers use the ``AMF-<site_id>`` form.
  * Monitoring features include WGS84 site coordinates and optional elevation metadata.
  * A single variable height becomes representative vertical-coordinate information; multiple height changes are described in the feature metadata.


Section 4: Data Source Info
^^^^^^^^^^^^^^^^^^^^^^^^^^^
**AmeriFlux API** https://amfcdn.lbl.gov/docs

**Site Metadata** ``site_info_display/AmeriFlux``

**FLUXNET Download Service** ``data_download`` requests the FLUXNET ``FULLSET`` product and returns download URLs with checksums.

**Citation Service** ``citations/FLUXNET`` returns citation records for selected sites.

**User Guide** Pastorello, G., Trotta, C., Canfora, E. et al. The FLUXNET2015 dataset and the ONEFlux processing pipeline for eddy covariance data. Sci Data 7, 225 (2020). https://doi.org/10.1038/s41597-020-0534-3

**Vocabulary definitions** The AmeriFlux FLUXNET data product uses the same variables as the `FLUXNET2015 data product <https://fluxnet.org/data/fluxnet2015-dataset/fullset-data-product/>`_

**Vocabulary Mapping File** `amf_mapping.csv <https://github.com/BASIN-3D/basin3d/blob/main/basin3d/plugins/amf_mapping.csv>`_

**Citation** `AmeriFlux CC-BY 4.0 data use policy <https://ameriflux.lbl.gov/data/data-policy/#data-use>`_.
