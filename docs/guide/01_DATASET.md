# 01: The Dataset — Building Data Genome 2 (BDG2)

> **In short:**  
> 1. GridSense is built on the Building Data Genome 2 (BDG2), an open dataset of 1,636 buildings across 19 geographical sites over 2016 and 2017.  
> 2. We selected 150 core forecasting buildings that met a strict 95% data completeness test in 2016, plus 8 irrigation extras, giving 158 buildings across 17 sites.  
> 3. We converted the messy, wide raw CSV files into 5,694,410 clean, standardized records and derived missing relative humidity using the August-Roche-Magnus formula.

---

## 1. What is BDG2 and Where Does It Come From?

The **Building Data Genome 2 (BDG2)** is a famous open-access research dataset created by the Building Data Science Group (Miller et al., 2020). It contains real hourly energy measurements collected from commercial, university, municipal, and government buildings across North America and Europe over two complete calendar years: **2016 and 2017** (a total of 17,544 consecutive hours).

In total, the raw BDG2 dataset covers:
- **1,636 buildings**
- **19 geographical sites** (each given an animal code name, such as `Fox`, `Bear`, `Panther`, `Bull`)
- **8 physical meter types**:
  1. `electricity` (measured in kilowatt-hours, kWh)
  2. `chilledwater` (cooling water for air conditioning)
  3. `steam` (heating from central steam plants)
  4. `hotwater` (domestic and space heating hot water)
  5. `gas` (natural gas for heating and kitchens)
  6. `water` (general utility municipal water)
  7. `irrigation` (landscaping sprinkler water)
  8. `solar` (on-site photovoltaic solar electricity generation)

---

## 2. What Each Raw Data File Contains

When you download the raw BDG2 files (totaling ~365 MB uncompressed), they are structured as follows:

### A. The Meter CSV Files (Wide Format)
There is one CSV file per meter type (e.g., `electricity.csv`, `chilledwater.csv`).
- **Format**: These files are formatted in "wide" format. The first column is `timestamp` (`YYYY-MM-DD HH:MM:SS`), followed by hundreds of columns where each column header is a building name (e.g., `Fox_education_Delma`, `Eagle_education_Peter`).
- **Scale**: `electricity.csv` alone has 1,579 columns (1 timestamp column + 1,578 building columns) across 17,544 rows.
- **Empty Cells**: If a building does not have that specific meter, or if the sensor was offline during that hour, the cell is completely empty (null).

### B. The Weather CSV File (`weather.csv`)
Contains hourly weather measurements from local airport meteorological stations near each of the 19 sites:
- `site_id`: Name of the site (e.g., `Fox`, `Bear`).
- `timestamp`: The hour of the observation.
- `airTemperature`: Ambient outdoor temperature in degrees Celsius (°C).
- `dewTemperature`: Dew point temperature in °C.
- `cloudCoverage`: Cloud cover on a scale of 0 to 9.
- `precipDepth1HR` / `precipDepth6HR`: Precipitation depth in millimeters.
- `seaLvlPressure`: Atmospheric pressure in millibars (hPa).
- `windDirection`: Wind direction in compass degrees (0–360°).
- `windSpeed`: Wind speed in meters per second (m/s).

*Notice what is missing*: The raw weather file does **not** contain relative humidity, which is critical for predicting air conditioning load! We calculate it ourselves.

### C. The Metadata CSV File (`metadata.csv`)
Describes the physical characteristics of each building:
- `building_id`: The unique name (e.g., `Bear_education_Chad`).
- `site_id`: The campus or city location (e.g., `Bear`).
- `primary_space_usage`: Primary purpose (e.g., `Education`, `Office`, `Lodging`, `Public services`).
- `square_meters`: The total gross floor area of the building in square meters ($\text{m}^2$).
- `year_built`: Year the building was constructed (often null for older facilities).
- `floor_count`: Number of physical building stories (frequently null).

---

## 3. Cleaned vs. Raw Data in BDG2

The BDG2 project provides both "raw" meter files and "cleaned" meter files:
- **Raw Files**: Exactly what came out of the utility loggers. Timestamps are aligned to hourly intervals, but missing sensors are empty, and genuine power outages or zero readings are untouched.
- **Cleaned Files in BDG2 Repository**: The BDG2 authors created cleaned versions that ran automated statistical outlier clipping, deleted streaks of zeros lasting longer than 24 hours, and completely deleted zero readings in electricity.
- **Why GridSense Uses Raw Files**: Real-world data engineering requires handling raw, unscrubbed telemetry. In GridSense, we download the raw files and perform our own auditable, transparent data lake ETL, filtering, and cleaning.

---

## 4. Which Part We Selected and Why

We did not use all 1,636 buildings because many buildings in BDG2 have severe data flaws (for example, sensors that were only turned on for one month in late 2017, or facilities with 80% missing data).

### Selection Rule 1: Strict 95% Completeness in 2016
For machine learning to learn seasonal and weekly habits, a building must have an almost complete track record.
- In 2016, there were 8,784 calendar hours (2016 was a leap year with 366 days).
- A threshold of **$\ge 95.0\%$ completeness** requires at least **8,345 valid, non-null hourly readings** in 2016 electricity.

### Selection Rule 2: Balanced Site Cap ($\le 22$ Buildings per Site)
If we simply picked the buildings with the most data, our models would be dominated by one or two giant university campuses (like `Bear` or `Fox`). To prevent site bias and ensure our models learned across different climate zones, we instituted a strict **site cap of at most 22 buildings per site**.

### The Audited 150 Forecasting Fleet
Exactly **150 unique building IDs** met these strict criteria across 16 diverse sites:
- Fox: 17 buildings
- Lamb: 16 buildings
- Bull: 13 buildings
- Eagle: 13 buildings
- Rat: 12 buildings
- Hog: 12 buildings
- Bobcat: 9 buildings
- Robin: 8 buildings
- Bear: 8 buildings
- Peacock: 8 buildings
- Moose: 7 buildings
- Wolf: 7 buildings
- Gator: 6 buildings
- Shrew: 6 buildings
- Crow: 5 buildings
- Mouse: 3 buildings

These 150 building IDs are locked in `config/ml_subset_150_ids.txt`, and their audited metadata is stored in `config/ml_subset_150_metadata.csv`.

---

## 5. The 2016 vs. 2017 Completeness Audit

A crucial finding from our exploratory audit was that building data quality changed significantly between 2016 and 2017:

- **In 2016**: All 150 selected buildings have $\ge 95\%$ completeness ($\ge 8,345$ valid hours). The average completeness was 98.6%.
- **In 2017**: The calendar year had 8,760 hours (non-leap year). The fleet-wide mean completeness dropped to **92.7%**. Several buildings suffered sensor failures or stopped transmitting in November or December 2017.
- **How We Handled This Honestly**: Rather than hiding this drop, we audited and documented it. For our machine learning evaluation on 2017 test data, we reported scores across:
  1. The full fleet of all 150 buildings (1,197,650 test rows).
  2. The subset of **135 buildings that maintained at least 80% completeness throughout 2017** (1,155,737 test rows).

---

## 6. Option A: The 8 Panther Irrigation Extras

In the raw BDG2 dataset, all 37 irrigation water meters are located at a single site: `Panther`.
- Panther's electricity loggers were offline from January through April 2016, so Panther failed our strict $\ge 95\%$ electricity completeness test and could not be part of the 150 forecasting set.
- However, Panther's irrigation meters were online and extremely reliable. Exactly **8 Panther buildings** maintained $\ge 95\%$ valid irrigation readings across both 2016 and 2017, with no gaps longer than 6 hours in 2016.
- Under **Option A**, we preserved these 8 buildings as "lake-only extras" in `config/lake_extras_irrigation_ids.txt`. This allowed our analytical data lake to demonstrate queries across all 8 BDG2 meter streams without corrupting the clean electricity baseline of our 150 forecasting models.
- This brought our total lake scope to **158 buildings across 17 sites**, yielding exactly **5,694,410 clean lake readings**.

---

## 7. Deriving Weather Humidity (August-Roche-Magnus Formula)

Because the raw `weather.csv` lacked relative humidity ($\text{RH}$), we derived it using the physical relationship between outdoor dry-bulb temperature ($T$) and dew point temperature ($T_d$).

> **August-Roche-Magnus Formula:**  
> In GridSense, relative humidity is derived from dry-bulb temperature and dew point using the August-Roche-Magnus psychrometric formula with empirical coefficients $a = 17.625$ and $b = 243.04$:

$$\text{RH} = 100 \times \exp\left( \frac{17.625 \cdot T_d}{243.04 + T_d} - \frac{17.625 \cdot T}{243.04 + T} \right)$$

This formula calculates the ratio of actual vapor pressure to saturation vapor pressure. Running this across all 331,166 weather records produced clean, meteorologically valid relative humidity values bounded strictly between 2.13% and 100.0%, with a realistic fleet-wide average of 69.29%.
