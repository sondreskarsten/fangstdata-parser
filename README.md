# fangstdata-parser

Transforms raw fangstdata CSVs into hive-partitioned parquet. No CDC — this is panel data, not state data. Each row is an immutable historical observation (one species line item on one sluttseddel).

## LUAS

**(dokumentnummer, linjenummer)**. Globally unique. `dokumentnummer` identifies the sluttseddel, `linjenummer` the line item within it.

## Schema (133 columns, key subset)

### Vessel identity

| Column | Type | Null rate | Join to |
|---|---|---|---|
| `fartoy_id` | string | <1% | fiskeridir-parser `vessel_id` |
| `radiokallesignal_seddel` | string | ~10% | fiskeridir `radio_call_sign` → orgnr |
| `fartoynavn` | string | <1% | display (name at time of landing, may differ from current) |
| `registreringsmerke_seddel` | string | <1% | vessel registration mark |

**The orgnr is NOT in fangstdata.** You must join via `radiokallesignal_seddel` to `fiskeridir/parsed/v1/state/{date}.parquet` on `radio_call_sign` to get orgnr. ~90% match rate. The 10% that don't match are foreign vessels landing in Norway.

### Catch metrics

| Column | Type | Description |
|---|---|---|
| `rundvekt` | float64 | **Round weight in kg** (headline catch figure) |
| `fangstverdi` | float64 | Catch value in NOK (what the salgslag paid the vessel) |
| `produktvekt` | float64 | Product weight (after processing, ≤ rundvekt) |
| `bruttovekt` | float64 | Gross weight including packaging |
| `enhetspris_for_fisker` | float64 | NOK per kg paid to vessel |
| `belop_for_fisker` | float64 | Total NOK to vessel for this line |
| `antall_stykk` | int | Piece count (for species sold by unit, e.g., king crab) |

**Gotcha**: `fangstverdi` can be 0 or negative for some sluttsedler (processing fees, quality deductions). Filter `fangstverdi > 0` for revenue analysis.

### Classification

| Column | Description | Cardinality |
|---|---|---|
| `art` | Species (Norwegian) | ~156 distinct |
| `art_fao` | FAO species code | ~156 |
| `art_hovedgruppe` | Species group (Torskefisk, Pelagisk, Skalldyr, ...) | ~8 |
| `redskap_hovedgruppe` | Gear category | 4: Trål, Not, Konvensjonelle, Annet |
| `kvotetype` | Quota type used | ~10 (97% = "Vanlig kvote") |
| `lengdegruppe` | FDIR vessel length group | 5: Under 11m, 11-14.99m, 15-20.99m, 21-27.99m, 28m+ |

### Time

| Column | Type | Description |
|---|---|---|
| `fangstar` | string (castable to int) | Catch year |
| `siste_fangstdato` | string (YYYY-MM-DD) | Last fishing date in trip |
| `landingsdato` | string (YYYY-MM-DD) | Date of delivery to buyer |
| `landingsmaned` | string | Landing month name |

**Gotcha**: `fangstar` is string in the parquet, not int. Cast before GROUP BY or you get string sorting ("2020" < "2021" works, but comparisons with integers fail silently in some engines).

### Geography

| Column | Description |
|---|---|
| `hovedomrade` | Main fishing area (e.g., "Norskehavet", "Barentshavet") |
| `kyst_hav_kode` | Coast (K) vs ocean (H) |
| `landingskommune` | Municipality where catch was delivered |
| `lon_hovedomrade`, `lat_hovedomrade` | Centroid of fishing area |

## Volume

| Year | Rows | Distinct vessels | Catch (kt) | Value (BNOK) |
|---|---|---|---|---|
| 2020 | 856K | 4,556 | 2,501 | 21.5 |
| 2021 | 952K | 4,669 | 2,594 | 23.5 |
| 2022 | 948K | 4,766 | 2,705 | 30.0 |
| 2023 | 969K | 4,821 | 2,621 | 31.3 |
| 2024 | 988K | 4,730 | 2,707 | 36.0 |

## GCS layout

```
gs://sondre_brreg_data/fangstdata/parsed/v1/year={year}/part-0.parquet
```

Hive-partitioned by year. One file per year. Total ~900 MB across all years.

## Common queries

```sql
-- Annual catch per vessel (join to orgnr at query time)
SELECT f.fartoy_id, fr.orgnr, f.fangstar,
  SUM(f.rundvekt)/1000 AS tonnes,
  SUM(f.fangstverdi)/1000 AS value_knok
FROM fangstdata f
LEFT JOIN fartoy fr ON f.radiokallesignal_seddel = fr.radio_call_sign
GROUP BY 1, 2, 3

-- YTD comparison (requires siste_fangstdato filtering)
-- Species concentration (Herfindahl index per vessel-year)
-- CPUE = SUM(rundvekt) / COUNT(DISTINCT siste_fangstdato) per vessel-year
```

## Downstream

→ fleet_panel (gold): joined to fartøyregisteret on callsign, aggregated per vessel-year
→ capacity_utilization (gold): aggregated by lengdegruppe × gear × year
