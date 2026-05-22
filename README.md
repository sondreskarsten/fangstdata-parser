# fangstdata-parser

Transforms raw fangstdata CSVs into query-ready hive-partitioned parquet. No CDC — this is panel data (one row per landing line), not state data.

## What's in each row?

One row = one line item on one sluttseddel. A single landing of mixed species produces multiple rows (one per species × product form × quality grade). There are 133 columns; the ones that matter for credit monitoring:

### Vessel identification
| Field | Example | Join to |
|---|---|---|
| `fartoy_id` | "12345" | fiskeridir vessel registry `vessel_id` |
| `radiokallesignal_seddel` | "LGWH" | fiskeridir `radio_call_sign` → orgnr |
| `fartoynavn` | "SLAATTERØY" | display name at time of landing |
| `registreringsmerke_seddel` | "M-0005-AV" | vessel registration mark |

### Catch metrics
| Field | Example | Use |
|---|---|---|
| `rundvekt` | 15230.5 | **Round weight in kg** — the headline catch figure |
| `fangstverdi` | 1523050.0 | **Catch value in NOK** — what the salgslag paid |
| `art` | "Torsk" | Species name (Norwegian) |
| `art_fao` | "COD" | Species FAO code |
| `redskap_hovedgruppe` | "Trål" | Gear category (Trål/Not/Konvensjonelle/Annet) |
| `kvotetype` | "Vanlig kvote" | Quota type used (97% = Vanlig kvote) |
| `besetning` | 8 | Crew size on this trip |

### Time and place
| Field | Example | Use |
|---|---|---|
| `fangstar` | 2024 | Catch year |
| `siste_fangstdato` | "2024-03-15" | Last fishing date in this trip |
| `landingsdato` | "2024-03-16" | Date of landing (delivery to buyer) |
| `hovedomrade` | "Norskehavet" | Main fishing area |
| `kyst_hav_kode` | "H" | Coast (K) or ocean (H) |
| `landingskommune` | "Ålesund" | Where delivered |

### Vessel characteristics (at time of landing)
| Field | Example | Use |
|---|---|---|
| `lengdegruppe` | "28 m og over" | FDIR length group — the industry's standard vessel classification |
| `storste_lengde` | 69.7 | Vessel length at landing time |
| `bruttotonnasje_annen` | 2187 | Gross tonnage |

## Why not CDC?

Fangstdata is not state data — there's no "current state" that changes. Each sluttseddel is a historical fact. The parser writes one parquet per year, overwriting when the source CSV updates (salgslag revisions). The `dokumentnummer` + `linjenummer` combination is unique per row across all years.

## GCS layout

```
gs://sondre_brreg_data/fangstdata/
├── raw/{year}.csv.zip                   from fangstdata-collector
└── parsed/v1/year={year}/part-0.parquet  hive-partitioned by year
```

## Key metrics derivable from this data

| Metric | Query | Credit use |
|---|---|---|
| Annual catch per vessel | `SUM(rundvekt) GROUP BY fartoy_id, fangstar` | Revenue proxy |
| YTD catch vs prior year | Filter by `siste_fangstdato <= today`, compare years | Early warning |
| Species concentration | `SUM(rundvekt) GROUP BY fartoy_id, art` / total | Diversification risk |
| CPUE (catch per unit effort) | `SUM(rundvekt) / COUNT(DISTINCT siste_fangstdato)` | Efficiency trend |
| Landing frequency | `COUNT(DISTINCT siste_fangstdato)` per vessel-year | Activity level |
| Value per tonne | `SUM(fangstverdi) / SUM(rundvekt) * 1000` | Pricing trend |

## Downstream consumers

→ **fleet_panel** (gold materialization): joins to fartøyregisteret on `radiokallesignal_seddel = radio_call_sign`, aggregates per vessel-year
→ **capacity_utilization** (gold): aggregates by lengdegruppe × gear × year for FDIR benchmarking
