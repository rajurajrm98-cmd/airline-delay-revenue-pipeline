# Airline Flight Delay and Revenue Pipeline

## Architecture
Daily CSV -> Landing Volume (S3 in production) -> Auto Loader -> Bronze -> Silver (+ Quarantine) -> Gold
Storage: Delta Lake. Code: GitHub. Deployment: Jenkins.

## Tables
| Layer | Table | Description |
|---|---|---|
| Bronze | bronze_flights | Raw data with audit columns |
| Silver | silver_flights | Typed, deduplicated, valid records only |
| Quarantine | quarantine_flights | Rejected records with reason |
| Gold | gold_flight_status | Delay minutes and DELAYED / ON_TIME flag (over 45 min) |
| Gold | gold_route_summary | Flights, passengers, revenue, on-time % per route |

## Rollback
View history: DESCRIBE HISTORY workspace.default.silver_flights
Restore: RESTORE TABLE workspace.default.silver_flights TO VERSION AS OF <n>

## Access required
- Read access to landing location
- Write access to target schema
- Databricks token (stored as a Jenkins credential)
