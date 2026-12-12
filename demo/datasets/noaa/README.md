# NOAA precipitation demonstration inputs

Source is NOAA NCEI Global Historical Climatology Network Daily Summaries. The extract contains 30 daily precipitation measurements from 1–10 January 2024 across Central Park, Los Angeles International Airport, and Chicago O'Hare. The API request selected metric units, so `PRCP` is measured in millimetres. [Official dataset](https://www.ncei.noaa.gov/access/search/datasets/daily-summaries/) · [NOAA API documentation](https://www.ncei.noaa.gov/support/access-data-service-api-user-documentation) · [Original extraction query](https://www.ncei.noaa.gov/access/services/data/v1?dataset=daily-summaries&stations=USW00094728,USW00023174,USW00094846&startDate=2024-01-01&endDate=2024-01-10&format=csv&dataTypes=PRCP&units=metric&includeStationName=true)

| File | Contents |
| --- | --- |
| [source.csv](source.csv) | The downloaded NOAA response with station IDs, station names, dates, and observed precipitation. |
| [orders.csv](orders.csv) | Schema adapter for the registered pipeline. It carries NOAA station IDs as `region_id`, observed precipitation as `amount`, and retains the date as `observation_date`. The adapter assigns the pipeline's `completed` indicator to each selected measurement with a reported value. |
| [regions.json](regions.json) | Unique station IDs and names from the same extract, used for the pipeline join. |

The regional sales fixture retains its original names so the parser and migration stages follow the same source and target path. In this demonstration the column named `total_sales` represents the sum of measured precipitation for each station over the ten-day window. The changed candidate computes the largest single day's measurement instead. Both variants read the same pinned bytes in the local Spark worker.
