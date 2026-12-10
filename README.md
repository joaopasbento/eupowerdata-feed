# eupowerdata-feed

The data feed of [eupowerdata.com](https://eupowerdata.com): GitHub Actions fetch the sources (ENTSO-E, OMIE, SMARD, Elexon, Ember and others) and publish what the site reads in `data/`.

## The price history of the Pro plan

The history of the day-ahead prices by day and by interval (each zone's years and the daily means, made by `fetch_price_history.py`) belongs to the Pro plan and is **not in this repository**: since 26 Nov 2026 it is kept in a private storage bucket that only the site reads. What stays here, public, is its index and the monthly means: `data/price-history/index.json` and `data/price-history/monthly.json`.

## Licences

What comes from the ENTSO-E Transparency Platform is published under CC BY 4.0 when it is on ENTSO-E's "List of data available for free re-use" (version of 18 October 2023), with the source named; what is not on that list stays visible, with its source, under the terms of the source, and is kept out of everything paid (rule of 15 Nov 2026). An entry or a block that is not under CC BY 4.0 says so in its `license` field (`source-terms`).

**The flow between France and Great Britain** (`data/cross-border-flows.json`) is one of these. Physical flows are on the list, but the list leaves out the data provided by the interconnector IFA (Interconnexion France-Angleterre), and the flow ENTSO-E gives for the border is the sum of IFA, IFA2 and ElecLink, so it includes IFA's data. Its two corridors, `FR→GB` and `GB→FR`, and its net flow, `FR-GB`, carry `license: source-terms` and a `license_note`. The same holds for the France-Great Britain flow in every file of the archive (`data/archive/cross-border-flows-*.json`), from the first day: the days written before 10 Dec 2026 do not carry the field, but are not under CC BY 4.0 either. The list also leaves out Nemo Link (Belgium-Great Britain), whose flow the feed does not publish.

## Files no longer published

`data/transition-pt.json` was the first version of the transition data, for Portugal only. Since 28 May 2026 `fetch_eurostat.py` writes every country to `data/transition.json`, which is what the site reads, so the old file stopped changing on that day. Nothing read it, and it was removed on 10 Dec 2026.
