# create_alderman_data

## Purpose

Builds the cleaned Chicago alderman term table (1983–2026) and monthly ward-by-alderman panel (1984–2026) from `adjudication/alderman_terms.csv`, cross-validated 100% against all 29 full-50-ward official 1984–1998 City Council Journal roll calls (1,450 / 1,450 ward-meetings).

## Inputs

- `adjudication/alderman_terms.csv` (verified ward-level service intervals, 1983-05-02 through 2026-09-27)

## Outputs

- `output/chicago_alderman_terms.csv`
- `output/chicago_alderman_panel.csv`
