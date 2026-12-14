# setup_environment

## Purpose

Checks and records the R package environment and builds the task-local Python virtual environment used by `tasks/shared/code/report.py` (DuckDB + pandas) to generate deterministic dataset reports via `SaveData`.

## Inputs

- `code/packages.R`
- `code/report_requirements.txt`
- `code/setup_python_env.sh`

## Outputs

- `output/R_packages.txt`
- `output/Python_report_packages.txt`
- `output/python-env/` (local Python venv for `report.py`)
