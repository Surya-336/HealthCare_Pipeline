"""Run the healthcare pipeline: bronze -> silver -> gold dims -> gold facts -> validate.

Keep this file in the project root and run:  python main.py
"""
import importlib
import os
import sys
import time
from pathlib import Path

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parent
SKIP_DIRS = {"venv", ".venv", "env", ".env", "site-packages", ".git"}

# silver_clean.py reads these when it is imported, so set them first
load_dotenv(ROOT / ".env")
os.environ.setdefault("PROJECT_ROOT", str(ROOT))
os.environ.setdefault("BRONZE_PATH", str(ROOT / "data" / "bronze" / "csv"))
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable


def find_file(name):
    """Find one .py file anywhere inside the project."""
    matches = [p for p in ROOT.rglob(name)
               if not SKIP_DIRS & set(p.relative_to(ROOT).parts)]
    if len(matches) != 1:
        raise RuntimeError(f"Expected exactly one {name} under {ROOT}, found: {matches}")
    return matches[0]


def load_module(name):
    """Import a pipeline script, whichever folder it is in."""
    relative = find_file(f"{name}.py").relative_to(ROOT).with_suffix("")
    return importlib.import_module(".".join(relative.parts))


# makes "from configure.config import ..." work
sys.path.insert(0, str(ROOT))
sys.path.insert(1, str(find_file("config.py").parent.parent))

ingest = load_module("ingest")
silver = load_module("silver_clean")
dim = load_module("dim")
fact = load_module("fact")
validate = load_module("validate")
db = load_module("db")


def require_fresh(paths, since):
    """Most functions only print their errors, so check the files were really written."""
    stale = [str(p) for p in paths
             if not p.exists() or p.stat().st_mtime < since - 2]
    if stale:
        raise RuntimeError("These outputs were not created in this run "
                           f"(see the error printed above): {stale}")


def require_existing(paths):
    """Check outputs whose timestamp may be changed asynchronously by OneDrive."""
    stale = [str(p) for p in paths
             if not p.exists() or p.stat().st_size == 0]
    if stale:
        raise RuntimeError("These expected outputs are missing or empty "
                           f"(see the error printed above): {stale}")

# / ---------------------------------------------------------------------------------------- /

def run_bronze():
    start = time.time()
    raw_files = list(ingest.source_path.glob("*.csv"))
    if not raw_files:
        raise RuntimeError(f"No CSV files found in {ingest.source_path}")
    ingest.extract_data()
    require_fresh([ingest.bronze_path / f.name for f in raw_files], start)


def run_silver():
  
    steps = {
        "patients": silver.patient_silver,
        "hospitals": silver.hospital_silver,
        "providers": silver.providers_silver,
        "encounters": silver.encounters_silver,
        "observations": silver.observations_silver,
        "medications": silver.medications_silver,
        "conditions": silver.conditions_silver,
    }

    for table, clean in steps.items():
        source = silver.BRONZE_PATH / f"{table}.csv"
        if not source.exists():
            raise RuntimeError(f"Missing bronze file: {source}")
        
        if clean(source) is None:
            raise RuntimeError(f"Silver cleaning failed for {table}; "
                               "the cleaner returned no result.")
    output_names = {
        "patients": "patients_silver.csv",
        "hospitals": "hospital_silver.csv",
        "providers": "providers_silver.csv",
        "encounters": "encounters_silver.csv",
        "observations": "observations_silver.csv",
        "medications": "medications_silver.csv",
        "conditions": "conditions_silver.csv",
    }

    require_existing([dim.silver_csv_file / output_names[t] 
                      for t in steps])


# / ------------------------------------------------------------------------------------- /

def run_dimensions():
    
    folder = dim.silver_csv_file
    dim.patient_dim_table(folder / "patients_silver.csv")
    dim.hospital_dim_table(folder / "hospital_silver.csv")
    dim.providers_dim_table(folder / "providers_silver.csv")
    dim.create_dim_date(folder / "encounters_silver.csv")
    names = ["patients", "hospital", "providers", "date"]
    require_existing([dim.gold_path / f"dim_{n}.csv" for n in names])


def run_facts():
    folder = fact.silver_csv_file
    fact.encounters_fact_table(folder / "encounters_silver.csv")
    fact.observations_fact_table(folder / "observations_silver.csv")
    fact.medications_fact_table(folder / "medications_silver.csv")
    fact.conditions_fact_table(folder / "conditions_silver.csv")
    names = ["encounters", "observations", "medications", "conditions"]
    require_existing([fact.gold_path / f"fact_{n}.csv" for n in names])


def run_validation():
    validate.validate_gold_layer(silver.spark)


# / ------------------------------------------------------------------------------------ /
def main():
    stages = [
        ("Bronze ingestion", run_bronze),
        ("Silver cleaning", run_silver),
        ("Gold dimensions", run_dimensions),
        ("Gold facts", run_facts),
        ("Gold validation", run_validation),
        ("PostgreSQL load", db.main),
    ]


    try:
        for name, stage in stages:
            print(f"\n========== {name} ==========")
            start = time.time()

            stage()
            print(f"---------- {name} finished in {time.time() - start:.1f}s")

        print("\nPipeline completed successfully.")


    except Exception as e:
        print(f"\nPipeline failed at '{name}': {e}")
        sys.exit(1)


    finally:
        silver.spark.stop()


if __name__ == "__main__":
    main()
