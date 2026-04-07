from pathlib import Path

import pandas as pd


def read_csv_raw(source_path: Path) -> pd.DataFrame:
	"""Read source CSV without business transformations."""
	try:
		return pd.read_csv(source_path, low_memory=False)
	except UnicodeDecodeError:
		return pd.read_csv(source_path, low_memory=False, encoding="latin-1")


def ingest_homicides(base_path: Path, ingestion_timestamp: pd.Timestamp) -> None:
	"""Ingest homicide reports from CSV to a single Parquet file."""
	source_path = base_path / "raw" / "database.csv"
	target_file = base_path / "data" / "bronze" / "kaggle_homicides" / "reports_raw.parquet"

	print(f"[INFO] Iniciando ingesta de homicidios desde: {source_path}")
	target_file.parent.mkdir(parents=True, exist_ok=True)

	df_homicides = read_csv_raw(source_path)
	df_homicides["ingestion_timestamp"] = ingestion_timestamp

	df_homicides.to_parquet(target_file, engine="pyarrow", index=False)
	print(f"[OK] Homicidios cargado en formato Parquet en: {target_file}")


def ingest_population(base_path: Path, ingestion_timestamp: pd.Timestamp) -> None:
	"""Ingest county population from CSV to a single Parquet file."""
	source_path = base_path / "raw" / "county_population.csv"
	target_file = base_path / "data" / "bronze" / "census" / "census_raw.parquet"

	print(f"[INFO] Iniciando ingesta de población desde: {source_path}")
	target_file.parent.mkdir(parents=True, exist_ok=True)

	df_population = read_csv_raw(source_path)
	df_population["ingestion_timestamp"] = ingestion_timestamp

	df_population.to_parquet(target_file, engine="pyarrow", index=False)
	print(f"[OK] Población cargada en formato Parquet en: {target_file}")


def main() -> None:
	# Base del proyecto: .../Lab
	base_path = Path(__file__).resolve().parents[1]
	ingestion_timestamp = pd.Timestamp.now(tz="UTC")

	print("[INFO] ===== Inicio pipeline Bronze Ingestion =====")
	print(f"[INFO] ingestion_timestamp (UTC): {ingestion_timestamp}")

	try:
		ingest_homicides(base_path, ingestion_timestamp)
	except Exception as exc:
		print(f"[ERROR] Falló la ingesta de homicidios: {exc}")

	try:
		ingest_population(base_path, ingestion_timestamp)
	except Exception as exc:
		print(f"[ERROR] Falló la ingesta de población: {exc}")

	print("[INFO] ===== Fin pipeline Bronze Ingestion =====")


if __name__ == "__main__":
	main()
