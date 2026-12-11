"""SKU Integration for Multichannel Sales.

Run a single refresh with --run-once, or use --loop-hourly for repeated checks.
The default run uses only synthetic data. See README.md for the feed contract.
"""

from __future__ import annotations

import argparse
from contextlib import contextmanager
import hashlib
import json
import logging
from logging.handlers import RotatingFileHandler
import os
from pathlib import Path
import platform
import sys
from tempfile import NamedTemporaryFile
import time
from typing import Any, Iterator, TextIO
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

import numpy as np
import pandas as pd

try:
    import chardet
except ImportError:  # UTF-8 feeds do not require the optional detector.
    chardet = None


APP_NAME = Path(__file__).stem
SCHEMA_VERSION = 2
CATALOG_COLUMNS = [
    "product_id",
    "aic",
    "ean",
    "description",
    "supplier",
    "catalog_qty",
    "catalog_unit_price",
]
EXPORT_COLUMNS = [
    "product_id",
    "aic",
    "ean",
    "sku",
    "description",
    "supplier",
    "selected_unit_price",
    "sellable_qty",
    "source_coverage",
    "selected_price_source",
    "stock_constraint_source",
    "price_gap",
    "price_gap_pct",
    "stock_gap",
    "availability_status",
    "catalog_alignment_status",
    "sellable_inventory_value",
    "price_gap_flag",
    "stock_gap_flag",
    "catalog_gap_flag",
    "review_priority",
    "supplier_coverage",
    "qty_a",
    "qty_b",
    "catalog_qty",
    "unit_price_a",
    "unit_price_b",
    "catalog_unit_price",
]


class FeedValidationError(ValueError):
    """A validation message safe to log without including raw record values."""


def env_path(name: str, default: str | Path) -> Path:
    """Resolve an optional local path override."""
    return Path(os.getenv(name) or default).expanduser()


class Settings:
    """Read settings for one job, independently of module import time."""

    def __init__(self) -> None:
        mode = os.getenv("SKU_DEMO_MODE", "1")
        if mode not in {"0", "1"}:
            raise FeedValidationError("SKU_DEMO_MODE must be 0 or 1")
        self.demo_mode = mode == "1"
        self.base_dir = env_path(
            "SKU_SYNC_BASE_DIR", "sku_sync_demo" if self.demo_mode else "sku_sync"
        )
        self.raw_dir = env_path("SKU_SYNC_RAW_DIR", self.base_dir / "raw")
        self.output_dir = env_path("SKU_SYNC_OUTPUT_DIR", self.base_dir / "output")
        self.state_dir = env_path("SKU_SYNC_STATE_DIR", self.base_dir / "state")
        self.log_dir = env_path("SKU_SYNC_LOG_DIR", self.base_dir / "logs")
        self.source_a_path = env_path("SKU_SOURCE_A_PATH", self.raw_dir / "source_a_inventory.csv")
        self.source_b_path = env_path("SKU_SOURCE_B_PATH", self.raw_dir / "source_b_inventory.txt")
        self.catalog_api_url = os.getenv("SKU_CATALOG_API_URL", "")
        self.catalog_api_token = os.getenv("SKU_CATALOG_API_TOKEN", "")
        self.api_timeout_seconds = int(os.getenv("SKU_API_TIMEOUT_SECONDS", "30"))
        self.api_retries = int(os.getenv("SKU_API_RETRIES", "3"))
        if self.api_timeout_seconds < 1 or self.api_retries < 1:
            raise FeedValidationError("API timeout and maximum attempts must be positive")
        self.state_path = self.state_dir / "last_successful_run.json"
        self.output_path = self.output_dir / "sku_inventory_latest.csv"
        self.api_snapshot_path = self.raw_dir / "catalog_api_last_response.json"
        inputs = {self.source_a_path.resolve(), self.source_b_path.resolve()}
        outputs = {
            p.resolve()
            for p in (
                self.output_path,
                self.state_path,
                self.api_snapshot_path,
                self.log_dir / f"{APP_NAME}.log",
            )
        }
        if inputs & outputs or len(inputs) != 2:
            raise FeedValidationError("Use separate paths for supplier feeds and generated files")


def configure_logging(settings: Settings) -> logging.Logger:
    """Configure console and rotating-file logging.

    On a Windows server this log is the first place to check after a scheduled
    run. Rotating logs prevent the task from filling disk over time while still
    keeping recent execution history available for support and audit review.
    """
    settings.log_dir.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger(APP_NAME)
    logger.setLevel(logging.INFO)
    for handler in list(logger.handlers):
        logger.removeHandler(handler)
        handler.close()

    formatter = logging.Formatter("%(asctime)s | %(levelname)s | %(name)s | %(message)s")

    file_handler = RotatingFileHandler(
        settings.log_dir / f"{APP_NAME}.log",
        maxBytes=2_000_000,
        backupCount=5,
        encoding="utf-8",
    )
    file_handler.setFormatter(formatter)
    logger.addHandler(file_handler)

    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setFormatter(formatter)
    logger.addHandler(console_handler)
    return logger


def ensure_demo_inputs(settings: Settings, logger: logging.Logger) -> None:
    """Create missing synthetic feeds only at the default offline paths."""
    if not settings.demo_mode:
        return
    settings.raw_dir.mkdir(parents=True, exist_ok=True)
    if (
        settings.source_a_path == settings.raw_dir / "source_a_inventory.csv"
        and not settings.source_a_path.exists()
    ):
        logger.info("Creating synthetic Source A file")
        rows = [
            [
                "12345678",
                "Hydrating Gel 50ml",
                "Supplier Alpha",
                "12,50",
                "8000000000012",
                "9,10",
                "",
                "",
                24,
                "",
                "",
                "",
                "",
                "",
                22,
                "SKU-A-001",
            ],
            [
                "23456789",
                "Vitamin C Tablets",
                "Supplier Alpha",
                "18,90",
                "8000000000029",
                "13,75",
                "",
                "",
                8,
                "",
                "",
                "",
                "",
                "",
                10,
                "SKU-A-002",
            ],
            [
                "34567890",
                "Digital Thermometer",
                "Supplier Alpha",
                "21,00",
                "8000000000036",
                "16,40",
                "",
                "",
                0,
                "",
                "",
                "",
                "",
                "",
                22,
                "SKU-A-003",
            ],
        ]
        pd.DataFrame(rows).to_csv(
            settings.source_a_path,
            sep=";",
            mode="x",
            header=False,
            index=False,
            encoding="utf-8",
        )

    if (
        settings.source_b_path == settings.raw_dir / "source_b_inventory.txt"
        and not settings.source_b_path.exists()
    ):
        logger.info("Creating synthetic Source B file")
        lines = [
            "AIC000001|8000000000012|012345678|Supplier Beta|Hydrating Gel 50ml|19|9.40|22|12.50|SKU-B-001|Y|",
            "AIC000002|8000000000029|023456789|Supplier Beta|Vitamin C Tablets|10|13.10|10|18.90|SKU-B-002|Y|",
            "AIC000003|             |034567890|Supplier Beta|Digital Thermometer|4|16.90|22|21.00|SKU-B-003|Y|",
        ]
        with settings.source_b_path.open("x", encoding="utf-8") as handle:
            handle.write("\n".join(lines))


def file_fingerprint(path: Path) -> dict[str, Any]:
    """Return a stable fingerprint for a local input file.

    The hourly process uses this metadata to decide whether a file changed since
    the previous successful run. The SHA-256 hash is more reliable than modified
    timestamps alone when files are copied or re-saved by external systems.
    """
    if not path.exists():
        return {"exists": False, "path": path.name}

    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)

    stat = path.stat()
    return {
        "exists": True,
        "path": path.name,
        "size": stat.st_size,
        "modified_utc": int(stat.st_mtime),
        "sha256": digest.hexdigest(),
    }


def stable_payload_hash(payload: Any) -> str:
    """Hash an API payload after deterministic JSON serialization."""
    encoded = json.dumps(payload, sort_keys=True, ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def load_state(path: Path) -> dict[str, Any]:
    """Load the previous successful run state, if one exists."""
    if not path.exists():
        return {}
    return json.loads(path.read_text(encoding="utf-8"))


@contextmanager
def atomic_output(path: Path) -> Iterator[TextIO]:
    """Publish a complete file in one rename, even when replacing an older run."""
    path.parent.mkdir(parents=True, exist_ok=True)
    handle = NamedTemporaryFile(
        mode="w", encoding="utf-8", newline="", dir=path.parent, delete=False
    )
    temporary = Path(handle.name)
    try:
        with handle:
            yield handle
        temporary.replace(path)  # On Windows the file must be closed before replacement.
    finally:
        temporary.unlink(missing_ok=True)


def save_state(path: Path, state: dict[str, Any]) -> None:
    """Persist the run record without truncating the previous one on error."""
    with atomic_output(path) as handle:
        json.dump(state, handle, indent=2, sort_keys=True)


def fetch_catalog_api(settings: Settings, logger: logging.Logger) -> list[dict[str, Any]]:
    """Read an offline catalog or GET a JSON array, optionally under products."""
    if settings.demo_mode:
        logger.info("Using synthetic catalog records")
        return [
            {
                "product_id": "012345678",
                "aic": "AIC000001",
                "ean": "8000000000012",
                "description": "Hydrating Gel 50ml",
                "supplier": "Catalog Brand A",
                "catalog_qty": 21,
                "catalog_unit_price": 9.25,
            },
            {
                "product_id": "023456789",
                "aic": "AIC000002",
                "ean": "8000000000029",
                "description": "Vitamin C Tablets",
                "supplier": "Catalog Brand B",
                "catalog_qty": 7,
                "catalog_unit_price": 13.55,
            },
            {
                "product_id": "099999999",
                "aic": "AIC000999",
                "ean": "8000000000999",
                "description": "Catalog Only Product",
                "supplier": "Catalog Brand Z",
                "catalog_qty": 3,
                "catalog_unit_price": 8.90,
            },
        ]

    url = urlsplit(settings.catalog_api_url)
    if url.scheme not in {"http", "https"} or not url.hostname or url.username is not None:
        raise FeedValidationError("Set SKU_CATALOG_API_URL to a catalog HTTP(S) endpoint")
    request = Request(settings.catalog_api_url, headers={"Accept": "application/json"})
    if settings.catalog_api_token:
        if url.scheme != "https":
            raise FeedValidationError("SKU_CATALOG_API_URL must use HTTPS with a token")
        request.add_unredirected_header("Authorization", f"Bearer {settings.catalog_api_token}")

    for attempt in range(1, settings.api_retries + 1):
        try:
            with urlopen(request, timeout=settings.api_timeout_seconds) as response:
                payload = json.load(response)
            break
        except (URLError, TimeoutError, ConnectionError) as exc:
            transient = not isinstance(exc, HTTPError) or exc.code in {408, 429, 500, 502, 503, 504}
            if not transient or attempt == settings.api_retries:
                raise RuntimeError(f"Catalog GET failed after {attempt} attempt(s)") from exc
            logger.warning(
                "Retrying catalog GET after attempt %s of %s", attempt, settings.api_retries
            )
            time.sleep(min(2**attempt, 30))

    records = payload.get("products") if isinstance(payload, dict) else payload
    if (
        not isinstance(records, list)
        or not records
        or not all(isinstance(item, dict) for item in records)
    ):
        raise FeedValidationError(
            "Expected a non-empty list of catalog records or a products array"
        )
    return records


def detect_encoding(path: Path, sample_size: int = 100_000) -> str:
    """Inspect only a bounded prefix. ASCII prefixes are valid UTF-8."""
    if chardet is None:
        return "utf-8"
    with path.open("rb") as handle:
        encoding = chardet.detect(handle.read(sample_size)).get("encoding")
    return "utf-8" if not encoding or encoding.lower() == "ascii" else encoding


def normalize_product_id(series: pd.Series, width: int = 9) -> pd.Series:
    """Validate numeric business keys before padding them to a common width."""
    keys = series.astype("string").str.strip().str.replace(r"\.0$", "", regex=True)
    if not keys.str.fullmatch(rf"[0-9]{{1,{width}}}", na=False).all():
        raise FeedValidationError(f"product_id must contain 1 to {width} digits")
    return keys.str.zfill(width)


def clean_text(series: pd.Series) -> pd.Series:
    """Keep missing values nullable so other sources can fill them."""
    return series.astype("string").str.strip().replace("", pd.NA)


def parse_decimal(series: pd.Series) -> pd.Series:
    """Parse finite non-negative commercial values in either decimal convention."""
    text = clean_text(series).str.replace(",", ".", regex=False)
    values = pd.to_numeric(text, errors="coerce").astype("float64")
    if not np.isfinite(values).all() or values.lt(0).any():
        raise FeedValidationError(f"{series.name} must contain finite non-negative numbers")
    return values


def parse_quantity(series: pd.Series) -> pd.Series:
    """Require whole units and keep missing sides of outer joins nullable."""
    text = clean_text(series).str.replace(r"[.,]0+$", "", regex=True)
    if not text.str.fullmatch("[0-9]+", na=False).all():
        raise FeedValidationError(f"{series.name} must contain non-negative whole units")
    return text.astype("Int64")


def read_supplier_feed(path: Path, separator: str, columns: list[str]) -> pd.DataFrame:
    """Require the positional feed layout before assigning commercial fields."""
    frame = pd.read_csv(
        path,
        sep=separator,
        header=None,
        dtype="string",
        keep_default_na=False,
        encoding=detect_encoding(path),
        engine="python",
    )
    if frame.shape[1] != len(columns) or frame.isna().any().any():
        raise FeedValidationError(f"Expected {len(columns)} fields in every supplier row")
    frame.columns = columns
    frame = frame.loc[:, ~frame.columns.str.startswith("unused")].copy()
    frame["product_id"] = normalize_product_id(frame["product_id"])
    for column in frame.columns.intersection(["description", "supplier", "ean", "sku", "aic"]):
        frame[column] = clean_text(frame[column])
    frame["qty"] = parse_quantity(frame["qty"])
    for column in ("unit_price", "list_price", "vat_rate"):
        frame[column] = parse_decimal(frame[column])
    return frame


def read_source_a(path: Path) -> pd.DataFrame:
    """Read the 16-field semicolon feed, including decimal-comma prices."""
    return read_supplier_feed(
        path,
        ";",
        [
            "product_id",
            "description",
            "supplier",
            "list_price",
            "ean",
            "unit_price",
            "unused_1",
            "unused_2",
            "qty",
            "unused_3",
            "unused_4",
            "unused_5",
            "unused_6",
            "unused_7",
            "vat_rate",
            "sku",
        ],
    )


def read_source_b(path: Path) -> pd.DataFrame:
    """Read the pipe feed, including its trailing empty field."""
    return read_supplier_feed(
        path,
        "|",
        [
            "aic",
            "ean",
            "product_id",
            "supplier",
            "description",
            "qty",
            "unit_price",
            "vat_rate",
            "list_price",
            "sku",
            "feed_flag",
            "unused",
        ],
    )


def read_catalog_api(records: list[dict[str, Any]]) -> pd.DataFrame:
    """Validate each catalog record, including those from the notebook XML adapter."""
    if not isinstance(records, list) or not records:
        raise FeedValidationError("Catalog records must be a non-empty list")
    for number, item in enumerate(records, start=1):
        if not isinstance(item, dict):
            raise FeedValidationError(f"Catalog record {number} must be an object")
        missing = sorted(set(CATALOG_COLUMNS) - item.keys())
        if missing:
            raise FeedValidationError(f"Catalog record {number} missing required fields: {missing}")
        for key in ("description", "supplier", "aic", "ean"):
            if key == "ean" and item[key] is None:
                continue
            if not isinstance(item[key], str) or (key != "ean" and not item[key].strip()):
                raise FeedValidationError(f"Catalog record {number} has invalid {key}")
    frame = pd.DataFrame.from_records(records, columns=CATALOG_COLUMNS)
    frame["product_id"] = normalize_product_id(frame["product_id"])
    for column in ("description", "supplier", "aic", "ean"):
        frame[column] = clean_text(frame[column])
    frame["catalog_qty"] = parse_quantity(frame["catalog_qty"])
    frame["catalog_unit_price"] = parse_decimal(frame["catalog_unit_price"])
    return frame


def validate_inputs(source_a: pd.DataFrame, source_b: pd.DataFrame, catalog: pd.DataFrame) -> None:
    """Stop duplicate keys and invalid prices or quantities before joins."""
    for name, frame, prefix in [
        ("Source A", source_a, ""),
        ("Source B", source_b, ""),
        ("Catalog", catalog, "catalog_"),
    ]:
        if frame.empty or frame["product_id"].isna().any():
            raise FeedValidationError(f"{name} has no rows or missing product_id values")
        if frame["product_id"].duplicated().any():
            raise FeedValidationError(f"{name} has duplicate product_id values")
        for field in ("qty", "unit_price"):
            values = frame[prefix + field]
            if values.isna().any() or not np.isfinite(values).all() or values.lt(0).any():
                raise FeedValidationError(f"{name} has invalid {field} values")
        if frame[prefix + "qty"].mod(1).ne(0).any():
            raise FeedValidationError(f"{name} has fractional quantities")


def reconcile_suppliers(source_a: pd.DataFrame, source_b: pd.DataFrame) -> pd.DataFrame:
    """Keep both feeds' evidence. Only a pair of observations confirms stock."""
    fields = ["product_id", "ean", "sku", "description", "supplier", "qty", "unit_price"]
    suppliers = source_a[fields].merge(
        source_b[fields + ["aic"]],
        on="product_id",
        how="outer",
        suffixes=("_a", "_b"),
        indicator=True,
        validate="one_to_one",
    )
    suppliers["supplier_coverage"] = (
        suppliers.pop("_merge")
        .map(
            {
                "both": "both",
                "left_only": "source_a_only",
                "right_only": "source_b_only",
            }
        )
        .astype("string")
    )
    paired = suppliers["supplier_coverage"].eq("both")
    for field in ("ean", "sku", "description", "supplier"):
        suppliers[field] = suppliers.pop(field + "_b").fillna(suppliers.pop(field + "_a"))

    a_price, b_price = suppliers["unit_price_a"], suppliers["unit_price_b"]
    a_qty, b_qty = suppliers["qty_a"], suppliers["qty_b"]
    # Preserve the original tie-break in favour of Source B.
    use_b_price, use_b_qty = b_price.ge(a_price), b_qty.le(a_qty)
    suppliers["selected_unit_price"] = b_price.where(use_b_price, a_price).where(paired)
    suppliers["sellable_qty"] = b_qty.where(use_b_qty, a_qty).where(paired).astype("Int64")
    for column, use_b in [
        ("selected_price_source", use_b_price),
        ("stock_constraint_source", use_b_qty),
    ]:
        suppliers[column] = (
            pd.Series("Source A", index=suppliers.index, dtype="string")
            .mask(use_b, "Source B")
            .where(paired)
        )

    suppliers["stock_gap"] = b_qty - a_qty
    suppliers["price_gap"] = (b_price - a_price).round(2)
    lower_price = np.minimum(a_price, b_price)
    relative_gap = suppliers["price_gap"].abs() / lower_price.where(lower_price.gt(0))
    suppliers["price_gap_pct"] = relative_gap.round(4)
    # Compare before rounding the displayed ratio. A zero denominator has no ratio.
    suppliers["price_gap_flag"] = relative_gap.gt(0.05)
    return suppliers


def build_integrated_dataset(
    source_a: pd.DataFrame,
    source_b: pd.DataFrame,
    catalog: pd.DataFrame,
) -> pd.DataFrame:
    """Build one review row per product in the union of all three inputs."""
    validate_inputs(source_a, source_b, catalog)
    suppliers = reconcile_suppliers(source_a, source_b)
    result = suppliers.merge(
        catalog,
        on="product_id",
        how="outer",
        suffixes=("", "_catalog"),
        indicator=True,
        validate="one_to_one",
    )
    for field in ("aic", "ean", "description", "supplier"):
        result[field] = result[field].fillna(result.pop(field + "_catalog"))
    result["ean"] = result["ean"].fillna("UNKNOWN")
    result["sku"] = result["sku"].mask(result["_merge"].eq("right_only"), "CATALOG_ONLY")
    result["supplier_coverage"] = result["supplier_coverage"].fillna("neither")
    result["source_coverage"] = (
        result["_merge"]
        .map(
            {
                "both": "supplier_and_catalog",
                "left_only": "supplier_only",
                "right_only": "catalog_only",
            }
        )
        .astype("string")
    )
    result["catalog_alignment_status"] = (
        result["_merge"]
        .map(
            {
                "both": "matched",
                "left_only": "missing_from_catalog",
                "right_only": "missing_from_supplier_feeds",
            }
        )
        .astype("string")
    )

    qty = result["sellable_qty"]
    result["availability_status"] = "unconfirmed"
    result.loc[qty.eq(0), "availability_status"] = "out_of_stock"
    result.loc[qty.between(1, 5), "availability_status"] = "low_stock"
    result.loc[qty.gt(5), "availability_status"] = "in_stock"
    result["sellable_inventory_value"] = (result["selected_unit_price"] * qty).round(2)
    result["price_gap_flag"] = result["price_gap_flag"].astype("boolean").fillna(False)
    result["stock_gap_flag"] = result["stock_gap"].abs().gt(5).fillna(False)
    result["catalog_gap_flag"] = result["_merge"].ne("both")

    # Highest priority wins. All the underlying flags remain in the export.
    result["review_priority"] = "no_action"
    result.loc[result["price_gap_flag"] | result["stock_gap_flag"], "review_priority"] = (
        "commercial_review"
    )
    result.loc[qty.eq(0), "review_priority"] = "stock_replenishment"
    result.loc[result["catalog_gap_flag"], "review_priority"] = "catalog_mapping"
    unpaired = result["supplier_coverage"].isin(["source_a_only", "source_b_only"])
    result.loc[unpaired, "review_priority"] = "stock_verification"

    result = result[EXPORT_COLUMNS].sort_values("product_id").reset_index(drop=True)
    expected = set(source_a.product_id) | set(source_b.product_id) | set(catalog.product_id)
    if not result.product_id.is_unique or set(result.product_id) != expected:
        raise FeedValidationError("Export must contain exactly one row per input product")
    paired = result.supplier_coverage.eq("both")
    for field in ("sellable_qty", "selected_unit_price", "sellable_inventory_value"):
        if (
            not result[field].notna().eq(paired).all()
            or not np.isfinite(result.loc[paired, field]).all()
        ):
            raise FeedValidationError(f"Expected a finite {field} only for paired products")
    return result


def runtime_versions() -> dict[str, str | None]:
    """Record the same parser and calculation versions in both entry points."""
    return {
        "python": platform.python_version(),
        "pandas": pd.__version__,
        "numpy": np.__version__,
        "chardet": chardet.__version__ if chardet is not None else None,
    }


def source_snapshot(settings: Settings, catalog_records: list[dict[str, Any]]) -> dict[str, Any]:
    """Record which local files and catalog response produced the export."""
    return {
        "source_a": file_fingerprint(settings.source_a_path),
        "source_b": file_fingerprint(settings.source_b_path),
        "catalog_api_hash": stable_payload_hash(catalog_records),
        "demo_mode": settings.demo_mode,
    }


def should_refresh(state: dict[str, Any], snapshot: dict[str, Any], output_path: Path) -> bool:
    """Refresh after an input or schema change, or a missing or damaged export."""
    return (
        state.get("schema_version") != SCHEMA_VERSION
        or state.get("last_snapshot") != snapshot
        or not output_path.is_file()
        or state.get("output_sha256") != file_fingerprint(output_path)["sha256"]
    )


def run_once(settings: Settings, logger: logging.Logger, force: bool = False) -> bool:
    """Check all sources and return whether a new validated CSV was published."""
    ensure_demo_inputs(settings, logger)
    records = fetch_catalog_api(settings, logger)
    snapshot = source_snapshot(settings, records)
    if not force and not should_refresh(
        load_state(settings.state_path), snapshot, settings.output_path
    ):
        logger.info("Inputs and export unchanged")
        return False

    source_a = read_source_a(settings.source_a_path)
    source_b = read_source_b(settings.source_b_path)
    catalog = read_catalog_api(records)
    result = build_integrated_dataset(source_a, source_b, catalog)
    if snapshot != source_snapshot(settings, records):
        raise RuntimeError("Supplier feeds changed during the refresh")

    counts = {
        "source_a": len(source_a),
        "source_b": len(source_b),
        "catalog": len(catalog),
        "paired_suppliers": int(result.supplier_coverage.eq("both").sum()),
        "supplier_union": int(result.supplier_coverage.ne("neither").sum()),
        "output": len(result),
    }
    if not settings.demo_mode:
        # Keep unrelated API fields out of the local snapshot.
        with atomic_output(settings.api_snapshot_path) as handle:
            json.dump(
                [{key: item[key] for key in CATALOG_COLUMNS} for item in records],
                handle,
                ensure_ascii=False,
            )

    with atomic_output(settings.output_path) as handle:
        result.to_csv(handle, index=False)
    save_state(
        settings.state_path,
        {
            "schema_version": SCHEMA_VERSION,
            "entry_point": f"{APP_NAME}.py",
            "versions": runtime_versions(),
            "last_success_epoch": int(time.time()),
            "last_snapshot": snapshot,
            "last_output_path": settings.output_path.name,
            "output_sha256": file_fingerprint(settings.output_path)["sha256"],
            "last_row_count": len(result),
            "row_counts": counts,
        },
    )
    logger.info("SKU inventory updated, row counts %s", counts)
    return True


def parse_args() -> argparse.Namespace:
    """Parse command-line options for single or recurring execution."""
    parser = argparse.ArgumentParser(description="SKU Integration for Multichannel Sales")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--run-once",
        action="store_true",
        help="Run one check/update cycle. Recommended for Windows Task Scheduler.",
    )
    mode.add_argument(
        "--loop-hourly",
        action="store_true",
        help="Run continuously and check sources every hour.",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Rebuild the output even if source fingerprints have not changed.",
    )
    parser.add_argument(
        "--interval-seconds",
        type=int,
        default=3600,
        help="Loop interval for --loop-hourly. Defaults to 3600 seconds.",
    )
    args = parser.parse_args()
    if args.interval_seconds < 1:
        parser.error("--interval-seconds must be positive")
    return args


def main() -> int:
    """Return a scheduler-friendly status or continue after a failed loop cycle."""
    args = parse_args()
    settings = Settings()
    logger = configure_logging(settings)
    while True:
        try:
            run_once(settings, logger, force=args.force)
        except Exception as exc:
            # Third-party errors may include payloads, private URLs or credentials.
            detail = str(exc) if isinstance(exc, FeedValidationError) else type(exc).__name__
            logger.error("SKU update failed (%s)", detail)
            if not args.loop_hourly:
                return 1
        else:
            if not args.loop_hourly:
                return 0
        time.sleep(args.interval_seconds)


if __name__ == "__main__":
    raise SystemExit(main())
