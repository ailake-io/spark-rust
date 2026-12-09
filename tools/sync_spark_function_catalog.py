#!/usr/bin/env python3
"""Refresh the checked-in function inventory from the pinned Apache Spark docs."""

from __future__ import annotations

import csv
import io
import re
import tarfile
from collections import Counter
from html.parser import HTMLParser
from pathlib import Path
from urllib.request import Request, urlopen


VERSION = "4.3.0"
DATAFUSION_SPARK_VERSION = "56.0.0"
ROOT = Path(__file__).resolve().parents[1]
OUTPUT = ROOT / "compat" / f"spark-{VERSION}"
PAGES = {
    "spark_sql_builtin": (
        f"https://spark.apache.org/docs/{VERSION}/sql-ref-functions-builtin.html",
        "native_rust_required; exact coverage and semantics not audited",
    ),
    "pyspark_sql_functions": (
        f"https://spark.apache.org/docs/{VERSION}/api/python/reference/pyspark.sql/functions.html",
        "native_plan_or_python_worker; exact API coverage not audited",
    ),
}


class FunctionTableParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.heading = ""
        self.heading_tag = ""
        self.heading_parts: list[str] = []
        self.in_heading = False
        self.in_table = False
        self.in_row = False
        self.in_cell = False
        self.cell_parts: list[str] = []
        self.cells: list[str] = []
        self.rows: list[tuple[str, str]] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag in {"h2", "h3", "h4"}:
            self.heading_tag = tag
            self.heading_parts = []
            self.in_heading = True
        elif tag == "table":
            self.in_table = True
        elif tag == "tr" and self.in_table:
            self.in_row = True
            self.cells = []
        elif tag in {"td", "th"} and self.in_row:
            self.in_cell = True
            self.cell_parts = []

    def handle_endtag(self, tag: str) -> None:
        if self.in_heading and tag == self.heading_tag:
            self.heading = self._clean("".join(self.heading_parts)).rstrip("#")
            self.in_heading = False
        elif self.in_cell and tag in {"td", "th"}:
            self.cells.append(self._clean("".join(self.cell_parts)))
            self.in_cell = False
        elif self.in_table and self.in_row and tag == "tr":
            if self.cells and self.cells[0] not in {"", "Function", "Name"}:
                self.rows.append((self.heading, self.cells[0]))
            self.in_row = False
        elif tag == "table":
            self.in_table = False

    def handle_data(self, data: str) -> None:
        if self.in_heading:
            self.heading_parts.append(data)
        if self.in_cell:
            self.cell_parts.append(data)

    @staticmethod
    def _clean(value: str) -> str:
        return " ".join(value.split())


def fetch(url: str) -> str:
    request = Request(url, headers={"User-Agent": "spark-rust-function-catalog/1.0"})
    with urlopen(request, timeout=45) as response:
        return response.read().decode("utf-8")


def extract(url: str) -> list[tuple[str, str]]:
    parser = FunctionTableParser()
    parser.feed(fetch(url))
    # Preserve source order while removing duplicate table rows.
    return list(dict.fromkeys(parser.rows))


def datafusion_spark_providers() -> dict[str, str]:
    archive_url = (
        "https://crates.io/api/v1/crates/datafusion-spark/"
        f"{DATAFUSION_SPARK_VERSION}/download"
    )
    request = Request(archive_url, headers={"User-Agent": "spark-rust-function-catalog/1.0"})
    with urlopen(request, timeout=45) as response:
        archive = response.read()

    providers: dict[str, str] = {}
    with tarfile.open(fileobj=io.BytesIO(archive), mode="r:gz") as crate:
        for member in crate.getmembers():
            if not member.isfile() or "/src/function/" not in member.name or not member.name.endswith(".rs"):
                continue
            source = crate.extractfile(member)
            if source is None:
                continue
            content = source.read().decode("utf-8")
            family = member.name.split("/src/function/", 1)[1].split("/", 1)[0]
            for match in re.finditer(
                r"make_udf_function(?:_with_config)?!\(\s*[^,]+,\s*((?:r#)?[A-Za-z_]\w*)",
                content,
            ):
                providers[match.group(1).removeprefix("r#")] = family
            if family == "aggregate" and member.name.endswith("/aggregate/mod.rs"):
                for name in re.findall(r"pub fn ([A-Za-z_]\w*)\(\)\s*->\s*Arc<AggregateUDF>", content):
                    providers[name] = "aggregate"
    return providers


def checked_in_datafusion_default_providers(path: Path) -> list[dict[str, str]]:
    """Retain the source-audited DataFusion default function inventory."""
    if not path.exists():
        return []
    expected_crates = {
        "datafusion-functions 56.0.0",
        "datafusion-functions-nested 56.0.0",
        "datafusion-functions-aggregate 56.0.0",
    }
    with path.open(encoding="utf-8", newline="") as source:
        return [
            row
            for row in csv.DictReader(source)
            if row["source_crate"] in expected_crates
            and row["status"] == "registered_by_with_default_features"
        ]


def sql_function_name(signature: str) -> str | None:
    match = re.match(r"^([A-Za-z_]\w*)\s*\(", signature)
    return match.group(1).lower() if match else None


def write_catalog(
    kind: str,
    url: str,
    requirement: str,
    spark_providers: dict[str, str],
    default_providers: dict[str, str],
) -> tuple[Counter[str], Counter[str]]:
    rows = extract(url)
    OUTPUT.mkdir(parents=True, exist_ok=True)
    path = OUTPUT / f"{kind}.csv"
    previous_statuses: dict[tuple[str, str], str] = {}
    previous_native_overrides: dict[tuple[str, str], str] = {}
    if path.exists():
        with path.open(encoding="utf-8", newline="") as previous:
            for row in csv.DictReader(previous):
                key = (row["category"], row["signature"])
                previous_statuses[key] = row["implementation_status"]
                override = row["datafusion_spark_override"]
                if override.startswith((
                    "native_rust",
                    "native_alias",
                    "native_connect_generator",
                    "custom_native_rust",
                    "Native Rust",
                )):
                    # Preserve explicit motor-native registrations. The provider
                    # inventory below describes DataFusion only and would
                    # otherwise overwrite this Spark-specific evidence.
                    previous_native_overrides[key] = override
    statuses: Counter[str] = Counter()
    with path.open("w", encoding="utf-8", newline="") as output:
        writer = csv.writer(output)
        writer.writerow([
            "category",
            "signature",
            "runtime_requirement",
            "datafusion_spark_override",
            "implementation_status",
            "source",
        ])
        for category, signature in rows:
            name = sql_function_name(signature)
            override = (
                "yes:" + spark_providers[name]
                if kind == "spark_sql_builtin" and name in spark_providers
                else "default_datafusion:" + default_providers[name]
                if kind == "spark_sql_builtin" and name in default_providers
                else "no_or_native_datafusion"
                if kind == "spark_sql_builtin" and name
                else "not_a_function_call"
                if kind == "spark_sql_builtin"
                else "python_api_entry"
            )
            override = previous_native_overrides.get((category, signature), override)
            status = previous_statuses.get(
                (category, signature), "coverage_audit_required"
            )
            if kind == "spark_sql_builtin":
                registered = name in spark_providers or name in default_providers
                if registered and status in {
                    "coverage_audit_required",
                    "backend_registered_semantics_pending",
                    "datafusion_spark_provider_unverified",
                    "datafusion_default_unverified",
                    "native_implementation_unverified",
                    "native_alias_behavior_unverified",
                }:
                    # Keep unverified registrations out of all "ready"
                    # counts. Separate Spark-specific providers from generic
                    # DataFusion defaults; neither status means Spark parity.
                    status = (
                        "datafusion_spark_provider_registered_no_spark_parity_evidence"
                        if name in spark_providers
                        else "native_alias_registered_no_spark_parity_evidence"
                        if override.startswith("native_alias:")
                        else "datafusion_default_registered_no_spark_parity_evidence"
                    )
                elif status in {
                    "backend_registered_semantics_pending",
                    "datafusion_spark_provider_unverified",
                    "datafusion_default_unverified",
                    "datafusion_spark_provider_registered_no_spark_parity_evidence",
                    "datafusion_default_registered_no_spark_parity_evidence",
                    "native_alias_registered_no_spark_parity_evidence",
                } and not registered:
                    status = "coverage_audit_required"
            elif status == "backend_registered_semantics_pending":
                # This catalog documents Python API names, not the Connect
                # server's expression execution. A PySpark wrapper entry is
                # not evidence of a native backend implementation.
                status = "python_api_wrapper_only"
            statuses[status] += 1
            writer.writerow((category, signature, requirement, override, status, url))
    return Counter(category for category, _ in rows), statuses


def main() -> None:
    summary = []
    provider_path = OUTPUT / f"datafusion-spark-{DATAFUSION_SPARK_VERSION}-providers.csv"
    spark_providers = datafusion_spark_providers()
    default_provider_rows = checked_in_datafusion_default_providers(provider_path)
    default_providers = {
        row["function"]: row["provider_family"] for row in default_provider_rows
    }
    OUTPUT.mkdir(parents=True, exist_ok=True)
    with provider_path.open("w", encoding="utf-8", newline="") as output:
        writer = csv.writer(output)
        writer.writerow(["function", "provider_family", "source_crate", "status"])
        writer.writerows(
            (
                name,
                family,
                f"datafusion-spark {DATAFUSION_SPARK_VERSION}",
                "registered_by_with_spark_features",
            )
            for name, family in sorted(spark_providers.items())
        )
        writer.writerows(
            (
                row["function"],
                row["provider_family"],
                row["source_crate"],
                row["status"],
            )
            for row in default_provider_rows
        )
    providers = dict(default_providers)
    providers.update(spark_providers)
    summary.append(
        f"datafusion-spark {DATAFUSION_SPARK_VERSION}: {len(spark_providers)} custom providers; "
        f"DataFusion defaults: {len(default_provider_rows)} provider records / "
        f"{len(default_providers)} names retained; semantic coverage still requires audit"
    )
    for kind, (url, requirement) in PAGES.items():
        counts, statuses = write_catalog(
            kind, url, requirement, spark_providers, default_providers
        )
        summary.append(f"{kind}: {sum(counts.values())} entries, {len(counts)} categories")
        summary.extend(f"  {category}: {count}" for category, count in counts.items())
        summary.append(
            "  statuses: "
            + ", ".join(f"{status}={count}" for status, count in sorted(statuses.items()))
        )
    (OUTPUT / "SOURCES.md").write_text(
        f"# Spark {VERSION} function inventory\n\n"
        "Generated from Apache Spark's version-pinned SQL built-in and PySpark "
        "functions reference pages. Only `native_behavior_tested`, "
        "`native_alias_behavior_tested`, and `connect_native_behavior_tested` "
        "are counted as behavior-tested; these mean repository tests exercise "
        "recorded behavior, not "
        "complete differential parity with Apache Spark. "
        "`datafusion_default_registered_no_spark_parity_evidence` and "
        "`datafusion_spark_provider_registered_no_spark_parity_evidence` state "
        "that a provider is registered but there is no evidence of Spark parity. "
        "`native_implementation_registered_no_spark_parity_evidence` and "
        "`native_alias_registered_no_spark_parity_evidence` state that Rust code "
        "or an alias exists but behavior has not been verified against Spark. "
        "`native_implementation_audit_pending` means the catalog currently has "
        "no focused behavior test or verified compatibility note for that row. "
        "`connect_native_behavior_unverified` means a Connect handler exists "
        "without tested Spark behavior. "
        "`python_api_wrapper_only` means a Python API symbol exists in the "
        "reference inventory, not that the native Connect server implements "
        "it. `coverage_audit_required` means implementation and behavior have "
        "not yet been established. None of these unverified states count as "
        "ready.\n\n"
        f"The provider inventory includes the published `datafusion-spark` "
        f"{DATAFUSION_SPARK_VERSION} custom functions and the checked-in "
        "DataFusion 56 default scalar, nested/higher-order and aggregate function "
        "vectors. `NativeSession` calls `with_default_features()` followed by "
        "`with_spark_features()`; later registrations may override same-name "
        "defaults. Provider registration alone is never counted as support or "
        "Spark semantic parity.\n\n"
        + "\n".join(f"- `{line}`" for line in summary)
        + "\n",
        encoding="utf-8",
    )
    print("\n".join(summary))


if __name__ == "__main__":
    main()
