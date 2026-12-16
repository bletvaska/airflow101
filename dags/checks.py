"""
Data quality checks with Soda. The results are returned as dictionaries:
{"check": name, "value": measured value, "threshold": threshold, "status": "pass" / "warn" / "fail"}
"""

from pathlib import Path

import duckdb
import pandas as pd
from soda_core.contracts import verify_contract_locally
from soda_duckdb.common.data_sources.duckdb_data_source import DuckDBDataSourceImpl

CONTRACTS = Path(__file__).parent / "contracts"
STATUS = {"PASSED": "pass", "WARN": "warn", "FAILED": "fail"}


def to_result(check_result) -> dict:
    """Converts the result of one Soda check to our dictionary"""
    t = check_result.check.threshold
    limits = [
        t.must_be,
        t.must_be_greater_than,
        t.must_be_greater_than_or_equal,
        t.must_be_less_than,
        t.must_be_less_than_or_equal,
    ]
    value = check_result.threshold_value
    return {
        "check": check_result.check.name,
        "value": None if value is None else float(value),
        "threshold": next((limit for limit in limits if limit is not None), None),
        "status": STATUS.get(check_result.outcome.name, "fail"),
    }


def run_contracts(tables: dict[str, pd.DataFrame], contracts: list[str]) -> list[dict]:
    """Verifies the contracts on the given DataFrames and returns the results of all checks"""
    con = duckdb.connect()
    for name, df in tables.items():
        con.register(name, df)
    data_source = DuckDBDataSourceImpl.from_existing_cursor(con, name="lab")

    results = []
    for contract in contracts:
        verification = verify_contract_locally(
            data_sources=[data_source],
            contract_file_path=str(CONTRACTS / contract),
        )
        if verification.has_errors:
            raise ValueError(
                f"Contract {contract} could not be verified:\n{verification.get_errors_str()}"
            )
        for check_result in verification.contract_verification_results[0].check_results:
            results.append(to_result(check_result))
    return results
