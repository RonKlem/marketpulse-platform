"""Contracts are the single source of truth for schemas and business keys.

Verifies the schemas are internally valid, and -- the actual point of this
module existing -- that the ingestion and Bronze validators consume these
definitions rather than carrying their own copies. See
docs/reviews/fable-review-2026-11-02.md S1.4 for the triplication this
replaces.
"""

from __future__ import annotations

import polars as pl

from marketpulse.contracts import bronze_market_prices, market_prices
from marketpulse.ingestion import validation as ingestion_validation
from marketpulse.transform import bronze
from marketpulse.transform import validation as transform_validation


class TestMarketPricesContract:
    def test_schema_is_a_polars_schema(self) -> None:
        assert isinstance(market_prices.SCHEMA, pl.Schema)

    def test_schema_has_the_published_columns(self) -> None:
        assert set(market_prices.SCHEMA) == {
            "symbol",
            "trade_date",
            "open",
            "high",
            "low",
            "close",
            "volume",
            "adj_close",
            "source_system",
            "ingestion_timestamp",
        }

    def test_business_key_columns_exist_in_the_schema(self) -> None:
        assert market_prices.BUSINESS_KEY
        for column in market_prices.BUSINESS_KEY:
            assert column in market_prices.SCHEMA

    def test_nullable_columns_exist_in_the_schema(self) -> None:
        for column in market_prices.NULLABLE_COLUMNS:
            assert column in market_prices.SCHEMA


class TestBronzeMarketPricesContract:
    def test_schema_is_a_polars_schema(self) -> None:
        assert isinstance(bronze_market_prices.SCHEMA, pl.Schema)

    def test_schema_extends_raw_with_platform_metadata(self) -> None:
        assert set(bronze_market_prices.SCHEMA) == set(market_prices.SCHEMA) | {
            "processing_timestamp",
            "ingestion_date",
            "record_hash",
        }

    def test_raw_columns_keep_their_raw_types(self) -> None:
        for column, dtype in market_prices.SCHEMA.items():
            assert bronze_market_prices.SCHEMA[column] == dtype

    def test_business_key_is_unchanged_from_raw(self) -> None:
        assert bronze_market_prices.BUSINESS_KEY == market_prices.BUSINESS_KEY

    def test_record_hash_columns_exist_in_the_schema(self) -> None:
        assert bronze_market_prices.RECORD_HASH_COLUMNS
        for column in bronze_market_prices.RECORD_HASH_COLUMNS:
            assert column in bronze_market_prices.SCHEMA


class TestIngestionValidationUsesTheContract:
    def test_expected_schema_is_the_contract_object(self) -> None:
        assert ingestion_validation._EXPECTED_SCHEMA is market_prices.SCHEMA

    def test_business_key_is_the_contract_object(self) -> None:
        assert ingestion_validation._BUSINESS_KEY is market_prices.BUSINESS_KEY


class TestBronzeStandardizationUsesTheContract:
    def test_expected_raw_schema_is_the_contract_object(self) -> None:
        assert bronze._EXPECTED_RAW_SCHEMA is market_prices.SCHEMA

    def test_record_hash_columns_is_the_contract_object(self) -> None:
        assert bronze._RECORD_HASH_COLUMNS is bronze_market_prices.RECORD_HASH_COLUMNS


class TestBronzeRowValidationUsesTheContract:
    def test_duplicate_business_key_checks_the_contract_key(self) -> None:
        frame = pl.DataFrame(
            {
                "symbol": ["SPY", "SPY"],
                "trade_date": [None, None],
                "ingestion_timestamp": [None, None],
                "open": [1.0, 1.0],
                "high": [1.0, 1.0],
                "low": [1.0, 1.0],
                "close": [1.0, 1.0],
                "volume": [1, 1],
            },
            schema_overrides={
                "trade_date": pl.Date,
                "ingestion_timestamp": pl.Datetime("us", "UTC"),
            },
        )
        valid, rejected = transform_validation.split(frame)
        assert valid.height == 0
        assert rejected.height == 2
        assert all("duplicate_business_key" in reasons for reasons in rejected["rejection_reasons"])
