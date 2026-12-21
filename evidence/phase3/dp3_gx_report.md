# Great Expectations Data Docs: suite_features
> Evaluated at: `2026-12-16T01:00:10.108354+00:00` | Status: **PASSED**

- **Evaluated Records**: 16,704
- **Scorecard**: 7 / 7 expectations (100.0%)

## Detailed Results
| Expectation Type | Column | Parameters | Status | Details |
|---|---|---|---|---|
| `expect_column_to_exist` | `ticker_symbol` | {} | ✅ PASSED | {"observed_value": true} |
| `expect_column_values_to_not_be_null` | `event_timestamp` | {} | ✅ PASSED | {"unexpected_count": 0, "unexpected_percent": 0.0} |
| `expect_column_values_to_not_be_null` | `created` | {} | ✅ PASSED | {"unexpected_count": 0, "unexpected_percent": 0.0} |
| `expect_column_values_to_be_between` | `close_price` | {"min_value": 0.01, "max_value": 100000.0} | ✅ PASSED | {"unexpected_count": 0, "min_observed": 68.0, "max_observed": 551.93} |
| `expect_column_values_to_be_between` | `rsi_14d` | {"min_value": 0.0, "max_value": 100.0} | ✅ PASSED | {"unexpected_count": 0, "min_observed": 0.0, "max_observed": 99.52606635071088} |
| `expect_column_values_to_be_between` | `rolling_volatility_30d` | {"min_value": 0.0, "max_value": 10.0} | ✅ PASSED | {"unexpected_count": 0, "min_observed": 0.0074787821782880326, "max_observed": 0.2} |
| `expect_column_values_to_be_between` | `sma_ratio_20_50` | {"min_value": 0.1, "max_value": 10.0} | ✅ PASSED | {"unexpected_count": 0, "min_observed": 0.9685398301418734, "max_observed": 1.0232970527088174} |
