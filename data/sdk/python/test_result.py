from __future__ import annotations

import unittest

from supercluster_data_sdk import (
    DataPlaneError,
    ErrorCode,
    Quarantined,
    RateLimited,
    ResultTooLarge,
    from_error,
)


class FromErrorTests(unittest.TestCase):
    def test_none_returns_none(self) -> None:
        self.assertIsNone(from_error(None))

    def test_non_dict_returns_none(self) -> None:
        self.assertIsNone(from_error("not a dict"))  # type: ignore[arg-type]
        self.assertIsNone(from_error(42))  # type: ignore[arg-type]

    def test_missing_code_returns_none(self) -> None:
        self.assertIsNone(from_error({}))

    def test_non_int_code_returns_none(self) -> None:
        self.assertIsNone(from_error({"code": "6"}))

    def test_result_too_large(self) -> None:
        out = from_error(
            {
                "code": ErrorCode.RESULT_TOO_LARGE,
                "message": "limiter_cap_exceeded",
                "continuation": "AQIDBAU",
            }
        )
        self.assertIsInstance(out, ResultTooLarge)
        assert isinstance(out, ResultTooLarge)  # narrow for mypy
        self.assertEqual(out.code, ErrorCode.RESULT_TOO_LARGE)
        self.assertEqual(out.reason, "limiter_cap_exceeded")
        self.assertEqual(out.continuation, "AQIDBAU")

    def test_result_too_large_defaults_continuation_to_empty(self) -> None:
        out = from_error({"code": ErrorCode.RESULT_TOO_LARGE, "message": "x"})
        assert isinstance(out, ResultTooLarge)
        self.assertEqual(out.continuation, "")

    def test_rate_limited(self) -> None:
        out = from_error(
            {
                "code": ErrorCode.RATE_LIMITED,
                "message": "stream_concurrency_exceeded",
                "retry_after_ms": 500,
            }
        )
        self.assertIsInstance(out, RateLimited)
        assert isinstance(out, RateLimited)
        self.assertEqual(out.code, ErrorCode.RATE_LIMITED)
        self.assertEqual(out.reason, "stream_concurrency_exceeded")
        self.assertEqual(out.retry_after_ms, 500)

    def test_rate_limited_defaults_retry_to_zero(self) -> None:
        out = from_error({"code": ErrorCode.RATE_LIMITED})
        assert isinstance(out, RateLimited)
        self.assertEqual(out.retry_after_ms, 0)
        self.assertEqual(out.reason, "")

    def test_quarantined(self) -> None:
        out = from_error(
            {"code": ErrorCode.QUARANTINED, "message": "policy_quarantine"}
        )
        self.assertIsInstance(out, Quarantined)
        assert isinstance(out, Quarantined)
        self.assertEqual(out.code, ErrorCode.QUARANTINED)
        self.assertEqual(out.reason, "policy_quarantine")

    def test_unlisted_code_returns_none(self) -> None:
        self.assertIsNone(from_error({"code": ErrorCode.INVALID_QUERY}))


class ExceptionShapeTests(unittest.TestCase):
    def test_subclasses_inherit_from_dataplaneerror_and_exception(self) -> None:
        self.assertIsInstance(ResultTooLarge("r", "c"), DataPlaneError)
        self.assertIsInstance(RateLimited("r", 1), DataPlaneError)
        self.assertIsInstance(Quarantined("r"), DataPlaneError)
        self.assertIsInstance(ResultTooLarge("r", "c"), Exception)

    def test_message_format(self) -> None:
        self.assertEqual(str(ResultTooLarge("r", "")), "ResultTooLarge: r")
        self.assertEqual(str(RateLimited("r", 0)), "RateLimited: r")
        self.assertEqual(str(Quarantined("r")), "Quarantined: r")

    def test_error_code_values_match_wire(self) -> None:
        self.assertEqual(int(ErrorCode.RATE_LIMITED), 2)
        self.assertEqual(int(ErrorCode.RESULT_TOO_LARGE), 6)
        self.assertEqual(int(ErrorCode.QUARANTINED), 19)


if __name__ == "__main__":
    unittest.main()
