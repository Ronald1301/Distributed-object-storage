"""Tests for the static R4 experiment reports."""

from __future__ import annotations

import html
import json
import unittest
from pathlib import Path

from ray_proto.experiments.common import write_html_report


class HtmlReportTests(unittest.TestCase):
    def test_report_is_offline_and_preserves_json_values(self) -> None:
        result = {
            "ray_version": "2.60.0",
            "client_error": {"type": "ActorDiedError", "is_ray_actor_error": True},
            "unsafe_text": "<script>alert('x')</script>",
        }
        target = Path(__file__).resolve().parents[2] / ".tmp" / "r4-report-test.html"
        try:
            write_html_report(result, target)
            document = target.read_text(encoding="utf-8")
        finally:
            target.unlink(missing_ok=True)

        self.assertIn("ActorDiedError", document)
        self.assertIn("&lt;script&gt;", document)
        self.assertNotIn("<script>alert", document)
        self.assertIn("Salida JSON completa", document)
        self.assertNotIn("https://", document)
        self.assertIn(
            html.escape(
                json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True)
            ),
            document,
        )


if __name__ == "__main__":
    unittest.main()
