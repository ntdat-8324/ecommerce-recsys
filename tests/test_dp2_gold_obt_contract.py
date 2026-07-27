"""Contract tests for the deliberately small Gold product-discovery OBT job."""

import unittest

from pipelines.spark_jobs.build_gold_obt import GOLD_TABLES, gold_delta_path
from pipelines.spark_jobs.dp2_gold_obt_entrypoint import build_parser


class GoldObtContractTests(unittest.TestCase):
    """Keep the Gold OBT inventory and reproducible CLI intentionally bounded."""

    def test_gold_contract_contains_one_funnel_obt(self) -> None:
        """Gold has one analytical OBT rather than an unnecessary parallel mart."""
        self.assertEqual(GOLD_TABLES, ("obt_product_discovery_funnel",))
        self.assertEqual(
            gold_delta_path("lakehouse", "gold", "obt_product_discovery_funnel"),
            "s3a://lakehouse/gold/obt_product_discovery_funnel",
        )

    def test_unknown_gold_table_is_rejected(self) -> None:
        """Prevent an entrypoint typo from writing outside the approved Gold contract."""
        with self.assertRaisesRegex(ValueError, "unknown Gold output table"):
            gold_delta_path("lakehouse", "gold", "not_an_obt")

    def test_gold_cli_requires_a_batch_identifier(self) -> None:
        """Require a stable name for every evidence report written by the job."""
        arguments = build_parser().parse_args(["--batch-id", "gold-demo"])
        self.assertEqual(arguments.batch_id, "gold-demo")


if __name__ == "__main__":
    unittest.main()
