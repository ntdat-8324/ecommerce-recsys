"""Contract tests for the intentionally bounded DP3 offline feature job."""

import unittest

from pipelines.spark_jobs.build_dp3_features import FEATURE_TABLES, feature_delta_path
from pipelines.spark_jobs.dp3_offline_features_entrypoint import build_parser


class Dp3FeatureContractTests(unittest.TestCase):
    """Protect the four-table DP3 scope and its reproducible CLI contract."""

    def test_feature_table_inventory_has_project_specific_names(self) -> None:
        """Keep our Gold naming separate from the reference repository's names."""
        self.assertEqual(FEATURE_TABLES, (
            "feat_user_behavior_sequence",
            "feat_user_engagement",
            "feat_product_discovery",
            "label_impression_conversion",
        ))

    def test_feature_paths_are_bounded_to_the_approved_contract(self) -> None:
        """Prevent a typo from writing untracked feature data under Gold."""
        self.assertEqual(
            feature_delta_path("lakehouse", "gold", "feat_user_engagement"),
            "s3a://lakehouse/gold/feat_user_engagement",
        )
        with self.assertRaisesRegex(ValueError, "unknown feature table"):
            feature_delta_path("lakehouse", "gold", "user_aggregate_features")

    def test_feature_cli_requires_a_batch_identifier(self) -> None:
        """Require a stable evidence report name for every DP3 run."""
        arguments = build_parser().parse_args(["--batch-id", "dp3-demo"])
        self.assertEqual(arguments.batch_id, "dp3-demo")


if __name__ == "__main__":
    unittest.main()
