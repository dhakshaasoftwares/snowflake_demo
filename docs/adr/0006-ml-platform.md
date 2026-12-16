# ADR-0006: ML platform: SageMaker today, Snowpark ML for in-warehouse scoring

**Context.** Data Science uses SageMaker. Moving feature data out of Snowflake creates copies and governance gaps. Scores must flow back into C360 for activation.

**Options.** (a) SageMaker end-to-end (export features to S3); (b) Snowpark ML plus Snowflake Model Registry; (c) hybrid.

**Decision.** (c). Features are always built in the warehouse (`ml.ml_churn_features`, governed, point-in-time). Training runs as a SageMaker script-mode job (`train_churn.py` has the entry point) reading an Iceberg/S3 export *of the PII-free feature set only*. The trained pipeline is registered in the Snowflake Model Registry for in-warehouse batch scoring into `ML.CHURN_SCORES`.

**Responsible-AI gates (fail the run):** no contract-PII features; ROC-AUC ≥ 0.70; ROC-AUC gap between segments ≤ 0.10. A model card (intended use, out-of-scope uses, data lineage, metrics) is written with every model.

**Consequences.** + No PII leaves Snowflake. + Scores sit next to the profile for BI and activation. − Two runtimes to support. The decision will be revisited when Snowflake ML covers the team's training needs.

**Note on demo metrics.** The synthetic data is deliberately separable, so AUC ≈ 0.99. Real churn models typically land at 0.70–0.85; the gate threshold reflects that.
