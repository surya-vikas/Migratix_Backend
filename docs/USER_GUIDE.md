# User and demonstration guide

Start the application using the [installation and startup instructions](../README.md#start-locally). Open the dashboard on port 5173 and use the following sequence to demonstrate the system.

1. In **Pipeline migration**, select **Regional sales reporting** and choose **Analyze example**. To demonstrate upload, select the bundled `regional_sales_dag.py` and its `regional_sales_transform.py` sidecar, choose **Upload source**, then **Parse source**.
2. Inspect the dependency graph, diagnostics, and **Workflow IR**. Expand a transformation to inspect its expression and source reference.
3. Choose **Generate migration package**. Review the task mappings and open the configuration or download the ZIP.
4. Choose **Verify regional sales**, keep **Edge cases**, and run the comparison. Inspect the schema, row counts, and output comparisons. An unchanged bundled source is eligible for local execution. Other uploads can be analyzed and migrated statically.
5. Open **Migration history** and follow the migration ID to the consolidated report. Download the JSON from **Reports**.
6. To demonstrate a detected error and retry, open **Automation**, choose the changed aggregation rehearsal with edge-case inputs and a retry limit of one. Inspect the report for the first mismatch and the second attempt. Review the active package and candidate IDs before accepting any local replacement.

The **Overview** reflects the current local workspace. A migration package and its verification result are independently recorded. Use the [dashboard and reporting guide](DASHBOARD_REPORTING.md) for metric definitions.

For a paper or presentation demonstration with fixed evidence, use the [published benchmark tables](../benchmark/results/reference/TABLES.md) and the raw trial records linked in the [research evaluation](RESEARCH_EVALUATION.md).
