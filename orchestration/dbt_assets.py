"""Expose the dbt project to Dagster: each dbt model/seed becomes an asset and
each dbt test becomes an asset check, all derived from dbt's manifest.json.
"""

from pathlib import Path

from dagster import AssetExecutionContext
from dagster_dbt import DagsterDbtTranslator, DbtCliResource, DbtProject, dbt_assets

DBT_PROJECT_DIR = Path(__file__).resolve().parent.parent / "dbt_project"

# profiles.yml lives inside the project folder, so point profiles_dir there too
dbt_project = DbtProject(project_dir=DBT_PROJECT_DIR, profiles_dir=DBT_PROJECT_DIR)

# Under `dagster dev` this re-runs `dbt parse` on startup, so the manifest is never stale
dbt_project.prepare_if_dev()


class MacroDbtTranslator(DagsterDbtTranslator):
    """Group dbt assets by their folder (staging / marts / seeds) in the Dagster UI."""

    def get_group_name(self, dbt_resource_props):
        # Model paths look like "models/marts/fct_daily_rates.sql" (3 parts).
        # Source definitions live directly in "models/sources.yml" (2 parts) and
        # must NOT be used as a group name, so they fall through to "default".
        path_parts = dbt_resource_props.get("original_file_path", "").split("/")
        if len(path_parts) >= 3 and path_parts[0] == "models":
            return path_parts[1]
        if path_parts and path_parts[0] == "seeds":
            return "seeds"
        return "default"


@dbt_assets(
    manifest=dbt_project.manifest_path,
    dagster_dbt_translator=MacroDbtTranslator(),
)
def dbt_models(context: AssetExecutionContext, dbt: DbtCliResource):
    """Run `dbt build` (seed + run + test in dependency order) and stream events to Dagster."""
    yield from dbt.cli(["build"], context=context).stream()
