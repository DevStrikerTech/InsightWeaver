from pathlib import Path

from dotenv import load_dotenv
from dagster import Definitions, fs_io_manager, AssetExecutionContext
from dagstermill import local_output_notebook_io_manager
from dagster_dbt import DbtProject, DbtCliResource, dbt_assets

# Load local .env into os.environ
load_dotenv()

# locate root & dbt project
PROJECT_ROOT = Path(__file__).resolve().parents[2]
DBT_PROJECT_DIR = PROJECT_ROOT / "dbt"
DBT_PROFILES_DIR = DBT_PROJECT_DIR

# Instantiate dbt project & resource
dbt_project = DbtProject(project_dir=DBT_PROJECT_DIR, profiles_dir=DBT_PROFILES_DIR)

# generates/refreshes manifest.json in dev
dbt_project.prepare_if_dev()

dbt_resource = DbtCliResource(
    project_dir=DBT_PROJECT_DIR,
    profiles_dir=DBT_PROFILES_DIR,
)


# Declare dbt models as Dagster assets
@dbt_assets(manifest=dbt_project.manifest_path)
def dbt_models(context: AssetExecutionContext, dbt: DbtCliResource):
    # stream `dbt build` events back to Dagster
    yield from dbt.cli(["build"], context=context).stream()


from src.insightweaver.assets.ingest import ingest_raw_products, ingest_raw_sales
from src.insightweaver.assets.revenue_story import revenue_story
from src.insightweaver.assets.story_agent import story_agent
from src.insightweaver.assets.revenue_report import revenue_report

from .resources.fakestore_resource import fake_store_resource
from .resources.bigquery_resource import bigquery_resource
from .resources.gemini_resource import gemini_resource
from .resources.pinecone_resource import pinecone_resource


import warnings
import dagster as dg

# Filter out specific Dagster warning categories
warnings.filterwarnings("ignore", category=dg.BetaWarning)
warnings.filterwarnings("ignore", category=dg.PreviewWarning)
warnings.filterwarnings("ignore", category=dg.SupersessionWarning)

# For deprecated APIs (uses Python's built-in DeprecationWarning)
warnings.filterwarnings("ignore", category=DeprecationWarning)


defs = Definitions(
    assets=[
        # Dbt models as assets
        dbt_models,

        # Custom Dagster assets
        ingest_raw_products,
        ingest_raw_sales,
        revenue_story,
        story_agent,
        revenue_report,
    ],
    resources={
        # Dbt-cli resource
        "dbt": dbt_resource,

        # I/O managers
        "io_manager": fs_io_manager,
        "output_notebook_io_manager": local_output_notebook_io_manager,

        # Resources
        "fake_store": fake_store_resource,
        "bigquery": bigquery_resource,
        "gemini": gemini_resource,
        "pinecone": pinecone_resource,
    },
    # schedules=[my_schedule],
)
