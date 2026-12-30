
from databricks.sdk import WorkspaceClient

w = WorkspaceClient()

INDEX_NAMES = [
    "dbt_databricks_hi.mart_rag.community_profile_index_v2",
    "dbt_databricks_hi.mart_rag.community_poi_index_v2"
]

for index_name in INDEX_NAMES:
    print(f"Starting sync for: {index_name}")

    w.vector_search_indexes.sync_index(
        index_name=index_name
    )

    print(f"Sync request submitted: {index_name}")
