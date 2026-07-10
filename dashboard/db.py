"""BigQuery connection + cached query helper shared across all dashboard pages."""
import streamlit as st
from google.cloud import bigquery
from google.oauth2 import service_account


@st.cache_resource
def get_client():
    creds = service_account.Credentials.from_service_account_info(
        dict(st.secrets["gcp_service_account"])
    )
    return bigquery.Client(credentials=creds, project=st.secrets["bigquery"]["project_id"])


@st.cache_data(ttl=3600)
def run_query(sql: str, params: tuple = ()):
    """params is a tuple of (name, bq_type, value) plain tuples — kept as
    plain hashable values (not bigquery.ScalarQueryParameter objects) so
    Streamlit's cache can hash them; different params must produce
    different cache keys or every parameterized query would collide.
    Pass a tuple for `value` (not a list) to get an ArrayQueryParameter,
    e.g. for `where x in unnest(@param)` filters."""
    client = get_client()
    query_params = [
        bigquery.ArrayQueryParameter(name, bq_type, list(value))
        if isinstance(value, tuple)
        else bigquery.ScalarQueryParameter(name, bq_type, value)
        for name, bq_type, value in params
    ]
    job_config = bigquery.QueryJobConfig(query_parameters=query_params) if query_params else None
    # create_bqstorage_client=False: result sets here are at most ~100K rows,
    # so the plain REST API is plenty fast and avoids requiring the extra
    # bigquery.readSessions IAM role the Storage API needs.
    return client.query(sql, job_config=job_config).to_dataframe(create_bqstorage_client=False)


def dataset():
    return f'{st.secrets["bigquery"]["project_id"]}.{st.secrets["bigquery"]["dataset"]}'
