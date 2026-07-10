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
    client = get_client()
    job_config = bigquery.QueryJobConfig(query_parameters=list(params)) if params else None
    # create_bqstorage_client=False: result sets here are at most ~100K rows,
    # so the plain REST API is plenty fast and avoids requiring the extra
    # bigquery.readSessions IAM role the Storage API needs.
    return client.query(sql, job_config=job_config).to_dataframe(create_bqstorage_client=False)


def dataset():
    return f'{st.secrets["bigquery"]["project_id"]}.{st.secrets["bigquery"]["dataset"]}'
