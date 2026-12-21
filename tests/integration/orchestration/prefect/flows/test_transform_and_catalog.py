from viadot.orchestration.prefect.flows import transform_and_catalog


def test_transform_and_catalog_model_run(dbt_repo_url, PERSPECTIVE_URL):
    logs = transform_and_catalog(
        dbt_repo_url=dbt_repo_url,
        dbt_repo_branch="perspective",
        dbt_project_path="dbt_perspective",
        dbt_target="dev",
        perspective_url=PERSPECTIVE_URL,
    )
    log = "\n".join(logs)
    success_message = "The request was successful!"

    assert success_message in log
