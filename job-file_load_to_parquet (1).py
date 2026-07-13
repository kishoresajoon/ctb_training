# Upgrade Databricks SDK to the latest version and restart Python to see updated packages
%pip install --upgrade databricks-sdk==0.70.0
%restart_python

from databricks.sdk.service.jobs import JobSettings as Job


file_load_to_parquet = Job.from_dict(
    {
        "name": "file_load_to_parquet",
        "description": "This is a simple workflow to demonstrate calling Python scripts as job tasks.",
        "max_concurrent_runs": 4,
        "tasks": [
            {
                "task_key": "find_file_by_type",
                "spark_python_task": {
                    "python_file": "/Workspace/Shared/Processing/Git/ctb_databricks/app/python/find_file_by_type.py",
                    "parameters": [
                        "--type",
                        "{{job.parameters.FL_FILE_TYPE}}",
                        "--oldest",
                        "--stdout",
                        "--valueKey",
                        "matched_file_name",
                        "{{job.parameters.FL_XREF_FILE_OPTION}}",
                        "{{job.parameters.FL_GIT_FOLDER}}/{{job.parameters.FL_XREF_FILE_PATH}}",
                        "{{job.parameters.FL_XREF_TABLE_OPTION}}",
                        "{{job.parameters.FL_XREF_TABLE_PATH}}",
                        "--scan",
                        "/Volumes/{{job.parameters.FL_CATALOG_NAME}}/{{job.parameters.FL_SCHEMA_NAME}}/{{job.parameters.FL_RAW_VOLUME_PATH}}",
                        "--status",
                        "status",
                    ],
                },
                "existing_cluster_id": "1202-161757-hb1vukmo",
            },
            {
                "task_key": "is_matched_file_name",
                "depends_on": [
                    {
                        "task_key": "find_file_by_type",
                    },
                ],
                "condition_task": {
                    "op": "NOT_EQUAL",
                    "left": "{{tasks.find_file_by_type.values.matched_file_name}}",
                    "right": "",
                },
            },
            {
                "task_key": "file_load_pyspark",
                "depends_on": [
                    {
                        "task_key": "is_matched_file_name",
                        "outcome": "true",
                    },
                ],
                "spark_python_task": {
                    "python_file": "/Workspace/Shared/Processing/Git/ctb_databricks/app/python/file_load_pyspark.py",
                    "parameters": [
                        "--input",
                        "{{tasks.find_file_by_type.values.matched_file_name}}",
                        "--scan",
                        "/Volumes/{{job.parameters.FL_CATALOG_NAME}}/{{job.parameters.FL_SCHEMA_NAME}}/{{job.parameters.FL_RAW_VOLUME_PATH}}",
                        "--config",
                        "{{job.parameters.FL_GIT_FOLDER}}/{{job.parameters.FL_CONFIG_FILE_PATH}}",
                        "{{job.parameters.FL_XREF_FILE_OPTION}}",
                        "{{job.parameters.FL_GIT_FOLDER}}/{{job.parameters.FL_XREF_FILE_PATH}}",
                        "{{job.parameters.FL_XREF_TABLE_OPTION}}",
                        "{{job.parameters.FL_XREF_TABLE_PATH}}",
                        "{{job.parameters.FL_GPG_SECRET_SCOPE_OPTION}}",
                        "{{job.parameters.FL_GPG_SECRET_SCOPE}}",
                        "--parquet",
                        "/Volumes/{{job.parameters.FL_CATALOG_NAME}}/{{job.parameters.FL_SCHEMA_NAME}}/{{job.parameters.FL_PROCESSED_VOLUME_PATH}}",
                        "--temp",
                        "/Volumes/{{job.parameters.FL_CATALOG_NAME}}/{{job.parameters.FL_SCHEMA_NAME}}/{{job.parameters.FL_RAW_VOLUME_PATH}}",
                        "--valueKey",
                        "task_value",
                        "{{job.parameters.FL_OVERWRITE_OPTION}}",
                    ],
                },
                "existing_cluster_id": "1202-161757-hb1vukmo",
                "libraries": [
                    {
                        "pypi": {
                            "package": "python-gnupg",
                        },
                    },
                ],
            },
            {
                "task_key": "append_parquet_to_table",
                "depends_on": [
                    {
                        "task_key": "file_load_pyspark",
                    },
                ],
                "spark_python_task": {
                    "python_file": "/Workspace/Shared/Processing/Git/ctb_databricks/app/python/append_parquet_to_table.py",
                    "parameters": [
                        "--parquet",
                        "{{tasks.file_load_pyspark.values.task_value_parquet_file_path}}",
                        "--stage-append",
                        "{{tasks.file_load_pyspark.values.task_value_stage_table_name}}",
                        "--valueKey",
                        "task_value",
                    ],
                },
                "existing_cluster_id": "1202-161757-hb1vukmo",
            },
        ],
        "queue": {
            "enabled": True,
        },
        "parameters": [
            {
                "name": "FL_ARCHIVE_SKIP_OPTION",
                "default": "--skipArchive",
            },
            {
                "name": "FL_ARCHIVED_VOLUME_PATH",
                "default": "vol_bronze/archive",
            },
            {
                "name": "FL_CATALOG_NAME",
                "default": "uc-acx-ctb-useast2-dev-dbx-primary-dev",
            },
            {
                "name": "FL_CONFIG_FILE_PATH",
                "default": "app/config",
            },
            {
                "name": "FL_FILE_TYPE",
                "default": "CHANGEME",
            },
            {
                "name": "FL_GIT_FOLDER",
                "default": "/Workspace/Shared/Processing/Git/ctb_databricks",
            },
            {
                "name": "FL_GPG_SECRET_SCOPE",
                "default": "gpg:source_file_encrypt-azure-dev",
            },
            {
                "name": "FL_GPG_SECRET_SCOPE_OPTION",
                "default": "--gpg-scope",
            },
            {
                "name": "FL_OVERWRITE_OPTION",
                "default": "--overwrite",
            },
            {
                "name": "FL_PROCESSED_VOLUME_PATH",
                "default": "vol_bronze/parquet",
            },
            {
                "name": "FL_RAW_VOLUME_PATH",
                "default": "vol_bronze",
            },
            {
                "name": "FL_SCHEMA_NAME",
                "default": "bronze",
            },
            {
                "name": "FL_XREF_FILE_OPTION",
                "default": "--xref",
            },
            {
                "name": "FL_XREF_FILE_PATH",
                "default": "app/file_type/file_type_config-acx.json",
            },
            {
                "name": "FL_XREF_TABLE_OPTION",
                "default": "",
            },
            {
                "name": "FL_XREF_TABLE_PATH",
                "default": "",
            },
        ],
    }
)

from databricks.sdk import WorkspaceClient

w = WorkspaceClient()
w.jobs.reset(new_settings=file_load_to_parquet, job_id=143176282463091)
# or create a new job using: w.jobs.create(**file_load_to_parquet.as_shallow_dict())
