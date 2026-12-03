import re
import json
from airflow.models import Variable


def strtobool(val: object) -> bool:
    """Lightweight, non-deprecated alternative to distutils.util.strtobool."""
    return str(val).strip().lower() in {"y", "yes", "t", "true", "on", "1"}


ALA_API_KEY = Variable.get("ala_api_key")
DOI_API_KEY = Variable.get("doi_api_key")
# ALA_API_URL = Variable.get("ala_api_url")
AUTH_SCOPE = Variable.get("auth_scope")
AUTH_CLIENT_ID = Variable.get("auth_client_id")
AUTH_CLIENT_SECRET = Variable.get("auth_client_secret")
AUTH_TOKEN_URL = Variable.get("ala_oidc_url")
USER_DETAILS_ENDPOINT = Variable.get("user_details_endpoint")
ALERT_EMAIL = Variable.get("alert_email")
# BACKUP_LOCATION = Variable.get("s3_bucket_backup")
BIOCACHE_URL = Variable.get("biocache_url")
BIOCACHE_WS = BIOCACHE_URL
COLLECTORY_SERVER = Variable.get("registry_url")
CURRENCY_UPDATE_DAYS_PRIOR = int(Variable.get("currency_update_days_prior"))
DASHBOARD_CACHE_CLEAR_URL = Variable.get("dashboard_cache_clear_url")
DOI_URL = Variable.get("doi_url")
DR_REC_COUNT_THRESHOLD = int(Variable.get("dr_rec_count_threshold"))
EC2_KEY_NAME = Variable.get("ec2_key_name")
EC2_SMALL_INSTANCE_TYPE = Variable.get("ec2_small_instance_type")
EC2_LARGE_EBS_SIZE_IN_GB = int(Variable.get("ec2_large_ebs_size_in_gb"))
EC2_LARGE_EBS_VOLUME_TYPE = Variable.get("ec2_large_ebs_volume_type", default_var="standard")
EC2_LARGE_INSTANCE_COUNT = int(Variable.get("ec2_large_instance_count"))
EC2_LARGE_INSTANCE_TYPE = Variable.get("ec2_large_instance_type")
EC2_XLARGE_INSTANCE_TYPE = Variable.get("ec2_large_instance_type")
_raw_scaling = Variable.get("emr_scaling_config", default_var={}, deserialize_json=True)
EMR_SCALING_CONFIG = {
    "enabled": strtobool(_raw_scaling.get("enabled", False)),
    "master_instance_type": (_raw_scaling.get("master_instance_type") or "").strip() or EC2_LARGE_INSTANCE_TYPE,
    "core_instance_type": (_raw_scaling.get("core_instance_type") or "").strip() or EC2_LARGE_INSTANCE_TYPE,
    "core_instance_count": int(_raw_scaling.get("core_instance_count", EC2_LARGE_INSTANCE_COUNT)),
    "ebs_size_in_gb": int(_raw_scaling.get("ebs_size_in_gb", EC2_LARGE_EBS_SIZE_IN_GB)),
    "min_capacity_units": int(_raw_scaling.get("min_capacity_units", EC2_LARGE_INSTANCE_COUNT)),
    "max_capacity_units": int(_raw_scaling.get("max_capacity_units", EC2_LARGE_INSTANCE_COUNT)),
    "max_ondemand_units": int(_raw_scaling.get("max_ondemand_units", EC2_LARGE_INSTANCE_COUNT)),
    "max_core_units": int(_raw_scaling.get("max_core_units", EC2_LARGE_INSTANCE_COUNT)),
    "task_instance_type": (_raw_scaling.get("task_instance_type") or "").strip(),
    "task_instance_count": int(_raw_scaling.get("task_instance_count", 0)),
    "task_market": (_raw_scaling.get("task_market") or "SPOT").strip(),
    "task_ebs_size_in_gb": int(_raw_scaling.get("task_ebs_size_in_gb", 0)),
    "task_ebs_volume_type": (_raw_scaling.get("task_ebs_volume_type") or "gp3").strip(),
    "pipelines_config_file": (_raw_scaling.get("pipelines_config_file") or "").strip() or "la-pipelines-emr-scalable.yaml",
}
PREINGESTION_EBS_SIZE_IN_GB = int(Variable.get("preingestion_ebs_size_in_gb"))
EC2_SUBNET_ID = Variable.get("ec2_subnet_id")
EC2_SMALL_EBS_SIZE_IN_GB = int(Variable.get("ec2_small_ebs_size_in_gb"))
EC2_MEDIUM_EBS_SIZE_IN_GB = int(Variable.get("ec2_medium_ebs_size_in_gb"))
EC2_MEDIUM_INSTANCE_COUNT = int(Variable.get("ec2_medium_instance_count"))
EMR_SMALL_CLUSTER_NODE_COUNT = int(Variable.get("emr_small_cluster_node_count"))
EMR_LARGE_CLUSTER_NODE_COUNT = int(Variable.get("emr_large_cluster_node_count"))
EMR_XLARGE_CLUSTER_NODE_COUNT = int(Variable.get("emr_xlarge_cluster_node_count"))
EMR_SMALL_CLUSTER_TOTAL_THRESHOLD = int(Variable.get("emr_small_cluster_total_threshold"))
EMR_LARGE_CLUSTER_TOTAL_THRESHOLD = int(Variable.get("emr_large_cluster_total_threshold"))
MAX_SMALL_INGEST_DATASET_SIZE = int(Variable.get("max_small_ingest_dataset_size"))
MIN_XLARGE_INGEST_DATASET_SIZE = int(Variable.get("min_xlarge_ingest_dataset_size"))
EMR_RELEASE = Variable.get("emr_release")
EMR_RELEASE_PREINGESTION = Variable.get("emr_release_preingestion")
EMR_SECURITY_CONFIGURATION = Variable.get("emr_security_configuration")
ENVIRONMENT_TYPE = Variable.get("environment")
ES_ALIAS = Variable.get("es_alias")
ES_HOSTS = Variable.get("es_hosts")
EVENTS_URL = Variable.get("events_url")
EXCLUDED_DATASETS = re.split(r"\s+", Variable.get("excluded_datasets", ""))
IMAGES_URL = Variable.get("images_url")
JOB_FLOW_ROLE = Variable.get("job_flow_role")
JOB_SCHEDULE_CONFIG = Variable.get("job_schedule_config", "")
LISTS_URL = Variable.get("lists_url")
LOAD_IMAGES = Variable.get("load_images")
MASTER_MARKET = Variable.get("master_market")
MIN_DRS_PER_BATCH = int(Variable.get("min_drs_per_batch"))
NO_OF_DATASET_BATCHES = int(Variable.get("no_of_dataset_batches"))
NAME_MATCHING_URL = Variable.get("name_matching_url")
REGISTRY_URL = COLLECTORY_SERVER
REGISTRY_USE_JWT = Variable.get("registry_use_jwt", "false").lower() in ("true", "1", "t")
# PREINGESTION_AMI = Variable.get("preingestion_ami")
# S3_ALA_UPLOADED_BUCKET = Variable.get("s3_bucket_ala_uploaded")
S3_BACKUP_BUCKET = Variable.get("s3_bucket_backup")
S3_BUCKET = Variable.get("s3_bucket")
S3_BUCKET_DWCA = Variable.get("s3_bucket_dwca")
S3_BUCKET_AVRO = Variable.get("s3_bucket_avro")  # renamed from s3_bucket_databox
S3_BUCKET_DWCA_EXPORTS = Variable.get("s3_bucket_dwca_exports")
S3_DIST_CP_REDUCES = int(Variable.get("s3_dist_cp_reduces", default_var="64") or 0)
SAMPLING_URL = Variable.get("sampling_url")
SDS_URL = Variable.get("sds_url")
SDS_ARTIFACT_URL = Variable.get("sds_artifact_url")
SDS_NEXUS_STABLE_DIRECTORY = Variable.get("sds_nexus_stable_directory")
SDS_VERSION = Variable.get("sds_version")
SDS_CONFIG_FILENAME = Variable.get("sds_config_filename")
SDS_BUCKET = Variable.get("sds_bucket")
SDS_S3_DIRECTORY = Variable.get("sds_s3_directory")
SERVICE_ROLE = Variable.get("service_role")
SLAVE_MARKET = Variable.get("slave_market")
SLACK_NOTIFICATION = Variable.get("slack_notification", "false").lower() in ("true", "1", "t")
SLACK_ALERTS_CHANNEL = Variable.get("slack_alerts_channel")
SOLR_COLLECTION = Variable.get("solr_collection")
SOLR_COLLECTION_TO_KEEP = Variable.get("solr_collection_to_keep")
SOLR_CONFIGSET = Variable.get("solr_configset")
SOLR_URL = Variable.get("solr_url")
SOLR_REPLICATION_FACTOR = Variable.get("solr_collection_rf")
SPARK_PROPERTIES = json.loads(Variable.get("spark_properties"))
SPARK_SUBMIT_ARGS = Variable.get(
    "spark_submit_args", "--num-executors=8 " "--executor-cores=8 " "--executor-memory=18G " "--driver-memory=2G"
)
ZK_URL = Variable.get("zk_url")

EC2_ADDITIONAL_MASTER_SECURITY_GROUPS = Variable.get("ec2_additional_master_security_groups").split(",")
EC2_ADDITIONAL_SLAVE_SECURITY_GROUPS = Variable.get("ec2_additional_slave_security_groups").split(",")
KEEP_EMR_ALIVE = Variable.get("keep_emr_alive_after_finish", "false").lower() in ("true", "1", "t")

# if not set this will be relying on the current default java version
EMR_JAVA_HOME = Variable.get("emr_java_home", "")


def get_bootstrap_actions(bootstrap_script, pipelines_config_file: str | None = None):
    """
    Generates a list of bootstrap actions for initializing an EMR cluster.

    Args:
        bootstrap_script (str): The name of the bootstrap script to be executed, located in the S3 bucket.
        pipelines_config_file (str | None): Optional pipelines YAML filename in S3 passed as $2 to the script.

    Returns:
        list: A list of dictionaries representing bootstrap actions, including the specified script and additional configuration from `get_bootstrap_config()`.

    Note:
        This function relies on the global variable `S3_BUCKET` and the function `get_bootstrap_config()`.
    """
    args = [f"{S3_BUCKET}", pipelines_config_file] if pipelines_config_file else [f"{S3_BUCKET}"]
    return [
        {
            "Name": "Bootstrap actions for datasets",
            "ScriptBootstrapAction": {
                "Args": args,
                "Path": f"s3://{S3_BUCKET}/airflow/dags/sh/{bootstrap_script}",
            },
        },
        get_bootstrap_config(),
    ]


def get_bootstrap_config():
    """
    Generates the bootstrap configuration dictionary for the Pipelines YAML config.

    Returns:
        dict: A dictionary containing the name of the config and a ScriptBootstrapAction
            with arguments sourced from various environment variables and a script path.

    The configuration includes:
        - Name: The name of the bootstrap configuration.
        - ScriptBootstrapAction:
            - Args: A list of configuration values such as S3 bucket, API keys, and service URLs.
            - Path: The S3 path to the bootstrap script.
    """
    return {
        "Name": "Pipelines YAML config",
        "ScriptBootstrapAction": {
            "Args": [
                f"{S3_BUCKET}",  # 1
                f"{ALA_API_KEY}",  # 2
                f"{REGISTRY_URL}",  # 3
                f"{LISTS_URL}",  # 4
                f"{SDS_URL}",  # 5
                f"{DOI_URL}",  # 6
                f"{NAME_MATCHING_URL}",  # 7
                f"{SAMPLING_URL}",  # 8
                f"{IMAGES_URL}",  # 9
                f"{SOLR_URL}",  # 10
                f"{ZK_URL}",  # 11
                f"{SOLR_COLLECTION}",  # 12
                f"{SOLR_CONFIGSET}",  # 13
                f"{ES_HOSTS}",  # 14
                f"{ES_ALIAS}",  # 15
                f"{EMR_JAVA_HOME}",  # 16
            ],
            "Path": f"s3://{S3_BUCKET}/airflow/dags/sh/bootstrap-la-pipelines-config.sh",
        },
    }
