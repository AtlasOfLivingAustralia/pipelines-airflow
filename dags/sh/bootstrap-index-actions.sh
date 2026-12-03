#!/bin/bash
set -x
export S3_BUCKET=$1
export PIPELINES_CONFIG_FILE=${2:-la-pipelines-emr.yaml}
echo "S3 bucket to use: $S3_BUCKET"
echo "Pipelines config file to use: $PIPELINES_CONFIG_FILE"

# create directories
sudo ln -s /mnt /data
sudo mkdir -p /data/la-pipelines/config
sudo mkdir -p /data/biocache-load
sudo mkdir -p /data/pipelines-shp
sudo mkdir -p /data/pipelines-vocabularies
sudo mkdir -p /data/dwca-tmp/
sudo chmod -R 777 /data/dwca-tmp/
sudo mkdir -p /data/spark-tmp
#sudo chown hadoop:hadoop -R /mnt/dwca-tmp
#sudo chown hadoop:hadoop -R /data/*

# config files and JAR
sudo aws s3 cp s3://$S3_BUCKET/logback.xml  /data/la-pipelines/config
sudo aws s3 cp "s3://$S3_BUCKET/$PIPELINES_CONFIG_FILE" /data/la-pipelines/config/la-pipelines-local.yaml
sudo aws s3 cp s3://$S3_BUCKET/la-pipelines.yaml  /data/la-pipelines/config
sudo aws s3 cp s3://$S3_BUCKET/la-pipelines.jar  /usr/share/la-pipelines/la-pipelines.jar

# SOLR collection cleanup script
sudo aws s3 cp s3://$S3_BUCKET/airflow/dags/solr_cleanup.py /tmp/solr_cleanup.py

# ES schema
sudo aws s3 cp s3://$S3_BUCKET/airflow/dags/es-event-core-schema.json /tmp/es-event-core-schema.json

# set up la-pipeline script
sudo wget https://github.com/mikefarah/yq/releases/download/v4.16.1/yq_linux_arm64.tar.gz -O - | tar xz
sudo mv yq_linux_arm64 /usr/bin/yq
sudo curl -o /usr/bin/docopts -LJO https://github.com/docopt/docopts/releases/download/v0.6.3-rc2/docopts_linux_arm
sudo chmod +x /usr/bin/docopts
sudo aws s3 cp s3://$S3_BUCKET/logging_lib.sh /usr/share/la-pipelines/logging_lib.sh
sudo aws s3 cp s3://$S3_BUCKET/la-pipelines /usr/bin/la-pipelines
sudo chmod -R 777 /usr/bin/la-pipelines
sudo chmod -R 777 /usr/share/la-pipelines/logging_lib.sh

# script to download AVRO from S3
sudo aws s3 cp s3://$S3_BUCKET/airflow/dags/sh/download-datasets-for-indexing.sh  /tmp/download-datasets-for-indexing.sh
sudo chmod -R 777 /tmp/download-datasets-for-indexing.sh
sudo aws s3 cp s3://$S3_BUCKET/airflow/dags/sh/download-datasets-image-sync.sh  /tmp/download-datasets-image-sync.sh
sudo chmod -R 777 /tmp/download-datasets-image-sync.sh
sudo aws s3 cp s3://$S3_BUCKET/airflow/dags/sh/upload-indexed-image-sync-datasets.sh  /tmp/upload-indexed-image-sync-datasets.sh
sudo chmod -R 777 /tmp/upload-indexed-image-sync-datasets.sh
sudo aws s3 cp s3://$S3_BUCKET/airflow/dags/sh/elastic-cleanup.sh  /tmp/elastic-cleanup.sh
sudo chmod -R 777 /tmp/elastic-cleanup.sh


# script to download AVRO from S3
sudo aws s3 cp s3://$S3_BUCKET/airflow/dags/sh/download-annotations.sh  /tmp/download-annotations.sh
sudo chmod -R 777 /tmp/download-annotations.sh
sudo aws s3 cp s3://$S3_BUCKET/airflow/dags/sh/upload-annotations.sh  /tmp/upload-annotations.sh
sudo chmod -R 777 /tmp/upload-annotations.sh

# SOLR collection management Python scripts
sudo aws s3 cp s3://$S3_BUCKET/airflow/dags/solr_cleanup.py /tmp/solr_cleanup.py
sudo aws s3 cp s3://$S3_BUCKET/airflow/dags/create_solr_collection_cli.py /tmp/create_solr_collection_cli.py
sudo aws s3 cp s3://$S3_BUCKET/airflow/dags/update_collection_alias_cli.py /tmp/update_collection_alias_cli.py