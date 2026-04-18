#!/bin/bash

# Logic Query Name to Airflow DAG ID Map
declare -A dag_map
dag_map["top_callers"]="top_callers_by_spend_dag"
dag_map["tower_heatmap"]="tower_utilization_heatmap_dag"
dag_map["anomalous_calls"]="anomalous_call_detection_dag"
dag_map["revenue_recon"]="revenue_reconciliation_dag"

QUERY_NAME=$1

if [[ -z "$QUERY_NAME" ]]; then
    echo "Usage: ./run_pipeline.sh <logical_query_name>"
    echo "Queries: top_callers, tower_heatmap, anomalous_calls, revenue_recon"
    exit 1
fi

DAG_ID=${dag_map[$QUERY_NAME]}

if [[ -z "$DAG_ID" ]]; then
    echo "Error: Unknown logical query name '$QUERY_NAME'"
    exit 1
fi

RUN_ID=$(date +"%Y%m%d_%H%M%S")

echo "Triggering $DAG_ID as $RUN_ID..."

# Trigger the DAG inside the airflow container
docker exec airflow airflow dags trigger -r "$RUN_ID" --conf "{\"run_id\":\"$RUN_ID\"}" "$DAG_ID"

echo "Pipeline triggered. Check output in /output/$QUERY_NAME/$RUN_ID/ after completion."
