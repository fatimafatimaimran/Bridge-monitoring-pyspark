#!/bin/bash
echo "Starting Bridge Monitoring Streaming Pipeline..."
python data_generator/data_generator.py --duration 120 &
sleep 5
python pipelines/bronze_ingest.py &
sleep 5
python pipelines/silver_enrichment.py &
sleep 5
python pipelines/gold_aggregation.py
