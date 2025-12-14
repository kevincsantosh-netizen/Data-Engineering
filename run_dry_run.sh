#!/bin/bash
# Script to run dry run inside Docker container

echo "🔍 Running ETL Pipeline Dry Run..."
echo "=================================="
echo ""

# Check if containers are running
if ! docker-compose ps 2>/dev/null | grep -q "airflow-webserver.*Up"; then
    echo "❌ Error: Airflow containers are not running."
    echo "Please start them first with: docker-compose up -d"
    exit 1
fi

echo "📋 Executing dry run inside Airflow container..."
echo ""

# Run the dry run script
docker-compose exec airflow-webserver python /opt/airflow/dry_run.py

EXIT_CODE=$?

echo ""
if [ $EXIT_CODE -eq 0 ]; then
    echo "✅ Dry run completed successfully!"
else
    echo "❌ Dry run failed with exit code: $EXIT_CODE"
fi

exit $EXIT_CODE

