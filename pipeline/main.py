import argparse
import logging
import json
import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, GoogleCloudOptions, StandardOptions
from apache_beam.io.gcp.bigquery import BigQueryDisposition, WriteToBigQuery

# Schema definition for BigQuery
# Optimized with Partitioning logic in mind (event_date)
TABLE_SCHEMA = {
    'fields': [
        {'name': 'event_id', 'type': 'STRING', 'mode': 'REQUIRED'},
        {'name': 'event_timestamp', 'type': 'TIMESTAMP', 'mode': 'REQUIRED'},
        {'name': 'event_type', 'type': 'STRING', 'mode': 'NULLABLE'},
        {'name': 'user_id', 'type': 'STRING', 'mode': 'NULLABLE'},
        {'name': 'product_id', 'type': 'STRING', 'mode': 'NULLABLE'},
        {'name': 'session_id', 'type': 'STRING', 'mode': 'NULLABLE'},
        {'name': 'device_info', 'type': 'STRING', 'mode': 'NULLABLE'},
        {'name': 'ip_address', 'type': 'STRING', 'mode': 'NULLABLE'},
        {'name': 'geo_location', 'type': 'STRING', 'mode': 'NULLABLE'},
        {'name': 'event_date', 'type': 'DATE', 'mode': 'REQUIRED'}
    ]
}

class ParseAndValidate(beam.DoFn):
    """Parses JSON and validates constraints."""
    def process(self, element):
        try:
            row = json.loads(element.decode('utf-8'))
            
            # Data Quality Check: User ID logic (example)
            if not row.get('event_id'):
                logging.warning("Missing event_id, dropping record.")
                return 

            # Flatten or transform if necessary
            # e.g., derive geo_country from geo_location (omitted for brevity)
            
            yield row
        except Exception as e:
            logging.error(f"Error parsing record: {e}")

def run(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument('--input_topic', required=True, help='Pub/Sub topic to read from')
    parser.add_argument('--output_table', required=True, help='BigQuery table spec: PROJECT:DATASET.TABLE')
    
    known_args, pipeline_args = parser.parse_known_args(argv)
    
    pipeline_options = PipelineOptions(pipeline_args)
    pipeline_options.view_as(StandardOptions).streaming = True
    
    with beam.Pipeline(options=pipeline_options) as p:
        
        # Read from Pub/Sub
        messages = (
            p 
            | "ReadFromPubSub" >> beam.io.ReadFromPubSub(topic=known_args.input_topic)
        )
        
        # Transform and Validation
        parsed_rows = (
            messages 
            | "ParseJSON" >> beam.ParDo(ParseAndValidate())
        )
        
        # Write to BigQuery
        # Partitioning is handled by creating the table with partitioning 
        # or specifying 'additional_bq_parameters' if auto-creating.
        # We assume the table is created via Terraform or manually as per plan.
        parsed_rows | "WriteToBigQuery" >> WriteToBigQuery(
            known_args.output_table,
            schema=TABLE_SCHEMA,
            create_disposition=BigQueryDisposition.CREATE_IF_NEEDED,
            write_disposition=BigQueryDisposition.WRITE_APPEND,
            additional_bq_parameters={
                'timePartitioning': {'type': 'DAY', 'field': 'event_date'},
                'clustering': {'fields': ['event_type', 'user_id']}
            }
        )

if __name__ == '__main__':
    logging.getLogger().setLevel(logging.INFO)
    run()
