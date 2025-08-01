"""
Advanced Data Pipeline DAG - Step 02
Author: Student
Date: August 1, 2025

This DAG demonstrates improved data pipeline practices including:
- Data validation
- Error handling
- XCom for data passing
- Conditional tasks
- Data quality checks
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
import json
import random

# Default arguments
default_args = {
    'owner': 'student',
    'depends_on_past': False,
    'start_date': datetime(2025, 8, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=3),
}

# Define the improved DAG
dag = DAG(
    'improved_data_pipeline',
    default_args=default_args,
    description='An improved data pipeline with better practices',
    schedule_interval='@daily',
    start_date=datetime(2025, 8, 1),
    catchup=False,
    tags=['tutorial', 'advanced', 'data-pipeline'],
    max_active_runs=1,
)

# Utility functions
def validate_data(**context):
    """
    Validate input data quality
    """
    print("Starting data validation...")
    
    # Simulate data validation
    data_quality_score = random.uniform(0.7, 1.0)
    
    validation_result = {
        'is_valid': data_quality_score > 0.8,
        'quality_score': data_quality_score,
        'timestamp': datetime.now().isoformat(),
        'record_count': random.randint(100, 1000)
    }
    
    print(f"Data quality score: {data_quality_score:.2f}")
    print(f"Validation result: {validation_result}")
    
    # Store validation result in XCom
    context['task_instance'].xcom_push(key='validation_result', value=validation_result)
    
    return validation_result

def extract_raw_data(**context):
    """
    Extract raw data from multiple sources
    """
    print("Extracting raw data from multiple sources...")
    
    # Simulate data extraction from different sources
    sources = ['database', 'api', 'file_system']
    extracted_data = {}
    
    for source in sources:
        source_data = {
            'source': source,
            'records': random.randint(50, 500),
            'size_mb': round(random.uniform(1.0, 10.0), 2),
            'extraction_time': datetime.now().isoformat()
        }
        extracted_data[source] = source_data
        print(f"Extracted from {source}: {source_data}")
    
    # Store in XCom
    context['task_instance'].xcom_push(key='raw_data', value=extracted_data)
    
    return extracted_data

def clean_and_transform_data(**context):
    """
    Clean and transform the extracted data
    """
    print("Starting data cleaning and transformation...")
    
    # Get raw data from XCom
    raw_data = context['task_instance'].xcom_pull(key='raw_data', task_ids='extract_raw_data')
    
    if not raw_data:
        raise ValueError("No raw data found in XCom")
    
    # Simulate data cleaning and transformation
    cleaned_data = {}
    total_records = 0
    
    for source, data in raw_data.items():
        # Simulate data cleaning (remove duplicates, handle nulls, etc.)
        original_records = data['records']
        cleaned_records = int(original_records * random.uniform(0.85, 0.95))  # Some data cleaning loss
        
        cleaned_data[source] = {
            'original_records': original_records,
            'cleaned_records': cleaned_records,
            'cleaning_efficiency': round(cleaned_records / original_records, 3),
            'transformation_time': datetime.now().isoformat()
        }
        
        total_records += cleaned_records
        print(f"Cleaned {source}: {original_records} -> {cleaned_records} records")
    
    summary = {
        'sources': cleaned_data,
        'total_cleaned_records': total_records,
        'cleaning_completed_at': datetime.now().isoformat()
    }
    
    # Store in XCom
    context['task_instance'].xcom_push(key='cleaned_data', value=summary)
    
    return summary

def data_quality_check(**context):
    """
    Perform comprehensive data quality checks
    """
    print("Performing data quality checks...")
    
    # Get cleaned data from XCom
    cleaned_data = context['task_instance'].xcom_pull(key='cleaned_data', task_ids='clean_and_transform_data')
    
    if not cleaned_data:
        raise ValueError("No cleaned data found in XCom")
    
    total_records = cleaned_data['total_cleaned_records']
    
    # Simulate various quality checks
    quality_checks = {
        'completeness': random.uniform(0.85, 0.98),
        'accuracy': random.uniform(0.88, 0.99),
        'consistency': random.uniform(0.82, 0.96),
        'timeliness': random.uniform(0.90, 0.99),
        'validity': random.uniform(0.87, 0.98)
    }
    
    # Calculate overall quality score
    overall_score = sum(quality_checks.values()) / len(quality_checks)
    
    quality_result = {
        'total_records': total_records,
        'quality_checks': quality_checks,
        'overall_score': round(overall_score, 3),
        'passed': overall_score > 0.85,
        'check_timestamp': datetime.now().isoformat()
    }
    
    print(f"Quality checks: {quality_checks}")
    print(f"Overall quality score: {overall_score:.3f}")
    print(f"Quality check passed: {quality_result['passed']}")
    
    # Store in XCom
    context['task_instance'].xcom_push(key='quality_result', value=quality_result)
    
    return quality_result

def decide_processing_path(**context):
    """
    Decide which processing path to take based on data quality
    """
    quality_result = context['task_instance'].xcom_pull(key='quality_result', task_ids='data_quality_check')
    
    if quality_result and quality_result['passed']:
        print("Data quality passed - proceeding with standard processing")
        return 'standard_processing'
    else:
        print("Data quality failed - proceeding with enhanced processing")
        return 'enhanced_processing'

def standard_processing(**context):
    """
    Standard data processing for high-quality data
    """
    print("Executing standard processing pipeline...")
    
    # Simulate standard processing
    processing_result = {
        'processing_type': 'standard',
        'processed_records': random.randint(800, 1000),
        'processing_time_seconds': random.randint(30, 60),
        'completed_at': datetime.now().isoformat()
    }
    
    print(f"Standard processing completed: {processing_result}")
    
    context['task_instance'].xcom_push(key='processing_result', value=processing_result)
    return processing_result

def enhanced_processing(**context):
    """
    Enhanced data processing for lower-quality data
    """
    print("Executing enhanced processing pipeline with additional data cleaning...")
    
    # Simulate enhanced processing (takes longer but handles poor quality data)
    processing_result = {
        'processing_type': 'enhanced',
        'processed_records': random.randint(600, 800),
        'processing_time_seconds': random.randint(90, 150),
        'additional_cleaning_applied': True,
        'completed_at': datetime.now().isoformat()
    }
    
    print(f"Enhanced processing completed: {processing_result}")
    
    context['task_instance'].xcom_push(key='processing_result', value=processing_result)
    return processing_result

def generate_final_report(**context):
    """
    Generate comprehensive final report
    """
    print("Generating final comprehensive report...")
    
    # Collect all data from previous tasks
    validation_result = context['task_instance'].xcom_pull(key='validation_result', task_ids='validate_input_data')
    quality_result = context['task_instance'].xcom_pull(key='quality_result', task_ids='data_quality_check')
    
    # Try to get processing result from either standard or enhanced processing
    processing_result = None
    for task_id in ['standard_processing', 'enhanced_processing']:
        result = context['task_instance'].xcom_pull(key='processing_result', task_ids=task_id)
        if result:
            processing_result = result
            break
    
    # Generate comprehensive report
    report = {
        'pipeline_execution_id': context['run_id'],
        'execution_date': context['ds'],
        'validation_summary': validation_result,
        'quality_summary': quality_result,
        'processing_summary': processing_result,
        'pipeline_status': 'SUCCESS',
        'total_execution_time': 'Calculated by Airflow',
        'report_generated_at': datetime.now().isoformat()
    }
    
    print("=== FINAL PIPELINE REPORT ===")
    print(json.dumps(report, indent=2))
    print("=============================")
    
    return report

# Define all tasks
start_pipeline = EmptyOperator(
    task_id='start_pipeline',
    dag=dag,
)

validate_input = PythonOperator(
    task_id='validate_input_data',
    python_callable=validate_data,
    dag=dag,
)

check_sources = BashOperator(
    task_id='check_data_sources',
    bash_command='''
    echo "Checking availability of data sources..."
    echo "✓ Database connection: Available"
    echo "✓ API endpoints: Available"  
    echo "✓ File system: Available"
    echo "All data sources are ready!"
    ''',
    dag=dag,
)

extract_data = PythonOperator(
    task_id='extract_raw_data',
    python_callable=extract_raw_data,
    dag=dag,
)

clean_transform = PythonOperator(
    task_id='clean_and_transform_data',
    python_callable=clean_and_transform_data,
    dag=dag,
)

quality_check = PythonOperator(
    task_id='data_quality_check',
    python_callable=data_quality_check,
    dag=dag,
)

decide_path = BranchPythonOperator(
    task_id='decide_processing_path',
    python_callable=decide_processing_path,
    dag=dag,
)

standard_proc = PythonOperator(
    task_id='standard_processing',
    python_callable=standard_processing,
    dag=dag,
)

enhanced_proc = PythonOperator(
    task_id='enhanced_processing',
    python_callable=enhanced_processing,
    dag=dag,
)

final_report = PythonOperator(
    task_id='generate_final_report',
    python_callable=generate_final_report,
    trigger_rule='none_failed_or_skipped',
    dag=dag,
)

end_pipeline = EmptyOperator(
    task_id='end_pipeline',
    trigger_rule='none_failed_or_skipped',
    dag=dag,
)

# Define task dependencies
start_pipeline >> validate_input >> check_sources >> extract_data >> clean_transform >> quality_check >> decide_path
decide_path >> [standard_proc, enhanced_proc] >> final_report >> end_pipeline
