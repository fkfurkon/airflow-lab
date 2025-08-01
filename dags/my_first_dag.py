"""
My First Airflow DAG - Beginner Tutorial
Author: Student
Date: August 1, 2025

This DAG demonstrates basic Airflow concepts including:
- DAG definition
- Task dependencies
- Different operators (BashOperator, PythonOperator)
- Data pipeline structure
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator

# Default arguments for the DAG
default_args = {
    'owner': 'student',
    'depends_on_past': False,
    'start_date': datetime(2025, 8, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Define the DAG
dag = DAG(
    'my_first_dag',
    default_args=default_args,
    description='A simple tutorial DAG for beginners',
    schedule_interval=timedelta(days=1),  # Run daily
    start_date=datetime(2025, 8, 1),
    catchup=False,
    tags=['tutorial', 'beginner'],
)

# Python function for data processing task
def process_data(**context):
    """
    Simple data processing function
    """
    print("Starting data processing...")
    
    # Simulate some data processing
    data = [1, 2, 3, 4, 5]
    processed_data = [x * 2 for x in data]
    
    print(f"Original data: {data}")
    print(f"Processed data: {processed_data}")
    print("Data processing completed successfully!")
    
    return processed_data

def analyze_data(**context):
    """
    Simple data analysis function
    """
    print("Starting data analysis...")
    
    # Get processed data from previous task
    # In a real scenario, you'd retrieve this from XCom or external storage
    processed_data = [2, 4, 6, 8, 10]  # Simulated data
    
    total = sum(processed_data)
    average = total / len(processed_data)
    
    print(f"Data: {processed_data}")
    print(f"Total: {total}")
    print(f"Average: {average}")
    print("Data analysis completed successfully!")
    
    return {"total": total, "average": average}

# Task 1: Start of the pipeline
start_task = EmptyOperator(
    task_id='start_pipeline',
    dag=dag,
)

# Task 2: Check system status
check_system = BashOperator(
    task_id='check_system_status',
    bash_command='echo "Checking system status..." && date && echo "System is ready!"',
    dag=dag,
)

# Task 3: Extract data (simulate with bash command)
extract_data = BashOperator(
    task_id='extract_data',
    bash_command='''
    echo "Extracting data from source..."
    echo "Data extraction started at: $(date)"
    sleep 2
    echo "Sample data extracted: [1, 2, 3, 4, 5]"
    echo "Data extraction completed successfully!"
    ''',
    dag=dag,
)

# Task 4: Process data using Python
process_data_task = PythonOperator(
    task_id='process_data',
    python_callable=process_data,
    dag=dag,
)

# Task 5: Analyze data using Python
analyze_data_task = PythonOperator(
    task_id='analyze_data',
    python_callable=analyze_data,
    dag=dag,
)

# Task 6: Generate report
generate_report = BashOperator(
    task_id='generate_report',
    bash_command='''
    echo "Generating final report..."
    echo "Report generated at: $(date)"
    echo "Pipeline execution summary:"
    echo "- Data extracted: ✓"
    echo "- Data processed: ✓"
    echo "- Data analyzed: ✓"
    echo "- Report generated: ✓"
    echo "Pipeline completed successfully!"
    ''',
    dag=dag,
)

# Task 7: End of the pipeline
end_task = EmptyOperator(
    task_id='end_pipeline',
    dag=dag,
)

# Define task dependencies
start_task >> check_system >> extract_data >> process_data_task >> analyze_data_task >> generate_report >> end_task

# Alternative way to define dependencies (commented out)
# start_task.set_downstream(check_system)
# check_system.set_downstream(extract_data)
# extract_data.set_downstream(process_data_task)
# process_data_task.set_downstream(analyze_data_task)
# analyze_data_task.set_downstream(generate_report)
# generate_report.set_downstream(end_task)
