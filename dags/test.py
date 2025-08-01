from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator

# ฟังก์ชันจำลองแต่ละขั้นตอน
def load_and_preprocess_data():
    print("📥 Loading and preprocessing data...")

def train_and_evaluate_model():
    print("🤖 Training and evaluating model...")

def save_results():
    print("💾 Saving results...")

# สร้าง DAG
with DAG(
    dag_id="daily_model_pipeline2",
    schedule_interval="@daily",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    description="A simple daily ML pipeline with 3 PythonOperator tasks",
    tags=["example", "ML"],
) as dag:

    task_load = PythonOperator(
        task_id="load_and_preprocess_data",
        python_callable=load_and_preprocess_data
    )

    task_train = PythonOperator(
        task_id="train_and_evaluate_model",
        python_callable=train_and_evaluate_model
    )

    task_save = PythonOperator(
        task_id="save_results",
        python_callable=save_results
    )

    # ตั้งลำดับการทำงาน
    task_load >> task_train >> task_save
