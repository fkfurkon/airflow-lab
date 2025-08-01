"""
Titanic Survival Classification DAG - Module 8
Author: Student
Date: August 1, 2025

This DAG automates the complete machine learning pipeline for Titanic survival prediction:
1. Load Titanic dataset
2. Data preparation (column selection, one-hot encoding, train/test split)
3. Create and train Logistic Regression model
4. Evaluate results with Accuracy and Confusion Matrix
5. Save results to CSV and PNG files
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
import pandas as pd
import numpy as np
from sklearn.model_selection import train_test_split
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import accuracy_score, confusion_matrix, classification_report
from sklearn.preprocessing import LabelEncoder
import matplotlib.pyplot as plt
import seaborn as sns
import os

# Default arguments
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
    'titanic_survival_classification',
    default_args=default_args,
    description='Complete ML pipeline for Titanic survival classification',
    schedule_interval=None,  # Manual trigger only
    start_date=datetime(2025, 8, 1),
    catchup=False,
    tags=['machine-learning', 'titanic', 'classification', 'logistic-regression'],
)

# Create directories for output files
def create_output_directories(**context):
    """
    Create necessary directories for storing results
    """
    directories = [
        '/opt/airflow/results',
        '/opt/airflow/results/models',
        '/opt/airflow/results/plots',
        '/opt/airflow/results/data'
    ]
    
    for directory in directories:
        os.makedirs(directory, exist_ok=True)
        print(f"Created directory: {directory}")
    
    return "Directories created successfully"

def load_titanic_dataset(**context):
    """
    Load the Titanic dataset
    """
    print("Loading Titanic dataset...")
    
    # For this example, we'll create a sample Titanic dataset
    # In a real scenario, you would load from a file or database
    np.random.seed(42)
    
    # Create sample Titanic data
    n_samples = 891
    
    data = {
        'PassengerId': range(1, n_samples + 1),
        'Survived': np.random.choice([0, 1], n_samples, p=[0.62, 0.38]),
        'Pclass': np.random.choice([1, 2, 3], n_samples, p=[0.24, 0.21, 0.55]),
        'Sex': np.random.choice(['male', 'female'], n_samples, p=[0.65, 0.35]),
        'Age': np.random.normal(29.7, 14.5, n_samples),
        'SibSp': np.random.choice([0, 1, 2, 3, 4, 5, 8], n_samples, p=[0.68, 0.23, 0.06, 0.02, 0.01, 0.002, 0.001]),
        'Parch': np.random.choice([0, 1, 2, 3, 4, 5, 6], n_samples, p=[0.76, 0.13, 0.08, 0.02, 0.004, 0.005, 0.001]),
        'Fare': np.random.exponential(32.2, n_samples),
        'Embarked': np.random.choice(['C', 'Q', 'S'], n_samples, p=[0.19, 0.09, 0.72])
    }
    
    # Add some missing values to simulate real data
    missing_indices = np.random.choice(n_samples, size=int(n_samples * 0.2), replace=False)
    for idx in missing_indices:
        data['Age'][idx] = np.nan
    
    df = pd.DataFrame(data)
    
    # Ensure Age is positive and reasonable
    df['Age'] = np.abs(df['Age'])
    df.loc[df['Age'] > 80, 'Age'] = np.random.uniform(60, 80, sum(df['Age'] > 80))
    
    print(f"Dataset loaded with shape: {df.shape}")
    print("\nDataset info:")
    print(df.info())
    print("\nFirst few rows:")
    print(df.head())
    
    # Save raw data
    df.to_csv('/opt/airflow/results/data/titanic_raw.csv', index=False)
    
    # Store in XCom
    context['task_instance'].xcom_push(key='raw_data_path', value='/opt/airflow/results/data/titanic_raw.csv')
    context['task_instance'].xcom_push(key='dataset_shape', value=df.shape)
    
    return f"Dataset loaded successfully with {df.shape[0]} rows and {df.shape[1]} columns"

def prepare_data(**context):
    """
    Prepare data: select necessary columns, handle missing values, one-hot encoding
    """
    print("Starting data preparation...")
    
    # Load the raw data
    raw_data_path = context['task_instance'].xcom_pull(key='raw_data_path', task_ids='load_dataset')
    df = pd.read_csv(raw_data_path)
    
    print(f"Original dataset shape: {df.shape}")
    
    # Select necessary columns
    selected_columns = ['Survived', 'Pclass', 'Sex', 'Age', 'SibSp', 'Parch', 'Fare', 'Embarked']
    df_selected = df[selected_columns].copy()
    
    print(f"After column selection: {df_selected.shape}")
    print("Selected columns:", selected_columns)
    
    # Handle missing values
    print("\nHandling missing values...")
    print("Missing values before handling:")
    print(df_selected.isnull().sum())
    
    # Fill missing Age with median
    df_selected['Age'].fillna(df_selected['Age'].median(), inplace=True)
    
    # Fill missing Embarked with mode
    df_selected['Embarked'].fillna(df_selected['Embarked'].mode()[0], inplace=True)
    
    # Fill missing Fare with median
    df_selected['Fare'].fillna(df_selected['Fare'].median(), inplace=True)
    
    print("\nMissing values after handling:")
    print(df_selected.isnull().sum())
    
    # One-hot encoding for categorical variables
    print("\nPerforming one-hot encoding...")
    
    # Encode Sex
    df_selected['Sex_male'] = (df_selected['Sex'] == 'male').astype(int)
    df_selected['Sex_female'] = (df_selected['Sex'] == 'female').astype(int)
    
    # Encode Embarked
    df_selected = pd.get_dummies(df_selected, columns=['Embarked'], prefix='Embarked')
    
    # Drop original categorical columns
    df_selected.drop(['Sex'], axis=1, inplace=True)
    
    print(f"After one-hot encoding: {df_selected.shape}")
    print("Final columns:", list(df_selected.columns))
    
    # Separate features and target
    X = df_selected.drop('Survived', axis=1)
    y = df_selected['Survived']
    
    print(f"\nFeatures shape: {X.shape}")
    print(f"Target shape: {y.shape}")
    print(f"Target distribution:\n{y.value_counts()}")
    
    # Save prepared data
    prepared_data_path = '/opt/airflow/results/data/titanic_prepared.csv'
    df_selected.to_csv(prepared_data_path, index=False)
    
    # Store in XCom
    context['task_instance'].xcom_push(key='prepared_data_path', value=prepared_data_path)
    context['task_instance'].xcom_push(key='feature_columns', value=list(X.columns))
    context['task_instance'].xcom_push(key='target_distribution', value=y.value_counts().to_dict())
    
    return f"Data preparation completed. Final shape: {df_selected.shape}"

def split_train_test(**context):
    """
    Split data into training and testing sets
    """
    print("Splitting data into train and test sets...")
    
    # Load prepared data
    prepared_data_path = context['task_instance'].xcom_pull(key='prepared_data_path', task_ids='prepare_data')
    df = pd.read_csv(prepared_data_path)
    
    # Separate features and target
    X = df.drop('Survived', axis=1)
    y = df['Survived']
    
    # Split the data
    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.2, random_state=42, stratify=y
    )
    
    print(f"Training set shape: X_train {X_train.shape}, y_train {y_train.shape}")
    print(f"Test set shape: X_test {X_test.shape}, y_test {y_test.shape}")
    
    print(f"Training set target distribution:\n{y_train.value_counts()}")
    print(f"Test set target distribution:\n{y_test.value_counts()}")
    
    # Save train and test sets
    train_data = X_train.copy()
    train_data['Survived'] = y_train
    train_data.to_csv('/opt/airflow/results/data/train_data.csv', index=False)
    
    test_data = X_test.copy()
    test_data['Survived'] = y_test
    test_data.to_csv('/opt/airflow/results/data/test_data.csv', index=False)
    
    # Store in XCom
    context['task_instance'].xcom_push(key='train_data_path', value='/opt/airflow/results/data/train_data.csv')
    context['task_instance'].xcom_push(key='test_data_path', value='/opt/airflow/results/data/test_data.csv')
    context['task_instance'].xcom_push(key='train_shape', value=X_train.shape)
    context['task_instance'].xcom_push(key='test_shape', value=X_test.shape)
    
    return f"Data split completed. Train: {X_train.shape}, Test: {X_test.shape}"

def train_logistic_regression(**context):
    """
    Create and train Logistic Regression model
    """
    print("Training Logistic Regression model...")
    
    # Load training data
    train_data_path = context['task_instance'].xcom_pull(key='train_data_path', task_ids='split_train_test')
    train_df = pd.read_csv(train_data_path)
    
    # Separate features and target
    X_train = train_df.drop('Survived', axis=1)
    y_train = train_df['Survived']
    
    print(f"Training on {X_train.shape[0]} samples with {X_train.shape[1]} features")
    
    # Create and train the model
    model = LogisticRegression(random_state=42, max_iter=1000)
    model.fit(X_train, y_train)
    
    print("Model training completed!")
    
    # Get model coefficients and feature importance
    feature_importance = pd.DataFrame({
        'feature': X_train.columns,
        'coefficient': model.coef_[0],
        'abs_coefficient': np.abs(model.coef_[0])
    }).sort_values('abs_coefficient', ascending=False)
    
    print("\nFeature importance (by coefficient magnitude):")
    print(feature_importance)
    
    # Save model coefficients
    feature_importance.to_csv('/opt/airflow/results/models/feature_importance.csv', index=False)
    
    # Training accuracy
    train_predictions = model.predict(X_train)
    train_accuracy = accuracy_score(y_train, train_predictions)
    
    print(f"\nTraining Accuracy: {train_accuracy:.4f}")
    
    # Save model (using joblib would be better, but we'll save predictions)
    train_results = {
        'train_accuracy': train_accuracy,
        'n_features': X_train.shape[1],
        'n_samples': X_train.shape[0]
    }
    
    # Store in XCom
    context['task_instance'].xcom_push(key='model_trained', value=True)
    context['task_instance'].xcom_push(key='train_accuracy', value=train_accuracy)
    context['task_instance'].xcom_push(key='feature_importance_path', value='/opt/airflow/results/models/feature_importance.csv')
    
    # For XCom, we'll pass the model parameters (not the model object itself)
    model_params = {
        'intercept': model.intercept_[0],
        'coefficients': model.coef_[0].tolist(),
        'feature_names': X_train.columns.tolist()
    }
    context['task_instance'].xcom_push(key='model_params', value=model_params)
    
    return f"Logistic Regression model trained successfully. Training accuracy: {train_accuracy:.4f}"

def evaluate_model(**context):
    """
    Evaluate model performance with Accuracy and Confusion Matrix
    """
    print("Evaluating model performance...")
    
    # Load test data
    test_data_path = context['task_instance'].xcom_pull(key='test_data_path', task_ids='split_train_test')
    test_df = pd.read_csv(test_data_path)
    
    # Load training data to recreate model
    train_data_path = context['task_instance'].xcom_pull(key='train_data_path', task_ids='split_train_test')
    train_df = pd.read_csv(train_data_path)
    
    # Recreate and train model
    X_train = train_df.drop('Survived', axis=1)
    y_train = train_df['Survived']
    X_test = test_df.drop('Survived', axis=1)
    y_test = test_df['Survived']
    
    model = LogisticRegression(random_state=42, max_iter=1000)
    model.fit(X_train, y_train)
    
    # Make predictions
    y_pred = model.predict(X_test)
    y_pred_proba = model.predict_proba(X_test)[:, 1]
    
    # Calculate metrics
    accuracy = accuracy_score(y_test, y_pred)
    conf_matrix = confusion_matrix(y_test, y_pred)
    class_report = classification_report(y_test, y_pred, output_dict=True)
    
    print(f"Test Accuracy: {accuracy:.4f}")
    print(f"Confusion Matrix:\n{conf_matrix}")
    print(f"Classification Report:\n{classification_report(y_test, y_pred)}")
    
    # Create and save confusion matrix plot
    plt.figure(figsize=(8, 6))
    sns.heatmap(conf_matrix, annot=True, fmt='d', cmap='Blues', 
                xticklabels=['Not Survived', 'Survived'],
                yticklabels=['Not Survived', 'Survived'])
    plt.title('Confusion Matrix - Titanic Survival Prediction')
    plt.xlabel('Predicted')
    plt.ylabel('Actual')
    plt.tight_layout()
    
    confusion_matrix_path = '/opt/airflow/results/plots/confusion_matrix.png'
    plt.savefig(confusion_matrix_path, dpi=300, bbox_inches='tight')
    plt.close()
    
    # Create feature importance plot
    feature_importance_path = context['task_instance'].xcom_pull(key='feature_importance_path', task_ids='train_model')
    feature_imp_df = pd.read_csv(feature_importance_path)
    
    plt.figure(figsize=(10, 6))
    plt.barh(feature_imp_df['feature'], feature_imp_df['abs_coefficient'])
    plt.xlabel('Absolute Coefficient Value')
    plt.title('Feature Importance in Logistic Regression Model')
    plt.gca().invert_yaxis()
    plt.tight_layout()
    
    feature_importance_plot_path = '/opt/airflow/results/plots/feature_importance.png'
    plt.savefig(feature_importance_plot_path, dpi=300, bbox_inches='tight')
    plt.close()
    
    # Save evaluation results
    evaluation_results = {
        'test_accuracy': accuracy,
        'confusion_matrix': conf_matrix.tolist(),
        'classification_report': class_report
    }
    
    # Create detailed results DataFrame
    results_df = pd.DataFrame({
        'PassengerId': test_df.index,
        'Actual_Survived': y_test,
        'Predicted_Survived': y_pred,
        'Prediction_Probability': y_pred_proba,
        'Correct_Prediction': (y_test == y_pred).astype(int)
    })
    
    results_csv_path = '/opt/airflow/results/titanic_predictions.csv'
    results_df.to_csv(results_csv_path, index=False)
    
    # Create summary results
    summary_results = pd.DataFrame({
        'Metric': ['Test Accuracy', 'True Negatives', 'False Positives', 'False Negatives', 'True Positives'],
        'Value': [accuracy, conf_matrix[0,0], conf_matrix[0,1], conf_matrix[1,0], conf_matrix[1,1]]
    })
    
    summary_csv_path = '/opt/airflow/results/model_evaluation_summary.csv'
    summary_results.to_csv(summary_csv_path, index=False)
    
    # Store in XCom
    context['task_instance'].xcom_push(key='test_accuracy', value=accuracy)
    context['task_instance'].xcom_push(key='confusion_matrix_path', value=confusion_matrix_path)
    context['task_instance'].xcom_push(key='results_csv_path', value=results_csv_path)
    context['task_instance'].xcom_push(key='summary_csv_path', value=summary_csv_path)
    context['task_instance'].xcom_push(key='feature_importance_plot_path', value=feature_importance_plot_path)
    
    return f"Model evaluation completed. Test accuracy: {accuracy:.4f}"

def generate_final_report(**context):
    """
    Generate final report with all results
    """
    print("Generating final report...")
    
    # Get all metrics from previous tasks
    train_accuracy = context['task_instance'].xcom_pull(key='train_accuracy', task_ids='train_model')
    test_accuracy = context['task_instance'].xcom_pull(key='test_accuracy', task_ids='evaluate_model')
    dataset_shape = context['task_instance'].xcom_pull(key='dataset_shape', task_ids='load_dataset')
    train_shape = context['task_instance'].xcom_pull(key='train_shape', task_ids='split_train_test')
    test_shape = context['task_instance'].xcom_pull(key='test_shape', task_ids='split_train_test')
    
    # Create final report
    report = {
        'Project': 'Titanic Survival Classification',
        'Date': datetime.now().isoformat(),
        'Dataset_Shape': f"{dataset_shape[0]} rows, {dataset_shape[1]} columns",
        'Train_Set_Shape': f"{train_shape[0]} rows, {train_shape[1]} features",
        'Test_Set_Shape': f"{test_shape[0]} rows, {test_shape[1]} features",
        'Model': 'Logistic Regression',
        'Training_Accuracy': f"{train_accuracy:.4f}",
        'Test_Accuracy': f"{test_accuracy:.4f}",
        'Files_Generated': [
            'titanic_predictions.csv - Detailed predictions',
            'model_evaluation_summary.csv - Summary metrics',
            'confusion_matrix.png - Confusion matrix visualization',
            'feature_importance.png - Feature importance plot'
        ]
    }
    
    print("=== TITANIC SURVIVAL CLASSIFICATION REPORT ===")
    for key, value in report.items():
        if isinstance(value, list):
            print(f"{key}:")
            for item in value:
                print(f"  - {item}")
        else:
            print(f"{key}: {value}")
    print("=" * 50)
    
    # Save report
    report_df = pd.DataFrame(list(report.items()), columns=['Metric', 'Value'])
    report_path = '/opt/airflow/results/final_report.csv'
    report_df.to_csv(report_path, index=False)
    
    print(f"\nFinal report saved to: {report_path}")
    print("\nAll output files location: /opt/airflow/results/")
    
    return f"Final report generated. Test accuracy: {test_accuracy:.4f}"

# Define all tasks
start_pipeline = EmptyOperator(
    task_id='start_pipeline',
    dag=dag,
)

create_dirs = PythonOperator(
    task_id='create_output_directories',
    python_callable=create_output_directories,
    dag=dag,
)

load_data = PythonOperator(
    task_id='load_dataset',
    python_callable=load_titanic_dataset,
    dag=dag,
)

prepare_data_task = PythonOperator(
    task_id='prepare_data',
    python_callable=prepare_data,
    dag=dag,
)

split_data = PythonOperator(
    task_id='split_train_test',
    python_callable=split_train_test,
    dag=dag,
)

train_model = PythonOperator(
    task_id='train_model',
    python_callable=train_logistic_regression,
    dag=dag,
)

evaluate_model_task = PythonOperator(
    task_id='evaluate_model',
    python_callable=evaluate_model,
    dag=dag,
)

generate_report = PythonOperator(
    task_id='generate_final_report',
    python_callable=generate_final_report,
    dag=dag,
)

# List results files
list_results = BashOperator(
    task_id='list_results',
    bash_command='''
    echo "=== Generated Files ==="
    echo "Results directory contents:"
    find /opt/airflow/results -type f -name "*.csv" -o -name "*.png" | sort
    echo ""
    echo "File sizes:"
    find /opt/airflow/results -type f -exec ls -lh {} \\; | awk '{print $5, $9}'
    ''',
    dag=dag,
)

end_pipeline = EmptyOperator(
    task_id='end_pipeline',
    dag=dag,
)

# Define task dependencies
start_pipeline >> create_dirs >> load_data >> prepare_data_task >> split_data >> train_model >> evaluate_model_task >> generate_report >> list_results >> end_pipeline
