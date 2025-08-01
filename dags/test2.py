from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator

import pandas as pd
import seaborn as sns
from sklearn.model_selection import train_test_split
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import accuracy_score, confusion_matrix
import matplotlib.pyplot as plt
import os

# 🧠 Step 1: Load & preprocess
def load_and_preprocess_data():
    print("📥 Loading Titanic dataset...")
    df = sns.load_dataset('titanic')

    # Step 2: Select specific columns
    selected_cols = ['sex', 'age', 'fare', 'class', 'embarked', 'survived']
    df = df[selected_cols]
    print("✅ Selected columns:", selected_cols)

    # Step 3: Drop rows with missing values in key columns
    df = df.dropna(subset=['sex', 'class', 'embarked'])
    
    # Fill missing age and fare with median
    df['age'].fillna(df['age'].median(), inplace=True)
    df['fare'].fillna(df['fare'].median(), inplace=True)

    # Step 4: One-hot encoding for categorical columns
    categorical_cols = ['sex', 'class', 'embarked']
    df_encoded = pd.get_dummies(df, columns=categorical_cols, drop_first=True)
    print("✅ One-hot encoding completed for:", categorical_cols)

    # Step 5: Split train/test
    X = df_encoded.drop('survived', axis=1)
    y = df_encoded['survived']
    X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, random_state=42)

    # Step 6: Save to /tmp/
    os.makedirs("/tmp", exist_ok=True)
    X_train.to_csv('/tmp/X_train.csv', index=False)
    X_test.to_csv('/tmp/X_test.csv', index=False)
    y_train.to_csv('/tmp/y_train.csv', index=False)
    y_test.to_csv('/tmp/y_test.csv', index=False)
    print("💾 Data saved to /tmp/")
    print(f"📊 Training set shape: {X_train.shape}")
    print(f"📊 Test set shape: {X_test.shape}")

# 🤖 Step 2: Train and evaluate model
def train_and_evaluate_model():
    print("🤖 Training and evaluating model...")
    
    # Load the preprocessed data
    X_train = pd.read_csv('/tmp/X_train.csv')
    X_test = pd.read_csv('/tmp/X_test.csv')
    y_train = pd.read_csv('/tmp/y_train.csv')['survived']
    y_test = pd.read_csv('/tmp/y_test.csv')['survived']
    
    # Train Logistic Regression model
    model = LogisticRegression(random_state=42, max_iter=1000)
    model.fit(X_train, y_train)
    print("✅ Logistic Regression model trained!")
    
    # Make predictions
    y_pred = model.predict(X_test)
    
    # Calculate accuracy
    accuracy = accuracy_score(y_test, y_pred)
    print(f"🎯 Model Accuracy: {accuracy:.4f}")
    
    # Calculate confusion matrix
    cm = confusion_matrix(y_test, y_pred)
    print("📊 Confusion Matrix:")
    print(cm)
    
    # Save model results
    results = {
        'accuracy': accuracy,
        'confusion_matrix': cm.tolist(),
        'predictions': y_pred.tolist(),
        'actual': y_test.tolist()
    }
    
    import pickle
    with open('/tmp/model_results.pkl', 'wb') as f:
        pickle.dump(results, f)
    
    # Also save model
    with open('/tmp/logistic_model.pkl', 'wb') as f:
        pickle.dump(model, f)
    
    print("💾 Model and results saved to /tmp/")

# 💾 Step 3: Save results
def save_results():
    print("💾 Saving results...")
    
    import pickle
    import numpy as np
    
    # Load results
    with open('/tmp/model_results.pkl', 'rb') as f:
        results = pickle.load(f)
    
    # Create results DataFrame for CSV
    results_df = pd.DataFrame({
        'Metric': ['Accuracy'],
        'Value': [results['accuracy']]
    })
    
    # Add confusion matrix breakdown
    cm = np.array(results['confusion_matrix'])
    tn, fp, fn, tp = cm.ravel()
    
    additional_metrics = pd.DataFrame({
        'Metric': ['True Negatives', 'False Positives', 'False Negatives', 'True Positives',
                   'Precision', 'Recall', 'F1-Score'],
        'Value': [tn, fp, fn, tp,
                  tp / (tp + fp) if (tp + fp) > 0 else 0,  # Precision
                  tp / (tp + fn) if (tp + fn) > 0 else 0,  # Recall
                  2 * (tp / (tp + fp)) * (tp / (tp + fn)) / ((tp / (tp + fp)) + (tp / (tp + fn))) if (tp + fp) > 0 and (tp + fn) > 0 else 0  # F1
                  ]
    })
    
    results_df = pd.concat([results_df, additional_metrics], ignore_index=True)
    
    # Save CSV file
    results_df.to_csv('/tmp/titanic_results.csv', index=False)
    print("✅ Results saved to /tmp/titanic_results.csv")
    
    # Create and save confusion matrix plot
    plt.figure(figsize=(8, 6))
    plt.imshow(cm, interpolation='nearest', cmap=plt.cm.Blues)
    plt.title('Confusion Matrix - Titanic Survival Prediction')
    plt.colorbar()
    
    classes = ['Did not survive', 'Survived']
    tick_marks = np.arange(len(classes))
    plt.xticks(tick_marks, classes)
    plt.yticks(tick_marks, classes)
    
    # Add text annotations
    thresh = cm.max() / 2.
    for i, j in np.ndindex(cm.shape):
        plt.text(j, i, format(cm[i, j], 'd'),
                horizontalalignment="center",
                color="white" if cm[i, j] > thresh else "black")
    
    plt.ylabel('Actual Label')
    plt.xlabel('Predicted Label')
    plt.tight_layout()
    plt.savefig('/tmp/confusion_matrix.png', dpi=300, bbox_inches='tight')
    plt.close()
    print("✅ Confusion matrix plot saved to /tmp/confusion_matrix.png")
    
    # Create accuracy plot
    plt.figure(figsize=(6, 4))
    plt.bar(['Accuracy'], [results['accuracy']], color='skyblue', alpha=0.7)
    plt.ylim(0, 1)
    plt.ylabel('Score')
    plt.title('Model Performance - Accuracy')
    plt.text(0, results['accuracy'] + 0.02, f"{results['accuracy']:.4f}", 
             ha='center', va='bottom', fontweight='bold')
    plt.tight_layout()
    plt.savefig('/tmp/accuracy_plot.png', dpi=300, bbox_inches='tight')
    plt.close()
    print("✅ Accuracy plot saved to /tmp/accuracy_plot.png")
    
    print("🎉 All results saved successfully!")
    print("📂 Files created:")
    print("   - /tmp/titanic_results.csv")
    print("   - /tmp/confusion_matrix.png") 
    print("   - /tmp/accuracy_plot.png")

# Airflow DAG definition
with DAG(
    dag_id="titanic_ml_pipeline_v2",
    schedule="@daily",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    description="Enhanced Titanic ML pipeline with one-hot encoding and comprehensive evaluation",
    tags=["ML", "titanic", "classification"],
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

    task_load >> task_train >> task_save
