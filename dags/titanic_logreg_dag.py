from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator

import pandas as pd
import seaborn as sns
from sklearn.model_selection import train_test_split
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import accuracy_score, confusion_matrix
import matplotlib.pyplot as plt
import numpy as np
import os

# 🧠 Step 1: Load & preprocess
def load_and_preprocess_data():
    """
    โหลดข้อมูล Titanic และเตรียมข้อมูลสำหรับการทำ Machine Learning
    - โหลดจาก sns.load_dataset('titanic')
    - เลือกคอลัมน์ ['sex', 'age', 'fare', 'class', 'embarked', 'survived']
    - One-hot encoding
    - แบ่ง train/test แล้วเซฟลง /tmp/
    """
    print("📥 Loading Titanic dataset...")
    df = sns.load_dataset('titanic')

    # เลือกคอลัมน์ที่ต้องการ
    selected_cols = ['sex', 'age', 'fare', 'class', 'embarked', 'survived']
    df = df[selected_cols]
    print("✅ Selected columns:", selected_cols)

    # จัดการข้อมูลที่หายไป
    df = df.dropna(subset=['sex', 'class', 'embarked'])
    df['age'].fillna(df['age'].median(), inplace=True)
    df['fare'].fillna(df['fare'].median(), inplace=True)

    # One-hot encoding สำหรับตัวแปรเชิงหมวดหมู่
    categorical_cols = ['sex', 'class', 'embarked']
    df_encoded = pd.get_dummies(df, columns=categorical_cols, drop_first=True)
    print("✅ One-hot encoding completed for:", categorical_cols)

    # แบ่งข้อมูลเป็น features และ target
    X = df_encoded.drop('survived', axis=1)
    y = df_encoded['survived']
    
    # แบ่ง train/test split
    X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, random_state=42)

    # สร้างโฟลเดอร์และบันทึกข้อมูล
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
    """
    ฝึกสอนโมเดลและประเมินผล
    - ใช้ Logistic Regression
    - ประเมินด้วย accuracy_score และ confusion_matrix
    """
    print("🤖 Training and evaluating model...")
    
    # โหลดข้อมูลที่เตรียมไว้
    X_train = pd.read_csv('/tmp/X_train.csv')
    X_test = pd.read_csv('/tmp/X_test.csv')
    y_train = pd.read_csv('/tmp/y_train.csv')['survived']
    y_test = pd.read_csv('/tmp/y_test.csv')['survived']
    
    # ฝึกสอนโมเดล Logistic Regression
    model = LogisticRegression(random_state=42, max_iter=1000)
    model.fit(X_train, y_train)
    print("✅ Logistic Regression model trained!")
    
    # ทำนายผล
    y_pred = model.predict(X_test)
    
    # คำนวณความแม่นยำ
    accuracy = accuracy_score(y_test, y_pred)
    print(f"🎯 Model Accuracy: {accuracy:.4f}")
    
    # คำนวณ confusion matrix
    cm = confusion_matrix(y_test, y_pred)
    print("📊 Confusion Matrix:")
    print(cm)
    
    # บันทึกผลลัพธ์
    results = {
        'accuracy': accuracy,
        'confusion_matrix': cm.tolist(),
        'predictions': y_pred.tolist(),
        'actual': y_test.tolist()
    }
    
    import pickle
    with open('/tmp/model_results.pkl', 'wb') as f:
        pickle.dump(results, f)
    
    # บันทึกโมเดล
    with open('/tmp/logistic_model.pkl', 'wb') as f:
        pickle.dump(model, f)
    
    print("💾 Model and results saved to /tmp/")

# 💾 Step 3: Save results
def save_results():
    """
    บันทึกผลลัพธ์เป็นไฟล์ CSV และ PNG
    - ไฟล์ result.csv ใน dags/output/
    - ไฟล์ confusion_matrix.png ใน dags/output/
    """
    print("💾 Saving results...")
    
    import pickle
    
    # โหลดผลลัพธ์
    with open('/tmp/model_results.pkl', 'rb') as f:
        results = pickle.load(f)
    
    # สร้าง DataFrame สำหรับ CSV
    cm = np.array(results['confusion_matrix'])
    tn, fp, fn, tp = cm.ravel()
    
    # คำนวณเมตริกเพิ่มเติม
    precision = tp / (tp + fp) if (tp + fp) > 0 else 0
    recall = tp / (tp + fn) if (tp + fn) > 0 else 0
    f1_score = 2 * precision * recall / (precision + recall) if (precision + recall) > 0 else 0
    
    results_df = pd.DataFrame({
        'Metric': ['Accuracy', 'Precision', 'Recall', 'F1-Score', 
                   'True Negatives', 'False Positives', 'False Negatives', 'True Positives'],
        'Value': [results['accuracy'], precision, recall, f1_score, tn, fp, fn, tp]
    })
    
    # สร้างโฟลเดอร์ output ใน /tmp/ แทน
    output_dir = '/tmp/output'
    os.makedirs(output_dir, exist_ok=True)
    
    # บันทึกไฟล์ CSV
    csv_path = os.path.join(output_dir, 'result.csv')
    results_df.to_csv(csv_path, index=False)
    print(f"✅ Results saved to {csv_path}")
    
    # สร้างและบันทึก confusion matrix plot
    plt.figure(figsize=(8, 6))
    plt.imshow(cm, interpolation='nearest', cmap=plt.cm.Blues)
    plt.title('Confusion Matrix - Titanic Survival Prediction', fontsize=16)
    plt.colorbar()
    
    classes = ['Did not survive', 'Survived']
    tick_marks = np.arange(len(classes))
    plt.xticks(tick_marks, classes, rotation=45)
    plt.yticks(tick_marks, classes)
    
    # เพิ่มข้อความในแต่ละช่อง
    thresh = cm.max() / 2.
    for i, j in np.ndindex(cm.shape):
        plt.text(j, i, format(cm[i, j], 'd'),
                horizontalalignment="center",
                color="white" if cm[i, j] > thresh else "black",
                fontsize=14, fontweight='bold')
    
    plt.ylabel('Actual Label', fontsize=12)
    plt.xlabel('Predicted Label', fontsize=12)
    plt.tight_layout()
    
    # บันทึกไฟล์ PNG
    png_path = os.path.join(output_dir, 'confusion_matrix.png')
    plt.savefig(png_path, dpi=300, bbox_inches='tight')
    plt.close()
    print(f"✅ Confusion matrix plot saved to {png_path}")
    
    print("🎉 All results saved successfully!")
    print("📂 Files created in /tmp/output/:")
    print("   - result.csv")
    print("   - confusion_matrix.png")
    
    # แสดงสรุปผลลัพธ์
    print("\n📊 Model Performance Summary:")
    print(f"   🎯 Accuracy: {results['accuracy']:.4f}")
    print(f"   🎯 Precision: {precision:.4f}")
    print(f"   🎯 Recall: {recall:.4f}")
    print(f"   🎯 F1-Score: {f1_score:.4f}")

# สร้าง Airflow DAG
with DAG(
    dag_id="titanic_logreg_dag",
    schedule="@daily",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    description="Titanic Survival Classification using Logistic Regression",
    tags=["ML", "titanic", "logistic-regression", "classification"],
) as dag:

    # Task 1: โหลดและเตรียมข้อมูล
    task_load_preprocess = PythonOperator(
        task_id="load_and_preprocess_data",
        python_callable=load_and_preprocess_data,
        doc_md="""
        ### Load and Preprocess Data
        
        This task performs the following operations:
        1. Load Titanic dataset from seaborn
        2. Select required columns: ['sex', 'age', 'fare', 'class', 'embarked', 'survived']
        3. Handle missing values
        4. Apply one-hot encoding to categorical variables
        5. Split data into train/test sets
        6. Save preprocessed data to /tmp/
        """
    )

    # Task 2: ฝึกสอนและประเมินโมเดล
    task_train_evaluate = PythonOperator(
        task_id="train_and_evaluate_model",
        python_callable=train_and_evaluate_model,
        doc_md="""
        ### Train and Evaluate Model
        
        This task performs the following operations:
        1. Load preprocessed data from /tmp/
        2. Train Logistic Regression model
        3. Make predictions on test set
        4. Calculate accuracy score and confusion matrix
        5. Save model and results
        """
    )

    # Task 3: บันทึกผลลัพธ์
    task_save_results = PythonOperator(
        task_id="save_results",
        python_callable=save_results,
        doc_md="""
        ### Save Results
        
        This task performs the following operations:
        1. Load evaluation results
        2. Create comprehensive metrics DataFrame
        3. Save results as CSV file to dags/output/result.csv
        4. Generate confusion matrix visualization
        5. Save confusion matrix plot to dags/output/confusion_matrix.png
        """
    )

    # กำหนดลำดับการทำงาน
    task_load_preprocess >> task_train_evaluate >> task_save_results
