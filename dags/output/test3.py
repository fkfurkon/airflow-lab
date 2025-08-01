from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator

import pandas as pd
import seaborn as sns
import numpy as np
from sklearn.model_selection import train_test_split, cross_val_score
from sklearn.linear_model import LogisticRegression
from sklearn.tree import DecisionTreeClassifier
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import accuracy_score, precision_score, recall_score, f1_score, confusion_matrix, classification_report
import matplotlib.pyplot as plt
import seaborn as sns_plot
import pickle
import os

# 🧠 Step 1: Load and preprocess data
def load_and_preprocess_data():
    """
    โหลดและเตรียมข้อมูล Titanic สำหรับการเทรนโมเดลหลายตัว
    """
    print("📥 Loading Titanic dataset...")
    df = sns.load_dataset('titanic')
    
    # เลือกคอลัมน์ที่สำคัญ
    selected_cols = ['sex', 'age', 'fare', 'class', 'embarked', 'survived', 'pclass', 'sibsp', 'parch']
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
    
    # แบ่งข้อมูล features และ target
    X = df_encoded.drop('survived', axis=1)
    y = df_encoded['survived']
    
    # แบ่ง train/test split
    X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, random_state=42, stratify=y)
    
    # บันทึกข้อมูล
    os.makedirs("/tmp/multi_model", exist_ok=True)
    X_train.to_csv('/tmp/multi_model/X_train.csv', index=False)
    X_test.to_csv('/tmp/multi_model/X_test.csv', index=False)
    y_train.to_csv('/tmp/multi_model/y_train.csv', index=False)
    y_test.to_csv('/tmp/multi_model/y_test.csv', index=False)
    
    print("💾 Data saved to /tmp/multi_model/")
    print(f"📊 Training set shape: {X_train.shape}")
    print(f"📊 Test set shape: {X_test.shape}")
    print(f"📊 Class distribution - Survived: {y.value_counts()[1]}, Not Survived: {y.value_counts()[0]}")

# 🤖 Step 2: Train Logistic Regression Model
def train_logistic_regression():
    """
    ฝึกสอนโมเดล Logistic Regression
    """
    print("🔄 Training Logistic Regression Model...")
    
    # โหลดข้อมูล
    X_train = pd.read_csv('/tmp/multi_model/X_train.csv')
    X_test = pd.read_csv('/tmp/multi_model/X_test.csv')
    y_train = pd.read_csv('/tmp/multi_model/y_train.csv')['survived']
    y_test = pd.read_csv('/tmp/multi_model/y_test.csv')['survived']
    
    # ฝึกสอนโมเดล
    lr_model = LogisticRegression(random_state=42, max_iter=1000)
    lr_model.fit(X_train, y_train)
    
    # ทำนายผล
    y_pred = lr_model.predict(X_test)
    y_pred_proba = lr_model.predict_proba(X_test)[:, 1]
    
    # คำนวณเมตริก
    accuracy = accuracy_score(y_test, y_pred)
    precision = precision_score(y_test, y_pred)
    recall = recall_score(y_test, y_pred)
    f1 = f1_score(y_test, y_pred)
    
    # Cross-validation score
    cv_scores = cross_val_score(lr_model, X_train, y_train, cv=5, scoring='accuracy')
    
    results = {
        'model_name': 'Logistic Regression',
        'model': lr_model,
        'accuracy': accuracy,
        'precision': precision,
        'recall': recall,
        'f1_score': f1,
        'cv_mean': cv_scores.mean(),
        'cv_std': cv_scores.std(),
        'predictions': y_pred,
        'probabilities': y_pred_proba,
        'confusion_matrix': confusion_matrix(y_test, y_pred).tolist(),
        'classification_report': classification_report(y_test, y_pred)
    }
    
    # บันทึกผลลัพธ์
    with open('/tmp/multi_model/lr_results.pkl', 'wb') as f:
        pickle.dump(results, f)
    
    print("✅ Logistic Regression Training Complete!")
    print(f"🎯 Accuracy: {accuracy:.4f}")
    print(f"🎯 Precision: {precision:.4f}")
    print(f"🎯 Recall: {recall:.4f}")
    print(f"🎯 F1-Score: {f1:.4f}")
    print(f"🎯 CV Score: {cv_scores.mean():.4f} (+/- {cv_scores.std() * 2:.4f})")

# 🌳 Step 3: Train Decision Tree Model
def train_decision_tree():
    """
    ฝึกสอนโมเดล Decision Tree
    """
    print("🌳 Training Decision Tree Model...")
    
    # โหลดข้อมูล
    X_train = pd.read_csv('/tmp/multi_model/X_train.csv')
    X_test = pd.read_csv('/tmp/multi_model/X_test.csv')
    y_train = pd.read_csv('/tmp/multi_model/y_train.csv')['survived']
    y_test = pd.read_csv('/tmp/multi_model/y_test.csv')['survived']
    
    # ฝึกสอนโมเดล
    dt_model = DecisionTreeClassifier(random_state=42, max_depth=10, min_samples_split=5, min_samples_leaf=2)
    dt_model.fit(X_train, y_train)
    
    # ทำนายผล
    y_pred = dt_model.predict(X_test)
    y_pred_proba = dt_model.predict_proba(X_test)[:, 1]
    
    # คำนวณเมตริก
    accuracy = accuracy_score(y_test, y_pred)
    precision = precision_score(y_test, y_pred)
    recall = recall_score(y_test, y_pred)
    f1 = f1_score(y_test, y_pred)
    
    # Cross-validation score
    cv_scores = cross_val_score(dt_model, X_train, y_train, cv=5, scoring='accuracy')
    
    results = {
        'model_name': 'Decision Tree',
        'model': dt_model,
        'accuracy': accuracy,
        'precision': precision,
        'recall': recall,
        'f1_score': f1,
        'cv_mean': cv_scores.mean(),
        'cv_std': cv_scores.std(),
        'predictions': y_pred,
        'probabilities': y_pred_proba,
        'confusion_matrix': confusion_matrix(y_test, y_pred).tolist(),
        'classification_report': classification_report(y_test, y_pred),
        'feature_importance': dict(zip(X_train.columns, dt_model.feature_importances_))
    }
    
    # บันทึกผลลัพธ์
    with open('/tmp/multi_model/dt_results.pkl', 'wb') as f:
        pickle.dump(results, f)
    
    print("✅ Decision Tree Training Complete!")
    print(f"🎯 Accuracy: {accuracy:.4f}")
    print(f"🎯 Precision: {precision:.4f}")
    print(f"🎯 Recall: {recall:.4f}")
    print(f"🎯 F1-Score: {f1:.4f}")
    print(f"🎯 CV Score: {cv_scores.mean():.4f} (+/- {cv_scores.std() * 2:.4f})")

# 🌲 Step 4: Train Random Forest Model
def train_random_forest():
    """
    ฝึกสอนโมเดล Random Forest
    """
    print("🌲 Training Random Forest Model...")
    
    # โหลดข้อมูล
    X_train = pd.read_csv('/tmp/multi_model/X_train.csv')
    X_test = pd.read_csv('/tmp/multi_model/X_test.csv')
    y_train = pd.read_csv('/tmp/multi_model/y_train.csv')['survived']
    y_test = pd.read_csv('/tmp/multi_model/y_test.csv')['survived']
    
    # ฝึกสอนโมเดล
    rf_model = RandomForestClassifier(n_estimators=100, random_state=42, max_depth=10, min_samples_split=5)
    rf_model.fit(X_train, y_train)
    
    # ทำนายผล
    y_pred = rf_model.predict(X_test)
    y_pred_proba = rf_model.predict_proba(X_test)[:, 1]
    
    # คำนวณเมตริก
    accuracy = accuracy_score(y_test, y_pred)
    precision = precision_score(y_test, y_pred)
    recall = recall_score(y_test, y_pred)
    f1 = f1_score(y_test, y_pred)
    
    # Cross-validation score
    cv_scores = cross_val_score(rf_model, X_train, y_train, cv=5, scoring='accuracy')
    
    results = {
        'model_name': 'Random Forest',
        'model': rf_model,
        'accuracy': accuracy,
        'precision': precision,
        'recall': recall,
        'f1_score': f1,
        'cv_mean': cv_scores.mean(),
        'cv_std': cv_scores.std(),
        'predictions': y_pred,
        'probabilities': y_pred_proba,
        'confusion_matrix': confusion_matrix(y_test, y_pred).tolist(),
        'classification_report': classification_report(y_test, y_pred),
        'feature_importance': dict(zip(X_train.columns, rf_model.feature_importances_))
    }
    
    # บันทึกผลลัพธ์
    with open('/tmp/multi_model/rf_results.pkl', 'wb') as f:
        pickle.dump(results, f)
    
    print("✅ Random Forest Training Complete!")
    print(f"🎯 Accuracy: {accuracy:.4f}")
    print(f"🎯 Precision: {precision:.4f}")
    print(f"🎯 Recall: {recall:.4f}")
    print(f"🎯 F1-Score: {f1:.4f}")
    print(f"🎯 CV Score: {cv_scores.mean():.4f} (+/- {cv_scores.std() * 2:.4f})")

# 📊 Step 5: Compare Models and Generate Results
def compare_models_and_save_results():
    """
    เปรียบเทียบโมเดลทั้งหมดและบันทึกผลลัพธ์
    """
    print("📊 Comparing Models and Generating Results...")
    
    # โหลดผลลัพธ์ทั้งหมด
    with open('/tmp/multi_model/lr_results.pkl', 'rb') as f:
        lr_results = pickle.load(f)
    
    with open('/tmp/multi_model/dt_results.pkl', 'rb') as f:
        dt_results = pickle.load(f)
    
    with open('/tmp/multi_model/rf_results.pkl', 'rb') as f:
        rf_results = pickle.load(f)
    
    # สร้างตารางเปรียบเทียบ
    comparison_data = {
        'Model': ['Logistic Regression', 'Decision Tree', 'Random Forest'],
        'Accuracy': [lr_results['accuracy'], dt_results['accuracy'], rf_results['accuracy']],
        'Precision': [lr_results['precision'], dt_results['precision'], rf_results['precision']],
        'Recall': [lr_results['recall'], dt_results['recall'], rf_results['recall']],
        'F1-Score': [lr_results['f1_score'], dt_results['f1_score'], rf_results['f1_score']],
        'CV_Mean': [lr_results['cv_mean'], dt_results['cv_mean'], rf_results['cv_mean']],
        'CV_Std': [lr_results['cv_std'], dt_results['cv_std'], rf_results['cv_std']]
    }
    
    comparison_df = pd.DataFrame(comparison_data)
    
    # หาโมเดลที่ดีที่สุด
    best_model_idx = comparison_df['Accuracy'].idxmax()
    best_model_name = comparison_df.loc[best_model_idx, 'Model']
    best_accuracy = comparison_df.loc[best_model_idx, 'Accuracy']
    
    print(f"🏆 Best Model: {best_model_name} with Accuracy: {best_accuracy:.4f}")
    
    # สร้างโฟลเดอร์ output
    output_dir = '/tmp/multi_model_output'
    os.makedirs(output_dir, exist_ok=True)
    
    # บันทึกตารางเปรียบเทียบ
    comparison_df.to_csv(f'{output_dir}/model_comparison.csv', index=False)
    
    # สร้างกราฟเปรียบเทียบ
    create_comparison_plots(comparison_df, lr_results, dt_results, rf_results, output_dir)
    
    # สร้างรายงานสรุป
    create_summary_report(comparison_df, best_model_name, output_dir)
    
    print("✅ Model comparison and results saved successfully!")
    print(f"📂 Results saved in: {output_dir}")

def create_comparison_plots(comparison_df, lr_results, dt_results, rf_results, output_dir):
    """
    สร้างกราฟเปรียบเทียบโมเดล
    """
    # 1. กราฟเปรียบเทียบเมตริกทั้งหมด
    fig, ((ax1, ax2), (ax3, ax4)) = plt.subplots(2, 2, figsize=(15, 12))
    
    models = comparison_df['Model']
    
    # Accuracy
    bars1 = ax1.bar(models, comparison_df['Accuracy'], color=['skyblue', 'lightgreen', 'lightcoral'])
    ax1.set_title('Model Accuracy Comparison', fontsize=14, fontweight='bold')
    ax1.set_ylabel('Accuracy')
    ax1.set_ylim(0, 1)
    for i, bar in enumerate(bars1):
        height = bar.get_height()
        ax1.text(bar.get_x() + bar.get_width()/2., height + 0.01,
                f'{height:.3f}', ha='center', va='bottom', fontweight='bold')
    
    # Precision
    bars2 = ax2.bar(models, comparison_df['Precision'], color=['skyblue', 'lightgreen', 'lightcoral'])
    ax2.set_title('Model Precision Comparison', fontsize=14, fontweight='bold')
    ax2.set_ylabel('Precision')
    ax2.set_ylim(0, 1)
    for i, bar in enumerate(bars2):
        height = bar.get_height()
        ax2.text(bar.get_x() + bar.get_width()/2., height + 0.01,
                f'{height:.3f}', ha='center', va='bottom', fontweight='bold')
    
    # Recall
    bars3 = ax3.bar(models, comparison_df['Recall'], color=['skyblue', 'lightgreen', 'lightcoral'])
    ax3.set_title('Model Recall Comparison', fontsize=14, fontweight='bold')
    ax3.set_ylabel('Recall')
    ax3.set_ylim(0, 1)
    for i, bar in enumerate(bars3):
        height = bar.get_height()
        ax3.text(bar.get_x() + bar.get_width()/2., height + 0.01,
                f'{height:.3f}', ha='center', va='bottom', fontweight='bold')
    
    # F1-Score
    bars4 = ax4.bar(models, comparison_df['F1-Score'], color=['skyblue', 'lightgreen', 'lightcoral'])
    ax4.set_title('Model F1-Score Comparison', fontsize=14, fontweight='bold')
    ax4.set_ylabel('F1-Score')
    ax4.set_ylim(0, 1)
    for i, bar in enumerate(bars4):
        height = bar.get_height()
        ax4.text(bar.get_x() + bar.get_width()/2., height + 0.01,
                f'{height:.3f}', ha='center', va='bottom', fontweight='bold')
    
    plt.tight_layout()
    plt.savefig(f'{output_dir}/model_metrics_comparison.png', dpi=300, bbox_inches='tight')
    plt.close()
    
    # 2. Confusion Matrix สำหรับโมเดลที่ดีที่สุด
    best_idx = comparison_df['Accuracy'].idxmax()
    results_list = [lr_results, dt_results, rf_results]
    best_results = results_list[best_idx]
    
    plt.figure(figsize=(8, 6))
    cm = np.array(best_results['confusion_matrix'])
    sns_plot.heatmap(cm, annot=True, fmt='d', cmap='Blues', 
                     xticklabels=['Not Survived', 'Survived'],
                     yticklabels=['Not Survived', 'Survived'])
    plt.title(f'Confusion Matrix - {best_results["model_name"]} (Best Model)', 
              fontsize=16, fontweight='bold')
    plt.ylabel('Actual Label', fontsize=12)
    plt.xlabel('Predicted Label', fontsize=12)
    plt.tight_layout()
    plt.savefig(f'{output_dir}/best_model_confusion_matrix.png', dpi=300, bbox_inches='tight')
    plt.close()
    
    # 3. Feature Importance (สำหรับ Tree-based models)
    if 'feature_importance' in best_results:
        plt.figure(figsize=(10, 8))
        features = list(best_results['feature_importance'].keys())
        importance = list(best_results['feature_importance'].values())
        
        # เรียงลำดับ
        sorted_idx = np.argsort(importance)[::-1][:10]  # Top 10 features
        
        plt.barh(range(len(sorted_idx)), [importance[i] for i in sorted_idx])
        plt.yticks(range(len(sorted_idx)), [features[i] for i in sorted_idx])
        plt.xlabel('Feature Importance')
        plt.title(f'Top 10 Feature Importance - {best_results["model_name"]}', 
                  fontsize=14, fontweight='bold')
        plt.gca().invert_yaxis()
        plt.tight_layout()
        plt.savefig(f'{output_dir}/best_model_feature_importance.png', dpi=300, bbox_inches='tight')
        plt.close()

def create_summary_report(comparison_df, best_model_name, output_dir):
    """
    สร้างรายงานสรุปผลลัพธ์
    """
    report = f"""
# 🎯 Titanic Survival Classification - Multi-Model Comparison Report

## 📊 Model Performance Summary

{comparison_df.to_string(index=False)}

## 🏆 Best Performing Model
**{best_model_name}** achieved the highest accuracy of **{comparison_df['Accuracy'].max():.4f}**

## 📈 Key Insights
1. **Accuracy Range**: {comparison_df['Accuracy'].min():.4f} - {comparison_df['Accuracy'].max():.4f}
2. **Best Precision**: {comparison_df['Precision'].max():.4f} ({comparison_df.loc[comparison_df['Precision'].idxmax(), 'Model']})
3. **Best Recall**: {comparison_df['Recall'].max():.4f} ({comparison_df.loc[comparison_df['Recall'].idxmax(), 'Model']})
4. **Best F1-Score**: {comparison_df['F1-Score'].max():.4f} ({comparison_df.loc[comparison_df['F1-Score'].idxmax(), 'Model']})

## 🔍 Model Analysis
- **Logistic Regression**: Simple, interpretable, good baseline
- **Decision Tree**: Interpretable, can capture non-linear relationships
- **Random Forest**: Ensemble method, often most robust performance

## 📁 Generated Files
- model_comparison.csv: Detailed metrics comparison
- model_metrics_comparison.png: Visual comparison of all metrics
- best_model_confusion_matrix.png: Confusion matrix of best model
- best_model_feature_importance.png: Feature importance (if applicable)

---
Generated on: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}
"""
    
    with open(f'{output_dir}/analysis_report.md', 'w', encoding='utf-8') as f:
        f.write(report)

# สร้าง Airflow DAG
with DAG(
    dag_id="titanic_multi_model_comparison",
    schedule="@daily",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    description="Multi-Model Comparison for Titanic Survival Classification - Module 9",
    tags=["ML", "titanic", "multi-model", "comparison", "classification"],
) as dag:

    # Task 1: โหลดและเตรียมข้อมูล
    task_load_data = PythonOperator(
        task_id="load_and_preprocess_data",
        python_callable=load_and_preprocess_data,
        doc_md="""
        ### Load and Preprocess Data
        
        Load Titanic dataset from seaborn and prepare it for multi-model training:
        - Handle missing values
        - One-hot encoding for categorical variables
        - Train/test split with stratification
        """
    )

    # Task 2: ฝึกสอน Logistic Regression
    task_train_lr = PythonOperator(
        task_id="train_logistic_regression",
        python_callable=train_logistic_regression,
        doc_md="""
        ### Train Logistic Regression Model
        
        Train and evaluate Logistic Regression model:
        - Simple linear classification model
        - Good baseline performance
        - Highly interpretable coefficients
        """
    )

    # Task 3: ฝึกสอน Decision Tree
    task_train_dt = PythonOperator(
        task_id="train_decision_tree",
        python_callable=train_decision_tree,
        doc_md="""
        ### Train Decision Tree Model
        
        Train and evaluate Decision Tree model:
        - Can capture non-linear relationships
        - Highly interpretable rules
        - Feature importance ranking
        """
    )

    # Task 4: ฝึกสอน Random Forest
    task_train_rf = PythonOperator(
        task_id="train_random_forest",
        python_callable=train_random_forest,
        doc_md="""
        ### Train Random Forest Model
        
        Train and evaluate Random Forest model:
        - Ensemble of decision trees
        - Usually best performance
        - Robust to overfitting
        """
    )

    # Task 5: เปรียบเทียบและสร้างผลลัพธ์
    task_compare_models = PythonOperator(
        task_id="compare_models_and_save_results",
        python_callable=compare_models_and_save_results,
        doc_md="""
        ### Compare Models and Generate Results
        
        Compare all models and generate comprehensive results:
        - Performance metrics comparison table
        - Visual comparisons (charts)
        - Best model identification
        - Feature importance analysis
        - Summary report
        """
    )

    # กำหนดลำดับการทำงาน
    task_load_data >> [task_train_lr, task_train_dt, task_train_rf] >> task_compare_models
