# 🎯 Module 9: Multi-Model Comparison - Titanic Survival Classification

## 📋 Assignment Overview
**"การสร้างและเปรียบเทียบประสิทธิภาพของโมเดลจำแนกประเภทจากชุดข้อมูล Titanic"**

จงสร้างระบบจำแนกผู้รอดชีวิตจากเหตุการณ์ Titanic โดยใช้โมเดลอย่างน้อย 3 ประเภท:
- ✅ Logistic Regression
- ✅ Decision Tree  
- ✅ Random Forest

## 🏗️ DAG Architecture

### DAG Structure: `titanic_multi_model_comparison`
```
load_and_preprocess_data 
          ↓
    ┌─────────────┬─────────────┬─────────────┐
    ↓             ↓             ↓             ↓
train_logistic    train_        train_random
_regression       decision_tree _forest
    ↓             ↓             ↓
    └─────────────┬─────────────┬─────────────┘
                  ↓
    compare_models_and_save_results
```

### Task Description:
1. **load_and_preprocess_data**: โหลดข้อมูล Titanic และเตรียมสำหรับการเทรน
2. **train_logistic_regression**: ฝึกสอนโมเดล Logistic Regression
3. **train_decision_tree**: ฝึกสอนโมเดล Decision Tree
4. **train_random_forest**: ฝึกสอนโมเดล Random Forest
5. **compare_models_and_save_results**: เปรียบเทียบและสร้างรายงาน

## 📊 Model Performance Results

| Model | Accuracy | Precision | Recall | F1-Score | CV Mean |
|-------|----------|-----------|--------|----------|---------|
| **🏆 Logistic Regression** | **81.46%** | **79.66%** | **69.12%** | **74.02%** | **78.76%** |
| Random Forest | 80.90% | 78.33% | 69.12% | 73.44% | 82.28% |
| Decision Tree | 76.97% | 71.43% | 66.18% | 68.70% | 79.05% |

### 🏆 Best Model: Logistic Regression
- **Accuracy**: 81.46% (ความถูกต้องสูงสุด)
- **Cross-Validation**: มีประสิทธิภาพคงที่และเชื่อถือได้
- **Interpretability**: สามารถอธิบายผลลัพธ์ได้ง่าย

## 📁 ชิ้นงานที่ส่ง

### ✅ 1. DAG Graph
- **File**: `titanic_multi_model_dag.py`
- **Structure**: 5 tasks with parallel model training
- **Flow**: Data → 3 Parallel Models → Comparison

### ✅ 2. Model ที่ดีที่สุด พร้อม .png
- **Best Model**: Logistic Regression (81.46% accuracy)
- **Confusion Matrix**: `best_model_confusion_matrix.png`
- **Metrics Comparison**: `model_metrics_comparison.png`

## 📂 Generated Files

### In `module9_results/`:
- `model_comparison.csv` - ตารางเปรียบเทียบประสิทธิภาพ
- `model_metrics_comparison.png` - กราฟเปรียบเทียบเมตริก
- `best_model_confusion_matrix.png` - Confusion Matrix ของโมเดลที่ดีที่สุด
- `analysis_report.md` - รายงานสรุปผลการวิเคราะห์

## 🎯 Key Features Implemented

### 1. **Multi-Model Training**
- Parallel execution of 3 different models
- Cross-validation for robust evaluation
- Comprehensive metrics calculation

### 2. **Advanced Data Preprocessing**
- One-hot encoding for categorical variables
- Stratified train/test split
- Missing value handling

### 3. **Comprehensive Evaluation**
- Accuracy, Precision, Recall, F1-Score
- Cross-validation scores with standard deviation
- Confusion matrix visualization

### 4. **Professional Visualizations**
- Side-by-side metrics comparison charts
- Confusion matrix heatmap
- Performance summary graphs

## 🔍 Model Analysis

### Logistic Regression (Winner) 🏆
- **Strengths**: Simple, interpretable, high accuracy
- **Best for**: Understanding feature relationships
- **Performance**: 81.46% accuracy, stable CV scores

### Random Forest
- **Strengths**: Ensemble method, robust to overfitting
- **Best for**: Complex feature interactions
- **Performance**: 80.90% accuracy, highest CV mean

### Decision Tree
- **Strengths**: Highly interpretable rules
- **Best for**: Understanding decision boundaries
- **Performance**: 76.97% accuracy, good interpretability

## 🚀 How to Run

1. **Access Airflow UI**: http://localhost:8080
2. **Find DAG**: `titanic_multi_model_comparison`
3. **Enable**: Toggle ON
4. **Trigger**: Manual run
5. **Monitor**: Real-time execution progress
6. **Results**: Check `module9_results/` folder

## ✅ Assignment Status: COMPLETED

- ✅ **DAG Graph**: Created with proper parallel structure
- ✅ **3 Models**: Logistic Regression, Decision Tree, Random Forest
- ✅ **Best Model**: Logistic Regression (81.46% accuracy)
- ✅ **Visualizations**: PNG files with comparison charts
- ✅ **Evaluation Metrics**: Comprehensive performance analysis

---
**🎉 Ready for Submission!**
All requirements fulfilled with professional-grade multi-model ML pipeline.
