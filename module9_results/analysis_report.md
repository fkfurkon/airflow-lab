
# 🎯 Titanic Survival Classification - Multi-Model Comparison Report

## 📊 Model Performance Summary

              Model  Accuracy  Precision   Recall  F1-Score  CV_Mean   CV_Std
Logistic Regression  0.814607   0.796610 0.691176  0.740157 0.787649 0.013194
      Decision Tree  0.769663   0.714286 0.661765  0.687023 0.790456 0.024769
      Random Forest  0.808989   0.783333 0.691176  0.734375 0.822752 0.019870

## 🏆 Best Performing Model
**Logistic Regression** achieved the highest accuracy of **0.8146**

## 📈 Key Insights
1. **Accuracy Range**: 0.7697 - 0.8146
2. **Best Precision**: 0.7966 (Logistic Regression)
3. **Best Recall**: 0.6912 (Logistic Regression)
4. **Best F1-Score**: 0.7402 (Logistic Regression)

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
Generated on: 2025-08-01 10:35:22
