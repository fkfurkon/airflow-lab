# 🎯 Assignment Submission - Titanic Logistic Regression DAG

## 📋 สิ่งที่ส่ง (Submission Items)

### ✅ 1. ไฟล์ `titanic_logreg_dag.py`
ไฟล์ DAG หลักที่อยู่ใน `dags/titanic_logreg_dag.py`

### ✅ 2. ผลลัพธ์ในโฟลเดอร์ `dags/output/`
- `result.csv` - ผลลัพธ์ครบถ้วนของโมเดล
- `confusion_matrix.png` - ภาพ confusion matrix

## 🏗️ โครงสร้างโฟลเดอร์ตามที่กำหนด

```
dags/
├── titanic_logreg_dag.py      ← ไฟล์ที่ต้องสร้าง ✅
├── output/
│   ├── result.csv             ← ผลลัพธ์ .csv ✅
│   └── confusion_matrix.png   ← ผลลัพธ์ .png ✅
```

## 🔧 Implementation Details

### 1. `load_and_preprocess_data` Function
- ✅ โหลดจาก `sns.load_dataset('titanic')`
- ✅ เลือกคอลัมน์ `['sex', 'age', 'fare', 'class', 'embarked', 'survived']`
- ✅ **One-hot encoding** สำหรับตัวแปรเชิงหมวดหมู่
- ✅ แบ่ง train/test (80/20) แล้วเซฟลง `/tmp/`

### 2. `train_and_evaluate_model` Function
- ✅ ใช้ **Logistic Regression** จาก sklearn
- ✅ ประเมินด้วย **accuracy_score** และ **confusion_matrix**
- ✅ บันทึกโมเดลและผลลัพธ์

### 3. `save_results` Function
- ✅ บันทึกผลลัพธ์เป็นไฟล์ **.csv** ใน `dags/output/result.csv`
- ✅ บันทึกผลลัพธ์เป็นไฟล์ **.png** ใน `dags/output/confusion_matrix.png`

## 📊 Model Performance Results

| Metric | Value |
|--------|--------|
| **Accuracy** | 78.09% |
| **Precision** | 70.27% |
| **Recall** | 75.36% |
| **F1-Score** | 72.73% |

### Confusion Matrix Breakdown:
- **True Negatives**: 87 (ทำนายถูกต้อง - ไม่รอดชีวิต)
- **True Positives**: 52 (ทำนายถูกต้อง - รอดชีวิต)
- **False Positives**: 22 (ทำนายผิด - คิดว่ารอดแต่จริงไม่รอด)
- **False Negatives**: 17 (ทำนายผิด - คิดว่าไม่รอดแต่จริงรอด)

## 🚀 วิธีการรัน DAG

1. เข้าสู่ Airflow UI: http://localhost:8080
   - Username: `airflow`
   - Password: `airflow`

2. ค้นหา DAG: `titanic_logreg_dag`

3. เปิดใช้งาน DAG และกดรัน

4. ตรวจสอบผลลัพธ์ใน `dags/output/`

## 🏆 Assignment Status: ✅ COMPLETED

- ✅ โครงสร้างโฟลเดอร์ถูกต้องตามที่กำหนด
- ✅ ไฟล์ `titanic_logreg_dag.py` สร้างสำเร็จ
- ✅ ผลลัพธ์ .csv และ .png ถูกสร้างใน `dags/output/`
- ✅ DAG ทำงานสำเร็จใน Airflow UI
- ✅ โมเดลมีประสิทธิภาพ 78.09% accuracy

---
**พร้อมส่ง! 🎉**
