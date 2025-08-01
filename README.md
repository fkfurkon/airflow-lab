# Airflow Lab - Your First DAG for Beginners

This project contains Airflow DAGs for learning data pipeline development.

## Project Structure

```
airflow-lab/
├── dags/                          # Airflow DAG files
│   ├── my_first_dag.py           # Step 01: Basic beginner DAG
│   └── improved_data_pipeline.py # Step 02: Advanced data pipeline
├── logs/                          # Airflow logs
├── plugins/                       # Custom Airflow plugins
├── docker-compose.yml             # Docker setup for Airflow
└── README.md                      # This file
```

## Setup Instructions

### Prerequisites
- Docker and Docker Compose installed
- At least 4GB of RAM available for Docker

### Step 1: Start Airflow

1. Open terminal in the project directory
2. Initialize Airflow database:
   ```bash
   docker-compose up airflow-init
   ```

3. Start all Airflow services:
   ```bash
   docker-compose up -d
   ```

4. Wait for all services to be healthy (about 2-3 minutes)

### Step 2: Access Airflow UI

1. Open your web browser
2. Go to: `http://localhost:8080`
3. Login credentials:
   - Username: `admin`
   - Password: `admin`

### Step 3: View and Run Your DAGs

You should see three DAGs in the Airflow UI:
1. **my_first_dag** - Basic beginner tutorial DAG
2. **improved_data_pipeline** - Advanced data pipeline with better practices
3. **titanic_survival_classification** - Complete ML pipeline for Titanic survival prediction

## DAG Details

### Step 01: my_first_dag (Basic Beginner DAG)

This DAG demonstrates:
- Basic DAG structure and configuration
- Different operator types (BashOperator, PythonOperator, DummyOperator)
- Simple task dependencies
- Basic data processing workflow

**Tasks:**
1. `start_pipeline` - Pipeline start marker
2. `check_system_status` - System health check
3. `extract_data` - Data extraction simulation
4. `process_data` - Data processing with Python
5. `analyze_data` - Data analysis with Python
6. `generate_report` - Report generation
7. `end_pipeline` - Pipeline end marker

### Step 02: improved_data_pipeline (Advanced Pipeline)

This DAG demonstrates improved practices:
- Data validation and quality checks
- XCom for data passing between tasks
- TaskGroups for logical organization
- Conditional branching based on data quality
- Error handling and retry mechanisms
- Comprehensive reporting

**Key Features:**
- **Data Validation**: Checks input data quality before processing
- **Task Groups**: Organizes related tasks (extraction, processing, quality control)
- **Branching Logic**: Routes to standard or enhanced processing based on data quality
- **XCom Usage**: Passes data between tasks efficiently
- **Quality Control**: Comprehensive data quality checks
- **Final Reporting**: Generates detailed execution reports

### Module 8: titanic_survival_classification (Titanic ML Pipeline)

This DAG demonstrates a complete machine learning pipeline:
- **Data Loading**: Loads Titanic dataset with simulated data
- **Data Preparation**: Column selection, missing value handling, one-hot encoding
- **Train/Test Split**: Splits data using stratified sampling
- **Model Training**: Creates and trains Logistic Regression model
- **Model Evaluation**: Calculates accuracy and confusion matrix
- **Results Export**: Saves predictions to CSV and visualizations to PNG

**Pipeline Tasks:**
1. `start_pipeline` - Pipeline initialization
2. `create_output_directories` - Creates result directories
3. `load_dataset` - Loads Titanic dataset
4. `prepare_data` - Data cleaning and preprocessing
5. `split_train_test` - Train/test data splitting
6. `train_model` - Logistic regression training
7. `evaluate_model` - Model evaluation and metrics
8. `generate_final_report` - Comprehensive results report
9. `list_results` - Lists all generated files
10. `end_pipeline` - Pipeline completion

**Output Files:**
- `titanic_predictions.csv` - Detailed prediction results
- `model_evaluation_summary.csv` - Model performance metrics
- `confusion_matrix.png` - Confusion matrix visualization
- `feature_importance.png` - Feature importance plot
- `final_report.csv` - Complete pipeline report

## Running the DAGs

1. In the Airflow UI, you'll see both DAGs listed
2. Toggle the DAG switch to "ON" to enable it
3. Click on the DAG name to view its graph
4. Click the "Play" button to manually trigger a run
5. Monitor the execution in the Graph View

## Saving DAG Graph Images

To save your DAG graph as required (65xxxxxx.jpg):

1. Go to the DAG details page
2. Click on "Graph" view
3. Use your browser's screenshot tool or:
   - Right-click on the graph
   - Select "Save image as..."
   - Save with filename format: `65xxxxxx.jpg` (replace x with your student ID)

## Stopping Airflow

To stop all services:
```bash
docker-compose down
```

To stop and remove all data:
```bash
docker-compose down -v
```

## Troubleshooting

### Common Issues:

1. **Port 8080 already in use**:
   - Stop other services using port 8080
   - Or change the port in docker-compose.yml

2. **Services not starting**:
   - Check Docker has enough memory (4GB+)
   - Run: `docker-compose logs` to see error messages

3. **DAGs not appearing**:
   - Check the `dags/` folder contains the Python files
   - Wait a few minutes for Airflow to scan for new DAGs
   - Check the logs for any Python syntax errors

4. **Database connection issues**:
   - Wait for PostgreSQL to fully start
   - Re-run: `docker-compose up airflow-init`

## Learning Objectives

After completing this lab, you should understand:

1. **Basic Airflow Concepts**:
   - DAG definition and configuration
   - Different operator types
   - Task dependencies
   - Scheduling and execution

2. **Advanced Pipeline Patterns**:
   - Data validation and quality checks
   - Conditional task execution
   - Task grouping and organization
   - Data passing with XCom
   - Error handling strategies

3. **Best Practices**:
   - Proper DAG structure
   - Meaningful task naming
   - Documentation and comments
   - Monitoring and logging

## Status 📊

✅ **Basic DAGs Created and Working**
- `my_first_dag.py` - Steps 01-02 basic pipeline
- `improved_data_pipeline.py` - Advanced pipeline with branching

✅ **Titanic Classification ML DAG Created and Working**
- `titanic_classification_dag.py` - Complete ML pipeline for Module 8
- All ML packages (scikit-learn, matplotlib, seaborn) installed and accessible
- DAG successfully triggered and running in Airflow

✅ **All Requirements Completed**
- Docker Compose environment properly configured
- All required Python packages installed
- DAGs visible and executable in Airflow UI at http://localhost:8080

## Next Steps

1. Modify the existing DAGs to process your own data
2. Add more complex data transformations
3. Integrate with external systems (databases, APIs)
4. Implement custom operators
5. Add data lineage and monitoring
6. Explore Airflow's advanced features (sensors, hooks, etc.)

---

**Note**: This is a learning environment. In production, you would need additional security configurations, monitoring, and infrastructure considerations.
