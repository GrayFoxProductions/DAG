# <p align="center">Data Pipeline Project</p>
## 1. Project Purpose
&emsp;The goal of this project is to create and automate/schedule a set of data pipelines using Apache Airflow for the client; Sparkify.  This method will allow automation and monitoring of their current data warehouse infrastructure.  Additionally, the new pipeline will be dynamic and built from reusable tasks with the capability to run backfills. Data Quality measures will be implemented into the pipeline so that the client can expand on their analytical objectives and run tests against their datasets to catch any discrepancies.
## 2. Data Pipeline Design

### Custom Operators  
All of the operators and task instances run SQL statements against the Redshift database. However, parameters are used to build flexible, reusable, and configurable operators which can be later apply to many kinds of data pipelines with Redshift and with other databases. The pipeline consist of four custom operators.
#### StageToRedshiftOperator
The stage operator is able to load any JSON formatted files from S3 to Amazon Redshift. The operator creates and runs a SQL COPY statement based on the parameters provided. The operator's parameters specify where in S3 the file is loaded and what is the target table. The stage operator also contains a templated field that allows it to load timestamped files from S3 based on the execution time and run backfills.
#### LoadFactOperator
The fact operators, utilize the SQL helper class to run data transformations. Most of the logic is within the SQL transformations and the operator is expected to take as input a SQL statement and target database on which to run the query against. A target table is provided as a parameter, that will contain the results of the transformation. Since Fact tables are usually so massive that they only records are appended to the existing table.
#### LoadDimensionOperator 
Dimension loads are often done with the truncate-insert pattern where the target table is emptied before the load. Thus, the operator takes in a parameter truncate-insert(boolean) that allows switching between insert modes when loading dimensions.
#### DataQualityOperator 
This operator is used to run checks on the data itself. The operator's main functionality is to receive one or more SQL based test cases along with the expected results and execute the tests. For each test, the test result and expected result are checked and if there is no match, the operator raises an exception and the task will retry and fail eventually.


## 3. Relevant Files

    DAG        
      A. create_tables.sql = SQL queries used to create staging/fact/dimension tables in Redshift
      B. udac_example_dag.py = Main DAG configuration file to run in Airflow
    Plugins
      C. __init__.py
    Operators
      D. __init__.py = Defines operators & helpers
      E. stage_redshift.py = Custom operator file that copies data from S3 to Redshift staging tables
      F. load_fact.py = Custom operator file that executes the INSERT query from staging table into fact table
      G. load_dimension.py = Custom operator file that executes the INSERT query from staging table into dimension tables
      H. data_quality.py = Custom operator file for data quality check after pipeline execution
    Helpers
      I. __init__.py
      J. sql_queries.py = SQL queries for loading dimension tables
