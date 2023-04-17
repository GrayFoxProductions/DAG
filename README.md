# <p align="center">Data Pipeline Project</p>
## 1. Project Purpose
&emsp;The goal of this project is to create and automate/schedule a set of data pipelines using Apache Airflow for the client; Sparkify.  This method will allow automation and monitoring of their current data warehouse infrastructure.  Additionally, the new pipeline will be dynamic and built from reusable tasks with the capability to run backfills. Data Quality measures will be implemented into the pipeline so that the client can expand on their analytical objectives and run tests against their datasets to catch any discrepancies.
## 2. Data Pipeline Design

### Custom Operators
* `create_tables.sql` - Contains the DDL for all tables used in this projecs
* `udac_example_dag.py` - The DAG configuration file to run in Airflow
* `stage_redshift.py` - Operator to read files from S3 and load into Redshift staging tables
* `load_fact.py` - Operator to load the fact table in Redshift
* `load_dimension.py` - Operator to read from staging tables and load the dimension tables in Redshift
* `data_quality.py` - Operator for data quality checking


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
