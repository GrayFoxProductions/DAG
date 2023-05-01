# <p align="center">Data Pipeline Project</p>
## 1. Project Purpose
&emsp;The goal of this project is to create and automate/schedule a set of data pipelines using Apache Airflow for the client; Sparkify.  This method will allow automation and monitoring of their current data warehouse infrastructure.  Additionally, the new pipeline will be dynamic and built from reusable tasks with the capability to run backfills. Data Quality measures will be implemented into the pipeline so that the client can expand on their analytical objectives and run tests against their datasets to catch any discrepancies.
## 2. Data Pipeline Design
&emsp;The Data Pipeline design will utilize Apache Airflow to automate the running of an ETL pipeline.  Pipeline tasks will be created and stored in a DAG(<em>Directed Acyclic Graph</em>) which will be executed by Airflow.  By providing a rich user interface, Airflow will also make it easier to monitor the DAG and its workflow dependencies through user log reports, graphs, and monitors the execution of the jobs in real time.  Sparkify’s source data resides in S3 consisting of JSON logs of user activity in the application and JSON metadata about the songs the users listen to.  
&emsp;The final table schema selected for the Data Pipeline is a STAR schema as it will allow for easy queries and fast aggregations.  Airflow will schedule, automate, and monitor the pipeline as it loads song and log data in JSON format from S3 and process the data into analytics tables on Redshift.
*<p align="center">Figure 1. Final Schema Design</p>*

&emsp;&emsp;&emsp;&emsp;&emsp;![Final Schema Layout](starschema.png)

## 3. Data Pipeline Method
&emsp;For the ETL pipeline method, it will configure and schedule data pipelines with Apache Airflow to extract raw datasets from S3 to Redshift, transform and load data from two staging tables into one fact table and four dimension tables.  Four custom operators were created to perform and execute tasks such as staging the data, filling the data warehouse, and running data quality checks on the data as the final step. The tasks are linked displaying their dependencies at each step to achieve a coherent and sensible data flow within the pipeline to produce a DAG run.  Furthermore, SQL queries; create tables and transformation queries, are modularized for easy usability.  
&emsp;Customizations and configurations to the DAG are implemented in the DAG file by utilizing default arguments.  Specific configurations include: the DAG not having dependencies on past runs`depends_on_past: False`, the tasks retries 3 times upon failure`retries: 3`, retries occur every 5 minutes`retry_delay: timedelta(minutes=5)`, catchup is off`catchup: False`, and email is not sent for retries`email_on_retry: False`.  

### Custom Operators  
Parameters are used to build reusable and configurable operators which can be adapted to several types of data pipelines with Redshift and other databases.  The parameters are listed in each of the operators own file along with any custom functions.  In the main DAG file, parameter fields & keyword arguments are defined within the various tasks calling on the specific operator in order to achieve their desired task objective.  The custom-built operators and all task instances run SQL statements against the Redshift database.  
#### StageToRedshiftOperator
The stage operator is able to load any JSON formatted files from S3 to Redshift. The operator creates and runs a SQL COPY statement based on the parameters provided. The operator's parameters specify where in S3 the file is loaded and what is the target table. The stage operator also contains a templated field of `s3_key` that allows it to load timestamped files from S3 based on the execution time and run backfills.
#### LoadFactOperator
The fact operator utilizes the SQL helper class to run data transformations. Most of the logic is within the SQL transformations and the operator is expected to take as input a SQL statement and target database on which to run the query against. A target table is provided as a parameter, which will contain the results of the transformation. Due to the large size of Fact table, the records are appended to the existing table.
#### LoadDimensionOperator 
Dimension table loads utilize a truncate-insert pattern by default where the target table is emptied before the load due to the table's smaller size.  The operator takes in a parameter; `truncate`<em>(boolean)</em>, that allows switching between insert modes when loading dimension tables.  
#### DataQualityOperator 
This operator is used to run checks on the data directly. The operator's main function is to receive a SQL based test case along with the expected results and execute the test.  The data quality test specifically runs a list of SQL queries to check for both empty tables as well as expected results to ensure a proper load has taken place.  For each test, the data quality test results are checked along with the expected results and the operator raises an exception and fail eventually if the tables are empty and the data quality criteria is not met.  


*<p align="center">Figure 2. DAG Task Order with Custom Operators </p>*
![DAG Task Flow](dagflow.png)
### DAG Task Order

* `Begin Execution` - Empty operator used to begin the DAG.
* `Create_tables` - Staging, Fact, and Dimension tables of the data warehouse are defined and created by running all the create table statements written in the <em>create_table.sql</em> with `IF NOT EXISTS` clause added to prevent duplicate tables.
* `Stage_events` - Loads from S3 source JSON log_data to Stage_events table in Redshift.
* `Stage_songs` - Loads from S3 source JSON song_data to Stage_songs table in Redshift.  
* `Load_songplays_fact_table` - Takes information from Stage_events & Stage_songs table to insert data into songplays table.
* `Load_artist_dim_table` - Takes information from Stage_events & Stage_songs table to insert data into artists table.
* `Load_user_dim_table` - Takes information from Stage_events & Stage_songs table to insert data into users table.
* `Load_song_dim_table` - Takes information from Stage_events & Stage_songs table to insert data into songs table.
* `Load_time_dim_table` - Takes information from Stage_events & Stage_songs table to insert data into time table.
* `Run_data_quality_checks` - This operation confirms the load operations have been correctly executed by checking that there is data in the songplays, artists, users, songs, & time table. 
* `End_execution` - Empty operator used to finalize the DAG

## 4. Relevant Files

    DAG        
      A. create_tables.sql = SQL queries used to create staging/fact/dimension tables in Redshift
      B. udac_example_dag.py = Main DAG configuration file, lists tasks and their dependencies with operators used to run in Airflow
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
      
 ## 5. Data Pipeline Execution
<em>Note = DAG can be executed on a local machine with Apache Airflow installed or via Workspace.</em>
1) Ensure all relevant files are in their proper folder locations.
2) Create a new Redshift cluster in AWS and select MAKE PUBICLY ACCESSIBLE.
3) Launch Airflow.
4) Under Admins&rarr;Connections:<br /> 
    a) Create a new Connection for AWS_Credentials using Access Key ID & Secret Access Key.<br />
    b) Create a new Connection for Redshift using newly created Redshift cluster info: endpoint,login & password.
5) Turn ON DAG and select REFRESH to execute Pipeline.
6) To monitor DAG run, select the DAG file name on the main Airflow page.  DAG progress, task dependencies, and queued steps can be viewed in various modes such as TREE or GRAPH view.  Detailed Logs are shown by selecting the individual task and selecting VIEW LOG.

