#This file is for the main DAG defining pipeline tasks and their execution relationship.
#Tasks:
#   1) start_operator = Executes DAG
#   2) create_tables = Runs all the create table statements written in the create_table.sql 
#   3) stage_events_to_redshift = Loads all the info from log_data json to staging_events table
#   4) stage_songs_to_redshift = Loads data from song_data json to staging_songs table
#   5) load_songplays_table = Takes information for staging_events & staging_songs table to insert data into songplays table
#   6) load_users_dimension_table = Takes information for staging_events & staging_songs table to insert data into users table
#   7) load_songs_dimension_table = Takes information for staging_events & staging_songs table to insert data into songs table 
#   8) load_artists_dimension_table = Takes information for staging_events & staging_songs table to insert data into artists table 
#   9) load_time_dimension_table = Takes information for staging_events & staging_songs table to insert data into time table
#   10)run_quality_checks = Checks that there are data present in users, artists, songs, songplays, & time tables by comparing to expected results
#   11)end_operator = Ends DAG

from datetime import datetime, timedelta
import os
from airflow import DAG
from airflow.operators.dummy_operator import DummyOperator
from airflow.operators.postgres_operator import PostgresOperator
from airflow.operators import (StageToRedshiftOperator, LoadFactOperator,
                                LoadDimensionOperator, DataQualityOperator)
from helpers import SqlQueries

# Default arguments to be applied to DAG
# Added query_checks that lists the data quality SQL queries held within DAG's default argument 
default_args = {
    'owner': 'udacity',
    'start_date': datetime(2018, 11, 1),
    'depends_on_past': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
    'catchup': False,
    'email_on_retry': False,
    'query_checks':[
        {'check_sql': "SELECT COUNT(*) FROM users WHERE userid is null", 'expected_result':0},
        {'check_sql': "SELECT COUNT(*) FROM songs WHERE songid is null", 'expected_result':0},
        {'check_sql': "SELECT COUNT(*) FROM artists WHERE artistid is null", 'expected_result':0},
        {'check_sql': "SELECT COUNT(*) FROM time WHERE start_time is null", 'expected_result':0},
        {'check_sql': "SELECT COUNT(*) FROM songplays WHERE userid is null", 'expected_result':0}
   ]
}


dag = DAG('udac_example_dag',
          default_args=default_args,
          description='Load and transform data in Redshift with Airflow',
          schedule_interval='@hourly',
          max_active_runs=1
        )

start_operator = DummyOperator(task_id='Begin_execution',  dag=dag)

create_tables=PostgresOperator(
    task_id='create_tables',
    dag=dag,
    postgres_conn_id='redshift',
    sql='create_tables.sql'
)

# Added template field of s3_key allowing the loading of timestamped files from S3 based on the execution time and run backfill 
stage_events_to_redshift = StageToRedshiftOperator(
    task_id='Stage_events',
    dag=dag,
    redshift_conn_id="redshift",
    aws_credentials_id="aws_credentials",
    table="staging_events",
    s3_bucket="udacity-dend",
    s3_key="log_data/{execution_date.year}/{execution_date.month}/{ds}-events.json",
    file_format="json",
    json_path="s3://udacity-dend/log_json_path.json", 
    provide_context=True,
)

stage_songs_to_redshift = StageToRedshiftOperator(
    task_id='Stage_songs',
    dag=dag,
    redshift_conn_id="redshift",
    aws_credentials_id="aws_credentials",
    table="staging_songs",
    s3_bucket="udacity-dend",
    s3_key="song_data/A/A/",    
    file_format="json",
    json_path='auto',
)

load_songplays_table = LoadFactOperator(
    task_id='Load_songplays_fact_table',
    dag=dag,
    redshift_conn_id="redshift",
    table="songplays",
    sql_query=SqlQueries.songplay_table_insert,
)

load_users_dimension_table = LoadDimensionOperator(
    task_id='Load_users_dim_table',
    dag=dag,
    redshift_conn_id="redshift",
    table="users",
    sql_query=SqlQueries.user_table_insert,
)

load_songs_dimension_table = LoadDimensionOperator(
    task_id='Load_songs_dim_table',
    dag=dag,
    redshift_conn_id="redshift",
    table="songs",
    sql_query=SqlQueries.song_table_insert,
)

load_artists_dimension_table = LoadDimensionOperator(
    task_id='Load_artists_dim_table',
    dag=dag,
    redshift_conn_id="redshift",
    table="artists",
    sql_query=SqlQueries.artist_table_insert,
)

load_time_dimension_table = LoadDimensionOperator(
    task_id='Load_time_dim_table',
    dag=dag,
    redshift_conn_id="redshift",
    table="time",
    sql_query=SqlQueries.time_table_insert,
)

# Added dq_checks which calls the lists of SQL queries held in the DAG default arguments and inherited within the DataQualityOperator
run_quality_checks = DataQualityOperator(
    task_id='Run_data_quality_checks',
    dag=dag,
    redshift_conn_id="redshift",
    dq_checks=default_args['query_checks'],
    tables=['songplays', 'users', 'songs', 'artists', 'time'],
)

end_operator = DummyOperator(task_id='Stop_execution',  dag=dag)


start_operator >> create_tables >> [stage_events_to_redshift, stage_songs_to_redshift] >>\
load_songplays_table >> [load_users_dimension_table, load_songs_dimension_table,\
                         load_artists_dimension_table, load_time_dimension_table] >>\
run_quality_checks >> end_operator
