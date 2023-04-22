from airflow.hooks.postgres_hook import PostgresHook
from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults

class DataQualityOperator(BaseOperator):
'''
        Description = Object contructor for a custom operator that loads data from Redshift staging tables to Fact table 
        Parameters = 
            * redshift_conn_id  --  Redshift connection ID
            * tables            --  Redshift target table name for quality check    
        Output = PASS | FAIL statement based on data quality checks
'''
    ui_color = '#89DA59'

    @apply_defaults
    def __init__(self,
                 redshift_conn_id,
                 tables,
                 *args, **kwargs):

        super(DataQualityOperator, self).__init__(*args, **kwargs)
        self.redshift_conn_id = redshift_conn_id
        self.tables = tables
'''
        Description =   Init() function sets up the passed parameters as super() calls and inherits/
                        the init function above from the parent class; DataQualityOperator
        Parameters =    Passes all positional arguments in *args and passes all keyword arguments in **kwargs to the parent class 
        Return =        A temporary object that allows reference to the parent class; DataQualityOperator        
'''        
        
    def execute(self, context):
'''
        Description =   This execute function connects to Redshift, verifies data quality of loaded data in Redshift tables
        Parameters =    None
        Return =        None            
'''
        # Sets Redshift connection
        redshift_hook = PostgresHook(self.redshift_conn_id)
        
        # Execute quality checks by verifying if returning table contains data or raise error statement if table contains zero rows
        for table in self.tables:
            records = redshift_hook.get_records(f"SELECT COUNT(*) FROM {table}")
            if len(records) < 1 or len(records[0]) < 1:
                raise ValueError(f"Data quality check failed. {table} returned no results")
            num_records = records[0][0]
            if num_records < 1:
                raise ValueError(f"Data quality check failed. {table} contained 0 rows")
            self.log.info(f"Data quality on table {table} check passed with {records[0][0]} records")