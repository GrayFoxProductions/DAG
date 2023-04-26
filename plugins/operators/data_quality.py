from airflow.hooks.postgres_hook import PostgresHook
from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults

class DataQualityOperator(BaseOperator):

#       Description = Object contructor for a custom operator that loads data from Redshift staging tables to Fact table 
#       Parameters = 
#           * redshift_conn_id  --  Redshift connection ID
#           * tables            --  Redshift target table name for quality check
#           * dq_checks         --  Calling on SQL 'query_checks' values in main DAG file's default arguments
#       Output = PASS | FAIL statement based on data quality checks

    ui_color = '#89DA59'

    @apply_defaults
    def __init__(self,
                 redshift_conn_id,
                 tables,
                 dq_checks=[],
                 *args, **kwargs):

        super(DataQualityOperator, self).__init__(*args, **kwargs)
        self.dq_checks = dq_checks
        self.redshift_conn_id = redshift_conn_id
        self.tables = tables

#       Description =   Init() function sets up the passed parameters as super() calls and inherits/
#                       the init function above from the parent class; DataQualityOperator
#       Parameters =    Passes all positional arguments in *args and passes all keyword arguments in **kwargs to the parent class 
#       Return =        A temporary object that allows reference to the parent class; DataQualityOperator        
       
        
    def execute(self, context):
#       Description =   This execute function connects to Redshift, verifies data quality of loaded data in Redshift tables by/
#                       running a list of SQL queries to check for empty tables and comparing with the expected results
#       Parameters =    None
#       Return =        None            

        #Sets Redshift connection
        redshift = PostgresHook(postgres_conn_id=self.redshift_conn_id)          
        # Acquiring Expected Results and Executing Quality check
        for check in self.dq_checks:
            sql = check.get('check_sql')
            exp_result = check.get('expected_result')
 
            records = redshift.get_records(sql)[0]
    
            error_count = 0
 
            if exp_result != records[0]:
                error_count += 1
                failing_tests.append(sql)
 
            if error_count > 0:
                self.log.info('FAILED Data Quality SQL Test')
                self.log.info(failing_tests)
                raise ValueError('FAILED Data Quality Check')
            
            if error_count == 0:
                self.log.info('PASSED Data Quality Test')
