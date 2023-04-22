from airflow.hooks.postgres_hook import PostgresHook
from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults

class LoadFactOperator(BaseOperator):
'''
        Description = Object contructor for a custom operator that loads data from Redshift staging tables to Fact table
        Parameters = 
            * redshift_conn_id  --  Redshift connection ID
            * table             --  Target table in Redshift to load
            * sql_query         --  SQL query for getting data to load into target table
        Output = Staging data in Redshift is inserted from staging tables to Fact table
'''    
  
    ui_color = '#F98866'

    @apply_defaults
    def __init__(self,
                 redshift_conn_id="",
                 table="",
                 sql_query="",
                 *args, **kwargs):

        super(LoadFactOperator, self).__init__(*args, **kwargs)
        self.redshift_conn_id = redshift_conn_id
        self.table = table
        self.sql_query = sql_query
'''
        Description =   Init() function sets up the passed parameters as super() calls and inherits/
                        the init function above from the parent class; LoadFactOperator
        Parameters =    Passes all positional arguments in *args and passes all keyword arguments in **kwargs to the parent class 
        Return =        A temporary object that allows reference to the parent class; LoadFactOperator
'''        
        
        
    def execute(self, context):
'''        
        Description =   This execute function connects to Redshift, loads from the staging data to the Fact tables in Redshift
        Parameters =    None
        Return =        None
'''        
        # Sets Redshift connection
        self.log.info("Connect to Redshift")
        redshift = PostgresHook(postgres_conn_id=self.redshift_conn_id)
 
        # Preparing SQL Query and execute the LOAD operation
        self.log.info("Run INSERT query to load data from S3 to Redshift")
        redshift.run("INSERT INTO {} {}".format(self.table, self.sql_query))
        self.log.info(f"Completed implementation of LoadFactOperator on {self.table}")