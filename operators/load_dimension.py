from airflow.hooks.postgres_hook import PostgresHook
from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults


class LoadDimensionOperator(BaseOperator):
'''    
        Description = Object contructor for a custom operator that loads data from Redshift staging tables to Dimension tables. 
        Parameters = 
            * redshift_conn_id  --  Redshift connection ID
            * table             --  Target table in Redshift to load
            * truncate_data     --  Truncate Insert Pattern; Method used to insert data into target Dimension tables (True | False)
                                    True  = Delete old data + insert new data(default)
                                    False = Insert on top of existing data
            * sql_query         --  SQL query for getting data to load into target table   
        Output = Staging data in Redshift is inserted from staging tables to Dimension table    
'''
    truncate_sql = """
    TRUNCATE TABLE {};
    """
    insert_sql = """
    INSERT INTO {} {};
    """
    ui_color = '#80BD9E'

    @apply_defaults
    def __init__(self,
                 redshift_conn_id = "redshift",
                 table = "",
                 truncate_data = True,
                 sql_query = "",
                 *args, **kwargs):

        super(LoadDimensionOperator, self).__init__(*args, **kwargs)
        self.redshift_conn_id = redshift_conn_id
        self.table = table
        self.truncate_data = truncate_data
        self.sql_query = sql_query
'''
        Description =   Init() function sets up the passed parameters as super() calls and inherits/
                        the init function above from the parent class; LoadDimensionOperator
        Parameters =    Passes all positional arguments in *args and passes all keyword arguments in **kwargs to the parent class 
        Return =        A temporary object that allows reference to the parent class; LoadDimensionOperator
'''                

    def execute(self, context):
'''
        Description =   This execute function connects to Redshift, loads from the staging data to the truncated Dimension tables in Redshift
        Parameters =    None
        Return =        None        
'''        
        # Sets Redshift connection
        self.log.info(f"Started execution of LoadDimensionsOperator on {self.table}. Delete existing data: {self.truncate_data}.")
        redshift_hook = PostgresHook(postgres_conn_id=self.redshift_conn_id)       

        # If 'truncate_data" parameter is set to True, clears out existing rows in target Dimension tables before inserting
        if self.truncate_data:
            redshift_hook.run(LoadDimensionOperator.truncate_sql.format(self.table))
 
        # Preparing SQL Query and execute the LOAD operation
        redshift_hook.run(LoadDimensionOperator.insert_sql.format(self.table, self.sql_query))        
        self.log.info(f"Completed implemenation of LoadDimensionOperator on {self.table}")