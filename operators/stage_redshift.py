from airflow.contrib.hooks.aws_hook import AwsHook
from airflow.hooks.postgres_hook import PostgresHook
from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults


class StageToRedshiftOperator(BaseOperator):
'''                         
        Description = Object contructor for a custom operator that copies S3 source JSON data to staging tables in Redshift database           
        Parameters =
            * redshift_conn_id  --  Redshift connection ID
            * aws_credentials   --  AWS S3 credentials
            * table             --  Target staging table in Redshift to copy data into
            * s3_bucket         --  S3 bucket name where the source JSON data resides
            * s3_key            --  Path for S3 bucket where the source JSON data files reside
            * file_format       --  Source data file format (JSON | CSV)
            * json_path         --  Path to JSON data structure (optional)
            * delimiter         --  Delimiter for CSV data (optional)
            * ignore_headers    --  Ignore headers in CSV data (0=no | 1=yes)
            * template_fields   --  Templating the source files, field specified as 's3_key' to allow the loading/
                                    of timestamped files from S3 based on the execution time and run DAG backfills 
        Output =  Source data is copied to Redshift staging tables
'''            
    
    ui_color = '#358140'

    template_fields = ("s3_key",)
    copy_sql = """
        COPY {}
        FROM '{}'
        ACCESS_KEY_ID '{}'
        SECRET_ACCESS_KEY '{}'
        {}
    """    

    @apply_defaults      
    def __init__(self,
                 redshift_conn_id="",
                 aws_credentials_id="",
                 table="",
                 s3_bucket="",
                 s3_key="",
                 file_format="json",
                 json_path="auto",
                 delimiter=",",
                 ignore_headers=1,
                 *args, **kwargs):
'''        
        Description =   Init() function sets up the passed parameters as super() calls and inherits/
                        the init function above from the parent class; StageToRedshiftOperator
        Parameters =    Passes all positional arguments in *args and passes all keyword arguments in **kwargs to the parent class 
        Return =        A temporary object that allows reference to the parent class; StageToRedshiftOperator
'''
                
        super(StageToRedshiftOperator, self).__init__(*args, **kwargs)
        self.redshift_conn_id = redshift_conn_id
        self.aws_credentials_id = aws_credentials_id
        self.table = table
        self.s3_bucket = s3_bucket
        self.s3_key = s3_key
        self.file_format = file_format        
        self.json_path = json_path
        self.delimiter = delimiter
        self.ignore_headers = ignore_headers  
    
    def execute(self, context):
'''        
        Description =   This execute function connects to Redshift, copy the source data,/
                        and writes them to the staging_events and staging_songs tables in Redshift
        Parameters =    None
        Return =        None
'''        
        
        # Sets S3 and Redshift connections
        aws_hook = AwsHook(self.aws_credentials_id)
        credentials = aws_hook.get_credentials()
        redshift = PostgresHook(postgres_conn_id=self.redshift_conn_id)

        self.log.info("Clearing data from destination Redshift table")
        redshift.run("DELETE FROM {}".format(self.table))

        # Copies data from S3 to Redshift and select operations based on input file format (JSON or CSV)
        self.log.info("Copying data from S3 to Redshift")
        if self.file_format == "json":
            file_processing = "JSON '{}'".format(self.json_path)
        elif self.file_format == "csv":
            file_processing = "IGNOREHEADER '{}' DELIMITER '{}'"\
                              .format(self.ignore_header, self.delimiter)
        
        # Prepares S3 paths and begins COPY operation
        rendered_key = self.s3_key.format(**context)
        s3_path = "s3://{}/{}".format(self.s3_bucket, rendered_key)
        formatted_sql = StageToRedshiftOperator.copy_sql.format(
            self.table,
            s3_path,
            credentials.access_key,
            credentials.secret_key,
            file_processing
        )
        redshift.run(formatted_sql)
