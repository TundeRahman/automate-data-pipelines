from airflow.hooks.postgres_hook import PostgresHook
from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults


class LoadFactOperator(BaseOperator):
    """
    Custom Operator to load data into a fact table in Amazon Redshift.
    Accepts a raw SQL query string directly.
    """

    ui_color = '#F98866'
    
    @apply_defaults
    def __init__(self,
                 conn_id="",
                 table="",
                 sql_query="",    # Direct SQL string
                 append_data=True,
                 *args, **kwargs):

        super(LoadFactOperator, self).__init__(*args, **kwargs)
        self.conn_id = conn_id
        self.table = table
        self.sql_query = sql_query
        self.append_data = append_data

    def execute(self, context):
        # Connect to Redshift
        redshift = PostgresHook(postgres_conn_id=self.conn_id)
        self.log.info(f"Connected to Redshift using connection '{self.conn_id}'")

        # Optionally clear target table
        if not self.append_data:
            self.log.info(f"Clearing data from fact table {self.table}")
            redshift.run(f"TRUNCATE TABLE {self.table}")

        # Execute insert
        insert_sql = f"INSERT INTO {self.table} {self.sql_query}"
        self.log.info(f"Running insert into {self.table}")
        redshift.run(insert_sql)

        self.log.info(f"✅ Successfully loaded data into fact table {self.table}")

