from airflow.hooks.postgres_hook import PostgresHook
from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults

class LoadDimensionOperator(BaseOperator):

    ui_color = '#80BD9E'

    @apply_defaults
    def __init__(self,
                 conn_id="",        # e.g. "redshift"
                 table="",          # dimension table name
                 sql_query="",      # e.g. SqlQueries.user_table_insert (SELECT only, no INSERT INTO)
                 append_data=True,  # True: append, False: truncate before insert
                 *args, **kwargs):

        super(LoadDimensionOperator, self).__init__(*args, **kwargs)
        self.conn_id = conn_id
        self.table = table
        self.sql_query = sql_query
        self.append_data = append_data

    def execute(self, context):
        self.log.info(f"Connected to Redshift using connection '{self.conn_id}'")
        redshift = PostgresHook(postgres_conn_id=self.conn_id)

        if not self.append_data:
            self.log.info(f"Clearing existing data from {self.table}")
            redshift.run(f"TRUNCATE TABLE {self.table};")

        insert_sql = f"""
            INSERT INTO {self.table}
            {self.sql_query};
        """
        self.log.info(f"Running insert into {self.table}")
        redshift.run(insert_sql)

        self.log.info(f"Successfully loaded dimension table {self.table}")

