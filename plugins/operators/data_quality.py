from airflow.hooks.postgres_hook import PostgresHook
from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults

class DataQualityOperator(BaseOperator):
    ui_color = '#89DA59'

    @apply_defaults
    def __init__(self,
                 conn_id="",
                 table="",
                 null_check_column=None,
                 *args, **kwargs):

        super(DataQualityOperator, self).__init__(*args, **kwargs)
        self.conn_id = conn_id
        self.table = table
        self.null_check_column = null_check_column

    def execute(self, context):
        self.log.info(f"Running data quality checks on table {self.table}")
        redshift = PostgresHook(postgres_conn_id=self.conn_id)

        # Check 1: Table is not empty
        records = redshift.get_records(f"SELECT COUNT(*) FROM {self.table}")
        if not records or records[0][0] < 1:
            raise ValueError(f"Data quality check failed: {self.table} is empty!")

        self.log.info(f"Data quality check passed: {self.table} contains {records[0][0]} records")

        # Check 2: If specified, check column for NULLs
        if self.null_check_column:
            null_count = redshift.get_records(
                f"SELECT COUNT(*) FROM {self.table} WHERE {self.null_check_column} IS NULL"
            )
            if null_count[0][0] > 0:
                raise ValueError(f"Data quality check failed: Column '{self.null_check_column}' in {self.table} contains NULL values!")
            self.log.info(f"Data quality check passed: Column '{self.null_check_column}' contains no NULLs")

