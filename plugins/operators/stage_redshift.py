from urllib.parse import urlparse
from airflow.hooks.postgres_hook import PostgresHook
from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults
from airflow.providers.amazon.aws.hooks.base_aws import AwsBaseHook


class StageToRedshiftOperator(BaseOperator):
    """
    Custom Operator to stage JSON data into Amazon Redshift Serverless.
    Supports IAM Role (recommended) or temporary AWS credentials.
    Automatically builds JSONPath S3 URI if not provided.
    """

    ui_color = '#358140'
    template_fields = ("iam_role_arn",)
    
    @apply_defaults
    def __init__(self,
                 redshift_conn_id="",
                 aws_credentials_id="",
                 table="",
                 s3_path="",              # Path to JSON data files
                 json_path=None,          # Explicit JSON path file S3 URI
                 iam_role_arn=None,
                 copy_options="REGION 'us-east-1'",
                 *args, **kwargs):

        super(StageToRedshiftOperator, self).__init__(*args, **kwargs)
        self.redshift_conn_id = redshift_conn_id
        self.aws_credentials_id = aws_credentials_id
        self.table = table
        self.s3_path = s3_path
        self.json_path = json_path
        self.iam_role_arn = iam_role_arn
        self.copy_options = copy_options

    def _generate_json_path_uri(self):
        """Generate default JSON path S3 URI based on s3_path and table name."""
        parsed = urlparse(self.s3_path)
        bucket = parsed.netloc
        json_path_prefix = f"jsonpaths/{self.table}_path.json"
        return f"s3://{bucket}/{json_path_prefix}"

    def build_copy_command(self, creds):
        """Construct COPY command for JSON with IAM Role or temp credentials."""
        auth_clause = (
            f"IAM_ROLE '{self.iam_role_arn}'" if self.iam_role_arn else
            f"ACCESS_KEY_ID '{creds.access_key}' SECRET_ACCESS_KEY '{creds.secret_key}' SESSION_TOKEN '{creds.token}'"
        )

        # Use provided JSON path or fallback to auto-generated
        json_path_uri = self.json_path or self._generate_json_path_uri()
        json_clause = f"JSON '{json_path_uri}'"

        copy_sql = f"""
            COPY {self.table}
            FROM '{self.s3_path}'
            {auth_clause}
            {json_clause}
            {self.copy_options};
        """
        return copy_sql

    def execute(self, context):
        # Get AWS credentials
        aws_hook = AwsBaseHook(aws_conn_id=self.aws_credentials_id, client_type="sts")
        creds = aws_hook.get_credentials()
        self.log.info("AWS credentials retrieved successfully")

        # Connect to Redshift Serverless
        redshift = PostgresHook(postgres_conn_id=self.redshift_conn_id)

        # Clear target table
        self.log.info(f"Truncating data in {self.table}")
        redshift.run(f"DELETE FROM {self.table}")

        # Build and execute COPY command
        copy_sql = self.build_copy_command(creds)
        self.log.info(f"Executing COPY command:\n{copy_sql}")
        redshift.run(copy_sql)
        self.log.info(f"✅ JSON data successfully staged into {self.table}")

