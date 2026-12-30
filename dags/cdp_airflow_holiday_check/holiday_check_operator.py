from datetime import date
from typing import Union, Iterable

from airflow import DAG
from airflow.providers.amazon.aws.hooks.base_aws import AwsBaseHook
from airflow.providers.amazon.aws.operators.athena import AthenaOperator
from airflow.models import SkipMixin


class HolidayCheckOperator(AthenaOperator, SkipMixin):
    ui_color = "#44E2CB"
    template_fields = (
        "scheduled_business_date",
        "env",
        "aws_conn_id",
        "query",
        "database",
        "output_location",
        "workgroup",
    )

    def __init__(
        self,
        dag: DAG,
        task_id: str,
        scheduled_business_date: str,
        skip_if_holiday: bool = True,
        env="{{var.value.env}}",
        aws_conn_id=None,
        query: str = None,
        database: str = None,
        output_location: str = "",
        workgroup="primary",
        *args,
        **kwargs,
    ):
        """
        HolidayCheckOperator skips downstream steps if skip_if_holiday = True
        and the latest business date in y1dpf doesn't equal the scheduled business date.
        It also returns the latest business date.

        :param dag: A DAG to add the task to.
        :param task_id: The task id.
        :param scheduled_business_date: Business date provided by a schedule.
        :param skip_if_holiday: Should the downstream tasks be skipped in the case of holiday or not.
        :param env: Environment to read SSM Variables from.
        :param aws_conn_id: AWS Connection Name.
        :param query: Custom Athena Query for the latest business date.
        :param database: Custom database used to run the query.
        :param output_location: Athena Query Output Location.
        :param workgroup: Athena Workgroup.
        :param args: Additional args.
        :param kwargs: Additional kwargs.
        """
        super().__init__(
            dag=dag,
            task_id=task_id,
            query=query,
            database=database,
            output_location=output_location,
            aws_conn_id=aws_conn_id,
            workgroup=workgroup,
            deferrable=False,
            *args,
            **kwargs,
        )
        self.env = env
        self.skip_if_holiday = skip_if_holiday
        self.scheduled_business_date = scheduled_business_date
        self.latest_business_date = None

    def get_ssm_variable(self, param: str):
        hook = AwsBaseHook(aws_conn_id=self.aws_conn_id)
        ssm_client = hook.get_session(region_name=self.region_name).client("ssm")
        return ssm_client.get_parameter(Name=f"/{self.env}/{param}", WithDecryption=False)["Parameter"]["Value"]

    def get_database(self):
        return self.database or self.get_ssm_variable("db_name_fbeq_prepared")

    def get_query(self):
        return (
            self.query
            or f"""
            select format_datetime(max(cdate_date), 'yyyy-MM-dd') as latest_business_date
            from "{self.get_database()}".y1dpf
            where cdate_date <= date'{self.scheduled_business_date}'
        """
        )

    def skip_downstream(self, latest_business_date) -> bool:
        return self.skip_if_holiday and self.scheduled_business_date != latest_business_date

    def choose_branch(self):  # type: () -> Union[str, Iterable[str]]
        if self.skip_downstream(self.latest_business_date):
            return []
        else:
            current_task = self.dag.get_task(self.task_id)
            return current_task.downstream_task_ids

    def skip_tasks(self, context: dict):
        self.skip_all_except(context["ti"], self.choose_branch())

    def get_latest_business_date(self):
        result_data = self.hook.get_query_results(self.query_execution_id)["ResultSet"]
        self.log.info(f"Query Result:\n{result_data}")
        if (len(result_data["Rows"]) <= 1) or ("VarCharValue" not in result_data["Rows"][1]["Data"][0]):
            raise Exception(f"Empty result has been got for the following SQL query:\n{self.query}")
        return result_data["Rows"][1]["Data"][0]["VarCharValue"]

    def execute(self, context: dict):
        # The scheduled date is interpolated in the calendar SQL.
        if date.fromisoformat(self.scheduled_business_date).isoformat() != self.scheduled_business_date:
            raise ValueError("Expected YYYY-MM-DD")
        self.database = self.get_database()
        self.query = self.get_query()
        self.log.info(f"SQL Query:\n{self.query}")

        super(HolidayCheckOperator, self).execute(context)
        self.latest_business_date = self.get_latest_business_date()
        self.log.info(f"Latest Business Date:\n{self.latest_business_date}")

        self.skip_tasks(context)

        return self.latest_business_date
