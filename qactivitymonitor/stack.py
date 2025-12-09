import os

from aws_cdk import Duration, RemovalPolicy, Stack
from aws_cdk import aws_dynamodb as dynamodb
from aws_cdk import aws_ec2 as ec2
from aws_cdk import aws_events as events
from aws_cdk import aws_events_targets as targets
from aws_cdk import aws_iam
from aws_cdk import aws_lambda as _lambda
from constructs import Construct
from dotenv import load_dotenv

load_dotenv()


class QactivitymonitorStack(Stack):

    def __init__(self, scope: Construct, construct_id: str, **kwargs) -> None:
        super().__init__(scope, construct_id, **kwargs)

        # vpc
        vpc = ec2.Vpc(
            self,
            "Vpc",
            max_azs=1,
            ip_addresses=ec2.IpAddresses.cidr("10.1.0.0/24"),
            enable_dns_hostnames=True,
            enable_dns_support=True,
            subnet_configuration=[
                ec2.SubnetConfiguration(
                    subnet_type=ec2.SubnetType.PUBLIC, name="Public", cidr_mask=28
                ),
                ec2.SubnetConfiguration(
                    subnet_type=ec2.SubnetType.PRIVATE_WITH_EGRESS,
                    name="PrivateEgress",
                    cidr_mask=28,
                ),
            ],
        )

        ddb = dynamodb.Table(
            self,
            "UserActivityTable0",
            table_name="UserActivity0",
            partition_key=dynamodb.Attribute(
                name="UserId", type=dynamodb.AttributeType.STRING
            ),
            sort_key=dynamodb.Attribute(
                name="YearMonth", type=dynamodb.AttributeType.STRING
            ),
            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
            removal_policy=RemovalPolicy.DESTROY,
        )

        # lambda layer (dependencies)
        depslayer = _lambda.LayerVersion(
            self,
            "QReportDeps",
            layer_version_name="QReportDeps",
            code=_lambda.Code.from_asset("depslayer"),
            removal_policy=RemovalPolicy.DESTROY,
        )

        # lambda function
        func = _lambda.Function(
            self,
            "QReport",
            code=_lambda.Code.from_asset("report"),
            runtime=_lambda.Runtime.PYTHON_3_13,
            handler="report.handler",
            timeout=Duration.seconds(300),  # Increase timeout for S3 operations
            environment={
                "ACCOUNT": os.environ.get("ACCOUNT"),
                "REGION": os.environ.get("REGION"),
                "BUCKET": os.environ.get("BUCKET"),
                "PREFIX": os.environ.get("PREFIX"),
                "TABLE": ddb.table_name,
                "IDCID": os.environ.get("IDCID"),
            },
            vpc=vpc,
            vpc_subnets=ec2.SubnetSelection(
                subnet_type=ec2.SubnetType.PRIVATE_WITH_EGRESS,
            ),
            layers=[depslayer],
        )

        # S3 read permissions
        bucket_name = os.environ.get("BUCKET")
        func.add_to_role_policy(
            statement=aws_iam.PolicyStatement(
                actions=[
                    "s3:GetObject",
                    "s3:GetObjectVersion",
                    "s3:ListBucket",
                ],
                resources=[
                    f"arn:aws:s3:::{bucket_name}",  # For ListBucket
                    f"arn:aws:s3:::{bucket_name}/*",  # For GetObject
                ],
            )
        )

        # DynamoDB read/write permissions
        ddb.grant_read_write_data(func)

        # IAM Identity Center permissions
        func.add_to_role_policy(
            statement=aws_iam.PolicyStatement(
                actions=[
                    "identitystore:ListUsers",
                    "identitystore:DescribeUser",
                ],
                resources=["*"],  # Identity Store requires wildcard for user resources
            )
        )

        # function invocation schedule
        events.Rule(
            self,
            "QReportSchedule",
            schedule=events.Schedule.cron(
                minute="0",
                hour="0",
            ),
            targets=[targets.LambdaFunction(func)],
        )

        # Historical processor Lambda function
        historical_func = _lambda.Function(
            self,
            "QReportHistorical",
            code=_lambda.Code.from_asset("report"),
            runtime=_lambda.Runtime.PYTHON_3_13,
            handler="historical_processor.handler",
            timeout=Duration.seconds(900),  # 15 minutes for processing historical data
            memory_size=512,  # 512 MB for handling large datasets
            environment={
                "ACCOUNT": os.environ.get("ACCOUNT"),
                "REGION": os.environ.get("REGION"),
                "BUCKET": os.environ.get("BUCKET"),
                "PREFIX": os.environ.get("PREFIX"),
                "TABLE": ddb.table_name,
                "IDCID": os.environ.get("IDCID"),
            },
            vpc=vpc,
            vpc_subnets=ec2.SubnetSelection(
                subnet_type=ec2.SubnetType.PRIVATE_WITH_EGRESS,
            ),
            layers=[depslayer],
        )

        # S3 read permissions for historical processor
        historical_func.add_to_role_policy(
            statement=aws_iam.PolicyStatement(
                actions=[
                    "s3:GetObject",
                    "s3:GetObjectVersion",
                    "s3:ListBucket",
                ],
                resources=[
                    f"arn:aws:s3:::{bucket_name}",  # For ListBucket
                    f"arn:aws:s3:::{bucket_name}/*",  # For GetObject
                ],
            )
        )

        # DynamoDB read/write permissions for historical processor
        ddb.grant_read_write_data(historical_func)

        # IAM Identity Center permissions for historical processor
        historical_func.add_to_role_policy(
            statement=aws_iam.PolicyStatement(
                actions=[
                    "identitystore:ListUsers",
                    "identitystore:DescribeUser",
                ],
                resources=["*"],  # Identity Store requires wildcard for user resources
            )
        )
