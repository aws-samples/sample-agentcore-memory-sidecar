"""CDK stack for the AgentCore Memory recovery sidecar (build step 1: resources and empty functions)."""
import subprocess  # nosec B404 - runs the repository's own layer build script
import sys
from pathlib import Path

from aws_cdk import CfnOutput, Duration, RemovalPolicy, Stack
from aws_cdk import aws_bedrockagentcore as agentcore
from aws_cdk import aws_dynamodb as ddb
from aws_cdk import aws_iam as iam
from aws_cdk import aws_kinesis as kinesis
from aws_cdk import aws_kms as kms
from aws_cdk import aws_lambda as lambda_
from aws_cdk import aws_lambda_event_sources as sources
from aws_cdk import aws_sqs as sqs
from cdk_nag import NagSuppressions
from constructs import Construct

SIDECAR_CODE = Path(__file__).resolve().parent.parent / "sidecar"
sys.path.insert(0, str(SIDECAR_CODE))
from common.schema import TABLES, env_var

RUNTIME = lambda_.Runtime.PYTHON_3_14  # matches the local interpreter used for unit tests


class MemorySidecarStack(Stack):
    def __init__(self, scope: Construct, construct_id: str, **kwargs) -> None:
        super().__init__(scope, construct_id, **kwargs)

        # ---------- encryption and change feed ----------
        key = kms.Key(self, "SidecarKey", enable_key_rotation=True, removal_policy=RemovalPolicy.DESTROY,
                      description="Encrypts the memory record stream and sidecar queues")
        stream = kinesis.Stream(self, "RecordStream", stream_mode=kinesis.StreamMode.ON_DEMAND,
                                encryption=kinesis.StreamEncryption.KMS, encryption_key=key,
                                retention_period=Duration.days(7), removal_policy=RemovalPolicy.DESTROY)

        # ---------- role AgentCore Memory assumes to publish to the stream ----------
        memory_role = iam.Role(
            self, "MemoryStreamRole",
            assumed_by=iam.ServicePrincipal("bedrock-agentcore.amazonaws.com", conditions={
                "StringEquals": {"aws:SourceAccount": self.account},
                "ArnLike": {"aws:SourceArn": f"arn:{self.partition}:bedrock-agentcore:{self.region}:{self.account}:memory/*"},
            }),
            description="AgentCore Memory publishes record events to the sidecar stream")
        stream_policy = iam.Policy(self, "MemoryStreamPolicy", statements=[
            iam.PolicyStatement(actions=["kinesis:PutRecords", "kinesis:DescribeStream"], resources=[stream.stream_arn]),
            iam.PolicyStatement(actions=["kms:GenerateDataKey"], resources=[key.key_arn]),
        ])
        memory_role.attach_inline_policy(stream_policy)

        # ---------- memory ----------
        memory = agentcore.CfnMemory(
            self, "Memory",
            name="memsidecar_memory",
            description="Memory under the recovery sidecar",
            event_expiry_duration=30,
            memory_execution_role_arn=memory_role.role_arn,
            memory_strategies=[agentcore.CfnMemory.MemoryStrategyProperty(
                semantic_memory_strategy=agentcore.CfnMemory.SemanticMemoryStrategyProperty(
                    name="Facts",
                    namespace_templates=["/facts/{actorId}/"],
                    memory_record_schema=agentcore.CfnMemory.MemoryRecordSchemaProperty(metadata_schema=[
                        agentcore.CfnMemory.MetadataSchemaEntryProperty(
                            key=k, type="STRING", extraction_type="STRICTLY_CONSISTENT")
                        for k in ("source_type", "agent_version")]),
                ))],
            indexed_keys=[agentcore.CfnMemory.IndexedKeyProperty(key=k, type="STRING")
                          for k in ("source_type", "agent_version")],
            stream_delivery_resources=agentcore.CfnMemory.StreamDeliveryResourcesProperty(resources=[
                agentcore.CfnMemory.StreamDeliveryResourceProperty(kinesis=agentcore.CfnMemory.KinesisResourceProperty(
                    data_stream_arn=stream.stream_arn,
                    content_configurations=[agentcore.CfnMemory.ContentConfigurationProperty(
                        type="MEMORY_RECORDS", level="FULL_CONTENT")]))]),
        )
        memory.node.add_dependency(stream_policy)
        memory_arn = memory.attr_memory_arn

        # Same configuration without the stream: the drill's "no sidecar" baseline.
        baseline_memory = agentcore.CfnMemory(
            self, "BaselineMemory", name="memsidecar_baseline", description="Drill baseline without the sidecar",
            event_expiry_duration=30, memory_strategies=memory.memory_strategies, indexed_keys=memory.indexed_keys)

        # ---------- tables ----------
        def table(name, pk, sk=None, gsis=()):
            t = ddb.TableV2(
                self, name.title().replace("_", ""), table_name=None,
                partition_key=ddb.Attribute(name=pk, type=ddb.AttributeType.STRING),
                sort_key=ddb.Attribute(name=sk, type=ddb.AttributeType.STRING) if sk else None,
                point_in_time_recovery_specification=ddb.PointInTimeRecoverySpecification(
                    point_in_time_recovery_enabled=True),
                removal_policy=RemovalPolicy.DESTROY)
            for gsi_name, gpk, gsk in gsis:
                t.add_global_secondary_index(
                    index_name=gsi_name, partition_key=ddb.Attribute(name=gpk, type=ddb.AttributeType.STRING),
                    sort_key=ddb.Attribute(name=gsk, type=ddb.AttributeType.STRING) if gsk else None)
            return t

        tables = {name: table(name, pk, sk, gsis) for name, (pk, sk, gsis) in TABLES.items()}

        # ---------- queues ----------
        def queue(cid, **extra):
            return sqs.Queue(self, cid, encryption=sqs.QueueEncryption.KMS, encryption_master_key=key,
                             enforce_ssl=True, removal_policy=RemovalPolicy.DESTROY, **extra)

        stream_dlq = queue("StreamFailureQueue", retention_period=Duration.days(14))
        repair_dlq = queue("RepairDeadLetterQueue", retention_period=Duration.days(14))
        repair_queue = queue("RepairQueue", delivery_delay=Duration.seconds(60),
                             visibility_timeout=Duration.seconds(180),
                             dead_letter_queue=sqs.DeadLetterQueue(queue=repair_dlq, max_receive_count=3))

        # ---------- functions ----------
        env = {env_var(k): t.table_name for k, t in tables.items()}
        env.update(MEMORY_ID=memory.attr_memory_id, REPAIR_QUEUE_URL=repair_queue.queue_url)

        # Lambda's bundled boto3 lags the AgentCore API (it rejects `metadata` on BatchCreateMemoryRecords),
        # so the functions get the project's boto3 in a layer. scripts/build_layer.sh builds it.
        layer_dir = SIDECAR_CODE.parent / "build" / "boto3-layer"
        if not (layer_dir / "python" / "boto3").exists():
            subprocess.run(["bash", str(SIDECAR_CODE.parent / "scripts" / "build_layer.sh")],  # nosec B603 B607
                           check=True)
        boto_layer = lambda_.LayerVersion(self, "Boto3Layer", code=lambda_.Code.from_asset(str(layer_dir)),
                                          compatible_runtimes=[RUNTIME], description="Current boto3 for AgentCore APIs")

        def function(cid, handler):
            return lambda_.Function(self, cid, runtime=RUNTIME, handler=handler, layers=[boto_layer],
                                    code=lambda_.Code.from_asset(str(SIDECAR_CODE), exclude=["**/__pycache__"]),
                                    timeout=Duration.seconds(60), memory_size=256, environment=env)

        recorder = function("Recorder", "recorder.handler.main")
        screener = function("Screener", "screener.handler.main")
        repair = function("RepairWorker", "repair.handler.main")

        for fn in (recorder, screener):
            fn.add_event_source(sources.KinesisEventSource(
                stream, starting_position=lambda_.StartingPosition.LATEST, batch_size=100,
                bisect_batch_on_error=True, retry_attempts=3, report_batch_item_failures=True,
                on_failure=sources.SqsDlq(stream_dlq)))
        repair.add_event_source(sources.SqsEventSource(repair_queue, batch_size=10, report_batch_item_failures=True))

        # Recorder: write versions and links, read actions
        tables["versions"].grant_read_write_data(recorder)
        tables["links"].grant_read_write_data(recorder)
        tables["actions"].grant_read_data(recorder)

        # Screener: read actions; write screening, signals, actions; delete records; send repair tasks
        tables["actions"].grant_read_write_data(screener)
        tables["screening"].grant_read_write_data(screener)
        tables["signals"].grant_write_data(screener)
        repair_queue.grant_send_messages(screener)
        screener.add_to_role_policy(iam.PolicyStatement(
            actions=["bedrock-agentcore:DeleteMemoryRecord"], resources=[memory_arn]))

        # Repair worker: read versions, links, screening; write actions, links, screening; re-create records
        tables["versions"].grant_read_data(repair)
        tables["links"].grant_read_write_data(repair)
        tables["screening"].grant_read_write_data(repair)
        tables["actions"].grant_read_write_data(repair)
        repair.add_to_role_policy(iam.PolicyStatement(
            actions=["bedrock-agentcore:BatchCreateMemoryRecords"], resources=[memory_arn]))

        # ---------- policies for the local agent and the operator (attach to your own role) ----------
        agent_policy = iam.ManagedPolicy(self, "AgentPolicy", description="Demo agent: memory events and retrieval")
        agent_policy.add_statements(iam.PolicyStatement(
            actions=["bedrock-agentcore:CreateEvent", "bedrock-agentcore:RetrieveMemoryRecords"],
            resources=[memory_arn]))
        # The US cross-Region inference profile routes to us-east-1, us-east-2, and us-west-2.
        model_id = self.node.try_get_context("model_id") or "us.anthropic.claude-haiku-5-5"
        base_model = model_id.split(".", 1)[1]
        agent_policy.add_statements(iam.PolicyStatement(
            actions=["bedrock:InvokeModel", "bedrock:InvokeModelWithResponseStream"],
            resources=[f"arn:{self.partition}:bedrock:{self.region}:{self.account}:inference-profile/{model_id}"]
            + [f"arn:{self.partition}:bedrock:{r}::foundation-model/{base_model}"
               for r in ("us-east-1", "us-east-2", "us-west-2")]))
        tables["screening"].grant_read_data(agent_policy)
        tables["write_log"].grant_write_data(agent_policy)
        tables["retrieval_log"].grant_write_data(agent_policy)

        operator_policy = iam.ManagedPolicy(self, "OperatorPolicy", description="memsidecar CLI and drill runner")
        operator_policy.add_statements(
            iam.PolicyStatement(actions=[
                "bedrock-agentcore:GetMemoryRecord", "bedrock-agentcore:ListMemoryRecords",
                "bedrock-agentcore:BatchCreateMemoryRecords", "bedrock-agentcore:DeleteMemoryRecord",
                "bedrock-agentcore:BatchDeleteMemoryRecords", "bedrock-agentcore:GetMemory",
                "bedrock-agentcore:ListSessions", "bedrock-agentcore:ListEvents", "bedrock-agentcore:DeleteEvent"],
                resources=[memory_arn]),
            iam.PolicyStatement(actions=["cloudwatch:GetMetricData"], resources=["*"]),
        )
        # Compact statements: per-table grants exceed the 6,144-character managed policy limit.
        table_arns = [arn for t in tables.values() for arn in (t.table_arn, f"{t.table_arn}/index/*")]
        operator_policy.add_statements(
            iam.PolicyStatement(actions=["dynamodb:GetItem", "dynamodb:BatchGetItem", "dynamodb:Query",
                                         "dynamodb:Scan", "dynamodb:DescribeTable"], resources=table_arns),
            iam.PolicyStatement(actions=["dynamodb:PutItem", "dynamodb:UpdateItem", "dynamodb:DeleteItem",
                                         "dynamodb:BatchWriteItem"],
                                resources=[t.table_arn for t in tables.values()]),
        )
        for q in (stream_dlq, repair_queue, repair_dlq):
            operator_policy.add_statements(iam.PolicyStatement(
                actions=["sqs:GetQueueAttributes"], resources=[q.queue_arn]))

        # ---------- outputs ----------
        CfnOutput(self, "MemoryId", value=memory.attr_memory_id)
        CfnOutput(self, "BaselineMemoryId", value=baseline_memory.attr_memory_id)
        CfnOutput(self, "StreamName", value=stream.stream_name)
        CfnOutput(self, "RecorderFunctionName", value=recorder.function_name)
        CfnOutput(self, "ScreenerFunctionName", value=screener.function_name)
        CfnOutput(self, "RepairQueueUrl", value=repair_queue.queue_url)
        CfnOutput(self, "StreamFailureQueueUrl", value=stream_dlq.queue_url)
        CfnOutput(self, "RepairDeadLetterQueueUrl", value=repair_dlq.queue_url)
        CfnOutput(self, "AgentPolicyArn", value=agent_policy.managed_policy_arn)
        CfnOutput(self, "OperatorPolicyArn", value=operator_policy.managed_policy_arn)
        for k, t in tables.items():
            CfnOutput(self, f"Table{k.title().replace('_', '')}", value=t.table_name)

        self._suppress(recorder, screener, repair, operator_policy, agent_policy)
        NagSuppressions.add_resource_suppressions(stream_dlq, [
            {"id": "AwsSolutions-SQS3", "reason": "This queue is itself the on-failure destination for the stream "
                                                  "consumers; it receives failed batch pointers and is never consumed "
                                                  "automatically."}])
        NagSuppressions.add_resource_suppressions(stream, [
            {"id": "AwsSolutions-KDS3", "reason": "One customer managed key is shared by the stream and the queues so "
                                                  "the memory role grant is explicit; the extra cost is small for a sample."}])

    def _suppress(self, *constructs):
        NagSuppressions.add_resource_suppressions(list(constructs), [
            {"id": "AwsSolutions-L1", "reason": "python3.14 matches the local interpreter the unit tests run on; "
                                                "python3.15 has no stable local interpreter yet."},
            {"id": "AwsSolutions-IAM4", "reason": "Lambda functions use AWSLambdaBasicExecutionRole for CloudWatch Logs only."},
            {"id": "AwsSolutions-IAM5", "reason": "Wildcards come from CDK grant methods (table index ARNs, KMS actions) "
                                                  "and are scoped to this stack's resources; cloudwatch:GetMetricData "
                                                  "does not support resource-level permissions."},
        ], apply_to_children=True)
