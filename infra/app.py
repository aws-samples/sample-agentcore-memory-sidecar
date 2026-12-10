import os
import sys

from aws_cdk import App, Aspects, Environment
from cdk_nag import AwsSolutionsChecks

sys.path.insert(0, os.path.dirname(__file__))
from stack import MemorySidecarStack

app = App()
MemorySidecarStack(app, "MemorySidecar", env=Environment(
    account=os.environ.get("CDK_DEFAULT_ACCOUNT"), region=os.environ.get("CDK_DEFAULT_REGION", "us-east-1")))
Aspects.of(app).add(AwsSolutionsChecks(verbose=True))
app.synth()
