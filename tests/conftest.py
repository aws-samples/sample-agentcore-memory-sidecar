import os
import sys
from pathlib import Path

import boto3
import pytest
from moto import mock_aws

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "sidecar"))

from common.schema import TABLES, env_var


def _create(ddb, name, pk, sk, gsis):
    attrs = {pk, *([sk] if sk else [])}
    key_schema = [{"AttributeName": pk, "KeyType": "HASH"}] + ([{"AttributeName": sk, "KeyType": "RANGE"}] if sk else [])
    indexes = []
    for index_name, gpk, gsk in gsis:
        attrs |= {gpk, *([gsk] if gsk else [])}
        indexes.append({
            "IndexName": index_name,
            "KeySchema": [{"AttributeName": gpk, "KeyType": "HASH"}]
                         + ([{"AttributeName": gsk, "KeyType": "RANGE"}] if gsk else []),
            "Projection": {"ProjectionType": "ALL"},
        })
    kwargs = {"TableName": f"test-{name}", "KeySchema": key_schema, "BillingMode": "PAY_PER_REQUEST",
                  "AttributeDefinitions": [{"AttributeName": a, "AttributeType": "S"} for a in sorted(attrs)]}
    if indexes:
        kwargs["GlobalSecondaryIndexes"] = indexes
    ddb.create_table(**kwargs)


@pytest.fixture
def aws():
    # Fake credentials for the moto mock; no request leaves the machine.
    os.environ.update(AWS_DEFAULT_REGION="us-east-1", AWS_ACCESS_KEY_ID="testing",
                      AWS_SECRET_ACCESS_KEY="testing")  # nosec B106 - fake credentials for moto
    with mock_aws():
        ddb = boto3.client("dynamodb")
        for name, (pk, sk, gsis) in TABLES.items():
            _create(ddb, name, pk, sk, gsis)
            os.environ[env_var(name)] = f"test-{name}"
        from common import store
        store._resource.cache_clear()
        yield boto3.resource("dynamodb")
        store._resource.cache_clear()
