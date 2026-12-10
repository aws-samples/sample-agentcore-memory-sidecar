"""Thin access layer over the sidecar's DynamoDB tables."""
import os
from functools import cache

import boto3

from common.schema import env_var


@cache
def _resource():
    return boto3.resource("dynamodb")


def table(name: str):
    return _resource().Table(os.environ[env_var(name)])
