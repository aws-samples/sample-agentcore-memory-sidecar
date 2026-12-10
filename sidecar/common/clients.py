"""Cached AWS clients. Tests replace these with fakes or moto-backed clients."""
from functools import cache

import boto3


@cache
def agentcore():
    return boto3.client("bedrock-agentcore")


@cache
def sqs():
    return boto3.client("sqs")


def reset():
    agentcore.cache_clear()
    sqs.cache_clear()
