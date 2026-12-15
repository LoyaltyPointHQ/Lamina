"""Shared Redis LIST index: listings stay exact while the index is maintained by writes.

Runs only with the Redis coordinator and filesystem object data, where Lamina keeps
the filesystem name index in Redis. Assertions are black-box (S3 listings); the only
look inside Redis checks that the index actually lives under the profile's prefix.
"""

import random

import pytest


def require_shared_index(server):
    if server.redis is None:
        pytest.skip("The shared LIST index needs the Redis coordinator")
    if server.storage.data != "Filesystem":
        pytest.skip("The LIST index covers filesystem object data only")


def listing(client, bucket, **kwargs):
    keys, prefixes = [], []
    for page in client.get_paginator("list_objects_v2").paginate(Bucket=bucket, **kwargs):
        keys += [item["Key"] for item in page.get("Contents", [])]
        prefixes += [item["Prefix"] for item in page.get("CommonPrefixes", [])]
    return keys, prefixes


def expected(objects, prefix="", delimiter=None):
    keys, prefixes = set(), set()
    for key in objects:
        if not key.startswith(prefix):
            continue
        rest = key[len(prefix) :]
        if delimiter and delimiter in rest:
            prefixes.add(prefix + rest.split(delimiter, 1)[0] + delimiter)
        else:
            keys.add(key)
    return sorted(keys), sorted(prefixes)


VIEWS = [
    {},
    {"Delimiter": "/"},
    {"Prefix": "a/", "Delimiter": "/"},
    {"Prefix": "a/b/", "Delimiter": "/"},
    {"Prefix": "a/"},
]


def assert_views(client, bucket, objects):
    for view in VIEWS:
        want = expected(objects, view.get("Prefix", ""), view.get("Delimiter"))
        assert listing(client, bucket, **view) == want, view


@pytest.mark.filesystem
def test_shared_index_lives_in_redis(server, s3, bucket):
    require_shared_index(server)
    s3.put_object(Bucket=bucket, Key="a/b/one", Body=b"1")
    assert listing(s3, bucket, Delimiter="/") == ([], ["a/"])
    keys = server.redis.keys(server.redis_prefix + ":lamina:list:v2:")
    assert any(":index:" in key for key in keys), sorted(keys)[:20]


@pytest.mark.filesystem
def test_listings_follow_writes_and_deletes(server, s3, bucket):
    require_shared_index(server)
    rng = random.Random(20261215)
    names = [
        "top",
        "a/x",
        "a/y",
        "a/b/one",
        "a/b/two",
        "a/b/c/deep",
        "a/d/e/f/deeper",
        "z/leaf",
        "zażółć/ü",
    ]
    objects = set()
    for key in names[:3]:
        s3.put_object(Bucket=bucket, Key=key, Body=key.encode())
        objects.add(key)
    # Build the indexes, then mutate through the API and check every view after each step.
    assert_views(s3, bucket, objects)
    for _ in range(40):
        key = rng.choice(names)
        if key in objects and rng.random() < 0.5:
            s3.delete_object(Bucket=bucket, Key=key)
            objects.discard(key)
        else:
            s3.put_object(Bucket=bucket, Key=key, Body=rng.randbytes(16))
            objects.add(key)
        assert_views(s3, bucket, objects)

    # Removing the last object of a subtree also removes its common prefixes.
    for key in sorted(objects):
        if key.startswith("a/"):
            s3.delete_object(Bucket=bucket, Key=key)
            objects.discard(key)
    assert_views(s3, bucket, objects)
    assert "a/" not in listing(s3, bucket, Delimiter="/")[1]


@pytest.mark.filesystem
def test_listing_after_copy_and_batch_delete(server, s3, bucket):
    require_shared_index(server)
    for key in ("src/one", "src/two", "keep"):
        s3.put_object(Bucket=bucket, Key=key, Body=key.encode())
    assert listing(s3, bucket, Delimiter="/") == (["keep"], ["src/"])

    s3.copy_object(Bucket=bucket, Key="dst/one", CopySource={"Bucket": bucket, "Key": "src/one"})
    assert listing(s3, bucket, Delimiter="/") == (["keep"], ["dst/", "src/"])
    assert listing(s3, bucket, Prefix="dst/") == (["dst/one"], [])

    s3.delete_objects(
        Bucket=bucket,
        Delete={"Objects": [{"Key": "src/one"}, {"Key": "src/two"}], "Quiet": True},
    )
    assert listing(s3, bucket, Delimiter="/") == (["keep"], ["dst/"])
    assert listing(s3, bucket, Prefix="src/") == ([], [])
