import concurrent.futures
import time
from unittest import mock

import pytest
from botocore.exceptions import ClientError

from s3_locks.main import (
    FailedToAcquireLockError,
    InvalidLockError,
    LockNotFoundError,
    MaxAttemptsReachedError,
    ObjectAlreadyExistsError,
    S3Lock,
    S3ObjectLock,
    get_or_create,
)


def test_basic_sequential(s3_object):
    for _ in range(2):
        lock = S3Lock(bucket=s3_object["bucket"], key=s3_object["key"], ttl=1)
        lock.acquire()
        lock.release()


def test_basic_conflict(s3_object):
    lock_a = S3Lock(bucket=s3_object["bucket"], key=s3_object["key"], ttl=1)
    lock_a.acquire()
    lock_b = S3Lock(bucket=s3_object["bucket"], key=s3_object["key"], ttl=1)
    with pytest.raises(FailedToAcquireLockError):
        lock_b.acquire()
    lock_a.release()
    lock_b.acquire()
    lock_b.release()


def test_context_manager_sequential(s3_object):
    for _ in range(2):
        with S3Lock(bucket=s3_object["bucket"], key=s3_object["key"], ttl=1) as _:
            pass


def test_context_manager_conflict(s3_object):
    with S3Lock(bucket=s3_object["bucket"], key=s3_object["key"], ttl=1) as _:
        with pytest.raises(FailedToAcquireLockError):
            with S3Lock(bucket=s3_object["bucket"], key=s3_object["key"], ttl=1) as _:
                pass


def test_acquiring_lock_from_scratch_race_condition(s3_object):
    lock = S3Lock(bucket=s3_object["bucket"], key=s3_object["key"], ttl=1)

    original_get_lock = lock._get_lock

    def patched_get_lock(self):
        try:
            return original_get_lock()
        except LockNotFoundError as e:
            interfering_lock = S3Lock(
                bucket=s3_object["bucket"], key=s3_object["key"], ttl=1
            )
            interfering_lock.acquire()
            raise e

    lock._get_lock = patched_get_lock.__get__(lock)

    with pytest.raises(FailedToAcquireLockError):
        lock.acquire()


def test_acquiring_lock_after_an_expiry_race_condition(s3_object):
    lock_a = S3Lock(
        bucket=s3_object["bucket"], key=s3_object["key"], ttl=0
    )  # so it expires immediately
    lock_a.acquire()

    lock_b = S3Lock(bucket=s3_object["bucket"], key=s3_object["key"], ttl=1)

    original_confirm_valid = lock_b._confirm_valid

    def patched_confirm_valid(self, expires_at):
        try:
            return original_confirm_valid(expires_at)
        except InvalidLockError as e:
            interfering_lock = S3Lock(
                bucket=s3_object["bucket"], key=s3_object["key"], ttl=1
            )
            interfering_lock.acquire()
            raise e

    lock_b._confirm_valid = patched_confirm_valid.__get__(lock_b)

    with pytest.raises(FailedToAcquireLockError):
        lock_b.acquire()


def test_release_after_expiry(s3_object, s3_client):
    lock_a = S3Lock(
        bucket=s3_object["bucket"], key=s3_object["key"], ttl=0
    )  # so it expires immediately
    lock_a.acquire()
    lock_b = S3Lock(bucket=s3_object["bucket"], key=s3_object["key"], ttl=1)
    lock_b.acquire()
    lock_b_etag = lock_b._lock_etag
    lock_a.release()  # shouldn't have any side effects on lock
    lock_etag = s3_client.head_object(Bucket=s3_object["bucket"], Key=s3_object["key"])[
        "ETag"
    ]
    assert lock_etag == lock_b_etag


def test_concurrent_locks(s3_object, s3_client):
    try:
        lock_a = S3Lock(bucket=s3_object["bucket"], key=s3_object["key"], ttl=1)
        lock_b = S3Lock(
            bucket=s3_object["bucket"], key=s3_object["key"] + "_alt", ttl=1
        )
        lock_a.acquire()
        lock_b.acquire()
        lock_a.release()
        lock_b.release()
    finally:
        # delete _alt file (original is deleted in the fixture)
        try:
            s3_client.delete_object(
                Bucket=s3_object["bucket"], Key=s3_object["key"] + "_alt"
            )
        except ClientError as e:
            if e.response["Error"]["Code"] != "NoSuchKey":
                raise


def test_corrupt_lock_data(s3_object, s3_client):
    body = b"invalid data"
    etag = s3_client.put_object(
        Bucket=s3_object["bucket"], Key=s3_object["key"], Body=body
    )["ETag"]
    lock = S3Lock(bucket=s3_object["bucket"], key=s3_object["key"], ttl=1)
    lock.acquire()
    assert (
        etag
        != s3_client.head_object(Bucket=s3_object["bucket"], Key=s3_object["key"])[
            "ETag"
        ]
    )
    lock.release()


def test_release_after_external_delete(s3_object, s3_client):
    lock = S3Lock(bucket=s3_object["bucket"], key=s3_object["key"], ttl=1)
    lock.acquire()
    s3_client.delete_object(Bucket=s3_object["bucket"], Key=s3_object["key"])
    lock.release()


def test_retry_and_timeout(s3_object):
    lock_a = S3Lock(bucket=s3_object["bucket"], key=s3_object["key"], ttl=5)
    lock_a.acquire()

    lock_b = S3Lock(
        bucket=s3_object["bucket"],
        key=s3_object["key"],
        ttl=1,
        retries=2,
        retry_interval=1,
    )

    with mock.patch.object(
        S3Lock, "_get_lock", wraps=S3Lock._get_lock.__get__(lock_b)
    ) as mock_get_lock:
        start_time = time.time()
        with pytest.raises(MaxAttemptsReachedError):
            lock_b.acquire()
        elapsed_time = time.time() - start_time
        assert 1.5 <= elapsed_time <= 2.5
        assert mock_get_lock.call_count == 3


def test_s3_object_lock_skips_when_object_exists(s3_object, s3_client):
    """Test that S3ObjectLock raises ObjectAlreadyExistsError when object exists"""
    # Create the object first
    s3_client.put_object(
        Bucket=s3_object["bucket"], Key=s3_object["key"], Body=b"existing"
    )

    lock = S3ObjectLock(
        bucket=s3_object["bucket"],
        key=s3_object["lock_key"],
        object_key=s3_object["key"],
        ttl=1,
    )

    with pytest.raises(ObjectAlreadyExistsError):
        lock.acquire()

    # Verify lock was never actually acquired
    assert lock._lock_etag is None


def test_s3_object_lock_acquires_when_no_object(s3_object):
    """Test that S3ObjectLock acquires normally when object doesn't exist"""
    lock = S3ObjectLock(
        bucket=s3_object["bucket"],
        key=s3_object["lock_key"],
        object_key=s3_object["key"],
        ttl=1,
    )

    lock.acquire()
    assert lock._lock_etag is not None
    lock.release()


def test_s3_object_lock_detects_object_during_retry(s3_object, s3_client):
    """Test that S3ObjectLock detects when object appears during retry wait"""
    # First lock to block the second one
    lock_a = S3ObjectLock(
        bucket=s3_object["bucket"],
        key=s3_object["lock_key"],
        object_key=s3_object["key"],
        ttl=5,
    )
    lock_a.acquire()

    # Second lock that will retry
    lock_b = S3ObjectLock(
        bucket=s3_object["bucket"],
        key=s3_object["key"] + ".lock",
        object_key=s3_object["key"],
        ttl=1,
        retries=2,
        retry_interval=0.5,
    )

    # Simulate object creation during retry
    def create_object_after_delay():
        time.sleep(0.7)  # After first retry attempt
        s3_client.put_object(
            Bucket=s3_object["bucket"], Key=s3_object["key"], Body=b"created"
        )

    import threading

    thread = threading.Thread(target=create_object_after_delay)
    thread.start()

    with pytest.raises(ObjectAlreadyExistsError):
        lock_b.acquire()

    thread.join()
    lock_a.release()


def test_get_or_create_returns_existing_object(s3_object, s3_client):
    """Test get_or_create returns existing object without creating"""
    # Put an existing object
    expected = b"already exists"
    s3_client.put_object(
        Bucket=s3_object["bucket"], Key=s3_object["key"], Body=expected
    )

    create_called = False

    def create_fn():
        nonlocal create_called
        create_called = True
        return b"should not be created"

    result = get_or_create(
        bucket=s3_object["bucket"],
        key=s3_object["key"],
        create_fn=create_fn,
        s3_client=s3_client,
    )

    assert result == expected
    assert not create_called


def test_get_or_create_creates_new_object(s3_object, s3_client):
    """Test get_or_create creates object when it doesn't exist"""
    expected = b"newly created"

    def create_fn():
        return expected

    result = get_or_create(
        bucket=s3_object["bucket"],
        key=s3_object["key"],
        create_fn=create_fn,
        s3_client=s3_client,
    )

    assert result == expected
    # Verify object was actually created in S3
    response = s3_client.get_object(Bucket=s3_object["bucket"], Key=s3_object["key"])
    assert response["Body"].read() == expected


def test_get_or_create_concurrent_creation(s3_object, s3_client):
    """Test that only one process creates the object when racing"""
    creation_count = 0

    def create_fn():
        nonlocal creation_count
        creation_count += 1
        time.sleep(0.1)  # Simulate expensive operation
        return f"created by {creation_count}".encode()

    def worker():
        return get_or_create(
            bucket=s3_object["bucket"],
            key=s3_object["key"],
            create_fn=create_fn,
            lock_retries=1,
            lock_retry_interval=1,
            s3_client=s3_client,
        )

    # Run multiple workers concurrently
    with concurrent.futures.ThreadPoolExecutor(max_workers=3) as executor:
        futures = [executor.submit(worker) for _ in range(3)]
        results = [f.result() for f in futures]

    # All workers should get the same result
    assert all(r == results[0] for r in results)
    # Only one creation should have happened
    assert creation_count == 1


def test_get_or_create_waits_for_creation(s3_object, s3_client):
    """Test that get_or_create waits for another process to create the object"""

    def slow_create_fn():
        time.sleep(1)
        return b"slowly created"

    def fast_reader():
        return get_or_create(
            bucket=s3_object["bucket"],
            key=s3_object["key"],
            create_fn=lambda: b"should not create",
            lock_retries=3,
            lock_retry_interval=0.4,
            s3_client=s3_client,
        )

    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as executor:
        # Start creator first
        creator_future = executor.submit(
            get_or_create,
            bucket=s3_object["bucket"],
            key=s3_object["key"],
            create_fn=slow_create_fn,
            s3_client=s3_client,
        )

        # Give creator time to acquire lock
        time.sleep(0.1)

        # Start reader
        reader_future = executor.submit(fast_reader)

        creator_result = creator_future.result()
        reader_result = reader_future.result()

    assert creator_result == reader_result == b"slowly created"


def test_get_or_create_with_custom_lock_params(s3_object, s3_client):
    """Test get_or_create with custom lock parameters"""
    result = get_or_create(
        bucket=s3_object["bucket"],
        key=s3_object["key"],
        create_fn=lambda: b"with custom params",
        lock_ttl=120,
        lock_retries=5,
        lock_retry_interval=2.0,
        s3_client=s3_client,
    )

    assert result == b"with custom params"


def test_get_or_create_cache_read_false(s3_object, s3_client):
    """Test get_or_create with cache_read=False ignores existing object and creates new one"""
    # Put an existing object
    s3_client.put_object(
        Bucket=s3_object["bucket"], Key=s3_object["key"], Body=b"existing object"
    )

    create_called = False

    def create_fn():
        nonlocal create_called
        create_called = True
        return b"newly created"

    result = get_or_create(
        bucket=s3_object["bucket"],
        key=s3_object["key"],
        create_fn=create_fn,
        cache_read=False,
        s3_client=s3_client,
    )

    assert result == b"newly created"
    assert create_called
    # Verify the new object was written to S3
    response = s3_client.get_object(Bucket=s3_object["bucket"], Key=s3_object["key"])
    assert response["Body"].read() == b"newly created"


def test_get_or_create_cache_write_false(s3_object, s3_client):
    """Test get_or_create with cache_write=False doesn't write to S3"""

    def create_fn():
        return b"created but not cached"

    result = get_or_create(
        bucket=s3_object["bucket"],
        key=s3_object["key"],
        create_fn=create_fn,
        cache_write=False,
        s3_client=s3_client,
    )

    assert result == b"created but not cached"

    # Verify object was not written to S3
    with pytest.raises(ClientError) as exc_info:
        s3_client.get_object(Bucket=s3_object["bucket"], Key=s3_object["key"])
    assert exc_info.value.response["Error"]["Code"] == "NoSuchKey"


def test_get_or_create_cache_read_false_cache_write_false(s3_object, s3_client):
    """Test get_or_create with both cache_read=False and cache_write=False"""
    # Put an existing object
    s3_client.put_object(
        Bucket=s3_object["bucket"], Key=s3_object["key"], Body=b"existing object"
    )

    create_called = False

    def create_fn():
        nonlocal create_called
        create_called = True
        return b"created but not cached"

    result = get_or_create(
        bucket=s3_object["bucket"],
        key=s3_object["key"],
        create_fn=create_fn,
        cache_read=False,
        cache_write=False,
        s3_client=s3_client,
    )

    assert result == b"created but not cached"
    assert create_called

    # Verify original object is still in S3 (not overwritten)
    response = s3_client.get_object(Bucket=s3_object["bucket"], Key=s3_object["key"])
    assert response["Body"].read() == b"existing object"
