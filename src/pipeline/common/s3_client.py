import os
from functools import lru_cache
from pathlib import Path

import boto3
from botocore.client import Config
from dotenv import find_dotenv, load_dotenv


class PipelineConfigError(RuntimeError):
    pass


@lru_cache(maxsize=1)
def load_pipeline_env() -> None:
    env_path = find_dotenv(usecwd=True)
    if not env_path:
        env_path = next(
            (
                str(parent / ".env")
                for parent in Path(__file__).resolve().parents
                if (parent / ".env").exists()
            ),
            "",
        )
    if env_path:
        load_dotenv(env_path)


def get_required_env(name: str) -> str:
    load_pipeline_env()
    value = os.getenv(name)
    if value is None or value.strip() == "":
        raise PipelineConfigError(
            f"Variable d'environnement obligatoire manquante : {name}"
        )
    return value


def get_bool_env(name: str, default: bool = True) -> bool:
    load_pipeline_env()
    value = os.getenv(name)
    if value is None or value.strip() == "":
        return default
    return value.strip().lower() in {"1", "true", "yes", "y", "on"}


def _strip_stage(page: dict, bucket: str) -> dict:
    """Retire le préfixe d'étape des clés renvoyées (staging/x -> x)."""
    if not isinstance(page, dict):
        return page
    pref = f"{bucket}/"
    for obj in page.get("Contents", []) or []:
        if obj["Key"].startswith(pref):
            obj["Key"] = obj["Key"][len(pref):]
    for cp in page.get("CommonPrefixes", []) or []:
        if cp["Prefix"].startswith(pref):
            cp["Prefix"] = cp["Prefix"][len(pref):]
    if page.get("Prefix", "").startswith(pref):
        page["Prefix"] = page["Prefix"][len(pref):]
    return page


class _StageMappedPaginator:
    """Paginator qui préfixe le bucket logique par son étape (staging, bronze...)."""

    def __init__(self, paginator, root_bucket: str):
        self._paginator = paginator
        self._root = root_bucket

    def paginate(self, *args, **kwargs):
        kwargs = dict(kwargs)
        bucket = kwargs.pop("Bucket", None)
        if bucket is not None:
            prefix = kwargs.pop("Prefix", "") or ""
            kwargs["Bucket"] = self._root
            kwargs["Prefix"] = f"{bucket}/{prefix}" if prefix else f"{bucket}/"
            return (
                _strip_stage(page, bucket)
                for page in self._paginator.paginate(*args, **kwargs)
            )
        return self._paginator.paginate(*args, **kwargs)


class _StageMappedS3Client:
    """Client S3 qui range les buckets logiques sous un bucket racine unique.

    Avec MINIO_ROOT_BUCKET=dom-ddi :
        bucket logique "staging" + clé "panel_admin/x" -> dom-ddi/staging/panel_admin/x
    Sans MINIO_ROOT_BUCKET, le client boto3 est utilisé tel quel.
    """

    def __init__(self, client, root_bucket: str):
        self._client = client
        self._root = root_bucket

    def _map(self, bucket: str, key: str):
        return self._root, f"{bucket}/{key}"

    def _map_kwargs(self, kwargs: dict) -> dict:
        kwargs = dict(kwargs)
        if "Bucket" in kwargs:
            bucket = kwargs.pop("Bucket")
            if "Key" in kwargs:
                kwargs["Bucket"], kwargs["Key"] = self._map(bucket, kwargs.pop("Key"))
            elif "Prefix" in kwargs:
                prefix = kwargs.pop("Prefix") or ""
                kwargs["Bucket"] = self._root
                kwargs["Prefix"] = f"{bucket}/{prefix}" if prefix else f"{bucket}/"
            else:
                kwargs["Bucket"] = self._root
        return kwargs

    def _map_args(self, args, key_pos: int):
        args = list(args)
        if args:
            bucket = args[0]
            if len(args) > key_pos:
                args[0], args[key_pos] = self._map(bucket, args[key_pos])
            else:
                args[0] = self._root
        return args

    def get_paginator(self, operation_name: str):
        return _StageMappedPaginator(
            self._client.get_paginator(operation_name), self._root
        )

    def download_file(self, Bucket, Key, Filename, *args, **kwargs):
        bucket, key = self._map(Bucket, Key)
        return self._client.download_file(bucket, key, Filename, *args, **kwargs)

    def download_fileobj(self, Bucket, Key, Fileobj, *args, **kwargs):
        bucket, key = self._map(Bucket, Key)
        return self._client.download_fileobj(bucket, key, Fileobj, *args, **kwargs)

    def upload_file(self, Filename, Bucket, Key, *args, **kwargs):
        bucket, key = self._map(Bucket, Key)
        return self._client.upload_file(Filename, bucket, key, *args, **kwargs)

    def upload_fileobj(self, Fileobj, Bucket, Key, *args, **kwargs):
        bucket, key = self._map(Bucket, Key)
        return self._client.upload_fileobj(Fileobj, bucket, key, *args, **kwargs)

    def put_object(self, *args, **kwargs):
        if args:
            return self._client.put_object(*self._map_args(args, key_pos=1), **kwargs)
        return self._client.put_object(**self._map_kwargs(kwargs))

    def head_object(self, *args, **kwargs):
        if args:
            return self._client.head_object(*self._map_args(args, key_pos=1), **kwargs)
        return self._client.head_object(**self._map_kwargs(kwargs))

    def list_objects_v2(self, Bucket, **kwargs):
        prefix = kwargs.pop("Prefix", "") or ""
        mapped = f"{Bucket}/{prefix}" if prefix else f"{Bucket}/"
        return _strip_stage(
            self._client.list_objects_v2(Bucket=self._root, Prefix=mapped, **kwargs),
            Bucket,
        )

    def list_objects(self, Bucket, **kwargs):
        prefix = kwargs.pop("Prefix", "") or ""
        mapped = f"{Bucket}/{prefix}" if prefix else f"{Bucket}/"
        return _strip_stage(
            self._client.list_objects(Bucket=self._root, Prefix=mapped, **kwargs),
            Bucket,
        )

    def head_bucket(self, Bucket, *args, **kwargs):
        return self._client.head_bucket(Bucket=self._root, **kwargs)

    def create_bucket(self, Bucket, *args, **kwargs):
        return self._client.create_bucket(Bucket=self._root, **kwargs)

    def __getattr__(self, name):
        attr = getattr(self._client, name)
        if callable(attr):
            def _appel(*args, **kwargs):
                return attr(*args, **self._map_kwargs(kwargs))
            return _appel
        return attr


def create_s3_client():
    load_pipeline_env()
    max_attempts = int(os.getenv("S3_MAX_ATTEMPTS", "5"))
    client = boto3.client(
        "s3",
        endpoint_url=get_required_env("MINIO_ENDPOINT"),
        aws_access_key_id=get_required_env("MINIO_ACCESS_KEY"),
        aws_secret_access_key=get_required_env("MINIO_SECRET_KEY"),
        config=Config(
            signature_version="s3v4",
            retries={"max_attempts": max_attempts, "mode": "adaptive"},
            connect_timeout=int(os.getenv("S3_CONNECT_TIMEOUT", "30")),
            read_timeout=int(os.getenv("S3_READ_TIMEOUT", "120")),
        ),
        region_name=os.getenv("AWS_REGION", "us-east-1"),
        verify=get_bool_env("MINIO_VERIFY_SSL", False),
    )
    root_bucket = os.getenv("MINIO_ROOT_BUCKET", "").strip()
    if root_bucket:
        return _StageMappedS3Client(client, root_bucket)
    return client


load_pipeline_env()
