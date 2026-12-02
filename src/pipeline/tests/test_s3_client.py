import io
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from common.s3_client import _StageMappedS3Client


class FakePaginator:
    def __init__(self):
        self.calls = []

    def paginate(self, *args, **kwargs):
        self.calls.append((args, kwargs))
        return [{"Contents": [{"Key": "staging/panel_admin/a.parquet"}]}]


class FakeS3:
    def __init__(self):
        self.calls = []
        self.paginator = FakePaginator()

    def _record(self, name, *args, **kwargs):
        self.calls.append((name, args, kwargs))

    def get_paginator(self, name):
        self._record("get_paginator", name)
        return self.paginator

    def download_file(self, *args, **kwargs):
        self._record("download_file", *args, **kwargs)

    def download_fileobj(self, *args, **kwargs):
        self._record("download_fileobj", *args, **kwargs)

    def upload_file(self, *args, **kwargs):
        self._record("upload_file", *args, **kwargs)

    def upload_fileobj(self, *args, **kwargs):
        self._record("upload_fileobj", *args, **kwargs)

    def put_object(self, *args, **kwargs):
        self._record("put_object", *args, **kwargs)

    def head_object(self, *args, **kwargs):
        self._record("head_object", *args, **kwargs)

    def list_objects_v2(self, *args, **kwargs):
        self._record("list_objects_v2", *args, **kwargs)

    def head_bucket(self, *args, **kwargs):
        self._record("head_bucket", *args, **kwargs)

    def create_bucket(self, *args, **kwargs):
        self._record("create_bucket", *args, **kwargs)

    def get_object(self, *args, **kwargs):
        self._record("get_object", *args, **kwargs)


def make_client():
    fake = FakeS3()
    return fake, _StageMappedS3Client(fake, "dom-ddi")


def test_put_object_maps_bucket_and_key():
    fake, s3 = make_client()
    s3.put_object(Bucket="bronze", Key="panel_admin/012024.parquet", Body=b"x")
    assert fake.calls[-1] == (
        "put_object",
        (),
        {"Bucket": "dom-ddi", "Key": "bronze/panel_admin/012024.parquet", "Body": b"x"},
    )


def test_head_object_positional_maps_bucket_and_key():
    fake, s3 = make_client()
    s3.head_object("gold", "panel_admin/effectifs.parquet")
    assert fake.calls[-1] == (
        "head_object",
        ("dom-ddi", "gold/panel_admin/effectifs.parquet"),
        {},
    )


def test_list_objects_v2_maps_prefix():
    fake, s3 = make_client()
    s3.list_objects_v2(Bucket="staging", Prefix="panel_admin/fichiers_mensuels/")
    assert fake.calls[-1] == (
        "list_objects_v2",
        (),
        {
            "Bucket": "dom-ddi",
            "Prefix": "staging/panel_admin/fichiers_mensuels/",
        },
    )


def test_list_objects_v2_without_prefix_maps_to_stage_prefix():
    fake, s3 = make_client()
    s3.list_objects_v2(Bucket="silver")
    assert fake.calls[-1] == (
        "list_objects_v2",
        (),
        {"Bucket": "dom-ddi", "Prefix": "silver/"},
    )


def test_paginator_maps_bucket_and_prefix():
    fake, s3 = make_client()
    pages = s3.get_paginator("list_objects_v2").paginate(
        Bucket="staging", Prefix="panel_admin/"
    )
    assert list(pages)[0]["Contents"][0]["Key"] == "panel_admin/a.parquet"
    assert fake.paginator.calls[-1] == (
        (),
        {"Bucket": "dom-ddi", "Prefix": "staging/panel_admin/"},
    )


def test_download_and_upload_helpers_map_paths():
    fake, s3 = make_client()
    s3.download_file("gold", "panel_admin/effectifs.parquet", "/tmp/a.parquet")
    s3.download_fileobj("staging", "panel_admin/x.xlsx", io.BytesIO())
    s3.upload_file("/tmp/a.parquet", "bronze", "panel_admin/a.parquet")
    s3.upload_fileobj(io.BytesIO(b"x"), "staging", "panel_admin/x.xlsx")

    assert fake.calls[0][1] == (
        "dom-ddi",
        "gold/panel_admin/effectifs.parquet",
        "/tmp/a.parquet",
    )
    assert fake.calls[1][1][:2] == ("dom-ddi", "staging/panel_admin/x.xlsx")
    assert fake.calls[2][1] == (
        "/tmp/a.parquet",
        "dom-ddi",
        "bronze/panel_admin/a.parquet",
    )
    assert fake.calls[3][1][1:] == ("dom-ddi", "staging/panel_admin/x.xlsx")


def test_bucket_helpers_map_to_root():
    fake, s3 = make_client()
    s3.head_bucket(Bucket="staging")
    s3.create_bucket(Bucket="bronze")
    assert fake.calls[0][2] == {"Bucket": "dom-ddi"}
    assert fake.calls[1][2] == {"Bucket": "dom-ddi"}


def test_unknown_method_kwargs_are_mapped():
    fake, s3 = make_client()
    s3.get_object(Bucket="gold", Key="panel_admin/effectifs.parquet")
    assert fake.calls[-1] == (
        "get_object",
        (),
        {"Bucket": "dom-ddi", "Key": "gold/panel_admin/effectifs.parquet"},
    )
